//! iceoryx2 IPC server runtime: inbox discovery, per-call channels and call pipeline.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use std::sync::atomic::AtomicU32;

use crate::config::{EventLevel, IpcConfig};
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::Message;
use crate::proto::{
    reset_code, CallMode, Frame, FrameLimits, FrameType, Preamble, Status, PROTOCOL_VERSION,
};
use crate::server::call::{AsyncFlag, CallShared, RouteString};
use crate::server::exec::{run_dispatch, DispatchOutcome};
use crate::server::{CallGuard, ServerCall, ServerShared};
use crate::trace;

use super::{
    channel_id_for, channel_names, create_node, create_or_open_service, create_publisher,
    create_service, create_subscriber, decode_stream_frame_from_raw, effective_queue_capacity,
    encode_control_envelope_stack, inbox_name, open_service, parse_control_from_raw,
    parse_raw_sample, poll_idle, send_control_bytes_retry, send_sample_bytes,
    send_stream_frame_bytes, send_stream_frame_parts, service_borrow_limit, ChannelSlot,
    ControlKind, ControlMessage, ControlQueueOutcome, CreditLimiter, CreditPermit, Discovery,
    FrameKind, IpcControlState, IpcNode, IpcPublisher, IpcServiceFactory, IpcSubscriber,
    OrderedControlQueue, PollWaiter, ReceivedFrame, ENVELOPE_MAGIC, ENVELOPE_VERSION,
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

fn deadline_from_remaining(remaining_ms: u64) -> Option<tokio::time::Instant> {
    if remaining_ms == u64::MAX {
        return None;
    }
    tokio::time::Instant::now().checked_add(Duration::from_millis(remaining_ms))
}

fn remaining_ms_ceil(deadline: tokio::time::Instant) -> u64 {
    let now = tokio::time::Instant::now();
    if deadline <= now {
        return 0;
    }
    let d = deadline - now;
    let ms = d.as_millis();
    let ceil = if !d.subsec_nanos().is_multiple_of(1_000_000) {
        ms.saturating_add(1)
    } else {
        ms
    };
    ceil.min((u64::MAX - 1) as u128) as u64
}

fn proto_rpc_local(e: crate::proto::ProtoError) -> RpcError {
    match e {
        crate::proto::ProtoError::TooLarge { .. } => {
            RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                .with_message("stream frame exceeds configured size limit")
        }
        other => RpcError::local_message(StatusCode::Internal, format!("protocol error: {other}")),
    }
}

/// Server-side iceoryx2 runtime.
pub(crate) struct IpcServerRuntime {
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    accept_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    channel_cancels: Arc<Mutex<HashMap<u64, Arc<ServerCallControl>>>>,
}

impl IpcServerRuntime {
    pub(crate) fn bind(
        config: &IpcConfig,
        bind_ip: std::net::IpAddr,
        port: u16,
        shared: Arc<ServerShared>,
    ) -> Result<Self, String> {
        let node = Arc::new(create_node()?);
        let inbox = inbox_name(config, Some(bind_ip), port);
        let inbox_factory =
            create_or_open_service(&node, &inbox, 128, config.max_inbox_publishers, 1, 4)?;
        let inbox_sub = create_subscriber(&inbox_factory, 128)?;
        drop(inbox_factory);

        let active_channels = Arc::new(AtomicUsize::new(0));
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_notify = Arc::new(tokio::sync::Notify::new());
        let channel_cancels = Arc::new(Mutex::new(HashMap::new()));
        let next_channel_key = Arc::new(AtomicU64::new(1));
        let slot_registry = Arc::new(Mutex::new(HashMap::new()));
        let task_config = config.clone();
        let runtime = IpcServerRuntime {
            shutdown: Arc::clone(&shutdown),
            shutdown_notify: Arc::clone(&shutdown_notify),
            accept_task: Mutex::new(None),
            channel_cancels: Arc::clone(&channel_cancels),
        };
        let task = tokio::spawn(async move {
            accept_loop(
                node,
                task_config,
                bind_ip,
                port,
                inbox_sub,
                active_channels,
                shutdown,
                shutdown_notify,
                shared,
                channel_cancels,
                next_channel_key,
                slot_registry,
            )
            .await;
        });
        *lock(&runtime.accept_task) = Some(task);
        Ok(runtime)
    }

    pub(crate) fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.shutdown_notify.notify_waiters();
    }

    pub(crate) fn close_now(&self) {
        self.shutdown();
        if let Some(handle) = lock(&self.accept_task).take() {
            handle.abort();
        }
        let cancels: Vec<Arc<ServerCallControl>> = {
            let guard = lock(&self.channel_cancels);
            guard.values().cloned().collect()
        };
        for c in cancels {
            c.ctl_state.set_error(crate::proto::reset_code::CANCELLED);
        }
    }
}

impl Drop for IpcServerRuntime {
    fn drop(&mut self) {
        self.close_now();
    }
}

struct ChannelCancelGuard {
    map: Arc<Mutex<HashMap<u64, Arc<ServerCallControl>>>>,
    key: u64,
}

impl Drop for ChannelCancelGuard {
    fn drop(&mut self) {
        let mut guard = lock(&self.map);
        guard.remove(&self.key);
    }
}

struct SlotRegistryGuard {
    map: Arc<Mutex<HashMap<(u64, u64), ()>>>,
    key: (u64, u64),
}

impl Drop for SlotRegistryGuard {
    fn drop(&mut self) {
        let mut guard = lock(&self.map);
        guard.remove(&self.key);
    }
}

#[allow(clippy::too_many_arguments)]
async fn accept_loop(
    node: Arc<IpcNode>,
    config: IpcConfig,
    bind_ip: std::net::IpAddr,
    port: u16,
    inbox_sub: IpcSubscriber,
    active_channels: Arc<AtomicUsize>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    shared: Arc<ServerShared>,
    channel_cancels: Arc<Mutex<HashMap<u64, Arc<ServerCallControl>>>>,
    next_channel_key: Arc<AtomicU64>,
    slot_registry: Arc<Mutex<HashMap<(u64, u64), ()>>>,
) {
    let mut idle_backoff = Duration::from_micros(50);
    // Bounded rejected-channel queue with a fixed worker pool. Queue capacity
    // is fixed, duplicate pending discoveries are dropped, workers observe
    // shutdown, and the accept loop never blocks on a full queue (otherwise a
    // burst of rejected discoveries would stall inbox processing for accepted
    // channels too).
    let reject_queue_capacity = config
        .max_concurrent_channels
        .saturating_mul(4)
        .clamp(64, 1024);
    let (reject_tx, reject_rx) = tokio::sync::mpsc::channel::<Discovery>(reject_queue_capacity);
    let reject_rx = Arc::new(tokio::sync::Mutex::new(reject_rx));
    let pending_rejects: Arc<Mutex<std::collections::HashSet<(u64, u64)>>> =
        Arc::new(Mutex::new(std::collections::HashSet::new()));
    let reject_workers = config.max_concurrent_channels.clamp(4, 16);
    for _ in 0..reject_workers {
        let rx = Arc::clone(&reject_rx);
        let node = Arc::clone(&node);
        let cfg = config.clone();
        let shutdown = Arc::clone(&shutdown);
        let shutdown_notify = Arc::clone(&shutdown_notify);
        let pending = Arc::clone(&pending_rejects);
        tokio::spawn(async move {
            loop {
                let notified = shutdown_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if shutdown.load(Ordering::Acquire) {
                    return;
                }
                let discovery = {
                    let mut guard = rx.lock().await;
                    tokio::select! {
                        biased;
                        _ = &mut notified => return,
                        item = guard.recv() => match item {
                            Some(d) => d,
                            None => return,
                        },
                    }
                };
                let key = (discovery.client_instance_id, discovery.slot_id);
                let notified = shutdown_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if shutdown.load(Ordering::Acquire) {
                    pending
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&key);
                    return;
                }
                let reject = reject_channel(
                    Arc::clone(&node),
                    cfg.clone(),
                    bind_ip,
                    port,
                    discovery,
                    Arc::clone(&shutdown),
                );
                tokio::pin!(reject);
                tokio::select! {
                    biased;
                    _ = &mut notified => {
                        pending
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&key);
                        return;
                    }
                    _ = &mut reject => {}
                }
                pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
            }
        });
    }
    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        match inbox_sub.receive() {
            Ok(Some(sample)) => {
                idle_backoff = Duration::from_micros(50);
                let bytes: &[u8] = &sample[..];
                let discovery = Discovery::decode(bytes);
                drop(sample);
                let Some(discovery) = discovery else {
                    tracing::error!(target: "fh_rpc", "invalid IPC discovery message dropped");
                    continue;
                };
                if shared.is_shutdown() {
                    // During graceful drain existing channels keep serving
                    // health checks, but no new channels are admitted.
                    tracing::debug!(target: "fh_rpc", "IPC discovery rejected during shutdown");
                    continue;
                }
                let key = (discovery.client_instance_id, discovery.slot_id);
                {
                    let registry = lock(&slot_registry);
                    if registry.contains_key(&key) {
                        continue;
                    }
                }
                if pending_rejects
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(&key)
                {
                    continue;
                }
                match ChannelSlot::try_acquire(
                    Arc::clone(&active_channels),
                    config.max_concurrent_channels,
                ) {
                    Some(slot) => {
                        {
                            let mut registry = lock(&slot_registry);
                            registry.insert(key, ());
                        }
                        let guard = SlotRegistryGuard {
                            map: Arc::clone(&slot_registry),
                            key,
                        };
                        let node = Arc::clone(&node);
                        let cfg = config.clone();
                        let shared = Arc::clone(&shared);
                        let cancels = Arc::clone(&channel_cancels);
                        let next_key = Arc::clone(&next_channel_key);
                        let shutdown = Arc::clone(&shutdown);
                        tokio::spawn(async move {
                            accept_channel(
                                node, cfg, bind_ip, port, discovery, slot, shared, cancels,
                                next_key, shutdown, guard,
                            )
                            .await;
                        });
                    }
                    None => {
                        pending_rejects
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(key);
                        match reject_tx.try_send(discovery) {
                            Ok(()) => {}
                            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                                pending_rejects
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&key);
                                tracing::warn!(target: "fh_rpc", "IPC reject queue full; discovery dropped");
                            }
                            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                                pending_rejects
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&key);
                            }
                        }
                    }
                }
            }
            Ok(None) => {
                let notified = shutdown_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if shutdown.load(Ordering::Acquire) {
                    break;
                }
                tokio::select! {
                    _ = &mut notified => break,
                    _ = tokio::time::sleep(idle_backoff) => {
                        idle_backoff = (idle_backoff * 2).min(Duration::from_millis(128));
                    }
                }
            }
            Err(_) => {
                idle_backoff = (idle_backoff * 2).min(Duration::from_millis(100));
                tokio::time::sleep(idle_backoff).await;
            }
        }
    }
}

async fn reject_channel(
    node: Arc<IpcNode>,
    config: IpcConfig,
    bind_ip: std::net::IpAddr,
    port: u16,
    discovery: Discovery,
    shutdown: Arc<AtomicBool>,
) {
    let names = channel_names(
        &config,
        Some(bind_ip),
        port,
        discovery.client_instance_id,
        discovery.slot_id,
    );
    let channel_id = channel_id_for(discovery.client_instance_id, discovery.call_id);
    let queue_capacity = config.channel_queue_capacity;
    let data_buffer = queue_capacity + 2;
    let ctl_buffer = queue_capacity + 32;
    let data_borrow = config.max_borrowed_samples.min(data_buffer.max(1));

    // Open the request channel first so the client can complete its setup and
    // send the request preamble once the response services appear.
    let req_factory = match open_service(&node, &names.req) {
        Ok(f) => f,
        Err(_) => return,
    };
    let queue_capacity = effective_queue_capacity(&req_factory, queue_capacity);
    let req_sub = match create_subscriber(&req_factory, data_buffer) {
        Ok(s) => s,
        Err(_) => return,
    };
    let resp_factory = match create_service(&node, &names.resp, data_buffer, 1, 1, data_borrow) {
        Ok(f) => f,
        Err(_) => return,
    };
    let resp_pub = match create_publisher(&resp_factory, 256, queue_capacity) {
        Ok(p) => Arc::new(p),
        Err(_) => return,
    };
    let s2c_factory = match create_service(&node, &names.s2c, ctl_buffer, 1, 1, 4) {
        Ok(f) => f,
        Err(_) => return,
    };
    let s2c_pub = match create_publisher(&s2c_factory, 64, ctl_buffer) {
        Ok(p) => p,
        Err(_) => return,
    };

    // Wait until the client's response subscriber is visible rather than
    // requiring a PREAMBLE request sample. A silent discovery must not pin a
    // reject worker for seconds, and the subscriber count proves the client
    // side is ready to receive STATUS/FIN on the rejection path.
    use iceoryx2::prelude::PortFactory as _;
    let wait_deadline = tokio::time::Instant::now().checked_add(Duration::from_millis(750));
    loop {
        if shutdown.load(Ordering::Acquire) {
            return;
        }
        if resp_factory.dynamic_config().number_of_subscribers() > 0
            && s2c_factory.dynamic_config().number_of_subscribers() > 0
        {
            break;
        }
        if wait_deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
            return;
        }
        poll_idle().await;
    }

    let status =
        Status::new(StatusCode::ResourceExhausted).with_message("max_concurrent_channels exceeded");
    if let Ok(payload) = status.encode(config.sample_payload_limit.min(64 * 1024)) {
        let _ = send_stream_frame_parts(
            &resp_pub,
            channel_id,
            FrameType::Status.as_u8(),
            0,
            &payload,
        )
        .await;
    }
    let fin_env = encode_control_envelope_stack(channel_id, &ControlMessage::fin());
    let _ = send_sample_bytes(&s2c_pub, &fin_env).await;
    // Keep the request subscriber alive briefly and drain samples that the
    // client had already queued behind its PREAMBLE so its send does not fail
    // before it observes the ResourceExhausted STATUS above.
    let drain_deadline = tokio::time::Instant::now().checked_add(Duration::from_millis(500));
    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        match req_sub.receive() {
            Ok(Some(_)) => continue,
            Ok(None) => {
                // The reject subscriber only needs to stay alive until the
                // client has received STATUS/FIN and dropped its publishers.
                if req_factory.dynamic_config().number_of_publishers() == 0
                    || drain_deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    break;
                }
                poll_idle().await;
            }
            Err(_) => break,
        }
    }
    spawn_resp_publisher_grace(resp_factory, Arc::clone(&resp_pub));
}

struct ServerCallControl {
    channel_id: u64,
    ctl_state: IpcControlState,
    resp_credits: CreditLimiter,
    pending_req_credit: AtomicU32,
    req_credit_threshold: u32,
    /// Set once the call reaches its terminal phase so a cloned ServerCall
    /// from an older call cannot consume the next call's request samples.
    retired: AtomicBool,
}

impl ServerCallControl {
    fn new(channel_id: u64, queue_capacity: usize, threshold: u32) -> Self {
        ServerCallControl {
            channel_id,
            ctl_state: IpcControlState::new(),
            resp_credits: CreditLimiter::new(queue_capacity),
            // The PREAMBLE sample was consumed by wait_next_first_frame.
            pending_req_credit: AtomicU32::new(1),
            req_credit_threshold: threshold,
            retired: AtomicBool::new(false),
        }
    }

    fn reset(&mut self, channel_id: u64, queue_capacity: usize, threshold: u32) {
        *self = ServerCallControl::new(channel_id, queue_capacity, threshold);
    }
}

struct ServerSlotCore {
    client_id: u64,
    req_sub: IpcSubscriber,
    req_factory: IpcServiceFactory,
    resp_pub: Arc<IpcPublisher>,
    s2c_pub: IpcPublisher,
    c2s_sub: IpcSubscriber,
    c2s_factory: IpcServiceFactory,
    limits: FrameLimits,
    max_message_size: usize,
    sample_payload_limit: usize,
    max_borrowed_samples: usize,
    req_borrow_count: Arc<AtomicUsize>,
    current: Mutex<Option<Arc<ServerCallControl>>>,
    control_pool: Mutex<Vec<Arc<ServerCallControl>>>,
    closed: AtomicBool,
    grace_on_exit: AtomicBool,
    control_queue: OrderedControlQueue,
    notify: tokio::sync::Notify,
    /// An unsupported control-envelope version observed before a call was
    /// installed must still surface as `Unimplemented` when the next call
    /// starts.
    early_control_error: AtomicU64,
    /// Serializes `current` installation/clearing, early-control error
    /// installation and pending-control stash/flush.
    routing: Mutex<()>,
    /// Early controls observed while no call was installed, keyed by channel
    /// id; drained synchronously when accept_channel installs that call.
    pending_controls: Mutex<HashMap<u64, Vec<ControlMessage>>>,
}

impl ServerSlotCore {
    fn max_env_payload(&self) -> usize {
        self.sample_payload_limit.saturating_add(6)
    }
}

#[allow(clippy::too_many_arguments)]
async fn accept_channel(
    node: Arc<IpcNode>,
    config: IpcConfig,
    bind_ip: std::net::IpAddr,
    port: u16,
    discovery: Discovery,
    _slot: ChannelSlot,
    shared: Arc<ServerShared>,
    channel_cancels: Arc<Mutex<HashMap<u64, Arc<ServerCallControl>>>>,
    next_key: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    _registry_guard: SlotRegistryGuard,
) {
    let names = channel_names(
        &config,
        Some(bind_ip),
        port,
        discovery.client_instance_id,
        discovery.slot_id,
    );
    let queue_capacity = config.channel_queue_capacity;
    let data_buffer = queue_capacity + 2;
    let ctl_buffer = queue_capacity + 32;
    let data_borrow = config.max_borrowed_samples.min(data_buffer.max(1));
    let sample_payload_limit = config.sample_payload_limit;

    let req_factory = match open_service(&node, &names.req) {
        Ok(f) => f,
        Err(_) => return,
    };
    let queue_capacity = effective_queue_capacity(&req_factory, queue_capacity);
    let req_sub = match create_subscriber(&req_factory, data_buffer) {
        Ok(s) => s,
        Err(_) => return,
    };
    let c2s_factory = match open_service(&node, &names.c2s) {
        Ok(f) => f,
        Err(_) => return,
    };
    let c2s_sub = match create_subscriber(&c2s_factory, ctl_buffer) {
        Ok(s) => s,
        Err(_) => return,
    };
    let resp_factory = match create_service(&node, &names.resp, data_buffer, 1, 1, data_borrow) {
        Ok(f) => f,
        Err(_) => return,
    };
    let resp_pub = match create_publisher(&resp_factory, 256, queue_capacity) {
        Ok(p) => Arc::new(p),
        Err(_) => return,
    };
    let s2c_factory = match create_service(&node, &names.s2c, ctl_buffer, 1, 1, 4) {
        Ok(f) => f,
        Err(_) => return,
    };
    let s2c_pub = match create_publisher(&s2c_factory, 64, ctl_buffer) {
        Ok(p) => p,
        Err(_) => return,
    };

    let limits = FrameLimits::new(
        shared.config.max_message_size,
        shared.config.max_status_detail_size,
    );
    let req_max_borrowed = service_borrow_limit(&req_factory);
    let core = Arc::new(ServerSlotCore {
        client_id: discovery.client_instance_id,
        req_sub,
        req_factory,
        resp_pub,
        s2c_pub,
        c2s_sub,
        c2s_factory,
        limits,
        max_message_size: shared.config.max_message_size,
        sample_payload_limit,
        max_borrowed_samples: req_max_borrowed,
        req_borrow_count: Arc::new(AtomicUsize::new(0)),
        current: Mutex::new(None),
        control_pool: Mutex::new(Vec::new()),
        closed: AtomicBool::new(false),
        grace_on_exit: AtomicBool::new(false),
        control_queue: OrderedControlQueue::new(),
        notify: tokio::sync::Notify::new(),
        early_control_error: AtomicU64::new(u64::MAX),
        routing: Mutex::new(()),
        pending_controls: Mutex::new(HashMap::new()),
    });
    let control_task = {
        let core = Arc::clone(&core);
        tokio::spawn(async move {
            server_control_loop(core).await;
        })
    };

    let idle_timeout = config.channel_idle_timeout;
    let mut last_call_id = 0u64;
    let mut slot_seen_publisher = false;
    loop {
        if shutdown.load(Ordering::Acquire) || core.closed.load(Ordering::Acquire) {
            break;
        }
        let Some((first_frame, channel_id)) = wait_next_first_frame(
            &core,
            &mut last_call_id,
            &mut slot_seen_publisher,
            idle_timeout,
            &shutdown,
            &shared,
        )
        .await
        else {
            break;
        };
        let key = next_key.fetch_add(1, Ordering::Relaxed);
        let threshold = ((queue_capacity / 2).max(1)) as u32;
        let call = match lock(&core.control_pool).pop() {
            Some(mut ctrl) => {
                if let Some(inner) = Arc::get_mut(&mut ctrl) {
                    inner.reset(channel_id, queue_capacity, threshold);
                } else {
                    ctrl = Arc::new(ServerCallControl::new(
                        channel_id,
                        queue_capacity,
                        threshold,
                    ));
                }
                ctrl
            }
            None => Arc::new(ServerCallControl::new(
                channel_id,
                queue_capacity,
                threshold,
            )),
        };
        {
            let mut map = lock(&channel_cancels);
            map.insert(key, Arc::clone(&call));
        }
        let cancel_guard = ChannelCancelGuard {
            map: Arc::clone(&channel_cancels),
            key,
        };
        {
            let _routing = lock(&core.routing);
            // Install `current` before consulting the sticky early error; the
            // routing lock prevents the control loop from observing
            // `current == None` and stashing/recording an error in between.
            *lock(&core.current) = Some(Arc::clone(&call));
            core.notify.notify_waiters();
            let early = core.early_control_error.swap(u64::MAX, Ordering::AcqRel);
            if early != u64::MAX {
                call.ctl_state.set_error((early - 1) as u32);
            }
            // Synchronously apply controls the control loop stashed while
            // `current` was None (e.g. CANCEL/STOP_SENDING/FIN) before the
            // handler is dispatched.
            let stashed = lock(&core.pending_controls).remove(&channel_id);
            if let Some(msgs) = stashed {
                for m in msgs {
                    apply_server_control(&call, &m);
                }
            }
        }
        let backend = IpcServerBackend::new(Arc::clone(&core), Arc::clone(&call), channel_id);
        if threshold <= 1 {
            let n = call.pending_req_credit.swap(0, Ordering::AcqRel);
            if n > 0 {
                backend.send_control_sync(ControlMessage::credit(n));
            }
        }
        run_ipc_pipeline(backend, Arc::clone(&shared), first_frame).await;
        {
            let _routing = lock(&core.routing);
            let mut cur = lock(&core.current);
            if let Some(existing) = cur.as_ref() {
                if Arc::ptr_eq(existing, &call) {
                    *cur = None;
                }
            }
        }
        drop(cancel_guard);
        if Arc::strong_count(&call) == 1 {
            let mut pool = lock(&core.control_pool);
            if pool.len() < 8 {
                pool.push(call);
            }
        }
    }
    let shutting_down = shutdown.load(Ordering::Acquire) || shared.is_shutdown();
    core.closed.store(true, Ordering::Release);
    control_task.abort();
    if shutting_down || core.grace_on_exit.load(Ordering::Acquire) {
        // Keep slot publishers alive briefly so responses written immediately
        // before shutdown/rejection are delivered to pooled client subscribers
        // before iceoryx2 tears down the publisher-side samples.
        spawn_slot_publisher_grace(Arc::clone(&core), resp_factory);
    } else {
        let _ = resp_factory;
    }
}

fn spawn_slot_publisher_grace(core: Arc<ServerSlotCore>, factory: IpcServiceFactory) {
    use iceoryx2::prelude::PortFactory as _;
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let deadline = tokio::time::Instant::now().checked_add(Duration::from_millis(200));
            loop {
                if factory.dynamic_config().number_of_subscribers() == 0 {
                    break;
                }
                if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                    break;
                }
                poll_idle().await;
            }
            drop(core);
            drop(factory);
        });
    }
}

async fn wait_next_first_frame(
    core: &Arc<ServerSlotCore>,
    last_call_id: &mut u64,
    slot_seen_publisher: &mut bool,
    idle_timeout: Duration,
    shutdown: &Arc<AtomicBool>,
    shared: &Arc<ServerShared>,
) -> Option<(ReceivedFrame, u64)> {
    use iceoryx2::prelude::PortFactory as _;
    let wait_start = tokio::time::Instant::now();
    let publisher_grace = wait_start.checked_add(Duration::from_millis(500));
    let max_env = core.max_env_payload();
    let mut waiter = PollWaiter::new();
    let mut idle_backoff = Duration::from_micros(50);
    loop {
        let _ = shared;
        if shutdown.load(Ordering::Acquire) || core.closed.load(Ordering::Acquire) {
            return None;
        }
        match core.req_sub.receive() {
            Ok(Some(sample)) => {
                waiter.activity();
                let unsupported_version_channel = {
                    let bytes: &[u8] = &sample[..];
                    if bytes.len() >= 16
                        && u16::from_le_bytes([bytes[0], bytes[1]]) == ENVELOPE_MAGIC
                        && bytes[2] != ENVELOPE_VERSION
                    {
                        Some(u64::from_le_bytes([
                            bytes[4], bytes[5], bytes[6], bytes[7], bytes[8], bytes[9], bytes[10],
                            bytes[11],
                        ]))
                    } else {
                        None
                    }
                };
                if let Some(channel_id) = unsupported_version_channel {
                    let status = Status::new(StatusCode::Unimplemented)
                        .with_message("unsupported IPC envelope version");
                    if let Ok(payload) = status.encode(core.limits.max_status_detail_size) {
                        let _ = send_stream_frame_parts(
                            &core.resp_pub,
                            channel_id,
                            FrameType::Status.as_u8(),
                            0,
                            &payload,
                        )
                        .await;
                    }
                    let fin_env = encode_control_envelope_stack(channel_id, &ControlMessage::fin());
                    let _ = send_sample_bytes(&core.s2c_pub, &fin_env).await;
                    core.grace_on_exit.store(true, Ordering::Release);
                    core.closed.store(true, Ordering::Release);
                    return None;
                }
                let raw = match parse_raw_sample(sample, None, max_env) {
                    Ok(raw) => raw,
                    Err(e) => {
                        tracing::debug!(target: "fh_rpc", error=%e, "stale/invalid IPC request envelope dropped");
                        continue;
                    }
                };
                if raw.kind != FrameKind::StreamFrame {
                    continue;
                }
                let channel_id = raw.channel_id;
                let frame = match decode_stream_frame_from_raw(
                    raw,
                    &core.limits,
                    core.sample_payload_limit,
                    Some(Arc::clone(&core.req_borrow_count)),
                    Some(core.max_borrowed_samples),
                ) {
                    Ok(f) => f,
                    Err(e) => {
                        tracing::debug!(target: "fh_rpc", error=%e, "invalid IPC request stream frame dropped");
                        continue;
                    }
                };
                if frame.ty == FrameType::Preamble.as_u8() {
                    if let Ok(pre) = Preamble::decode_ref(frame.payload.as_slice()) {
                        let cid = pre.call_id;
                        if cid == 0 || cid <= *last_call_id {
                            continue;
                        }
                        if channel_id != channel_id_for(core.client_id, cid) {
                            continue;
                        }
                        *last_call_id = cid;
                        return Some((frame, channel_id));
                    }
                } else if *last_call_id > 0 {
                    // Ignore leftover request frames from a previous aborted
                    // call; the next call must start with PREAMBLE.
                    continue;
                }
                return Some((frame, channel_id));
            }
            Ok(None) => {
                if wait_start.elapsed() >= idle_timeout {
                    return None;
                }
                let pubs = core.req_factory.dynamic_config().number_of_publishers();
                if pubs > 0 {
                    *slot_seen_publisher = true;
                } else if *slot_seen_publisher
                    || publisher_grace.is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    return None;
                }
                if wait_start.elapsed() < Duration::from_millis(50) {
                    waiter.wait().await;
                } else {
                    tokio::time::sleep(idle_backoff).await;
                    idle_backoff = (idle_backoff * 2).min(Duration::from_millis(128));
                }
            }
            Err(_) => return None,
        }
    }
}

async fn server_control_loop(core: Arc<ServerSlotCore>) {
    use iceoryx2::prelude::PortFactory as _;
    let mut seen_publisher = false;
    let control_start = tokio::time::Instant::now().checked_add(Duration::from_millis(500));
    // Controls can arrive on the persistent control channel before the slot
    // task has switched `current` to the call they belong to (or after it has
    // moved on). Keep a small per-channel stash for the next call and a recent
    // channel history so stale controls from finished calls are discarded.
    let mut recent: VecDeque<u64> = VecDeque::new();
    let mut last_current: Option<u64> = None;
    let mut waiter = PollWaiter::new();
    let mut idle_backoff = Duration::from_micros(50);
    loop {
        if core.closed.load(Ordering::Acquire) {
            return;
        }
        {
            let _routing = lock(&core.routing);
            let current_id = lock(&core.current).as_ref().map(|c| c.channel_id);
            if let Some(cid) = current_id {
                if last_current != Some(cid) {
                    last_current = Some(cid);
                    if recent.len() >= 64 {
                        recent.pop_front();
                    }
                    recent.push_back(cid);
                    let stashed = lock(&core.pending_controls).remove(&cid);
                    // Drop stale entries for already-completed channels only;
                    // never clear a future call's early controls.
                    lock(&core.pending_controls).retain(|id, _| !recent.contains(id));
                    if let Some(msgs) = stashed {
                        let guard = lock(&core.current);
                        if let Some(call) = guard.as_ref() {
                            if call.channel_id == cid {
                                for m in msgs {
                                    apply_server_control(call, &m);
                                }
                            }
                        }
                    }
                }
            } else {
                last_current = None;
            }
        }
        match core.c2s_sub.receive() {
            Ok(Some(sample)) => {
                waiter.activity();
                idle_backoff = Duration::from_micros(50);
                let raw = match parse_raw_sample(sample, None, 64) {
                    Ok(raw) => raw,
                    Err(super::EnvelopeError::UnsupportedVersion(_)) => {
                        let _routing = lock(&core.routing);
                        let current = lock(&core.current).as_ref().map(Arc::clone);
                        if let Some(call) = current {
                            call.ctl_state
                                .set_error(crate::proto::reset_code::UNIMPLEMENTED);
                            drop(_routing);
                            core.grace_on_exit.store(true, Ordering::Release);
                            core.closed.store(true, Ordering::Release);
                            return;
                        }
                        let _ = core.early_control_error.compare_exchange(
                            u64::MAX,
                            (crate::proto::reset_code::UNIMPLEMENTED + 1) as u64,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        );
                        continue;
                    }
                    Err(e) => {
                        tracing::debug!(target: "fh_rpc", error=%e, "invalid/stale IPC control envelope dropped");
                        continue;
                    }
                };
                if raw.kind != FrameKind::Control {
                    continue;
                }
                let channel_id = raw.channel_id;
                let msg = match parse_control_from_raw(raw) {
                    Ok(msg) => msg,
                    Err(_) => {
                        tracing::error!(target: "fh_rpc", "invalid IPC control message dropped");
                        continue;
                    }
                };
                let _routing = lock(&core.routing);
                let applied = {
                    let guard = lock(&core.current);
                    match guard.as_ref() {
                        Some(c) if c.channel_id == channel_id => {
                            apply_server_control(c, &msg);
                            true
                        }
                        _ => false,
                    }
                };
                if !applied {
                    if recent.contains(&channel_id) {
                        continue;
                    }
                    {
                        let mut pending = lock(&core.pending_controls);
                        if !pending.contains_key(&channel_id) && pending.len() >= 64 {
                            continue;
                        }
                        let entry = pending.entry(channel_id).or_default();
                        if entry.len() < 32 {
                            entry.push(msg);
                        }
                    }
                }
            }
            Ok(None) => {
                let pubs = core.c2s_factory.dynamic_config().number_of_publishers();
                if pubs > 0 {
                    seen_publisher = true;
                } else if seen_publisher
                    || control_start.is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    let guard = lock(&core.current);
                    if let Some(call) = guard.as_ref() {
                        call.ctl_state.set_peer_gone();
                    }
                }
                if lock(&core.current).is_some() {
                    waiter.wait().await;
                } else {
                    let notified = core.notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if core.closed.load(Ordering::Acquire) {
                        return;
                    }
                    if lock(&core.current).is_some() {
                        waiter.activity();
                        idle_backoff = Duration::from_micros(50);
                        continue;
                    }
                    tokio::select! {
                        _ = &mut notified => {
                            waiter.activity();
                            idle_backoff = Duration::from_micros(50);
                        }
                        _ = tokio::time::sleep(idle_backoff) => {
                            idle_backoff = (idle_backoff * 2).min(Duration::from_millis(256));
                        }
                    }
                }
            }
            Err(_) => {
                core.closed.store(true, Ordering::Release);
                let guard = lock(&core.current);
                if let Some(call) = guard.as_ref() {
                    call.ctl_state.set_peer_gone();
                }
                return;
            }
        }
    }
}

fn apply_server_control(call: &ServerCallControl, msg: &ControlMessage) {
    match ControlKind::from_u8(msg.kind) {
        Some(ControlKind::Credit) => {
            call.resp_credits.add(msg.reserved as usize);
        }
        Some(ControlKind::Fin) => {
            call.ctl_state.remote_fin.store(true, Ordering::Release);
            call.ctl_state.notify_waiters();
        }
        Some(ControlKind::Cancel) | Some(ControlKind::StopSending) => {
            call.ctl_state.set_error(msg.error_code);
        }
        Some(ControlKind::Close) => {
            call.ctl_state.set_peer_gone();
        }
        _ => {}
    }
}

/// Server-side backend for one IPC call channel.
pub(crate) struct IpcServerBackend {
    core: Arc<ServerSlotCore>,
    call: Arc<ServerCallControl>,
    channel_id: u64,
    send_lock: AsyncFlag,
    recv_lock: AsyncFlag,
    seen_req_publishers: AtomicBool,
}

impl IpcServerBackend {
    pub(crate) fn max_borrowed_samples(&self) -> usize {
        self.core.max_borrowed_samples
    }

    fn new(core: Arc<ServerSlotCore>, call: Arc<ServerCallControl>, channel_id: u64) -> Self {
        IpcServerBackend {
            core,
            call,
            channel_id,
            send_lock: AsyncFlag::new(),
            recv_lock: AsyncFlag::new(),
            seen_req_publishers: AtomicBool::new(false),
        }
    }
}

async fn flush_server_control_queue(core: Arc<ServerSlotCore>) {
    loop {
        let next = core.control_queue.pop_next();
        let Some(bytes) = next else {
            break;
        };
        if core.closed.load(Ordering::Acquire) {
            core.control_queue.clear();
            break;
        }
        let _ = send_control_bytes_retry(&core.s2c_pub, &bytes, &core.closed).await;
    }
}

fn flush_server_control_queue_blocking(core: &ServerSlotCore) {
    while let Some(bytes) = core.control_queue.pop_next() {
        if core.closed.load(Ordering::Acquire) {
            core.control_queue.clear();
            break;
        }
        if let Ok(sample) = core.s2c_pub.loan_slice_uninit(bytes.len()) {
            let sample = sample.write_from_slice(&bytes);
            let _ = sample.send();
        }
    }
}

fn spawn_resp_publisher_grace(factory: IpcServiceFactory, publisher: Arc<IpcPublisher>) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            use iceoryx2::prelude::PortFactory as _;
            let deadline = tokio::time::Instant::now().checked_add(Duration::from_secs(3));
            loop {
                if factory.dynamic_config().number_of_subscribers() == 0 {
                    break;
                }
                if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                    break;
                }
                poll_idle().await;
            }
            drop(publisher);
            drop(factory);
        });
    }
}

impl IpcServerBackend {
    pub(crate) fn sample_payload_limit(&self) -> usize {
        self.core.sample_payload_limit
    }

    fn max_env_payload(&self) -> usize {
        self.core.sample_payload_limit.saturating_add(6)
    }

    async fn send_control(&self, msg: ControlMessage) -> Result<(), RpcError> {
        let env = encode_control_envelope_stack(self.channel_id, &msg);
        send_control_bytes_retry(&self.core.s2c_pub, &env, &self.core.closed)
            .await
            .map_err(|m| RpcError::new(StatusCode::Unavailable, Origin::Transport).with_message(m))
    }

    fn send_control_sync(&self, msg: ControlMessage) {
        let env = encode_control_envelope_stack(self.channel_id, &msg);
        let core = &self.core;
        let outcome = core.control_queue.send_or_queue(env.to_vec(), |bytes| {
            match core.s2c_pub.loan_slice_uninit(bytes.len()) {
                Ok(sample) => {
                    let sample = sample.write_from_slice(bytes);
                    matches!(sample.send(), Ok(n) if n > 0)
                }
                Err(_) => false,
            }
        });
        match outcome {
            ControlQueueOutcome::SentDirect | ControlQueueOutcome::Queued => {}
            ControlQueueOutcome::SpawnFlusher => {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let core = Arc::clone(core);
                    handle.spawn(async move {
                        flush_server_control_queue(core).await;
                    });
                } else {
                    flush_server_control_queue_blocking(core);
                }
            }
            ControlQueueOutcome::Full => {
                if let Some(call) = lock(&core.current).as_ref() {
                    call.ctl_state.set_peer_gone();
                }
                core.closed.store(true, Ordering::Release);
                core.notify.notify_waiters();
            }
        }
    }

    async fn acquire_resp_credit_timeout(
        &self,
        timeout: Duration,
    ) -> Result<CreditPermit<'_>, RpcError> {
        if let Some(permit) = self.call.resp_credits.try_take() {
            return Ok(permit);
        }
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        loop {
            let wait = self.call.resp_credits.wait_for_credit();
            let timed_out = match deadline {
                Some(limit) => tokio::time::timeout_at(limit, wait).await.is_err(),
                None => {
                    wait.await;
                    false
                }
            };
            if timed_out {
                return Err(
                    RpcError::new(StatusCode::DeadlineExceeded, Origin::Transport)
                        .with_message("IPC send credit wait timed out"),
                );
            }
            if let Some(permit) = self.call.resp_credits.try_take() {
                return Ok(permit);
            }
        }
    }

    async fn acquire_resp_credit_shared(
        &self,
        shared: &CallShared,
    ) -> Result<CreditPermit<'_>, RpcError> {
        loop {
            if let Some(code) = self.call.ctl_state.error() {
                return Err(RpcError::from_reset_code(code));
            }
            if self.call.ctl_state.is_peer_gone() {
                return Err(RpcError::cancelled());
            }
            if self.core.closed.load(Ordering::Acquire) {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC slot closed"));
            }
            if let Some(d) = shared.deadline {
                if tokio::time::Instant::now() >= d {
                    return Err(RpcError::deadline_exceeded());
                }
            }
            if let Some(permit) = self.call.resp_credits.try_take() {
                return Ok(permit);
            }
            let wait = self.call.resp_credits.wait_for_credit();
            tokio::pin!(wait);
            tokio::select! {
                biased;
                _ = &mut wait => {}
                _ = async {
                    match shared.deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    return Err(RpcError::deadline_exceeded());
                }
                _ = wait_ctl_event(&self.call.ctl_state) => {}
            }
        }
    }

    /// Receive one stream frame from the request channel (preamble or message).
    pub(crate) async fn recv_request_frame_unlocked(
        &self,
    ) -> Result<Option<ReceivedFrame>, RpcError> {
        let wait_start = tokio::time::Instant::now();
        let publisher_grace = wait_start.checked_add(Duration::from_millis(500));
        let mut waiter = PollWaiter::new();
        let mut remote_fin_rechecked = false;
        loop {
            if let Some(code) = self.call.ctl_state.error() {
                return Err(RpcError::from_reset_code(code));
            }
            if self.call.ctl_state.is_peer_gone() {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC client disappeared"));
            }
            if self.core.closed.load(Ordering::Acquire) {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC slot closed"));
            }
            let received = {
                let current = lock(&self.core.current);
                let is_current = current.as_ref().is_some_and(|c| {
                    Arc::ptr_eq(c, &self.call)
                        && c.channel_id == self.channel_id
                        && !self.call.retired.load(Ordering::Acquire)
                });
                if !is_current {
                    return Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                        .with_message("IPC call backend is no longer active"));
                }
                super::try_receive(&self.core.req_sub)
            };
            match received {
                Ok(Some(sample)) => {
                    waiter.activity();
                    // Batch request credit returns once half the queue has
                    // been consumed (or immediately for tiny queues).
                    let pending = self
                        .call
                        .pending_req_credit
                        .fetch_add(1, Ordering::AcqRel)
                        .saturating_add(1);
                    if pending >= self.call.req_credit_threshold {
                        let n = self.call.pending_req_credit.swap(0, Ordering::AcqRel);
                        if n > 0 {
                            self.send_control_sync(ControlMessage::credit(n));
                        }
                    }
                    match parse_raw_sample(sample, Some(self.channel_id), self.max_env_payload()) {
                        Ok(raw) => match decode_stream_frame_from_raw(
                            raw,
                            &self.core.limits,
                            self.core.sample_payload_limit,
                            Some(Arc::clone(&self.core.req_borrow_count)),
                            Some(self.core.max_borrowed_samples),
                        ) {
                            Ok(frame) => return Ok(Some(frame)),
                            Err(e) => {
                                tracing::error!(target: "fh_rpc", error=%e, "invalid IPC stream frame dropped");
                                return Err(proto_rpc_local(e));
                            }
                        },
                        Err(crate::transport::ipc::EnvelopeError::UnsupportedVersion(_)) => {
                            return Err(RpcError::new(
                                StatusCode::Unimplemented,
                                Origin::Transport,
                            )
                            .with_message("unsupported IPC envelope version"));
                        }
                        Err(e) => {
                            tracing::error!(target: "fh_rpc", error=%e, "invalid IPC envelope dropped");
                            continue;
                        }
                    }
                }
                Ok(None) => {
                    if waiter.elapsed() >= Duration::from_millis(1) {
                        let pending = self.call.pending_req_credit.swap(0, Ordering::AcqRel);
                        if pending > 0 {
                            self.send_control_sync(ControlMessage::credit(pending));
                        }
                    }
                    if self.call.ctl_state.is_remote_fin() {
                        // FIN control and request data use independent IPC
                        // channels; re-check the request queue once so a frame
                        // published just before FIN is not missed.
                        if !remote_fin_rechecked {
                            remote_fin_rechecked = true;
                            tokio::task::yield_now().await;
                            continue;
                        }
                        return Ok(None);
                    }
                    {
                        use iceoryx2::prelude::PortFactory as _;
                        let pubs = self
                            .core
                            .req_factory
                            .dynamic_config()
                            .number_of_publishers();
                        if pubs > 0 {
                            self.seen_req_publishers.store(true, Ordering::Release);
                        } else if self.seen_req_publishers.load(Ordering::Acquire)
                            || publisher_grace.is_some_and(|d| tokio::time::Instant::now() >= d)
                        {
                            self.call.ctl_state.set_peer_gone();
                            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                .with_message("IPC client disappeared"));
                        }
                    }
                    waiter.wait().await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub(crate) async fn recv_message(
        &self,
        shared: &CallShared,
    ) -> Result<Option<Message>, RpcError> {
        let _guard = self.recv_lock.lock().await;
        if let Some(d) = shared.deadline {
            if tokio::time::Instant::now() >= d {
                return Err(RpcError::deadline_exceeded());
            }
        }
        match self.recv_request_frame_unlocked().await? {
            None => Ok(None),
            Some(frame) => {
                if frame.ty != FrameType::Message.as_u8() {
                    return Err(RpcError::local_message(
                        StatusCode::Internal,
                        "unexpected frame type in request stream",
                    ));
                }
                Ok(Some(Message::new(frame.payload)))
            }
        }
    }

    pub(crate) async fn send_stream_frame(
        &self,
        shared: &CallShared,
        payload: Bytes,
    ) -> Result<(), RpcError> {
        if payload.len() > self.core.max_message_size {
            return Err(RpcError::local_message(
                StatusCode::ResourceExhausted,
                "response message too large",
            ));
        }
        if payload.len() > self.core.sample_payload_limit {
            return Err(RpcError::local_message(
                StatusCode::ResourceExhausted,
                "response message exceeds ipc.sample_payload_limit",
            ));
        }
        if shared.status_done.load(Ordering::Acquire)
            || shared.terminal_sent.load(Ordering::Acquire)
        {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "response already finished",
            ));
        }
        let _send_guard = self.send_lock.lock().await;
        if shared.status_done.load(Ordering::Acquire)
            || shared.terminal_sent.load(Ordering::Acquire)
        {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "response already finished",
            ));
        }
        let permit = self.acquire_resp_credit_shared(shared).await?;
        let send = send_stream_frame_parts(
            &self.core.resp_pub,
            self.channel_id,
            FrameType::Message.as_u8(),
            0,
            &payload,
        );
        tokio::pin!(send);
        let res = tokio::select! {
            biased;
            r = &mut send => r,
            _ = wait_ctl_event(&self.call.ctl_state) => {
                if let Some(code) = self.call.ctl_state.error() {
                    return Err(RpcError::from_reset_code(code));
                }
                return Err(RpcError::cancelled());
            },
            _ = async {
                match shared.deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending::<()>().await,
                }
            } => return Err(RpcError::deadline_exceeded()),
        };
        match res {
            Ok(()) => {
                permit.forget();
                Ok(())
            }
            Err(e) => Err(e.to_rpc()),
        }
    }

    /// Send one pre-encoded MESSAGE stream frame over the response channel.
    pub(crate) async fn send_preencoded_frame(
        &self,
        shared: &CallShared,
        frame_bytes: &[u8],
    ) -> Result<(), RpcError> {
        if frame_bytes.len() > self.core.max_env_payload() {
            return Err(RpcError::local_message(
                StatusCode::ResourceExhausted,
                "response message exceeds ipc.sample_payload_limit",
            ));
        }
        if shared.status_done.load(Ordering::Acquire)
            || shared.terminal_sent.load(Ordering::Acquire)
        {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "response already finished",
            ));
        }
        let _send_guard = self.send_lock.lock().await;
        if shared.status_done.load(Ordering::Acquire)
            || shared.terminal_sent.load(Ordering::Acquire)
        {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "response already finished",
            ));
        }
        let permit = self.acquire_resp_credit_shared(shared).await?;
        let send = send_stream_frame_bytes(&self.core.resp_pub, self.channel_id, frame_bytes);
        tokio::pin!(send);
        let res = tokio::select! {
            biased;
            r = &mut send => r,
            _ = wait_ctl_event(&self.call.ctl_state) => {
                if let Some(code) = self.call.ctl_state.error() {
                    return Err(RpcError::from_reset_code(code));
                }
                return Err(RpcError::cancelled());
            },
            _ = async {
                match shared.deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending::<()>().await,
                }
            } => return Err(RpcError::deadline_exceeded()),
        };
        match res {
            Ok(()) => {
                permit.forget();
                Ok(())
            }
            Err(e) => Err(e.to_rpc()),
        }
    }

    pub(crate) async fn finish_status(
        &self,
        shared: &CallShared,
        encoded: &[u8],
    ) -> Result<(), RpcError> {
        // Flush any consumed request credit before waiting for response
        // credit; an early handler error may otherwise deadlock a tiny
        // response queue against a client blocked on request credit.
        self.finish_request_side();
        let send_result: Result<(), RpcError> = async {
            let _send_guard = self.send_lock.lock().await;
            let deadline_expired = shared
                .deadline
                .map(|d| tokio::time::Instant::now() >= d)
                .unwrap_or(false);
            // Terminal STATUS must still be attempted after a peer/control
            // cancellation (e.g. unknown control envelope version maps to
            // Unimplemented); only credit/transport failures abort it.
            let permit = if deadline_expired || self.call.ctl_state.error().is_some() {
                self.acquire_resp_credit_timeout(Duration::from_millis(500))
                    .await?
            } else {
                self.acquire_resp_credit_shared(shared).await?
            };
            let res = send_stream_frame_parts(
                &self.core.resp_pub,
                self.channel_id,
                FrameType::Status.as_u8(),
                0,
                encoded,
            )
            .await;
            match &res {
                Ok(()) => permit.forget(),
                Err(_) => drop(permit),
            }
            res.map_err(|e| e.to_rpc())
        }
        .await;
        // On send failure let ServerCall::finish_status abort_response send
        // the single STOP_SENDING(actual code)+FIN pair; sending INTERNAL here
        // would mask the real reason in the client's first-error-wins state.
        send_result?;
        // FIN is best-effort and must not turn an already-sent STATUS into a
        // timeout failure. The ordered control sender preserves STOP/FIN order.
        self.send_control_sync(ControlMessage::fin());
        Ok(())
    }

    /// Send an arbitrary pre-encoded stream frame using one response credit.
    pub(crate) async fn send_frame_bytes_best_effort(
        &self,
        frame_bytes: &[u8],
        timeout: Duration,
    ) -> Result<(), RpcError> {
        let _send_guard = self.send_lock.lock().await;
        let permit = self.acquire_resp_credit_timeout(timeout).await?;
        let res = send_stream_frame_bytes(&self.core.resp_pub, self.channel_id, frame_bytes).await;
        match &res {
            Ok(()) => permit.forget(),
            Err(_) => drop(permit),
        }
        res.map_err(|e| e.to_rpc())
    }

    pub(crate) async fn send_fin_control(&self) {
        let _ = self.send_control(ControlMessage::fin()).await;
        self.finish_request_side();
    }

    /// Flush request credits for consumed/queued request samples and drain
    /// samples left in the request queue after an early handler/rejection so
    /// the client is not left blocked on request credit and no stale samples
    /// remain for the next call on this slot.
    fn finish_request_side(&self) {
        // Flush consumed-sample request credit. Do not receive/drain the
        // request subscriber here: the next call on a reused slot may already
        // have published its PREAMBLE, and wait_next_first_frame safely
        // discards stale non-PREAMBLE frames belonging to the previous call.
        let pending = self.call.pending_req_credit.swap(0, Ordering::AcqRel);
        if pending > 0 {
            self.send_control_sync(ControlMessage::credit(pending));
        }
    }

    pub(crate) fn reset_code(&self) -> Option<u32> {
        self.call.ctl_state.error()
    }

    pub(crate) fn retire_request_reader(&self) {
        self.call.retired.store(true, Ordering::Release);
    }

    pub(crate) async fn cleanup(&self) {
        self.finish_request_side();
    }

    pub(crate) async fn abort_response(&self, code: u32) {
        self.send_control_sync(ControlMessage::stop_sending(code));
        self.send_control_sync(ControlMessage::fin());
    }

    pub(crate) fn is_peer_cancelled(&self) -> bool {
        self.call.ctl_state.error().is_some() || self.call.ctl_state.is_peer_gone()
    }

    pub(crate) async fn wait_peer_cancelled(&self) {
        while !self.is_peer_cancelled() {
            self.call.ctl_state.wait_change().await;
        }
    }

    pub(crate) fn limits(&self) -> FrameLimits {
        self.core.limits
    }
}

async fn wait_ctl_event(state: &IpcControlState) {
    state.wait_change().await;
}

fn encode_response_preamble(
    mode_raw: u8,
    call_id: u64,
    deadline: Option<tokio::time::Instant>,
) -> Result<Vec<u8>, RpcError> {
    let pre = Preamble {
        proto_version: PROTOCOL_VERSION,
        mode: mode_raw,
        flags: 0,
        call_id,
        deadline_remaining_ms: deadline.map(remaining_ms_ceil).unwrap_or(u64::MAX),
        method_name: None,
        trace_context: None,
    };
    let payload = pre.encode().map_err(proto_rpc_local)?;
    Frame::preamble(0, payload)
        .encode()
        .map_err(proto_rpc_local)
}

fn encode_status_frame(
    code: StatusCode,
    message: &str,
    max_detail: usize,
) -> Result<Vec<u8>, RpcError> {
    let status = Status::new(code).with_message(message);
    let payload = status
        .encode(max_detail)
        .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
    Frame::status(Bytes::from(payload))
        .encode()
        .map_err(proto_rpc_local)
}

async fn send_error_response(
    backend: &IpcServerBackend,
    mode: CallMode,
    call_id: u64,
    deadline: Option<tokio::time::Instant>,
    code: StatusCode,
    message: &str,
    limits: &FrameLimits,
) {
    if mode != CallMode::Unary {
        if let Ok(frame) = encode_response_preamble(mode.as_u8(), call_id, deadline) {
            let _ = backend
                .send_frame_bytes_best_effort(&frame, Duration::from_millis(500))
                .await;
        }
    }
    if let Ok(frame) = encode_status_frame(code, message, limits.max_status_detail_size) {
        let _ = backend
            .send_frame_bytes_best_effort(&frame, Duration::from_millis(500))
            .await;
    }
    backend.send_fin_control().await;
}

async fn run_ipc_pipeline(
    backend: IpcServerBackend,
    shared: Arc<ServerShared>,
    first_frame: ReceivedFrame,
) {
    let limits = backend.limits();
    let event_level = shared.config.event_level;

    let first = first_frame;
    if first.ty != FrameType::Preamble.as_u8() {
        let frame = encode_status_frame(
            StatusCode::Internal,
            "first IPC frame must be PREAMBLE",
            limits.max_status_detail_size,
        );
        if let Ok(f) = frame {
            let _ = backend
                .send_frame_bytes_best_effort(&f, Duration::from_millis(500))
                .await;
        }
        backend.send_fin_control().await;
        return;
    }
    let preamble = match Preamble::decode_ref(first.payload.as_slice()) {
        Ok(p) => p,
        Err(_) => {
            drop(first);
            if let Ok(f) = encode_status_frame(
                StatusCode::Internal,
                "invalid PREAMBLE",
                limits.max_status_detail_size,
            ) {
                let _ = backend
                    .send_frame_bytes_best_effort(&f, Duration::from_millis(500))
                    .await;
            }
            backend.send_fin_control().await;
            return;
        }
    };
    // Copy all decoded fields out of the borrowed preamble view, then release
    // the shared-memory sample so low max_borrowed_samples budgets remain
    // usable for subsequent request frames.
    let proto_version = preamble.proto_version;
    let raw_mode = preamble.mode;
    let call_id = preamble.call_id;
    let deadline = deadline_from_remaining(preamble.deadline_remaining_ms);
    let trace_context = preamble.trace_context;
    let mode_opt = preamble.call_mode();
    let method_name = preamble.method_name.unwrap_or("").to_owned();
    drop(first);

    if proto_version != PROTOCOL_VERSION || mode_opt.is_none() {
        // Unknown version/mode: always send Unimplemented and close the channel.
        // Only send a response preamble when a legal non-unary mode is known;
        // unknown/illegal modes get STATUS only so the client maps Unimplemented.
        if matches!(mode_opt, Some(m) if m != CallMode::Unary) {
            if let Ok(frame) = encode_response_preamble(raw_mode, call_id, deadline) {
                let _ = backend
                    .send_frame_bytes_best_effort(&frame, Duration::from_millis(500))
                    .await;
            }
        }
        if let Ok(f) = encode_status_frame(
            StatusCode::Unimplemented,
            "unsupported protocol version or call mode",
            limits.max_status_detail_size,
        ) {
            let _ = backend
                .send_frame_bytes_best_effort(&f, Duration::from_millis(500))
                .await;
        }
        backend.send_fin_control().await;
        return;
    }
    let mode = match mode_opt {
        Some(m) => m,
        None => return,
    };
    // An early control-envelope protocol error (e.g. unknown control version
    // observed before this call installed) takes precedence over shutdown,
    // concurrency, rate-limit and method-lookup failures.
    if let Some(code) = backend.reset_code() {
        let err = RpcError::from_reset_code(code);
        let message = if code == crate::proto::reset_code::UNIMPLEMENTED {
            "unsupported IPC control envelope version"
        } else {
            err.message().unwrap_or("IPC control channel error")
        };
        send_error_response(
            &backend,
            mode,
            call_id,
            deadline,
            err.code(),
            message,
            &limits,
        )
        .await;
        return;
    }
    let route = RouteString::from_str(&method_name);
    let health_route = crate::server::health_route_service(route.as_str());
    let is_health_route = health_route.is_some();

    let (trace_id, span_id, parent_span_id, sampled) = match trace_context {
        Some(tc) => (
            tc.trace_id,
            trace::generate_span_id(),
            Some(tc.span_id),
            tc.sampled(),
        ),
        None => (
            trace::generate_trace_id(),
            trace::generate_span_id(),
            None,
            true,
        ),
    };
    let event_level = if is_health_route {
        EventLevel::Off
    } else {
        event_level
    };
    let span = if is_health_route {
        tracing::Span::none()
    } else {
        trace::make_span(
            true,
            route.as_str(),
            mode,
            call_id,
            crate::transport::TransportKind::Ipc,
            trace_id,
            span_id,
            parent_span_id,
            sampled,
        )
    };
    let started = Instant::now();
    trace::emit_call_start(&span, event_level, call_id, route.as_str());

    let active_call = match shared.try_enter_call(is_health_route) {
        Some(g) => g,
        None => {
            send_error_response(
                &backend,
                mode,
                call_id,
                deadline,
                StatusCode::Unavailable,
                "server shutting down",
                &limits,
            )
            .await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::Unavailable,
                    raw_code: StatusCode::Unavailable.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("server shutting down".into()),
                    cancelled: false,
                },
            );
            return;
        }
    };

    let endpoint_permit = match shared.call_semaphore.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            send_error_response(
                &backend,
                mode,
                call_id,
                deadline,
                StatusCode::ResourceExhausted,
                "endpoint concurrency limit exceeded",
                &limits,
            )
            .await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::ResourceExhausted,
                    raw_code: StatusCode::ResourceExhausted.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("endpoint concurrency limit exceeded".into()),
                    cancelled: false,
                },
            );
            return;
        }
    };
    if let Some(rl) = &shared.rate_limiter {
        if !rl.try_acquire() {
            drop(endpoint_permit);
            send_error_response(
                &backend,
                mode,
                call_id,
                deadline,
                StatusCode::ResourceExhausted,
                "rate limit exceeded",
                &limits,
            )
            .await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::ResourceExhausted,
                    raw_code: StatusCode::ResourceExhausted.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("rate limit exceeded".into()),
                    cancelled: false,
                },
            );
            return;
        }
    }

    let is_health = is_health_route;
    let entry = if is_health {
        None
    } else {
        shared.lookup_method(route.as_str())
    };
    if !is_health && entry.is_none() {
        drop(endpoint_permit);
        send_error_response(
            &backend,
            mode,
            call_id,
            deadline,
            StatusCode::Unimplemented,
            "method not found",
            &limits,
        )
        .await;
        trace::finish_span(
            &span,
            event_level,
            trace::FinishInfo {
                code: StatusCode::Unimplemented,
                raw_code: StatusCode::Unimplemented.as_u32(),
                success: false,
                duration_ms: trace::elapsed_ms(started),
                messages_sent: 0,
                messages_received: 0,
                reason: Some("method not found".into()),
                cancelled: false,
            },
        );
        return;
    }
    if let Some(e) = entry.as_ref() {
        if e.mode != mode {
            drop(endpoint_permit);
            send_error_response(
                &backend,
                mode,
                call_id,
                deadline,
                StatusCode::InvalidArgument,
                "call mode mismatch",
                &limits,
            )
            .await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::InvalidArgument,
                    raw_code: StatusCode::InvalidArgument.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("call mode mismatch".into()),
                    cancelled: false,
                },
            );
            return;
        }
    }

    if mode != CallMode::Unary {
        let ok = match encode_response_preamble(mode.as_u8(), call_id, deadline) {
            Ok(frame) => backend
                .send_frame_bytes_best_effort(&frame, Duration::from_millis(500))
                .await
                .is_ok(),
            Err(_) => false,
        };
        if !ok {
            send_error_response(
                &backend,
                mode,
                call_id,
                deadline,
                StatusCode::Internal,
                "failed to send response preamble",
                &limits,
            )
            .await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::Internal,
                    raw_code: StatusCode::Internal.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("failed to send response preamble".into()),
                    cancelled: false,
                },
            );
            drop(endpoint_permit);
            return;
        }
    }

    let call = ServerCall::new_ipc(
        mode,
        route,
        call_id,
        deadline,
        limits,
        backend,
        span.clone(),
        event_level,
    );
    let _call_guard = CallGuard::new_ipc(active_call, endpoint_permit);

    let created: Result<Pin<Box<dyn Future<Output = ()> + Send + 'static>>, ()> = if is_health {
        Ok(Box::pin(run_health(call.clone(), Arc::clone(&shared))))
    } else {
        let entry = match entry {
            Some(e) => e,
            None => return,
        };
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (entry.dispatch)(Arc::clone(&entry.service), call.clone())
        }))
        .map_err(|_| ())
    };
    let outcome = if call.is_cancelled() {
        // Peer cancellation/control-envelope protocol error observed before
        // dispatch (including a version error installed from the early-control
        // stash before this call became current) must not run the handler.
        DispatchOutcome::Cancelled
    } else {
        match created {
            Ok(fut) => run_dispatch(fut, call.cancelled(), deadline).await,
            Err(()) => DispatchOutcome::Panicked,
        }
    };
    call.retire_request_reader();

    match outcome {
        DispatchOutcome::Done => {
            if !call.status_done_flag() {
                let _ = call.finish_ok().await;
            }
            let (code, raw, reason) = call.terminal_status_info();
            let success = code == StatusCode::Ok && call.terminal_sent_flag();
            trace::finish_span(
                call.span(),
                call.event_level(),
                trace::FinishInfo {
                    code,
                    raw_code: raw,
                    success,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason,
                    cancelled: code == StatusCode::Cancelled,
                },
            );
        }
        DispatchOutcome::Panicked => {
            let err = RpcError::new(StatusCode::Internal, Origin::Remote)
                .with_message("service handler panicked");
            if !call.status_done_flag() {
                let _ = call.finish_error(&err).await;
            }
            if event_level >= EventLevel::Error {
                tracing::error!(target: "fh_rpc", call_id = call_id, "service handler panicked");
            }
            trace::finish_span(
                call.span(),
                event_level,
                trace::FinishInfo {
                    code: StatusCode::Internal,
                    raw_code: StatusCode::Internal.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason: Some("service handler panicked".into()),
                    cancelled: false,
                },
            );
        }
        DispatchOutcome::Cancelled => {
            let err = call
                .peer_reset_code()
                .map(RpcError::from_reset_code)
                .unwrap_or_else(RpcError::cancelled);
            if !call.status_done_flag() && err.code() == StatusCode::Unimplemented {
                let _ = call.finish_error(&err).await;
            }
            trace::finish_span(
                call.span(),
                call.event_level(),
                trace::FinishInfo {
                    code: err.code(),
                    raw_code: err.raw_code(),
                    success: false,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason: Some("cancelled by peer".into()),
                    cancelled: err.code() == StatusCode::Cancelled,
                },
            );
        }
        DispatchOutcome::Deadline => {
            if !call.terminal_sent_flag() {
                if !call.status_done_flag() {
                    let status =
                        Status::new(StatusCode::DeadlineExceeded).with_message("deadline exceeded");
                    // finish_status internally aborts once on failure.
                    let _ = call.finish_status(status).await;
                } else {
                    call.abort_response(reset_code::DEADLINE_EXCEEDED).await;
                }
            }
            trace::finish_span(
                call.span(),
                call.event_level(),
                trace::FinishInfo {
                    code: StatusCode::DeadlineExceeded,
                    raw_code: StatusCode::DeadlineExceeded.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason: Some("deadline exceeded".into()),
                    cancelled: false,
                },
            );
        }
    }
    call.cleanup().await;
    drop(_call_guard);
}

async fn run_health(call: ServerCall, shared: Arc<ServerShared>) {
    let result: Result<(), RpcError> = async {
        let _req = call.recv_unary_message().await?;
        let bytes = match crate::server::health_route_service(call.route()) {
            Some(Some(service)) => {
                let status = shared.serving_status(service);
                let mut out = Vec::new();
                crate::message::Encode::encode(&status, &mut out)
                    .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
                out
            }
            _ => crate::message::encode_empty_doc()
                .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?,
        };
        call.send_encoded(Bytes::from(bytes)).await?;
        call.finish_ok().await?;
        Ok(())
    }
    .await;
    if let Err(e) = result {
        let _ = call.finish_error(&e).await;
    }
}
