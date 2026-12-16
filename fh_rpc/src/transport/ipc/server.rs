//! iceoryx2 IPC server runtime: inbox discovery, per-call channels and call pipeline.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};

use crate::cancel::{CancelHandle, CancelToken};
use crate::config::{EventLevel, IpcConfig};
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::Message;
use crate::proto::{
    reset_code, CallMode, Frame, FrameLimits, FrameType, Preamble, Status, PROTOCOL_VERSION,
};
use crate::server::call::CallShared;
use crate::server::{CallGuard, ServerCall, ServerShared};
use crate::trace;

use super::{
    channel_id_for, channel_names, create_node, create_or_open_service, create_publisher,
    create_service, create_subscriber, decode_stream_frame_from_raw, encode_control_envelope,
    encode_stream_envelope, inbox_name, open_service, parse_control_from_raw, parse_raw_sample,
    poll_idle, send_sample_bytes, ChannelSlot, ControlKind, ControlMessage, Discovery,
    IpcControlState, IpcNode, IpcPublisher, IpcServiceFactory, IpcSubscriber, ReceivedFrame,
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
    channel_cancels: Arc<Mutex<HashMap<u64, CancelHandle>>>,
}

impl IpcServerRuntime {
    pub(crate) fn bind(
        config: &IpcConfig,
        port: u16,
        shared: Arc<ServerShared>,
    ) -> Result<Self, String> {
        let node = Arc::new(create_node()?);
        let inbox = inbox_name(config, port);
        let inbox_factory = create_or_open_service(&node, &inbox, 32, 256, 1)?;
        let inbox_sub = create_subscriber(&inbox_factory, 32)?;
        drop(inbox_factory);

        let active_channels = Arc::new(AtomicUsize::new(0));
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_notify = Arc::new(tokio::sync::Notify::new());
        let channel_cancels = Arc::new(Mutex::new(HashMap::new()));
        let next_channel_key = Arc::new(AtomicU64::new(1));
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
                port,
                inbox_sub,
                active_channels,
                shutdown,
                shutdown_notify,
                shared,
                channel_cancels,
                next_channel_key,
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
        let cancels: Vec<CancelHandle> = {
            let guard = lock(&self.channel_cancels);
            guard.values().cloned().collect()
        };
        for h in cancels {
            h.cancel();
        }
    }
}

impl Drop for IpcServerRuntime {
    fn drop(&mut self) {
        self.close_now();
    }
}

struct ChannelCancelGuard {
    map: Arc<Mutex<HashMap<u64, CancelHandle>>>,
    key: u64,
}

impl Drop for ChannelCancelGuard {
    fn drop(&mut self) {
        let mut guard = lock(&self.map);
        guard.remove(&self.key);
    }
}

#[allow(clippy::too_many_arguments)]
async fn accept_loop(
    node: Arc<IpcNode>,
    config: IpcConfig,
    port: u16,
    inbox_sub: IpcSubscriber,
    active_channels: Arc<AtomicUsize>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    shared: Arc<ServerShared>,
    channel_cancels: Arc<Mutex<HashMap<u64, CancelHandle>>>,
    next_channel_key: Arc<AtomicU64>,
) {
    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        match inbox_sub.receive() {
            Ok(Some(sample)) => {
                let bytes: &[u8] = &sample[..];
                let discovery = Discovery::decode(bytes);
                drop(sample);
                let Some(discovery) = discovery else {
                    tracing::error!(target: "fh_rpc", "invalid IPC discovery message dropped");
                    continue;
                };
                match ChannelSlot::try_acquire(
                    Arc::clone(&active_channels),
                    config.max_concurrent_channels,
                ) {
                    Some(slot) => {
                        let node = Arc::clone(&node);
                        let cfg = config.clone();
                        let shared = Arc::clone(&shared);
                        let cancels = Arc::clone(&channel_cancels);
                        let next_key = Arc::clone(&next_channel_key);
                        tokio::spawn(async move {
                            accept_channel(
                                node, cfg, port, discovery, slot, shared, cancels, next_key,
                            )
                            .await;
                        });
                    }
                    None => {
                        let node = Arc::clone(&node);
                        let cfg = config.clone();
                        tokio::spawn(async move {
                            reject_channel(node, cfg, port, discovery).await;
                        });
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
                    _ = poll_idle() => {}
                }
            }
            Err(_) => {
                poll_idle().await;
            }
        }
    }
}

async fn reject_channel(node: Arc<IpcNode>, config: IpcConfig, port: u16, discovery: Discovery) {
    let names = channel_names(
        &config,
        port,
        discovery.client_instance_id,
        discovery.call_id,
    );
    let channel_id = channel_id_for(discovery.client_instance_id, discovery.call_id);
    let queue_capacity = config.channel_queue_capacity;
    let data_buffer = queue_capacity + 2;
    let ctl_buffer = queue_capacity + 32;

    // Open the request channel first so the client can complete its setup and
    // send the request preamble once the response services appear.
    let req_factory = match open_service(&node, &names.req) {
        Ok(f) => f,
        Err(_) => return,
    };
    let req_sub = match create_subscriber(&req_factory, data_buffer) {
        Ok(s) => s,
        Err(_) => return,
    };
    let resp_factory = match create_service(&node, &names.resp, data_buffer, 1, 1) {
        Ok(f) => f,
        Err(_) => return,
    };
    let resp_pub = match create_publisher(&resp_factory, 256, queue_capacity) {
        Ok(p) => Arc::new(p),
        Err(_) => return,
    };
    let s2c_factory = match create_service(&node, &names.s2c, ctl_buffer, 1, 1) {
        Ok(f) => f,
        Err(_) => return,
    };
    let s2c_pub = match create_publisher(&s2c_factory, 64, ctl_buffer) {
        Ok(p) => p,
        Err(_) => return,
    };

    // Wait for the client's first request sample (preamble). This both proves
    // the client has created its response subscriber and avoids delivering the
    // rejection before the iceoryx2 connection is ready.
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match req_sub.receive() {
            Ok(Some(_sample)) => break,
            Ok(None) => {
                if tokio::time::Instant::now() >= wait_deadline {
                    return;
                }
                poll_idle().await;
            }
            Err(_) => return,
        }
    }

    let status =
        Status::new(StatusCode::ResourceExhausted).with_message("max_concurrent_channels exceeded");
    if let Ok(payload) = status.encode(config.sample_payload_limit.min(64 * 1024)) {
        if let Ok(frame_bytes) = Frame::status(Bytes::from(payload)).encode() {
            let env = encode_stream_envelope(channel_id, &frame_bytes);
            let _ = send_sample_bytes(&resp_pub, &env).await;
            // Retry once after a short yield in case the publisher connection
            // was still being established.
            poll_idle().await;
            let _ = send_sample_bytes(&resp_pub, &env).await;
        }
    }
    let _ = send_sample_bytes(
        &s2c_pub,
        &encode_control_envelope(channel_id, &ControlMessage::fin()),
    )
    .await;
    spawn_resp_publisher_grace(resp_factory, Arc::clone(&resp_pub));
}

#[allow(clippy::too_many_arguments)]
async fn accept_channel(
    node: Arc<IpcNode>,
    config: IpcConfig,
    port: u16,
    discovery: Discovery,
    slot: ChannelSlot,
    shared: Arc<ServerShared>,
    channel_cancels: Arc<Mutex<HashMap<u64, CancelHandle>>>,
    next_key: Arc<AtomicU64>,
) {
    let names = channel_names(
        &config,
        port,
        discovery.client_instance_id,
        discovery.call_id,
    );
    let channel_id = channel_id_for(discovery.client_instance_id, discovery.call_id);
    let queue_capacity = config.channel_queue_capacity;
    let data_buffer = queue_capacity + 2;
    let ctl_buffer = queue_capacity + 32;
    let sample_payload_limit = config.sample_payload_limit;

    let req_factory = match open_service(&node, &names.req) {
        Ok(f) => f,
        Err(_) => return,
    };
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
    let resp_factory = match create_service(&node, &names.resp, data_buffer, 1, 1) {
        Ok(f) => f,
        Err(_) => return,
    };
    let resp_pub = match create_publisher(&resp_factory, 256, queue_capacity) {
        Ok(p) => p,
        Err(_) => return,
    };
    let s2c_factory = match create_service(&node, &names.s2c, ctl_buffer, 1, 1) {
        Ok(f) => f,
        Err(_) => return,
    };
    let s2c_pub = match create_publisher(&s2c_factory, 64, ctl_buffer) {
        Ok(p) => p,
        Err(_) => return,
    };

    let (cancel_handle, cancel_token) = CancelToken::new();
    let ctl_state = Arc::new(IpcControlState::new(Some(cancel_handle.clone())));
    let resp_credits = Arc::new(Semaphore::new(queue_capacity));
    let ctl_closed = Arc::new(AtomicBool::new(false));
    let control_task = {
        let ctl_state = Arc::clone(&ctl_state);
        let credits = Arc::clone(&resp_credits);
        let closed = Arc::clone(&ctl_closed);
        tokio::spawn(async move {
            server_control_loop(c2s_sub, c2s_factory, channel_id, ctl_state, credits, closed).await;
        })
    };
    let key = next_key.fetch_add(1, Ordering::Relaxed);
    {
        let mut map = lock(&channel_cancels);
        map.insert(key, cancel_handle.clone());
    }
    let _cancel_guard = ChannelCancelGuard {
        map: Arc::clone(&channel_cancels),
        key,
    };

    let limits = FrameLimits::new(
        shared.config.max_message_size,
        shared.config.max_status_detail_size,
    );
    let backend = IpcServerBackend {
        req_sub,
        req_factory,
        resp_pub: Arc::new(resp_pub),
        resp_factory: Mutex::new(Some(resp_factory)),
        s2c_pub,
        resp_credits,
        ctl_state,
        channel_id,
        limits,
        max_message_size: shared.config.max_message_size,
        sample_payload_limit,
        cancel_handle,
        ctl_closed,
        control_task: Mutex::new(Some(control_task)),
        _slot: Some(slot),
        send_lock: AsyncMutex::new(()),
        recv_lock: AsyncMutex::new(()),
        seen_req_publishers: AtomicBool::new(false),
        idle_timeout: shared.config.ipc.channel_idle_timeout,
    };

    run_ipc_pipeline(backend, cancel_token, shared).await;
}

async fn server_control_loop(
    subscriber: IpcSubscriber,
    factory: IpcServiceFactory,
    channel_id: u64,
    state: Arc<IpcControlState>,
    resp_credits: Arc<Semaphore>,
    closed: Arc<AtomicBool>,
) {
    use iceoryx2::prelude::PortFactory as _;
    let mut seen_publisher = false;
    loop {
        if closed.load(Ordering::Acquire) {
            break;
        }
        match subscriber.receive() {
            Ok(Some(sample)) => {
                let sample = Box::new(sample);
                match parse_raw_sample(sample, Some(channel_id), 64) {
                    Ok(raw) => match parse_control_from_raw(raw) {
                        Ok(msg) => match ControlKind::from_u8(msg.kind) {
                            Some(ControlKind::Credit) => {
                                resp_credits.add_permits(msg.reserved as usize);
                            }
                            Some(ControlKind::Fin) => {
                                state.remote_fin.store(true, Ordering::Release);
                                state.notify.notify_waiters();
                            }
                            Some(ControlKind::Cancel) | Some(ControlKind::StopSending) => {
                                state.set_error(msg.error_code);
                            }
                            Some(ControlKind::Close) => {
                                state.set_peer_gone();
                            }
                            _ => {}
                        },
                        Err(_) => {
                            tracing::error!(target: "fh_rpc", "invalid IPC control message dropped");
                        }
                    },
                    Err(_) => {
                        tracing::error!(target: "fh_rpc", "invalid IPC control envelope dropped");
                    }
                }
            }
            Ok(None) => {
                let pubs = factory.dynamic_config().number_of_publishers();
                if pubs > 0 {
                    seen_publisher = true;
                } else if seen_publisher {
                    state.set_peer_gone();
                }
                poll_idle().await;
            }
            Err(_) => {
                state.set_peer_gone();
                break;
            }
        }
    }
}

/// Server-side backend for one IPC call channel.
pub(crate) struct IpcServerBackend {
    req_sub: IpcSubscriber,
    req_factory: IpcServiceFactory,
    resp_pub: Arc<IpcPublisher>,
    resp_factory: Mutex<Option<IpcServiceFactory>>,
    s2c_pub: IpcPublisher,
    resp_credits: Arc<Semaphore>,
    ctl_state: Arc<IpcControlState>,
    channel_id: u64,
    limits: FrameLimits,
    max_message_size: usize,
    sample_payload_limit: usize,
    cancel_handle: CancelHandle,
    ctl_closed: Arc<AtomicBool>,
    control_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    _slot: Option<ChannelSlot>,
    send_lock: AsyncMutex<()>,
    recv_lock: AsyncMutex<()>,
    seen_req_publishers: AtomicBool,
    idle_timeout: Duration,
}

impl Drop for IpcServerBackend {
    fn drop(&mut self) {
        self.ctl_closed.store(true, Ordering::Release);
        self.ctl_state.notify.notify_waiters();
        if let Some(handle) = lock(&self.control_task).take() {
            handle.abort();
        }
        let factory = lock(&self.resp_factory).take();
        if let Some(factory) = factory {
            spawn_resp_publisher_grace(factory, Arc::clone(&self.resp_pub));
        }
    }
}

fn spawn_resp_publisher_grace(factory: IpcServiceFactory, publisher: Arc<IpcPublisher>) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            use iceoryx2::prelude::PortFactory as _;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                if factory.dynamic_config().number_of_subscribers() == 0 {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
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
    fn max_env_payload(&self) -> usize {
        self.sample_payload_limit.saturating_add(6)
    }

    async fn send_control(&self, msg: ControlMessage) -> Result<(), RpcError> {
        let env = encode_control_envelope(self.channel_id, &msg);
        send_sample_bytes(&self.s2c_pub, &env)
            .await
            .map_err(|e| e.to_rpc())
    }

    fn send_control_sync(&self, msg: ControlMessage) {
        let env = encode_control_envelope(self.channel_id, &msg);
        if let Ok(sample) = self.s2c_pub.loan_slice_uninit(env.len()) {
            let sample = sample.write_from_fn(|i| env[i]);
            let _ = sample.send();
        }
    }

    async fn acquire_resp_credit_timeout(
        &self,
        timeout: Duration,
    ) -> Result<OwnedSemaphorePermit, RpcError> {
        let sem = Arc::clone(&self.resp_credits);
        match tokio::time::timeout(timeout, sem.acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("IPC credit channel closed")),
            Err(_) => Err(
                RpcError::new(StatusCode::DeadlineExceeded, Origin::Transport)
                    .with_message("IPC send credit wait timed out"),
            ),
        }
    }

    async fn acquire_resp_credit_shared(
        &self,
        shared: &CallShared,
    ) -> Result<OwnedSemaphorePermit, RpcError> {
        let sem = Arc::clone(&self.resp_credits);
        loop {
            if let Some(code) = self.ctl_state.error() {
                return Err(RpcError::from_reset_code(code));
            }
            if shared.cancel_token.is_cancelled() {
                return Err(RpcError::cancelled());
            }
            if let Some(d) = shared.deadline {
                if tokio::time::Instant::now() >= d {
                    return Err(RpcError::deadline_exceeded());
                }
            }
            let acquire = sem.clone().acquire_owned();
            tokio::pin!(acquire);
            tokio::select! {
                res = &mut acquire => {
                    return match res {
                        Ok(p) => Ok(p),
                        Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                            .with_message("IPC credit channel closed")),
                    };
                }
                _ = shared.cancel_token.cancelled() => {
                    return Err(RpcError::cancelled());
                }
                _ = async {
                    match shared.deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    return Err(RpcError::deadline_exceeded());
                }
                _ = wait_ctl_event(&self.ctl_state) => {}
            }
        }
    }

    /// Receive one stream frame from the request channel (preamble or message).
    pub(crate) async fn recv_request_frame_unlocked(
        &self,
    ) -> Result<Option<ReceivedFrame>, RpcError> {
        let wait_start = tokio::time::Instant::now();
        loop {
            if wait_start.elapsed() >= self.idle_timeout {
                self.cancel_handle.cancel();
                return Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                    .with_message("IPC channel idle timeout"));
            }
            if let Some(code) = self.ctl_state.error() {
                return Err(RpcError::from_reset_code(code));
            }
            if self.ctl_state.is_peer_gone() {
                self.cancel_handle.cancel();
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC client disappeared"));
            }
            match super::try_receive(&self.req_sub) {
                Ok(Some(sample)) => {
                    // Return request credit for the consumed sample.
                    let _ = self.send_control(ControlMessage::credit(1)).await;
                    match parse_raw_sample(sample, Some(self.channel_id), self.max_env_payload()) {
                        Ok(raw) => match decode_stream_frame_from_raw(
                            raw,
                            &self.limits,
                            self.sample_payload_limit,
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
                    if self.ctl_state.is_remote_fin() {
                        return Ok(None);
                    }
                    {
                        use iceoryx2::prelude::PortFactory as _;
                        let pubs = self.req_factory.dynamic_config().number_of_publishers();
                        if pubs > 0 {
                            self.seen_req_publishers.store(true, Ordering::Release);
                        } else if self.seen_req_publishers.load(Ordering::Acquire) {
                            self.ctl_state.set_peer_gone();
                            self.cancel_handle.cancel();
                            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                .with_message("IPC client disappeared"));
                        }
                    }
                    poll_idle().await;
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
        if payload.len() > self.max_message_size {
            return Err(RpcError::local_message(
                StatusCode::ResourceExhausted,
                "response message too large",
            ));
        }
        if payload.len() > self.sample_payload_limit {
            return Err(RpcError::local_message(
                StatusCode::ResourceExhausted,
                "response message exceeds ipc.sample_payload_limit",
            ));
        }
        let _send_guard = self.send_lock.lock().await;
        let permit = self.acquire_resp_credit_shared(shared).await?;
        let frame = Frame::message(payload).encode().map_err(proto_rpc_local)?;
        let env = encode_stream_envelope(self.channel_id, &frame);
        let send = send_sample_bytes(&self.resp_pub, &env);
        tokio::pin!(send);
        let res = tokio::select! {
            r = &mut send => r,
            _ = shared.cancel_token.cancelled() => return Err(RpcError::cancelled()),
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
        encoded: Vec<u8>,
    ) -> Result<(), RpcError> {
        let _send_guard = self.send_lock.lock().await;
        let deadline_expired = shared
            .deadline
            .map(|d| tokio::time::Instant::now() >= d)
            .unwrap_or(false);
        let permit = if deadline_expired {
            self.acquire_resp_credit_timeout(Duration::from_millis(500))
                .await?
        } else {
            self.acquire_resp_credit_shared(shared).await?
        };
        let frame = Frame::status(Bytes::from(encoded))
            .encode()
            .map_err(proto_rpc_local)?;
        let env = encode_stream_envelope(self.channel_id, &frame);
        let res = send_sample_bytes(&self.resp_pub, &env).await;
        match &res {
            Ok(()) => permit.forget(),
            Err(_) => drop(permit),
        }
        let _ = self.send_control(ControlMessage::fin()).await;
        res.map_err(|e| e.to_rpc())
    }

    /// Send an arbitrary pre-encoded stream frame using one response credit.
    pub(crate) async fn send_frame_bytes_best_effort(
        &self,
        frame_bytes: &[u8],
        timeout: Duration,
    ) -> Result<(), RpcError> {
        let _send_guard = self.send_lock.lock().await;
        let permit = self.acquire_resp_credit_timeout(timeout).await?;
        let env = encode_stream_envelope(self.channel_id, frame_bytes);
        let res = send_sample_bytes(&self.resp_pub, &env).await;
        match &res {
            Ok(()) => permit.forget(),
            Err(_) => drop(permit),
        }
        res.map_err(|e| e.to_rpc())
    }

    pub(crate) async fn send_fin_control(&self) {
        let _ = self.send_control(ControlMessage::fin()).await;
    }

    pub(crate) fn reset_code(&self) -> Option<u32> {
        self.ctl_state.error()
    }

    pub(crate) async fn cleanup(&self) {
        self.ctl_closed.store(true, Ordering::Release);
        self.ctl_state.notify.notify_waiters();
        if let Some(handle) = lock(&self.control_task).take() {
            handle.abort();
        }
    }

    pub(crate) async fn abort_response(&self, code: u32) {
        self.send_control_sync(ControlMessage::stop_sending(code));
    }

    pub(crate) fn limits(&self) -> FrameLimits {
        self.limits
    }
}

async fn wait_ctl_event(state: &IpcControlState) {
    loop {
        let notified = state.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if state.error().is_some() || state.is_peer_gone() {
            return;
        }
        notified.await;
    }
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
    let flags = pre.flags;
    let payload = pre.encode().map_err(proto_rpc_local)?;
    Frame::preamble(flags, payload)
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
    cancel_token: CancelToken,
    shared: Arc<ServerShared>,
) {
    let cfg = shared.config.clone();
    let limits = backend.limits();
    let event_level = cfg.event_level;

    let idle_timeout = cfg.ipc.channel_idle_timeout;
    let first =
        match tokio::time::timeout(idle_timeout, backend.recv_request_frame_unlocked()).await {
            Ok(Ok(Some(f))) => f,
            Ok(Ok(None)) => return,
            Ok(Err(e)) => {
                if e.code() == StatusCode::Unimplemented {
                    if let Ok(frame) = encode_status_frame(
                        StatusCode::Unimplemented,
                        e.message().unwrap_or("unsupported protocol version"),
                        limits.max_status_detail_size,
                    ) {
                        let _ = backend
                            .send_frame_bytes_best_effort(&frame, Duration::from_millis(500))
                            .await;
                    }
                    backend.send_fin_control().await;
                }
                return;
            }
            Err(_) => return,
        };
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
    let preamble = match Preamble::decode(first.payload.as_slice()) {
        Ok(p) => p,
        Err(_) => {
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
    let call_id = preamble.call_id;
    let deadline = deadline_from_remaining(preamble.deadline_remaining_ms);
    let method = preamble.method_name.clone().unwrap_or_default();
    let route = method.clone();

    let mode_opt = preamble.call_mode();
    if preamble.proto_version != PROTOCOL_VERSION || mode_opt.is_none() {
        // Unknown version/mode: always send Unimplemented and close the channel.
        if let Ok(frame) = encode_response_preamble(preamble.mode, call_id, deadline) {
            let _ = backend
                .send_frame_bytes_best_effort(&frame, Duration::from_millis(500))
                .await;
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

    let (trace_id, span_id, parent_span_id, sampled) = match preamble.trace_context {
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
    let is_health_route = route == "__fh_rpc/health";
    let span = if is_health_route {
        tracing::Span::none()
    } else {
        trace::make_span(
            true,
            &route,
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
    trace::emit_call_start(&span, event_level, call_id, &route);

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

    let is_health = route == "__fh_rpc/health";
    let entry = if is_health {
        None
    } else {
        shared.lookup_method(&route)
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

    if mode != CallMode::Unary {
        if let Ok(frame) = encode_response_preamble(mode.as_u8(), call_id, deadline) {
            if backend
                .send_frame_bytes_best_effort(&frame, Duration::from_millis(500))
                .await
                .is_err()
            {
                drop(endpoint_permit);
                return;
            }
        }
    }

    let call = ServerCall::new_ipc(
        mode,
        route,
        call_id,
        deadline,
        cancel_token.clone(),
        limits,
        backend,
        span.clone(),
        event_level,
    );
    let _call_guard = CallGuard::new_ipc(Arc::clone(&shared), endpoint_permit);

    let dispatch_fut: Pin<Box<dyn Future<Output = ()> + Send + 'static>> = if is_health {
        Box::pin(run_health(call.clone()))
    } else {
        let entry = match entry {
            Some(e) => e,
            None => return,
        };
        (entry.dispatch)(Arc::clone(&entry.service), call.clone())
    };
    let mut task = tokio::spawn(dispatch_fut);
    let deadline_fut = async {
        match deadline {
            Some(d) => tokio::time::sleep_until(d).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(deadline_fut);
    enum Outcome {
        Done(Result<(), tokio::task::JoinError>),
        Cancelled,
        Deadline,
    }
    let outcome = tokio::select! {
        res = &mut task => Outcome::Done(res),
        _ = cancel_token.cancelled() => {
            task.abort();
            let _ = task.await;
            Outcome::Cancelled
        }
        _ = &mut deadline_fut => {
            task.abort();
            let _ = task.await;
            Outcome::Deadline
        }
    };

    match outcome {
        Outcome::Done(Ok(())) => {
            if !call.status_done_flag() {
                let _ = call.finish_ok().await;
            }
            let (code, raw, reason) = call.terminal_status_info();
            let success = code == StatusCode::Ok;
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
        Outcome::Done(Err(join_err)) => {
            if join_err.is_panic() {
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
                    call.event_level(),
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
            } else {
                trace::finish_span(
                    call.span(),
                    call.event_level(),
                    trace::FinishInfo {
                        code: StatusCode::Cancelled,
                        raw_code: StatusCode::Cancelled.as_u32(),
                        success: false,
                        duration_ms: trace::elapsed_ms(call.started()),
                        messages_sent: call.messages_sent(),
                        messages_received: call.messages_received(),
                        reason: Some("handler aborted".into()),
                        cancelled: true,
                    },
                );
            }
        }
        Outcome::Cancelled => {
            let err = call
                .peer_reset_code()
                .map(RpcError::from_reset_code)
                .unwrap_or_else(RpcError::cancelled);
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
                    cancelled: true,
                },
            );
        }
        Outcome::Deadline => {
            if !call.terminal_sent_flag() {
                if !call.status_done_flag() {
                    let status =
                        Status::new(StatusCode::DeadlineExceeded).with_message("deadline exceeded");
                    if call.finish_status(status).await.is_err() {
                        call.abort_response(reset_code::DEADLINE_EXCEEDED).await;
                    }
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

async fn run_health(call: ServerCall) {
    let result: Result<(), RpcError> = async {
        let _req = call.recv_unary_message().await?;
        let bytes = crate::message::encode_empty_doc()
            .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
        call.send_encoded(Bytes::from(bytes)).await?;
        call.finish_ok().await?;
        Ok(())
    }
    .await;
    if let Err(e) = result {
        let _ = call.finish_error(&e).await;
    }
}
