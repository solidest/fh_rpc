//! iceoryx2 IPC client runtime and call channels.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::client::call::{
    self, CallOptionsLike, CallState, CancelAction, RawBidiCall, RawClientStreamCall,
    RawResponseStream,
};
use crate::client::{CallOptions, ClientInner, EndpointEntry};
use crate::config::{ClientConfig, IpcConfig};
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::Message;
use crate::proto::{
    reset_code, CallMode, Frame, FrameLimits, FrameType, Preamble, Status, PROTOCOL_VERSION,
};
use crate::trace;
use crate::transport::TransportKind;

use super::{
    channel_id_for, channel_names, create_node, create_publisher, create_service,
    create_subscriber, decode_stream_frame_from_raw, encode_control_envelope,
    encode_stream_envelope, inbox_name, open_service, parse_control_from_raw, parse_raw_sample,
    poll_idle, send_sample_bytes, ChannelSlot, ControlKind, ControlMessage, Discovery, FrameKind,
    IpcControlState, IpcNode, IpcPublisher, IpcServiceFactory, IpcSubscriber, PollWaiter,
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// Client-side IPC runtime holding the iceoryx2 node, reusable channel slots
/// and the cached inbox discovery publishers.
pub(crate) struct IpcClientRuntime {
    pub(crate) node: IpcNode,
    pub(crate) config: IpcConfig,
    pub(crate) client_id: u64,
    pub(crate) active_channels: Arc<AtomicUsize>,
    pub(crate) closed: AtomicBool,
    slots: Mutex<HashMap<u16, Vec<Arc<IpcClientSlot>>>>,
    next_slot_id: AtomicU64,
    inbox_pubs: Mutex<HashMap<u16, Arc<IpcPublisher>>>,
}

impl IpcClientRuntime {
    pub(crate) fn new(config: &IpcConfig) -> Result<Self, String> {
        let node = create_node()?;
        let mut buf = [0u8; 8];
        let client_id = match getrandom::fill(&mut buf) {
            Ok(()) => {
                let v = u64::from_le_bytes(buf);
                if v == 0 {
                    1
                } else {
                    v
                }
            }
            Err(_) => 1,
        };
        Ok(IpcClientRuntime {
            node,
            config: config.clone(),
            client_id,
            active_channels: Arc::new(AtomicUsize::new(0)),
            closed: AtomicBool::new(false),
            slots: Mutex::new(HashMap::new()),
            next_slot_id: AtomicU64::new(1),
            inbox_pubs: Mutex::new(HashMap::new()),
        })
    }

    /// Probe whether the server's inbox service exists (same-host discovery).
    pub(crate) fn probe_service(&self, port: u16, namespace_prefix: &str) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        let mut cfg = self.config.clone();
        cfg.namespace = namespace_prefix.to_string();
        let name = inbox_name(&cfg, port);
        match open_service(&self.node, &name) {
            Ok(_factory) => true,
            Err(_) => false,
        }
    }

    fn next_slot_id(&self) -> u64 {
        loop {
            let id = self.next_slot_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    fn inbox_publisher(&self, port: u16) -> Result<Arc<IpcPublisher>, RpcError> {
        let mut map = lock(&self.inbox_pubs);
        if let Some(pub_) = map.get(&port) {
            return Ok(Arc::clone(pub_));
        }
        let name = inbox_name(&self.config, port);
        let factory = open_service(&self.node, &name).map_err(ipc_unavailable)?;
        let publisher = create_publisher(&factory, 64, 64).map_err(ipc_unavailable)?;
        let arc = Arc::new(publisher);
        map.insert(port, Arc::clone(&arc));
        Ok(arc)
    }

    fn checkout_slot(&self, port: u16) -> Option<Arc<IpcClientSlot>> {
        use iceoryx2::prelude::PortFactory as _;
        let mut pools = lock(&self.slots);
        let list = pools.remove(&port)?;
        let mut keep = Vec::with_capacity(list.len());
        let mut found = None;
        for slot in list {
            if found.is_none()
                && slot.core.borrow_count.load(Ordering::Acquire) == 0
                && !slot.core.closed.load(Ordering::Acquire)
                && slot
                    .core
                    .resp_factory
                    .dynamic_config()
                    .number_of_publishers()
                    > 0
                && slot
                    .core
                    .s2c_factory
                    .dynamic_config()
                    .number_of_publishers()
                    > 0
            {
                found = Some(slot);
            } else {
                keep.push(slot);
            }
        }
        if !keep.is_empty() {
            pools.insert(port, keep);
        }
        found
    }

    fn return_slot(&self, port: u16, slot: Arc<IpcClientSlot>) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut pools = lock(&self.slots);
        let list = pools.entry(port).or_default();
        let cap = self.config.max_concurrent_channels.max(1);
        if list.len() < cap {
            list.push(slot);
        }
    }

    pub(crate) fn clear_endpoint_pool(&self, port: u16) {
        {
            let mut pools = lock(&self.slots);
            pools.remove(&port);
        }
        {
            let mut pubs = lock(&self.inbox_pubs);
            pubs.remove(&port);
        }
    }

    pub(crate) fn close_all(&self) {
        self.closed.store(true, Ordering::Release);
        {
            let mut pools = lock(&self.slots);
            pools.clear();
        }
        {
            let mut pubs = lock(&self.inbox_pubs);
            pubs.clear();
        }
    }
}

pub(crate) struct ClientCallControl {
    channel_id: u64,
    req_credits: Arc<Semaphore>,
    ctl_state: Arc<IpcControlState>,
}

struct ClientSlotCore {
    req_pub: IpcPublisher,
    c2s_pub: Arc<IpcPublisher>,
    c2s_factory: IpcServiceFactory,
    resp_sub: IpcSubscriber,
    resp_factory: IpcServiceFactory,
    s2c_sub: IpcSubscriber,
    s2c_factory: IpcServiceFactory,
    limits: FrameLimits,
    max_message_size: usize,
    max_status_detail_size: usize,
    sample_payload_limit: usize,
    queue_capacity: usize,
    current: Mutex<Option<Arc<ClientCallControl>>>,
    borrow_count: Arc<AtomicUsize>,
    closed: AtomicBool,
    notify: tokio::sync::Notify,
}

pub(crate) struct IpcClientSlot {
    core: Arc<ClientSlotCore>,
    control_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for IpcClientSlot {
    fn drop(&mut self) {
        self.core.closed.store(true, Ordering::Release);
        self.core.notify.notify_waiters();
        if let Some(handle) = lock(&self.control_task).take() {
            handle.abort();
        }
    }
}

/// Per-call handle over a pooled IPC channel slot.
pub(crate) struct IpcClientResources {
    pub(crate) runtime: Arc<IpcClientRuntime>,
    pub(crate) port: u16,
    pub(crate) slot: Arc<IpcClientSlot>,
    pub(crate) call: Arc<ClientCallControl>,
    pub(crate) channel_id: u64,
    pub(crate) _slot_permit: Option<ChannelSlot>,
    pub(crate) resp_seen_publisher: AtomicBool,
    pub(crate) reusable: AtomicBool,
}

impl IpcClientResources {
    pub(crate) fn max_env_payload(&self) -> usize {
        self.slot.core.sample_payload_limit.saturating_add(6)
    }

    pub(crate) fn req_pub(&self) -> &IpcPublisher {
        &self.slot.core.req_pub
    }

    pub(crate) fn resp_sub(&self) -> &IpcSubscriber {
        &self.slot.core.resp_sub
    }

    pub(crate) fn resp_factory(&self) -> &IpcServiceFactory {
        &self.slot.core.resp_factory
    }

    pub(crate) fn limits(&self) -> FrameLimits {
        self.slot.core.limits
    }

    pub(crate) fn max_message_size(&self) -> usize {
        self.slot.core.max_message_size
    }

    pub(crate) fn max_status_detail_size(&self) -> usize {
        self.slot.core.max_status_detail_size
    }

    pub(crate) fn sample_payload_limit(&self) -> usize {
        self.slot.core.sample_payload_limit
    }

    pub(crate) fn ctl_state(&self) -> &Arc<IpcControlState> {
        &self.call.ctl_state
    }

    pub(crate) fn mark_unusable(&self) {
        self.reusable.store(false, Ordering::Release);
    }

    pub(crate) fn send_control_sync(&self, msg: ControlMessage) {
        let env = encode_control_envelope(self.channel_id, &msg);
        if let Ok(sample) = self.slot.core.c2s_pub.loan_slice_uninit(env.len()) {
            let sample = sample.write_from_fn(|i| env[i]);
            let _ = sample.send();
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let pub_ = Arc::clone(&self.slot.core.c2s_pub);
            handle.spawn(async move {
                let _ = send_sample_bytes(&pub_, &env).await;
            });
        }
    }

    fn server_accepts_control(&self) -> bool {
        use iceoryx2::prelude::PortFactory as _;
        self.slot
            .core
            .c2s_factory
            .dynamic_config()
            .number_of_subscribers()
            > 0
    }

    pub(crate) async fn send_control(&self, msg: ControlMessage) -> Result<(), RpcError> {
        let env = encode_control_envelope(self.channel_id, &msg);
        if !self.server_accepts_control() {
            // Rejected channels never open the control service; deliver the
            // control message best-effort without waiting for a subscriber.
            if let Ok(sample) = self.slot.core.c2s_pub.loan_slice_uninit(env.len()) {
                let sample = sample.write_from_fn(|i| env[i]);
                let _ = sample.send();
            }
            return Ok(());
        }
        send_sample_bytes(&self.slot.core.c2s_pub, &env)
            .await
            .map_err(|e| e.to_rpc())
    }

    async fn acquire_req_credit(
        &self,
        state: &Arc<CallState>,
    ) -> Result<OwnedSemaphorePermit, RpcError> {
        let sem = Arc::clone(&self.call.req_credits);
        loop {
            if let Some(code) = self.call.ctl_state.error() {
                let err = RpcError::from_reset_code(code);
                state.finish_err(&err);
                return Err(err);
            }
            if self.call.ctl_state.is_peer_gone() {
                self.mark_unusable();
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC peer disappeared");
                state.finish_err(&err);
                return Err(err);
            }
            let acquire = sem.clone().acquire_owned();
            tokio::pin!(acquire);
            tokio::select! {
                res = &mut acquire => {
                    return match res {
                        Ok(p) => Ok(p),
                        Err(_) => {
                            let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                .with_message("IPC credit channel closed");
                            state.finish_err(&err);
                            Err(err)
                        }
                    };
                }
                err = state.wait_interrupt() => {
                    return Err(err);
                }
                _ = wait_control_notify(&self.call.ctl_state) => {
                    // Loop and inspect control state.
                }
            }
        }
    }

    pub(crate) async fn send_credit(&self, count: u32) {
        let _ = self.send_control(ControlMessage::credit(count)).await;
    }
}

impl Drop for IpcClientResources {
    fn drop(&mut self) {
        {
            let mut guard = lock(&self.slot.core.current);
            if let Some(cur) = guard.as_ref() {
                if Arc::ptr_eq(cur, &self.call) {
                    *guard = None;
                }
            }
        }
        self.call.ctl_state.notify.notify_waiters();
        if self.reusable.load(Ordering::Acquire) {
            self.runtime.return_slot(self.port, Arc::clone(&self.slot));
        }
    }
}

async fn wait_control_notify(state: &IpcControlState) {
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

/// Create a new pooled IPC channel slot (services, discovery, subscribers and
/// the persistent control task).
async fn create_slot(
    runtime: &Arc<IpcClientRuntime>,
    cfg: &ClientConfig,
    port: u16,
    call_id: u64,
) -> Result<Arc<IpcClientSlot>, RpcError> {
    let slot_id = runtime.next_slot_id();
    let names = channel_names(&runtime.config, port, runtime.client_id, slot_id);
    let queue_capacity = cfg.ipc.channel_queue_capacity;
    let data_buffer = queue_capacity + 2;
    let ctl_buffer = queue_capacity + 32;
    let sample_payload_limit = cfg.ipc.sample_payload_limit;

    let req_factory =
        create_service(&runtime.node, &names.req, data_buffer, 1, 1).map_err(ipc_unavailable)?;
    let req_pub = create_publisher(&req_factory, 256, queue_capacity).map_err(ipc_unavailable)?;
    drop(req_factory);

    let c2s_factory =
        create_service(&runtime.node, &names.c2s, ctl_buffer, 1, 1).map_err(ipc_unavailable)?;
    let c2s_pub =
        Arc::new(create_publisher(&c2s_factory, 64, ctl_buffer).map_err(ipc_unavailable)?);

    let inbox_pub = runtime.inbox_publisher(port)?;
    let discovery = Discovery {
        client_instance_id: runtime.client_id,
        call_id,
        slot_id,
    };
    send_sample_bytes(&inbox_pub, &discovery.encode())
        .await
        .map_err(|e| e.to_rpc())?;

    let deadline = tokio::time::Instant::now() + cfg.connect_timeout;
    let resp_factory = loop {
        match open_service(&runtime.node, &names.resp) {
            Ok(f) => break f,
            Err(_) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("IPC response channel not established"));
                }
                poll_idle().await;
            }
        }
    };
    let resp_sub = create_subscriber(&resp_factory, data_buffer).map_err(ipc_unavailable)?;
    let s2c_factory = loop {
        match open_service(&runtime.node, &names.s2c) {
            Ok(f) => break f,
            Err(_) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("IPC control channel not established"));
                }
                poll_idle().await;
            }
        }
    };
    let s2c_sub = create_subscriber(&s2c_factory, ctl_buffer).map_err(ipc_unavailable)?;

    let limits = FrameLimits::new(cfg.max_message_size, cfg.max_status_detail_size);
    let core = Arc::new(ClientSlotCore {
        req_pub,
        c2s_pub,
        c2s_factory,
        resp_sub,
        resp_factory,
        s2c_sub,
        s2c_factory,
        limits,
        max_message_size: cfg.max_message_size,
        max_status_detail_size: cfg.max_status_detail_size,
        sample_payload_limit,
        queue_capacity,
        current: Mutex::new(None),
        borrow_count: Arc::new(AtomicUsize::new(0)),
        closed: AtomicBool::new(false),
        notify: tokio::sync::Notify::new(),
    });
    let control_task = {
        let core = Arc::clone(&core);
        tokio::spawn(async move {
            client_control_loop(core).await;
        })
    };
    Ok(Arc::new(IpcClientSlot {
        core,
        control_task: Mutex::new(Some(control_task)),
    }))
}

/// Build per-call resources over a pooled IPC channel slot, reusing existing
/// iceoryx2 services/ports whenever possible.
pub(crate) async fn setup_channel(
    runtime: &Arc<IpcClientRuntime>,
    cfg: &ClientConfig,
    port: u16,
    call_id: u64,
    _limits: FrameLimits,
) -> Result<Arc<IpcClientResources>, RpcError> {
    let permit = ChannelSlot::try_acquire(
        Arc::clone(&runtime.active_channels),
        cfg.ipc.max_concurrent_channels,
    )
    .ok_or_else(|| {
        RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("IPC max concurrent channels reached")
    })?;
    let slot = match runtime.checkout_slot(port) {
        Some(slot) => slot,
        None => create_slot(runtime, cfg, port, call_id).await?,
    };
    // Drop stale data samples left from a previous call on this slot.
    while let Ok(Some(_)) = slot.core.resp_sub.receive() {}
    let channel_id = channel_id_for(runtime.client_id, call_id);
    let call = Arc::new(ClientCallControl {
        channel_id,
        req_credits: Arc::new(Semaphore::new(slot.core.queue_capacity)),
        ctl_state: Arc::new(IpcControlState::new(None)),
    });
    *lock(&slot.core.current) = Some(Arc::clone(&call));
    slot.core.notify.notify_waiters();
    Ok(Arc::new(IpcClientResources {
        runtime: Arc::clone(runtime),
        port,
        slot,
        call,
        channel_id,
        _slot_permit: Some(permit),
        resp_seen_publisher: AtomicBool::new(false),
        reusable: AtomicBool::new(true),
    }))
}

fn ipc_unavailable(msg: String) -> RpcError {
    RpcError::new(StatusCode::Unavailable, Origin::Transport)
        .with_message(format!("IPC transport unavailable: {msg}"))
}

async fn client_control_loop(core: Arc<ClientSlotCore>) {
    use iceoryx2::prelude::PortFactory as _;
    let mut seen_publisher = false;
    loop {
        if core.closed.load(Ordering::Acquire) {
            break;
        }
        if lock(&core.current).is_none() {
            let notified = core.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if core.closed.load(Ordering::Acquire) {
                break;
            }
            if lock(&core.current).is_none() {
                notified.await;
            }
            continue;
        }
        let mut waiter = PollWaiter::new();
        loop {
            if core.closed.load(Ordering::Acquire) {
                return;
            }
            if lock(&core.current).is_none() {
                break;
            }
            match core.s2c_sub.receive() {
                Ok(Some(sample)) => {
                    waiter.activity();
                    let sample = Box::new(sample);
                    let raw = match parse_raw_sample(sample, None, 64) {
                        Ok(raw) => raw,
                        Err(e) => {
                            tracing::debug!(target: "fh_rpc", error=%e, "invalid/stale IPC control envelope dropped");
                            continue;
                        }
                    };
                    if raw.kind != FrameKind::Control {
                        continue;
                    }
                    let channel_id = raw.channel_id;
                    let control = match lock(&core.current).clone() {
                        Some(c) if c.channel_id == channel_id => c,
                        _ => continue,
                    };
                    match parse_control_from_raw(raw) {
                        Ok(msg) => match ControlKind::from_u8(msg.kind) {
                            Some(ControlKind::Credit) => {
                                control.req_credits.add_permits(msg.reserved as usize);
                            }
                            Some(ControlKind::Fin) => {
                                control.ctl_state.remote_fin.store(true, Ordering::Release);
                                control.ctl_state.notify.notify_waiters();
                            }
                            Some(ControlKind::Cancel) | Some(ControlKind::StopSending) => {
                                control.ctl_state.set_error(msg.error_code);
                            }
                            Some(ControlKind::Close) => {
                                control.ctl_state.set_peer_gone();
                            }
                            _ => {}
                        },
                        Err(_) => {
                            tracing::error!(target: "fh_rpc", "invalid IPC control message dropped");
                        }
                    }
                }
                Ok(None) => {
                    let pubs = core.s2c_factory.dynamic_config().number_of_publishers();
                    if pubs > 0 {
                        seen_publisher = true;
                    } else if seen_publisher {
                        if let Some(control) = lock(&core.current).clone() {
                            control.ctl_state.set_peer_gone();
                        }
                    }
                    waiter.wait().await;
                }
                Err(_) => {
                    if let Some(control) = lock(&core.current).clone() {
                        control.ctl_state.set_peer_gone();
                    }
                    return;
                }
            }
        }
    }
}

struct IpcCancelAction {
    resources: Arc<IpcClientResources>,
    done: AtomicBool,
}

impl CancelAction for IpcCancelAction {
    fn cancel(&self, code: u32) {
        if self.done.swap(true, Ordering::AcqRel) {
            return;
        }
        self.resources
            .send_control_sync(ControlMessage::cancel(code));
    }

    fn mark_done(&self) {
        self.done.store(true, Ordering::Release);
    }
}

/// Request direction writer over one IPC call channel.
pub(crate) struct IpcRequestWriter {
    pub(crate) resources: Arc<IpcClientResources>,
    pub(crate) state: Arc<CallState>,
    finished_send: bool,
}

impl IpcRequestWriter {
    pub(crate) fn new(resources: Arc<IpcClientResources>, state: Arc<CallState>) -> Self {
        IpcRequestWriter {
            resources,
            state,
            finished_send: false,
        }
    }

    async fn send_frame_bytes(&mut self, frame_bytes: &[u8]) -> Result<(), RpcError> {
        self.state.check_interrupt()?;
        let env = encode_stream_envelope(self.resources.channel_id, frame_bytes);
        let permit = self.resources.acquire_req_credit(&self.state).await?;
        let pub_ = self.resources.req_pub();
        let send = send_sample_bytes(pub_, &env);
        tokio::pin!(send);
        let res = tokio::select! {
            r = &mut send => r,
            err = self.state.wait_interrupt() => return Err(err),
        };
        match res {
            Ok(()) => {
                permit.forget();
                Ok(())
            }
            Err(e) => {
                self.resources.mark_unusable();
                let err = e.to_rpc();
                self.state.finish_err(&err);
                Err(err)
            }
        }
    }

    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        self.state.check_interrupt()?;
        if payload.len() > self.resources.max_message_size() {
            self.resources.mark_unusable();
            let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("request message exceeds max_message_size");
            self.state.finish_err(&err);
            return Err(err);
        }
        if payload.len() > self.resources.sample_payload_limit() {
            self.resources.mark_unusable();
            let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("request message exceeds ipc.sample_payload_limit");
            self.state.finish_err(&err);
            return Err(err);
        }
        let frame = Frame::message(payload).encode().map_err(call::proto_rpc)?;
        self.send_frame_bytes(&frame).await?;
        self.state.messages_sent.fetch_add(1, Ordering::Relaxed);
        trace::emit_request_encoded(&self.state.span, self.state.event_level, 0);
        Ok(())
    }

    pub(crate) async fn send_preamble(&mut self, frame: &Bytes) -> Result<(), RpcError> {
        self.send_frame_bytes(frame).await
    }

    pub(crate) async fn finish_send(&mut self) -> Result<(), RpcError> {
        if self.finished_send {
            return Ok(());
        }
        self.state.check_interrupt()?;
        let send = self.resources.send_control(ControlMessage::fin());
        tokio::pin!(send);
        let res = tokio::select! {
            r = &mut send => r,
            err = self.state.wait_interrupt() => Err(err),
        };
        match res {
            Ok(()) => {
                self.finished_send = true;
                Ok(())
            }
            Err(e) => {
                self.resources.mark_unusable();
                self.state.finish_err(&e);
                Err(e)
            }
        }
    }
}

/// Response direction reader over one IPC call channel.
pub(crate) struct IpcResponseReader {
    pub(crate) resources: Arc<IpcClientResources>,
    pub(crate) state: Arc<CallState>,
    pub(crate) terminal: bool,
}

impl IpcResponseReader {
    pub(crate) fn new(resources: Arc<IpcClientResources>, state: Arc<CallState>) -> Self {
        IpcResponseReader {
            resources,
            state,
            terminal: false,
        }
    }

    pub(crate) fn state(&self) -> &Arc<CallState> {
        &self.state
    }

    async fn next_raw_frame(&mut self) -> Result<super::ReceivedFrame, RpcError> {
        let mut waiter = PollWaiter::new();
        let mut remote_fin_rechecked = false;
        loop {
            if let Err(e) = self.state.check_interrupt() {
                self.terminal = true;
                return Err(e);
            }
            if let Some(code) = self.resources.ctl_state().error() {
                let err = RpcError::from_reset_code(code);
                self.terminal = true;
                self.state.finish_err(&err);
                return Err(err);
            }
            match super::try_receive(self.resources.resp_sub())? {
                Some(sample) => {
                    waiter.activity();
                    let raw = match parse_raw_sample(
                        sample,
                        Some(self.resources.channel_id),
                        self.resources.max_env_payload(),
                    ) {
                        Ok(r) => r,
                        Err(super::EnvelopeError::UnsupportedVersion(_)) => {
                            let err = RpcError::new(StatusCode::Unimplemented, Origin::Transport)
                                .with_message("unsupported IPC envelope version");
                            self.resources.mark_unusable();
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                        Err(e) => {
                            tracing::error!(target: "fh_rpc", error=%e, "invalid IPC response envelope dropped");
                            continue;
                        }
                    };
                    // Return flow-control credit for the consumed sample.
                    self.resources.send_credit(1).await;
                    let frame = match decode_stream_frame_from_raw(
                        raw,
                        &self.resources.limits(),
                        self.resources.sample_payload_limit(),
                        Some(Arc::clone(&self.resources.slot.core.borrow_count)),
                    ) {
                        Ok(f) => f,
                        Err(e) => {
                            let err = call::proto_rpc(e);
                            self.resources.mark_unusable();
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                    };
                    return Ok(frame);
                }
                None => {
                    if self.resources.ctl_state().is_remote_fin() {
                        // Control FIN and data samples travel on independent IPC
                        // channels; FIN may be observed in the window between a
                        // failed receive and the response frame being published.
                        // Re-check the data queue once before treating FIN as a
                        // stream end without STATUS.
                        if !remote_fin_rechecked {
                            remote_fin_rechecked = true;
                            tokio::task::yield_now().await;
                            continue;
                        }
                        let err = RpcError::new(StatusCode::Cancelled, Origin::Transport)
                            .with_message("response stream ended without STATUS");
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                    if self.resources.ctl_state().is_peer_gone() {
                        let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                            .with_message("IPC peer disappeared");
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                    {
                        use iceoryx2::prelude::PortFactory as _;
                        let pubs = self
                            .resources
                            .resp_factory()
                            .dynamic_config()
                            .number_of_publishers();
                        if pubs > 0 {
                            self.resources
                                .resp_seen_publisher
                                .store(true, Ordering::Release);
                        } else if self.resources.resp_seen_publisher.load(Ordering::Acquire) {
                            self.resources.mark_unusable();
                            let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                .with_message("IPC peer disappeared");
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                    }
                    waiter.wait().await;
                }
            }
        }
    }

    pub(crate) async fn read_response_preamble(
        &mut self,
        expected_mode: CallMode,
        expected_call_id: u64,
    ) -> Result<(), RpcError> {
        let frame = match self.next_raw_frame().await {
            Ok(f) => f,
            Err(e) => return Err(e),
        };
        match frame.ty {
            t if t == FrameType::Preamble.as_u8() => {
                let pre = match Preamble::decode(frame.payload.as_slice()) {
                    Ok(p) => p,
                    Err(e) => {
                        let err = call::proto_rpc(e);
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                };
                if pre.proto_version != PROTOCOL_VERSION
                    || pre.call_mode() != Some(expected_mode)
                    || pre.call_id != expected_call_id
                {
                    let err = RpcError::local_message(
                        StatusCode::Internal,
                        "invalid IPC response preamble",
                    );
                    self.terminal = true;
                    self.state.finish_err(&err);
                    return Err(err);
                }
                Ok(())
            }
            t if t == FrameType::Status.as_u8() => {
                let status = Status::decode(
                    frame.payload.as_slice(),
                    self.resources.max_status_detail_size(),
                )
                .map_err(call::proto_rpc)?;
                let err = if status.code == StatusCode::Ok {
                    RpcError::local_message(
                        StatusCode::Internal,
                        "response ended with OK before any message",
                    )
                } else {
                    call::status_to_error(status)
                };
                self.resources.mark_unusable();
                self.terminal = true;
                self.state.finish_err(&err);
                Err(err)
            }
            _ => {
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected frame before response preamble",
                );
                self.terminal = true;
                self.state.finish_err(&err);
                Err(err)
            }
        }
    }

    pub(crate) async fn next_message(&mut self) -> Result<Option<Message>, RpcError> {
        if self.terminal {
            return Ok(None);
        }
        let frame = match self.next_raw_frame().await {
            Ok(f) => f,
            Err(e) => return Err(e),
        };
        match frame.ty {
            t if t == FrameType::Message.as_u8() => {
                self.state.messages_received.fetch_add(1, Ordering::Relaxed);
                trace::emit_response_decoded(
                    &self.state.span,
                    self.state.event_level,
                    frame.payload.len(),
                );
                Ok(Some(Message::new(frame.payload)))
            }
            t if t == FrameType::Status.as_u8() => {
                self.terminal = true;
                let status = match Status::decode(
                    frame.payload.as_slice(),
                    self.resources.max_status_detail_size(),
                ) {
                    Ok(s) => s,
                    Err(e) => {
                        let err = call::proto_rpc(e);
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                };
                if status.code == StatusCode::Ok {
                    self.state.finish_ok();
                    Ok(None)
                } else {
                    let err = call::status_to_error(status);
                    self.resources.mark_unusable();
                    self.state.finish_err(&err);
                    Err(err)
                }
            }
            _ => {
                self.terminal = true;
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected frame type in response stream",
                );
                self.state.finish_err(&err);
                Err(err)
            }
        }
    }

    pub(crate) fn cancel(&self) {
        self.state.cancel_now(reset_code::CANCELLED);
    }
}

pub(crate) struct IpcClientStream {
    pub(crate) writer: IpcRequestWriter,
    pub(crate) reader: IpcResponseReader,
    pub(crate) state: Arc<CallState>,
}

impl IpcClientStream {
    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        self.writer.send_message(payload).await
    }

    pub(crate) async fn finish_in_place(&mut self) -> Result<Message, RpcError> {
        self.writer.finish_send().await?;
        let first = self.reader.next_message().await?;
        let msg = match first {
            Some(m) => m,
            None => {
                let err = RpcError::local_message(StatusCode::Internal, "response missing message");
                self.state.finish_err(&err);
                return Err(err);
            }
        };
        match self.reader.next_message().await {
            Ok(None) => Ok(msg),
            Ok(Some(_)) => {
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected extra response message",
                );
                self.state.finish_err(&err);
                Err(err)
            }
            Err(e) => Err(e),
        }
    }

    pub(crate) fn cancel(&self) {
        self.state.cancel_now(reset_code::CANCELLED);
    }
}

pub(crate) struct IpcBidi {
    pub(crate) writer: IpcRequestWriter,
    pub(crate) reader: IpcResponseReader,
    pub(crate) state: Arc<CallState>,
}

impl IpcBidi {
    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        self.writer.send_message(payload).await
    }

    pub(crate) async fn finish_send(&mut self) -> Result<(), RpcError> {
        self.writer.finish_send().await
    }

    pub(crate) async fn next_message(&mut self) -> Result<Option<Message>, RpcError> {
        self.reader.next_message().await
    }

    pub(crate) fn cancel(&self) {
        self.state.cancel_now(reset_code::CANCELLED);
    }
}

fn attach_channel(state: &Arc<CallState>, resources: &Arc<IpcClientResources>) {
    let action = Arc::new(IpcCancelAction {
        resources: Arc::clone(resources),
        done: AtomicBool::new(false),
    });
    state.set_cancel(action);
}

fn make_state_and_options(
    inner: &Arc<ClientInner>,
    route: &str,
    mode: CallMode,
    call_id: u64,
    opts: &CallOptions,
    suppress_span: bool,
) -> (
    Arc<CallState>,
    Option<crate::proto::TraceContext>,
    CallOptionsLike,
) {
    let opt = call::options_like(inner, opts);
    let (state, trace_ctx) = call::make_client_state(
        inner,
        route,
        mode,
        call_id,
        TransportKind::Ipc,
        &opt,
        suppress_span,
    );
    state.set_max_message_size(inner.config.max_message_size);
    (state, trace_ctx, opt)
}

fn ipc_runtime(inner: &Arc<ClientInner>) -> Result<Arc<IpcClientRuntime>, RpcError> {
    inner
        .ipc
        .clone()
        .ok_or_else(|| ipc_unavailable("IPC runtime is not initialized".into()))
}

fn port_of(entry: &EndpointEntry) -> u16 {
    entry.addr().port()
}

pub(crate) async fn client_unary(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    req: Vec<u8>,
    opts: CallOptions,
    suppress_span: bool,
) -> Result<Message, RpcError> {
    let call_id = inner.next_call_id();
    let (state, trace_ctx, opt) =
        make_state_and_options(inner, route, CallMode::Unary, call_id, &opts, suppress_span);
    if req.len() > inner.config.max_message_size {
        let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("request message exceeds max_message_size");
        state.finish_err(&err);
        return Err(err);
    }
    trace::emit_request_encoded(&state.span, state.event_level, req.len());
    let runtime = ipc_runtime(inner)?;
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let resources = call::interruptible(
        &state,
        setup_channel(&runtime, &inner.config, port_of(entry), call_id, limits),
    )
    .await
    .inspect_err(|e| state.finish_err(e))?;
    attach_channel(&state, &resources);
    let mut writer = IpcRequestWriter::new(Arc::clone(&resources), Arc::clone(&state));
    let pre = call::preamble_frame(CallMode::Unary, call_id, opt.deadline, route, trace_ctx)?;
    let send_res = async {
        writer.send_preamble(&pre).await?;
        writer.send_message(Bytes::from(req)).await?;
        writer.finish_send().await?;
        Ok::<(), RpcError>(())
    }
    .await;
    if let Err(e) = send_res {
        state.finish_err(&e);
        return Err(e);
    }
    let mut reader = IpcResponseReader::new(Arc::clone(&resources), Arc::clone(&state));
    let result = async {
        let first = reader.next_message().await?;
        let msg = match first {
            Some(m) => m,
            None => {
                let err = RpcError::local_message(StatusCode::Internal, "response missing message");
                state.finish_err(&err);
                return Err(err);
            }
        };
        match reader.next_message().await {
            Ok(None) => Ok(msg),
            Ok(Some(_)) => {
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected extra response message",
                );
                state.finish_err(&err);
                Err(err)
            }
            Err(e) => Err(e),
        }
    }
    .await;
    match &result {
        Ok(_) => state.finish_ok(),
        Err(e) => state.finish_err(e),
    }
    result
}

pub(crate) async fn client_server_stream(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    req: Vec<u8>,
    opts: CallOptions,
) -> Result<RawResponseStream, RpcError> {
    let call_id = inner.next_call_id();
    let (state, trace_ctx, opt) =
        make_state_and_options(inner, route, CallMode::ServerStream, call_id, &opts, false);
    if req.len() > inner.config.max_message_size {
        let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("request message exceeds max_message_size");
        state.finish_err(&err);
        return Err(err);
    }
    let runtime = ipc_runtime(inner)?;
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let resources = call::interruptible(
        &state,
        setup_channel(&runtime, &inner.config, port_of(entry), call_id, limits),
    )
    .await
    .inspect_err(|e| state.finish_err(e))?;
    attach_channel(&state, &resources);
    let mut writer = IpcRequestWriter::new(Arc::clone(&resources), Arc::clone(&state));
    let pre = call::preamble_frame(
        CallMode::ServerStream,
        call_id,
        opt.deadline,
        route,
        trace_ctx,
    )?;
    let send_res = async {
        writer.send_preamble(&pre).await?;
        writer.send_message(Bytes::from(req)).await?;
        writer.finish_send().await?;
        Ok::<(), RpcError>(())
    }
    .await;
    if let Err(e) = send_res {
        state.finish_err(&e);
        return Err(e);
    }
    let mut reader = IpcResponseReader::new(Arc::clone(&resources), Arc::clone(&state));
    if let Err(e) = reader
        .read_response_preamble(CallMode::ServerStream, call_id)
        .await
    {
        state.finish_err(&e);
        return Err(e);
    }
    Ok(RawResponseStream::Ipc(reader))
}

async fn start_ipc_streaming(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    mode: CallMode,
    opts: CallOptions,
) -> Result<(IpcRequestWriter, IpcResponseReader, Arc<CallState>), RpcError> {
    let call_id = inner.next_call_id();
    let (state, trace_ctx, opt) = make_state_and_options(inner, route, mode, call_id, &opts, false);
    let runtime = ipc_runtime(inner)?;
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let resources = call::interruptible(
        &state,
        setup_channel(&runtime, &inner.config, port_of(entry), call_id, limits),
    )
    .await
    .inspect_err(|e| state.finish_err(e))?;
    attach_channel(&state, &resources);
    let mut writer = IpcRequestWriter::new(Arc::clone(&resources), Arc::clone(&state));
    let pre = call::preamble_frame(mode, call_id, opt.deadline, route, trace_ctx)?;
    if let Err(e) = writer.send_preamble(&pre).await {
        state.finish_err(&e);
        return Err(e);
    }
    let mut reader = IpcResponseReader::new(Arc::clone(&resources), Arc::clone(&state));
    if let Err(e) = reader.read_response_preamble(mode, call_id).await {
        state.finish_err(&e);
        return Err(e);
    }
    Ok((writer, reader, state))
}

pub(crate) async fn client_client_stream(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    opts: CallOptions,
) -> Result<RawClientStreamCall, RpcError> {
    let (writer, reader, state) =
        start_ipc_streaming(inner, entry, route, CallMode::ClientStream, opts).await?;
    let stream = IpcClientStream {
        writer,
        reader,
        state,
    };
    Ok(call::raw_client_stream_from_ipc(stream))
}

pub(crate) async fn client_bidi(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    opts: CallOptions,
) -> Result<RawBidiCall, RpcError> {
    let (writer, reader, state) =
        start_ipc_streaming(inner, entry, route, CallMode::Bidi, opts).await?;
    let bidi = IpcBidi {
        writer,
        reader,
        state,
    };
    Ok(call::raw_bidi_from_ipc(bidi))
}
