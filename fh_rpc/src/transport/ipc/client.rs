//! iceoryx2 IPC client runtime and call channels.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
    poll_idle, send_sample_bytes, ChannelSlot, ControlKind, ControlMessage, Discovery,
    IpcControlState, IpcNode, IpcPublisher, IpcServiceFactory, IpcSubscriber,
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// Client-side IPC runtime holding the iceoryx2 node and channel pool counter.
pub(crate) struct IpcClientRuntime {
    pub(crate) node: IpcNode,
    pub(crate) config: IpcConfig,
    pub(crate) client_id: u64,
    pub(crate) active_channels: Arc<AtomicUsize>,
    pub(crate) closed: AtomicBool,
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

    pub(crate) fn close_all(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

/// Shared resources of one IPC call channel.
pub(crate) struct IpcClientResources {
    pub(crate) channel_id: u64,
    pub(crate) req_pub: IpcPublisher,
    pub(crate) resp_sub: IpcSubscriber,
    pub(crate) resp_factory: IpcServiceFactory,
    pub(crate) c2s_pub: Arc<IpcPublisher>,
    pub(crate) _inbox_pub: IpcPublisher,
    pub(crate) req_credits: Arc<Semaphore>,
    pub(crate) ctl_state: Arc<IpcControlState>,
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) control_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) _slot: Option<ChannelSlot>,
    pub(crate) limits: FrameLimits,
    pub(crate) max_message_size: usize,
    pub(crate) max_status_detail_size: usize,
    pub(crate) sample_payload_limit: usize,
    pub(crate) resp_seen_publisher: AtomicBool,
}

impl IpcClientResources {
    pub(crate) fn max_env_payload(&self) -> usize {
        self.sample_payload_limit.saturating_add(6)
    }

    pub(crate) fn send_control_sync(&self, msg: ControlMessage) {
        let env = encode_control_envelope(self.channel_id, &msg);
        if let Ok(sample) = self.c2s_pub.loan_slice_uninit(env.len()) {
            let sample = sample.write_from_fn(|i| env[i]);
            let _ = sample.send();
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let pub_ = Arc::clone(&self.c2s_pub);
            handle.spawn(async move {
                let _ = send_sample_bytes(&pub_, &env).await;
            });
        }
    }

    pub(crate) async fn send_control(&self, msg: ControlMessage) -> Result<(), RpcError> {
        let env = encode_control_envelope(self.channel_id, &msg);
        send_sample_bytes(&self.c2s_pub, &env)
            .await
            .map_err(|e| e.to_rpc())
    }

    async fn acquire_req_credit(
        &self,
        state: &Arc<CallState>,
    ) -> Result<OwnedSemaphorePermit, RpcError> {
        let sem = Arc::clone(&self.req_credits);
        loop {
            if let Some(code) = self.ctl_state.error() {
                let err = RpcError::from_reset_code(code);
                state.finish_err(&err);
                return Err(err);
            }
            if self.ctl_state.is_peer_gone() {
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
                _ = wait_control_notify(&self.ctl_state) => {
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
        self.closed.store(true, Ordering::Release);
        self.ctl_state.notify.notify_waiters();
        if let Some(handle) = lock(&self.control_task).take() {
            handle.abort();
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

/// Build one IPC call channel (services, discovery, subscribers, control task).
pub(crate) async fn setup_channel(
    runtime: &Arc<IpcClientRuntime>,
    cfg: &ClientConfig,
    port: u16,
    call_id: u64,
    limits: FrameLimits,
) -> Result<Arc<IpcClientResources>, RpcError> {
    let slot = ChannelSlot::try_acquire(
        Arc::clone(&runtime.active_channels),
        cfg.ipc.max_concurrent_channels,
    )
    .ok_or_else(|| {
        RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("IPC max concurrent channels reached")
    })?;
    let names = channel_names(&cfg.ipc, port, runtime.client_id, call_id);
    let channel_id = channel_id_for(runtime.client_id, call_id);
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
    drop(c2s_factory);

    // Notify the server via the inbox discovery service. Keep the publisher
    // alive for the lifetime of the call so iceoryx2 does not tear down the
    // delivered discovery sample before the server consumes it.
    let inbox_pub = {
        let inbox_factory = open_service(&runtime.node, &names.inbox).map_err(ipc_unavailable)?;
        let inbox_pub = create_publisher(&inbox_factory, 64, 4).map_err(ipc_unavailable)?;
        let discovery = Discovery {
            client_instance_id: runtime.client_id,
            call_id,
        };
        send_sample_bytes(&inbox_pub, &discovery.encode())
            .await
            .map_err(|e| e.to_rpc())?;
        inbox_pub
    };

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

    let req_credits = Arc::new(Semaphore::new(queue_capacity));
    let ctl_state = Arc::new(IpcControlState::new(None));
    let closed = Arc::new(AtomicBool::new(false));
    let control_task = {
        let ctl_state = Arc::clone(&ctl_state);
        let req_credits = Arc::clone(&req_credits);
        let closed = Arc::clone(&closed);
        tokio::spawn(async move {
            client_control_loop(
                s2c_sub,
                s2c_factory,
                channel_id,
                ctl_state,
                req_credits,
                closed,
            )
            .await;
        })
    };

    let resources = Arc::new(IpcClientResources {
        channel_id,
        req_pub,
        resp_sub,
        resp_factory,
        c2s_pub,
        _inbox_pub: inbox_pub,
        req_credits,
        ctl_state,
        closed,
        control_task: Mutex::new(Some(control_task)),
        _slot: Some(slot),
        limits,
        max_message_size: cfg.max_message_size,
        max_status_detail_size: cfg.max_status_detail_size,
        sample_payload_limit,
        resp_seen_publisher: AtomicBool::new(false),
    });
    Ok(resources)
}

fn ipc_unavailable(msg: String) -> RpcError {
    RpcError::new(StatusCode::Unavailable, Origin::Transport)
        .with_message(format!("IPC transport unavailable: {msg}"))
}

async fn client_control_loop(
    subscriber: IpcSubscriber,
    factory: IpcServiceFactory,
    channel_id: u64,
    state: Arc<IpcControlState>,
    req_credits: Arc<Semaphore>,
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
                                req_credits.add_permits(msg.reserved as usize);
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
        let pub_ = &self.resources.req_pub;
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
                let err = e.to_rpc();
                self.state.finish_err(&err);
                Err(err)
            }
        }
    }

    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        self.state.check_interrupt()?;
        if payload.len() > self.resources.max_message_size {
            let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("request message exceeds max_message_size");
            self.state.finish_err(&err);
            return Err(err);
        }
        if payload.len() > self.resources.sample_payload_limit {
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
        loop {
            if let Err(e) = self.state.check_interrupt() {
                self.terminal = true;
                return Err(e);
            }
            if let Some(code) = self.resources.ctl_state.error() {
                let err = RpcError::from_reset_code(code);
                self.terminal = true;
                self.state.finish_err(&err);
                return Err(err);
            }
            match super::try_receive(&self.resources.resp_sub)? {
                Some(sample) => {
                    let raw = match parse_raw_sample(
                        sample,
                        Some(self.resources.channel_id),
                        self.resources.max_env_payload(),
                    ) {
                        Ok(r) => r,
                        Err(super::EnvelopeError::UnsupportedVersion(_)) => {
                            let err = RpcError::new(StatusCode::Unimplemented, Origin::Transport)
                                .with_message("unsupported IPC envelope version");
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
                        &self.resources.limits,
                        self.resources.sample_payload_limit,
                    ) {
                        Ok(f) => f,
                        Err(e) => {
                            let err = call::proto_rpc(e);
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                    };
                    return Ok(frame);
                }
                None => {
                    if self.resources.ctl_state.is_remote_fin() {
                        let err = RpcError::new(StatusCode::Cancelled, Origin::Transport)
                            .with_message("response stream ended without STATUS");
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                    if self.resources.ctl_state.is_peer_gone() {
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
                            .resp_factory
                            .dynamic_config()
                            .number_of_publishers();
                        if pubs > 0 {
                            self.resources
                                .resp_seen_publisher
                                .store(true, Ordering::Release);
                        } else if self.resources.resp_seen_publisher.load(Ordering::Acquire) {
                            let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                .with_message("IPC peer disappeared");
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                    }
                    poll_idle().await;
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
                    self.resources.max_status_detail_size,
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
                    self.resources.max_status_detail_size,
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
