//! Client call drivers for unary and streaming calls over TCP (and IPC).

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use bytes::Bytes;
use tokio::net::TcpStream;
use tokio::sync::oneshot;

use crate::cancel::CancelToken;
use crate::config::EventLevel;
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::{Message, OwnedPayload};
use crate::mux::frame::StreamKind;
use crate::mux::{incoming_stream_channel, ConnectionPreface, MuxConnection, MuxStream};
use crate::proto::{
    reset_code, CallMode, FrameLimits, FrameType, Preamble, ProtoError, Status, TraceContext,
    PROTOCOL_VERSION,
};
use crate::trace;
use crate::transport::tcp::handshake::{apply_socket_options, client_handshake};
use crate::transport::TransportKind;

use super::endpoint::{EndpointConnState, PendingResponse, PendingStreamMap};
use super::{ClientInner, EndpointEntry};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

pub(crate) fn proto_rpc(e: ProtoError) -> RpcError {
    match e {
        ProtoError::TooLarge { .. } => {
            RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                .with_message("stream frame exceeds configured limit")
        }
        other => RpcError::local_message(StatusCode::Internal, format!("protocol error: {other}")),
    }
}

pub(crate) fn status_to_error(status: Status) -> RpcError {
    let message = if status.message.is_empty() {
        None
    } else {
        Some(Arc::<str>::from(status.message.as_str()))
    };
    RpcError::remote(status.raw_code, message, status.detail)
}

pub(crate) fn remaining_ms(deadline: Option<tokio::time::Instant>) -> u64 {
    let Some(deadline) = deadline else {
        return u64::MAX;
    };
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

/// Synchronous cancellation handler attached to a call. Stored inline in
/// `CallState` to avoid a separate heap allocation per call.
pub(crate) enum CancelAction {
    Tcp(TcpCancelAction),
    #[cfg(feature = "ipc")]
    Ipc {
        resources: Arc<crate::transport::ipc::client::IpcClientResources>,
        done: AtomicBool,
    },
}

impl CancelAction {
    #[cfg(feature = "ipc")]
    pub(crate) fn ipc(resources: Arc<crate::transport::ipc::client::IpcClientResources>) -> Self {
        CancelAction::Ipc {
            resources,
            done: AtomicBool::new(false),
        }
    }

    fn cancel(&self, code: u32) {
        match self {
            CancelAction::Tcp(action) => action.cancel(code),
            #[cfg(feature = "ipc")]
            CancelAction::Ipc { resources, done } => {
                if done.swap(true, Ordering::AcqRel) {
                    return;
                }
                // A cancelled/timed-out call may still have a server-side
                // pipeline draining this slot; never return the slot to the
                // reuse pool in that state (a fresh slot is created instead).
                resources.mark_unusable();
                resources.send_control_sync(crate::transport::ipc::ControlMessage::cancel(code));
            }
        }
    }

    fn mark_done(&self) {
        match self {
            CancelAction::Tcp(action) => action.mark_done(),
            #[cfg(feature = "ipc")]
            CancelAction::Ipc { done, .. } => done.store(true, Ordering::Release),
        }
    }
}

pub(crate) struct TcpCancelAction {
    request: Mutex<Option<Arc<MuxStream>>>,
    response: Mutex<Option<Arc<MuxStream>>>,
    same_stream: bool,
    pending: Option<(PendingStreamMap, u64)>,
    done: AtomicBool,
}

impl TcpCancelAction {
    fn new(
        request: Option<Arc<MuxStream>>,
        response: Option<Arc<MuxStream>>,
        same_stream: bool,
        pending: Option<(PendingStreamMap, u64)>,
    ) -> Self {
        TcpCancelAction {
            request: Mutex::new(request),
            response: Mutex::new(response),
            same_stream,
            pending,
            done: AtomicBool::new(false),
        }
    }

    fn remove_pending(&self) {
        if let Some((map, call_id)) = &self.pending {
            let mut guard = lock(map);
            guard.cancel(*call_id);
        }
    }

    fn set_response(&self, stream: Arc<MuxStream>) {
        *lock(&self.response) = Some(stream);
    }

    fn clear_request(&self) -> Option<Arc<MuxStream>> {
        lock(&self.request).take()
    }

    fn cancel(&self, code: u32) {
        if self.done.swap(true, Ordering::AcqRel) {
            return;
        }
        self.remove_pending();
        let req = lock(&self.request).take();
        let resp = lock(&self.response).take();
        if self.same_stream {
            if let Some(stream) = req.or(resp) {
                stream.cancel_direction_sync(code, true);
                stream.send_stop_sending_sync(code);
            }
        } else {
            if let Some(req) = req {
                req.cancel_direction_sync(code, true);
            }
            if let Some(resp) = resp {
                resp.cancel_direction_sync(code, false);
            }
        }
    }

    fn mark_done(&self) {
        self.done.store(true, Ordering::Release);
        // Preserve cancellation history so a late response PREAMBLE for a
        // call that failed before association is classified as stale instead
        // of poisoning the shared connection via fail_unidentified_pending.
        self.remove_pending();
    }
}

/// Shared per-call tracing/deadline/cancellation state.
pub(crate) struct CallState {
    deadline: Option<tokio::time::Instant>,
    user_cancel: Option<CancelToken>,
    pub(crate) span: tracing::Span,
    pub(crate) event_level: EventLevel,
    started: Instant,
    pub(crate) messages_sent: AtomicU64,
    pub(crate) messages_received: AtomicU64,
    finished: AtomicBool,
    cancel: std::sync::OnceLock<CancelAction>,
    cancel_code: Arc<AtomicU32>,
    max_message_size: AtomicUsize,
    stream_outcome: std::sync::OnceLock<(Arc<ClientInner>, Arc<EndpointEntry>, TransportKind, u64)>,
}

impl CallState {
    fn new(
        deadline: Option<tokio::time::Instant>,
        user_cancel: Option<CancelToken>,
        span: tracing::Span,
        event_level: EventLevel,
    ) -> Self {
        CallState {
            deadline,
            user_cancel,
            span,
            event_level,
            started: Instant::now(),
            messages_sent: AtomicU64::new(0),
            messages_received: AtomicU64::new(0),
            finished: AtomicBool::new(false),
            cancel: std::sync::OnceLock::new(),
            cancel_code: Arc::new(AtomicU32::new(reset_code::CANCELLED)),
            max_message_size: AtomicUsize::new(64 * 1024 * 1024),
            stream_outcome: std::sync::OnceLock::new(),
        }
    }

    pub(crate) fn set_max_message_size(&self, size: usize) {
        self.max_message_size.store(size, Ordering::Relaxed);
    }

    pub(crate) fn set_stream_outcome(
        &self,
        inner: Arc<ClientInner>,
        entry: Arc<EndpointEntry>,
        kind: TransportKind,
        token: u64,
    ) {
        let _ = self.stream_outcome.set((inner, entry, kind, token));
    }

    fn report_stream_outcome(&self, result: &Result<(), RpcError>) {
        if let Some((inner, entry, kind, token)) = self.stream_outcome.get() {
            inner.record_call_outcome_token(entry, *kind, result, *token);
        }
    }

    pub(crate) fn max_message_size(&self) -> usize {
        self.max_message_size.load(Ordering::Relaxed)
    }

    pub(crate) fn set_cancel(&self, action: CancelAction) {
        let _ = self.cancel.set(action);
    }

    pub(crate) fn cancel_code_handle(&self) -> Arc<AtomicU32> {
        Arc::clone(&self.cancel_code)
    }

    pub(crate) fn cancel_now(&self, code: u32) {
        self.cancel_code.store(code, Ordering::Release);
        if let Some(a) = self.cancel.get() {
            a.cancel(code);
        }
    }

    fn mark_done(&self) {
        if let Some(a) = self.cancel.get() {
            a.mark_done();
        }
    }

    fn set_cancel_response(&self, stream: Arc<MuxStream>) {
        if let Some(CancelAction::Tcp(action)) = self.cancel.get() {
            action.set_response(stream);
        }
    }

    fn clear_cancel_request(&self) -> Option<Arc<MuxStream>> {
        match self.cancel.get() {
            Some(CancelAction::Tcp(action)) => action.clear_request(),
            _ => None,
        }
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    pub(crate) fn messages_sent(&self) -> u64 {
        self.messages_sent.load(Ordering::Relaxed)
    }

    pub(crate) fn messages_received(&self) -> u64 {
        self.messages_received.load(Ordering::Relaxed)
    }

    pub(crate) fn finish_ok(&self) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        self.mark_done();
        trace::finish_span(
            &self.span,
            self.event_level,
            trace::FinishInfo {
                code: StatusCode::Ok,
                raw_code: 0,
                success: true,
                duration_ms: trace::elapsed_ms(self.started),
                messages_sent: self.messages_sent(),
                messages_received: self.messages_received(),
                reason: None,
                cancelled: false,
            },
        );
        self.report_stream_outcome(&Ok(()));
    }

    pub(crate) fn finish_err(&self, err: &RpcError) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        self.mark_done();
        trace::finish_span(
            &self.span,
            self.event_level,
            trace::FinishInfo {
                code: err.code(),
                raw_code: err.raw_code(),
                success: false,
                duration_ms: trace::elapsed_ms(self.started),
                messages_sent: self.messages_sent(),
                messages_received: self.messages_received(),
                reason: err.message().map(|s| s.to_owned()),
                cancelled: err.code() == StatusCode::Cancelled,
            },
        );
        self.report_stream_outcome(&Err(err.clone()));
    }

    /// Check cancellation/deadline without applying the interrupt to call
    /// state, so callers can mark the error pre-send before finishing the
    /// Span/outcome once.
    pub(crate) fn check_interrupt_raw(&self) -> Result<(), RpcError> {
        if let Some(token) = &self.user_cancel {
            if token.is_cancelled() {
                return Err(RpcError::cancelled());
            }
        }
        if let Some(deadline) = self.deadline {
            if tokio::time::Instant::now() >= deadline {
                return Err(RpcError::deadline_exceeded());
            }
        }
        Ok(())
    }

    pub(crate) fn check_interrupt(&self) -> Result<(), RpcError> {
        if let Err(err) = self.check_interrupt_raw() {
            self.apply_interrupt(&err);
            return Err(err);
        }
        Ok(())
    }

    pub(crate) async fn wait_interrupt_raw(&self) -> RpcError {
        let token = self.user_cancel.clone();
        let deadline = self.deadline;
        tokio::select! {
            _ = async move {
                match token {
                    Some(t) => t.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            } => RpcError::cancelled(),
            _ = async move {
                match deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending::<()>().await,
                }
            } => RpcError::deadline_exceeded(),
        }
    }

    pub(crate) fn apply_interrupt(&self, err: &RpcError) {
        let code = if err.code() == StatusCode::DeadlineExceeded {
            reset_code::DEADLINE_EXCEEDED
        } else {
            reset_code::CANCELLED
        };
        self.cancel_now(code);
        self.finish_err(err);
    }

    pub(crate) async fn wait_interrupt(&self) -> RpcError {
        let err = self.wait_interrupt_raw().await;
        self.apply_interrupt(&err);
        err
    }
}

impl Drop for CallState {
    fn drop(&mut self) {
        if !self.finished.load(Ordering::Acquire) {
            self.cancel_now(reset_code::CANCELLED);
            self.finish_err(&RpcError::cancelled());
        }
    }
}

pub(crate) async fn interruptible<T, F>(state: &Arc<CallState>, fut: F) -> Result<T, RpcError>
where
    F: Future<Output = Result<T, RpcError>>,
{
    state.check_interrupt()?;
    tokio::pin!(fut);
    tokio::select! {
        biased;
        res = &mut fut => {
            state.check_interrupt()?;
            res
        }
        err = state.wait_interrupt() => Err(err),
    }
}

pub(crate) fn make_client_state(
    inner: &ClientInner,
    route: &str,
    mode: CallMode,
    call_id: u64,
    transport: TransportKind,
    opts: &CallOptionsLike,
    suppress_span: bool,
) -> (Arc<CallState>, Option<TraceContext>) {
    let trace_ctx = trace::new_client_trace();
    let span = if suppress_span {
        tracing::Span::none()
    } else {
        trace::make_span(
            false,
            route,
            mode,
            call_id,
            transport,
            trace_ctx.trace_id,
            trace_ctx.span_id,
            None,
            true,
        )
    };
    trace::emit_call_start(&span, inner.config.event_level, call_id, route);
    trace::record_attempts(&span, opts.attempt);
    // Health probes suppress spans and all call-level events (errors included);
    // disabling the state's event level keeps ERROR events from leaking through
    // the disabled-span path while the probe still reports its own debug event.
    let event_level = if suppress_span {
        EventLevel::Off
    } else {
        inner.config.event_level
    };
    let state = Arc::new(CallState::new(
        opts.deadline,
        opts.cancel_token.clone(),
        span,
        event_level,
    ));
    let propagate = inner.config.propagate_trace_context;
    (state, if propagate { Some(trace_ctx) } else { None })
}

pub(crate) struct CallOptionsLike {
    pub deadline: Option<tokio::time::Instant>,
    pub cancel_token: Option<CancelToken>,
    pub attempt: u32,
}

pub(crate) fn options_like(inner: &ClientInner, opts: &super::CallOptions) -> CallOptionsLike {
    CallOptionsLike {
        deadline: {
            let dur = opts.deadline.or(inner.config.default_deadline);
            dur.and_then(|d| tokio::time::Instant::now().checked_add(d))
        },
        cancel_token: opts.cancel_token.clone(),
        attempt: opts.attempt,
    }
}

pub(crate) fn preamble_frame(
    mode: CallMode,
    call_id: u64,
    deadline: Option<tokio::time::Instant>,
    route: &str,
    trace_ctx: Option<TraceContext>,
) -> Result<Bytes, RpcError> {
    let bytes = crate::proto::preamble::encode_request_frame(
        mode,
        call_id,
        remaining_ms(deadline),
        route,
        trace_ctx.as_ref(),
    )
    .map_err(proto_rpc)?;
    Ok(Bytes::from(bytes))
}

// ---- TCP connection pool ----

fn backoff_sample() -> f64 {
    let mut buf = [0u8; 8];
    match getrandom::fill(&mut buf) {
        Ok(()) => (u64::from_le_bytes(buf) as f64) / (u64::MAX as f64 + 1.0),
        Err(_) => 0.5,
    }
}

fn schedule_backoff(inner: &ClientInner, attempt: u32) -> tokio::time::Instant {
    let delay = inner.config.backoff.delay(attempt, backoff_sample());
    let now = tokio::time::Instant::now();
    now.checked_add(delay).unwrap_or(now)
}

/// Acquire (or establish) the shared TCP connection for an endpoint.
pub(crate) async fn get_tcp_client(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
) -> Result<MuxConnection, RpcError> {
    if inner.closed.load(Ordering::Acquire) {
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
        );
    }
    let mut guard = entry.tcp_conn.lock().await;
    if inner.closed.load(Ordering::Acquire) {
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
        );
    }
    if entry.is_retired() {
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("endpoint retired")
        );
    }
    let prior_attempt = match &*guard {
        EndpointConnState::Ready(conn) => {
            if !conn.is_closed() {
                return Ok(conn.clone());
            }
            let until = schedule_backoff(inner, 1);
            *guard = EndpointConnState::Backoff { attempt: 1, until };
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("connection closed; backing off")
                .mark_pre_send());
        }
        EndpointConnState::Backoff { attempt, until } => {
            if tokio::time::Instant::now() < *until {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("endpoint is in reconnect backoff")
                    .mark_pre_send());
            }
            *attempt
        }
        EndpointConnState::Idle => 0,
    };

    let cfg = &inner.config;
    let addr = entry.addr();
    let connect_timeout = cfg.connect_timeout;
    let timeout = cfg.mux.max_incoming_streams;
    let limits = FrameLimits::new(cfg.max_message_size, cfg.max_status_detail_size);
    let max_detail = cfg.max_status_detail_size;
    let connect_fut = async {
        let socket = if addr.is_ipv4() {
            tokio::net::TcpSocket::new_v4()
                .map_err(|e| RpcError::unavailable().with_message(format!("socket: {e}")))?
        } else {
            tokio::net::TcpSocket::new_v6()
                .map_err(|e| RpcError::unavailable().with_message(format!("socket: {e}")))?
        };
        apply_socket_options(&socket, &cfg.tcp);
        let mut stream = socket
            .connect(addr)
            .await
            .map_err(|e| RpcError::unavailable().with_message(format!("connect: {e}")))?;
        let _ = stream.set_nodelay(cfg.tcp.no_delay);
        let peer = client_handshake(&mut stream, cfg, addr).await?;
        Ok::<(TcpStream, ConnectionPreface), RpcError>((stream, peer))
    };
    let close_wait = inner.closed_notify.notified();
    tokio::pin!(close_wait);
    close_wait.as_mut().enable();
    if inner.closed.load(Ordering::Acquire) {
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
        );
    }
    let connect_deadline = tokio::time::Instant::now().checked_add(connect_timeout);
    let connect_res = match connect_deadline {
        Some(deadline) => {
            tokio::select! {
                biased;
                _ = &mut close_wait => Err(
                    RpcError::new(StatusCode::Unavailable, Origin::Local)
                        .with_message("client is closed")
                ),
                r = tokio::time::timeout_at(deadline, connect_fut) => match r {
                    Ok(r) => r,
                    Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("connect timeout")),
                },
            }
        }
        None => Err(RpcError::local_message(
            StatusCode::InvalidArgument,
            "connect_timeout overflow",
        )),
    };
    let (stream, peer) = match connect_res {
        Ok(v) => v,
        Err(e) => {
            if inner.closed.load(Ordering::Acquire) {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                    .with_message("client is closed"));
            }
            let attempt = prior_attempt.saturating_add(1).max(1);
            let until = schedule_backoff(inner, attempt);
            *guard = EndpointConnState::Backoff { attempt, until };
            return Err(e.mark_pre_send());
        }
    };
    if entry.is_retired() {
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("endpoint retired")
        );
    }
    let (tx, rx) = incoming_stream_channel(timeout);
    let conn = MuxConnection::start(
        stream,
        &cfg.mux,
        &peer,
        true,
        tx,
        cfg.mux.keepalive_interval.is_some(),
    );
    if inner.closed.load(Ordering::Acquire) {
        conn.close(
            RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("client is closed"),
        );
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
        );
    }
    let pending = entry.reset_pending();
    let conn2 = conn.clone();
    tokio::spawn(async move {
        tcp_incoming_loop(rx, conn2, pending, limits, max_detail).await;
    });
    *guard = EndpointConnState::Ready(conn.clone());
    entry.reset_passive_failures();
    Ok(conn)
}

async fn fail_pending_item(item: PendingResponse, err: RpcError) {
    let _ = item.tx.send(Err(err.clone()));
    if let Some(request) = item.request_stream {
        reset_request_stream(&request, &err).await;
    }
}

async fn reset_request_stream(stream: &Arc<MuxStream>, err: &RpcError) {
    if stream.peer_reset_code().is_some() || stream.was_reset() {
        stream.release().await;
        return;
    }
    let code = crate::proto::reset_code_for_error(err);
    stream.reset(code).await;
}

fn fail_unidentified_pending(
    pending: &PendingStreamMap,
    conn: &MuxConnection,
    message: &'static str,
) {
    let err = RpcError::new(StatusCode::Internal, Origin::Transport).with_message(message);
    let drained: Vec<_> = {
        let mut map = lock(pending);
        map.drain_pending()
            .into_iter()
            .map(|item| item.tx)
            .collect()
    };
    for tx in drained {
        let _ = tx.send(Err(err.clone()));
    }
    conn.close(err);
}

fn take_or_note_cancelled(pending: &PendingStreamMap, call_id: u64) -> Option<PendingResponse> {
    lock(pending).take_response(call_id)
}

fn note_pending_cancelled(pending: &PendingStreamMap, call_id: u64) {
    lock(pending).cancel(call_id);
}

fn preamble_unmatched_is_stale(pending: &PendingStreamMap, call_id: u64) -> bool {
    lock(pending).was_cancelled(call_id)
}

async fn tcp_incoming_loop(
    mut rx: tokio::sync::mpsc::Receiver<Arc<MuxStream>>,
    conn: MuxConnection,
    pending: PendingStreamMap,
    limits: FrameLimits,
    max_detail: usize,
) {
    let closed = conn.closed();
    tokio::pin!(closed);
    loop {
        tokio::select! {
            _ = &mut closed => {
                wake_pending_unavailable(&pending);
                break;
            }
            item = rx.recv() => {
                match item {
                    Some(stream) => {
                        let pending = Arc::clone(&pending);
                        let stream_conn = conn.clone();
                        tokio::spawn(async move {
                            let frame = match stream.read_frame(&limits).await {
                                Ok(Some(f)) => f,
                                Ok(None) => {
                                    let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    fail_unidentified_pending(
                                        &pending,
                                        &stream_conn,
                                        "response stream ended before preamble",
                                    );
                                    return;
                                }
                                Err(e) => {
                                    if stream.peer_reset_code().is_some()
                                        || e.code() == StatusCode::Cancelled
                                    {
                                        // A single response stream reset before
                                        // its PREAMBLE (usually a cancelled or
                                        // timed-out call) must not poison other
                                        // concurrent calls or close the shared
                                        // connection. If the reset arrived
                                        // after a complete PREAMBLE was already
                                        // buffered, wake only that caller with
                                        // the reset-mapped error.
                                        if let Some(call_id) =
                                            stream.reset_preamble_call_id()
                                        {
                                            if let Some(item) =
                                                take_or_note_cancelled(&pending, call_id)
                                            {
                                                note_pending_cancelled(&pending, call_id);
                                                fail_pending_item(item, e.clone()).await;
                                            }
                                        } else {
                                            // A reset without any buffered
                                            // PREAMBLE on a response stream
                                            // cannot be attributed to a call
                                            // without guessing; treat it as a
                                            // connection-level protocol error
                                            // rather than mis-failing another
                                            // concurrent pending call.
                                            let _ = stream.release().await;
                                            fail_unidentified_pending(
                                                &pending,
                                                &stream_conn,
                                                "response stream reset before preamble",
                                            );
                                            return;
                                        }
                                        let _ = stream.release().await;
                                        return;
                                    }
                                    if e.code() == StatusCode::ResourceExhausted {
                                        let _ = stream.reset(reset_code::MESSAGE_TOO_LARGE).await;
                                    } else if e.code() == StatusCode::Internal {
                                        let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    }
                                    fail_unidentified_pending(
                                        &pending,
                                        &stream_conn,
                                        "response stream failed before preamble",
                                    );
                                    return;
                                }
                            };
                            if frame.ty != FrameType::Preamble.as_u8() {
                                let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
                                // Wake pending streaming waiters; otherwise a
                                // malformed first response frame would leave
                                // them waiting forever without a deadline.
                                fail_unidentified_pending(
                                    &pending,
                                    &stream_conn,
                                    "malformed response stream preamble",
                                );
                                let _ = stream.release().await;
                                return;
                            }
                            let pre = match Preamble::decode(&frame.payload) {
                                Ok(p) => p,
                                Err(_) => {
                                    let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    fail_unidentified_pending(
                                        &pending,
                                        &stream_conn,
                                        "invalid response preamble",
                                    );
                                    let _ = stream.release().await;
                                    return;
                                }
                            };
                            if pre.method_name.is_some() {
                                let sender = take_or_note_cancelled(&pending, pre.call_id);
                                if let Some(item) = sender {
                                    note_pending_cancelled(&pending, pre.call_id);
                                    let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    fail_pending_item(
                                        item,
                                        RpcError::new(StatusCode::Internal, Origin::Remote)
                                            .with_message(
                                                "response preamble must not carry method name",
                                            ),
                                    )
                                    .await;
                                } else if preamble_unmatched_is_stale(&pending, pre.call_id) {
                                    // Late/cancelled call: isolate this stream
                                    // instead of closing the shared connection
                                    // or failing unrelated pending calls.
                                    let _ = stream.reset(reset_code::CANCELLED).await;
                                } else {
                                    let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    fail_unidentified_pending(
                                        &pending,
                                        &stream_conn,
                                        "invalid response preamble",
                                    );
                                }
                                return;
                            }
                            if stream.kind() != StreamKind::Uni {
                                let sender = take_or_note_cancelled(&pending, pre.call_id);
                                let stale = sender.is_none()
                                    && preamble_unmatched_is_stale(&pending, pre.call_id);
                                let reset = if stale {
                                    reset_code::CANCELLED
                                } else {
                                    reset_code::PROTOCOL_ERROR
                                };
                                let _ = stream.reset(reset).await;
                                if let Some(item) = sender {
                                    note_pending_cancelled(&pending, pre.call_id);
                                    fail_pending_item(
                                        item,
                                        RpcError::new(StatusCode::Internal, Origin::Remote)
                                            .with_message(
                                                "server response stream must be unidirectional",
                                            ),
                                    )
                                    .await;
                                } else if !stale {
                                    fail_unidentified_pending(
                                        &pending,
                                        &stream_conn,
                                        "malformed response stream preamble",
                                    );
                                }
                                return;
                            }
                            let expected_mode = match pre.call_mode() {
                                Some(mode) => mode,
                                None => {
                                    let sender = take_or_note_cancelled(&pending, pre.call_id);
                                    let stale = sender.is_none()
                                        && preamble_unmatched_is_stale(&pending, pre.call_id);
                                    let reset = if stale {
                                        reset_code::CANCELLED
                                    } else {
                                        reset_code::UNIMPLEMENTED
                                    };
                                    let _ = stream.reset(reset).await;
                                    if let Some(item) = sender {
                                        note_pending_cancelled(&pending, pre.call_id);
                                        fail_pending_item(
                                            item,
                                            RpcError::new(
                                                StatusCode::Unimplemented,
                                                Origin::Remote,
                                            )
                                            .with_message("unsupported response preamble mode"),
                                        )
                                        .await;
                                    } else if !stale {
                                        fail_unidentified_pending(
                                            &pending,
                                            &stream_conn,
                                            "invalid response preamble",
                                        );
                                    }
                                    return;
                                }
                            };
                            if pre.proto_version != PROTOCOL_VERSION {
                                let sender = take_or_note_cancelled(&pending, pre.call_id);
                                let stale = sender.is_none()
                                    && preamble_unmatched_is_stale(&pending, pre.call_id);
                                let reset = if stale {
                                    reset_code::CANCELLED
                                } else {
                                    reset_code::UNIMPLEMENTED
                                };
                                let _ = stream.reset(reset).await;
                                if let Some(item) = sender {
                                    note_pending_cancelled(&pending, pre.call_id);
                                    fail_pending_item(
                                        item,
                                        RpcError::new(StatusCode::Unimplemented, Origin::Remote)
                                            .with_message(
                                                "unsupported response preamble version",
                                            ),
                                    )
                                    .await;
                                } else if !stale {
                                    fail_unidentified_pending(
                                        &pending,
                                        &stream_conn,
                                        "invalid response preamble",
                                    );
                                }
                                return;
                            }
                            let _ = max_detail;
                            let sender = take_or_note_cancelled(&pending, pre.call_id);
                            match sender {
                                Some(item) if item.mode == expected_mode => {
                                    let _ = item.tx.send(Ok(stream));
                                }
                                Some(item) => {
                                    note_pending_cancelled(&pending, pre.call_id);
                                    let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    fail_pending_item(
                                        item,
                                        RpcError::new(StatusCode::Internal, Origin::Remote)
                                            .with_message(
                                                "response preamble call mode mismatch",
                                            ),
                                    )
                                    .await;
                                }
                                None => {
                                    let stale = preamble_unmatched_is_stale(&pending, pre.call_id);
                                    let _ = stream
                                        .reset(if stale {
                                            reset_code::CANCELLED
                                        } else {
                                            reset_code::PROTOCOL_ERROR
                                        })
                                        .await;
                                    if !stale {
                                        fail_unidentified_pending(
                                            &pending,
                                            &stream_conn,
                                            "unmatched response preamble",
                                        );
                                    }
                                }
                            }
                        });
                    }
                    None => {
                        wake_pending_unavailable(&pending);
                        break;
                    }
                }
            }
        }
    }
}

struct PendingStreamGuard {
    pending: PendingStreamMap,
    call_id: u64,
    armed: bool,
}

impl PendingStreamGuard {
    fn new(pending: PendingStreamMap, call_id: u64) -> Self {
        PendingStreamGuard {
            pending,
            call_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingStreamGuard {
    fn drop(&mut self) {
        if self.armed {
            lock(&self.pending).cancel(self.call_id);
        }
    }
}

fn wake_pending_unavailable(pending: &PendingStreamMap) {
    let drained: Vec<_> = {
        let mut map = lock(pending);
        map.drain_pending()
            .into_iter()
            .map(|item| item.tx)
            .collect()
    };
    for tx in drained {
        let _ = tx.send(Err(RpcError::new(
            StatusCode::Unavailable,
            Origin::Transport,
        )
        .with_message("connection closed before response stream opened")));
    }
}

// ---- Response reader ----

pub(crate) struct TcpResponseReader {
    stream: Arc<MuxStream>,
    limits: FrameLimits,
    max_detail: usize,
    state: Arc<CallState>,
    terminal: bool,
}

impl TcpResponseReader {
    fn new(
        stream: Arc<MuxStream>,
        limits: FrameLimits,
        max_detail: usize,
        state: Arc<CallState>,
    ) -> Self {
        TcpResponseReader {
            stream,
            limits,
            max_detail,
            state,
            terminal: false,
        }
    }

    async fn next_message(&mut self) -> Result<Option<Message>, RpcError> {
        if self.terminal {
            return Ok(None);
        }
        if let Err(e) = self.state.check_interrupt() {
            self.terminal = true;
            self.stream.release().await;
            return Err(e);
        }
        let frame_res = match self.stream.try_read_frame(&self.limits) {
            Ok(Some(frame)) => Ok(frame),
            Err(e) => Err(e),
            Ok(None) => {
                let read = self.stream.read_frame(&self.limits);
                tokio::pin!(read);
                tokio::select! {
                    biased;
                    res = &mut read => res,
                    err = self.state.wait_interrupt() => Err(err),
                }
            }
        };
        let frame = match frame_res {
            Ok(Some(f)) => f,
            Ok(None) => {
                let err = RpcError::new(StatusCode::Cancelled, Origin::Transport)
                    .with_message("response stream ended without STATUS");
                self.terminal = true;
                self.state.finish_err(&err);
                self.stream.release().await;
                return Err(err);
            }
            Err(e) => {
                self.terminal = true;
                if e.code() == StatusCode::ResourceExhausted {
                    let _ = self.stream.reset(reset_code::MESSAGE_TOO_LARGE).await;
                } else if e.code() == StatusCode::Internal {
                    let _ = self.stream.reset(reset_code::PROTOCOL_ERROR).await;
                }
                self.state.finish_err(&e);
                self.stream.release().await;
                return Err(e);
            }
        };
        match frame.ty {
            t if t == FrameType::Message.as_u8() => {
                self.state.messages_received.fetch_add(1, Ordering::Relaxed);
                trace::emit_response_decoded(
                    &self.state.span,
                    self.state.event_level,
                    frame.payload.len(),
                );
                Ok(Some(Message::new(OwnedPayload::Bytes(frame.payload))))
            }
            t if t == FrameType::Status.as_u8() => {
                self.terminal = true;
                let status = match Status::decode(&frame.payload, self.max_detail) {
                    Ok(s) => s,
                    Err(e) => {
                        let err = proto_rpc(e);
                        let _ = self.stream.reset(reset_code::PROTOCOL_ERROR).await;
                        self.state.finish_err(&err);
                        self.stream.release().await;
                        return Err(err);
                    }
                };
                // Wait for the response stream's FIN while checking that no
                // frame follows STATUS. Checking only currently-buffered bytes
                // races with a trailing frame that arrives in a later TCP
                // segment; consuming until EOF catches both cases identically.
                'trailing: {
                    match self.stream.try_read_frame(&self.limits) {
                        Ok(Some(Some(_))) => {
                            let err = RpcError::local_message(
                                StatusCode::Internal,
                                "trailing response frame after STATUS",
                            );
                            let _ = self.stream.reset(reset_code::PROTOCOL_ERROR).await;
                            self.state.cancel_now(reset_code::PROTOCOL_ERROR);
                            self.state.finish_err(&err);
                            self.stream.release().await;
                            return Err(err);
                        }
                        Ok(Some(None)) => break 'trailing,
                        Ok(None) => {
                            let read = self.stream.read_frame(&self.limits);
                            tokio::pin!(read);
                            let next = tokio::select! {
                                biased;
                                res = &mut read => res,
                                err = self.state.wait_interrupt() => {
                                    self.state.finish_err(&err);
                                    self.stream.release().await;
                                    return Err(err);
                                }
                            };
                            match next {
                                Ok(Some(_)) => {
                                    let err = RpcError::local_message(
                                        StatusCode::Internal,
                                        "trailing response frame after STATUS",
                                    );
                                    let _ = self.stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    self.state.cancel_now(reset_code::PROTOCOL_ERROR);
                                    self.state.finish_err(&err);
                                    self.stream.release().await;
                                    return Err(err);
                                }
                                Ok(None) => break 'trailing,
                                Err(e) => {
                                    // DESIGN 6.3: a STREAM_RESET arriving after
                                    // a parsed STATUS is ignored; the parsed
                                    // status is authoritative. Malformed
                                    // trailing frames still reset the stream.
                                    if self.stream.peer_reset_code().is_some()
                                        || self.stream.reset_code().is_some()
                                    {
                                        break 'trailing;
                                    }
                                    let _ = self.stream.reset(reset_code::PROTOCOL_ERROR).await;
                                    self.state.finish_err(&e);
                                    self.stream.release().await;
                                    return Err(e);
                                }
                            }
                        }
                        Err(e) => {
                            // DESIGN 6.3: a STREAM_RESET arriving after a parsed
                            // STATUS is ignored; the parsed status is authoritative.
                            if self.stream.peer_reset_code().is_some()
                                || self.stream.reset_code().is_some()
                            {
                                break 'trailing;
                            }
                            // Malformed trailing frame: tell the peer via RESET
                            // before surfacing the protocol error.
                            let _ = self.stream.reset(reset_code::PROTOCOL_ERROR).await;
                            self.state.finish_err(&e);
                            self.stream.release().await;
                            return Err(e);
                        }
                    }
                }
                if status.code == StatusCode::Ok {
                    self.stream.release().await;
                    Ok(None)
                } else {
                    let err = status_to_error(status);
                    self.state.finish_err(&err);
                    self.stream.release().await;
                    Err(err)
                }
            }
            _ => {
                self.terminal = true;
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected frame type in response stream",
                );
                let _ = self.stream.reset(reset_code::PROTOCOL_ERROR).await;
                self.state.finish_err(&err);
                self.stream.release().await;
                Err(err)
            }
        }
    }

    fn cancel(&self) {
        self.state.cancel_now(reset_code::CANCELLED);
        self.state.finish_err(&RpcError::cancelled());
    }
}

pub(crate) struct TcpRequestWriter {
    stream: Arc<MuxStream>,
    state: Arc<CallState>,
    finished_send: bool,
}

impl TcpRequestWriter {
    fn new(stream: Arc<MuxStream>, state: Arc<CallState>) -> Self {
        TcpRequestWriter {
            stream,
            state,
            finished_send: false,
        }
    }

    async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        if self.finished_send {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        self.state.check_interrupt()?;
        let payload_len = payload.len();
        let len = u32::try_from(payload_len)
            .map_err(|_| RpcError::local_message(StatusCode::Internal, "encode error: overflow"))?;
        let header = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Message.as_u8(),
            flags: 0,
            len,
        }
        .encode();
        let send = self.stream.send_encoded_frame(header, payload, false);
        tokio::pin!(send);
        let res = tokio::select! {
            biased;
            r = &mut send => r,
            err = self.state.wait_interrupt() => Err(err),
        };
        match res {
            Ok(()) => {
                self.state.messages_sent.fetch_add(1, Ordering::Relaxed);
                trace::emit_request_encoded(&self.state.span, self.state.event_level, payload_len);
                Ok(())
            }
            Err(e) => {
                self.finish_send_error(&e);
                Err(e)
            }
        }
    }

    async fn send_encoded_batch(&mut self, bytes: Bytes, count: u64) -> Result<(), RpcError> {
        if count == 0 {
            return Ok(());
        }
        if self.finished_send {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        self.state.check_interrupt()?;
        let traced_len = bytes.len();
        let send = self.stream.send_bytes_batched(bytes, false);
        tokio::pin!(send);
        let res = tokio::select! {
            biased;
            r = &mut send => r,
            err = self.state.wait_interrupt() => Err(err),
        };
        match res {
            Ok(()) => {
                self.state.messages_sent.fetch_add(count, Ordering::Relaxed);
                trace::emit_request_encoded(&self.state.span, self.state.event_level, traced_len);
                Ok(())
            }
            Err(e) => {
                self.finish_send_error(&e);
                Err(e)
            }
        }
    }

    fn finish_send_error(&self, err: &RpcError) {
        if self.stream.stop_sending_code().is_none() {
            self.state.finish_err(err);
        }
    }

    async fn finish_send(&mut self) -> Result<(), RpcError> {
        if self.finished_send {
            return Ok(());
        }
        self.state.check_interrupt()?;
        let fin = self.stream.finish();
        tokio::pin!(fin);
        let res = tokio::select! {
            biased;
            r = &mut fin => r,
            err = self.state.wait_interrupt() => Err(err),
        };
        match res {
            Ok(()) => {
                self.finished_send = true;
                Ok(())
            }
            Err(e) => {
                self.finish_send_error(&e);
                Err(e)
            }
        }
    }
}

// ---- Public(crate) raw handles ----

pub(crate) enum RawResponseStream {
    Tcp(TcpResponseReader),
    #[cfg(feature = "ipc")]
    Ipc(crate::transport::ipc::client::IpcResponseReader),
}

#[cfg(feature = "ipc")]
pub(crate) fn raw_client_stream_from_ipc(
    c: crate::transport::ipc::client::IpcClientStream,
) -> RawClientStreamCall {
    RawClientStreamCall {
        backend: ClientStreamBackend::Ipc(c),
        done: false,
    }
}

#[cfg(feature = "ipc")]
pub(crate) fn raw_bidi_from_ipc(b: crate::transport::ipc::client::IpcBidi) -> RawBidiCall {
    RawBidiCall {
        backend: BidiBackend::Ipc(b),
        done: false,
    }
}

impl RawResponseStream {
    pub(crate) fn fail_decode(&self, err: &RpcError) {
        match self {
            RawResponseStream::Tcp(r) => {
                r.state.cancel_now(reset_code::CANCELLED);
                r.state.finish_err(err);
            }
            #[cfg(feature = "ipc")]
            RawResponseStream::Ipc(r) => {
                r.state().cancel_now(reset_code::CANCELLED);
                r.state().finish_err(err);
            }
        }
    }

    pub(crate) async fn next_message(&mut self) -> Result<Option<Message>, RpcError> {
        let res = match self {
            RawResponseStream::Tcp(r) => r.next_message().await,
            #[cfg(feature = "ipc")]
            RawResponseStream::Ipc(r) => r.next_message().await,
        };
        if matches!(res, Ok(None)) {
            match self {
                RawResponseStream::Tcp(r) => r.state.finish_ok(),
                #[cfg(feature = "ipc")]
                RawResponseStream::Ipc(r) => r.state().finish_ok(),
            }
        }
        res
    }

    pub(crate) fn cancel(&self) {
        match self {
            RawResponseStream::Tcp(r) => r.cancel(),
            #[cfg(feature = "ipc")]
            RawResponseStream::Ipc(r) => r.cancel(),
        }
    }
}

impl Drop for RawResponseStream {
    fn drop(&mut self) {
        match self {
            RawResponseStream::Tcp(r) => {
                if !r.state.is_finished() {
                    r.state.cancel_now(reset_code::CANCELLED);
                    r.state.finish_err(&RpcError::cancelled());
                }
            }
            #[cfg(feature = "ipc")]
            RawResponseStream::Ipc(r) => {
                if !r.state().is_finished() {
                    r.state().cancel_now(reset_code::CANCELLED);
                    r.state().finish_err(&RpcError::cancelled());
                }
            }
        }
    }
}

struct TcpClientStream {
    writer: TcpRequestWriter,
    reader: Option<TcpResponseReader>,
    pending_response: Option<oneshot::Receiver<Result<Arc<MuxStream>, RpcError>>>,
    state: Arc<CallState>,
    limits: FrameLimits,
    max_detail: usize,
}

enum ClientStreamBackend {
    Tcp(TcpClientStream),
    #[cfg(feature = "ipc")]
    Ipc(crate::transport::ipc::client::IpcClientStream),
}

pub(crate) struct RawClientStreamCall {
    backend: ClientStreamBackend,
    done: bool,
}

impl RawClientStreamCall {
    pub(crate) fn state(&self) -> Arc<CallState> {
        match &self.backend {
            ClientStreamBackend::Tcp(c) => Arc::clone(&c.state),
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => Arc::clone(&c.state),
        }
    }

    pub(crate) fn max_message_size(&self) -> usize {
        match &self.backend {
            ClientStreamBackend::Tcp(c) => c.state.max_message_size(),
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => c.state.max_message_size(),
        }
    }

    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        match &mut self.backend {
            ClientStreamBackend::Tcp(c) => c.writer.send_message(payload).await,
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => c.send_message(payload).await,
        }
    }

    pub(crate) async fn send_messages_batch<M: crate::message::Encode>(
        &mut self,
        msgs: impl IntoIterator<Item = M>,
    ) -> Result<(), RpcError> {
        if self.done {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        let max = self.max_message_size();
        match &mut self.backend {
            ClientStreamBackend::Tcp(c) => {
                let mut enc = crate::message::StreamBatchEncoder::new(max);
                for msg in msgs {
                    if let Some((bytes, count)) = enc.push(&msg)? {
                        c.writer.send_encoded_batch(bytes, count as u64).await?;
                    }
                }
                if let Some((bytes, count)) = enc.finish() {
                    c.writer.send_encoded_batch(bytes, count as u64).await?;
                }
                Ok(())
            }
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => {
                for msg in msgs {
                    let payload = crate::message::encode_message(&msg, max)?;
                    c.send_message(Bytes::from(payload)).await?;
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn send_encoded_frames<I, F>(&mut self, frames: I) -> Result<(), RpcError>
    where
        I: IntoIterator<Item = F>,
        F: AsRef<[u8]>,
    {
        if self.done {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        let max = self.max_message_size();
        match &mut self.backend {
            ClientStreamBackend::Tcp(c) => {
                let mut out: Vec<u8> = Vec::new();
                let mut count = 0usize;
                for frame in frames {
                    let frame = frame.as_ref();
                    crate::message::validate_encoded_message_frame(frame, max)?;
                    if !out.is_empty()
                        && out.len().saturating_add(frame.len())
                            > crate::message::MAX_BATCH_WIRE_BYTES
                    {
                        let bytes = Bytes::from(std::mem::take(&mut out));
                        c.writer.send_encoded_batch(bytes, count as u64).await?;
                        count = 0;
                    }
                    out.try_reserve(frame.len()).map_err(|_| {
                        RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                            .with_message("encoded batch allocation failed")
                    })?;
                    out.extend_from_slice(frame);
                    count += 1;
                    if out.len() >= crate::message::MAX_BATCH_WIRE_BYTES {
                        let bytes = Bytes::from(std::mem::take(&mut out));
                        c.writer.send_encoded_batch(bytes, count as u64).await?;
                        count = 0;
                    }
                }
                if count > 0 {
                    c.writer
                        .send_encoded_batch(Bytes::from(out), count as u64)
                        .await?;
                }
                Ok(())
            }
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => {
                for frame in frames {
                    let frame = frame.as_ref();
                    crate::message::validate_encoded_message_frame(frame, max)?;
                    c.writer.send_preencoded_frame(frame).await?;
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn finish(mut self) -> Result<Message, RpcError> {
        let result = match &mut self.backend {
            ClientStreamBackend::Tcp(c) => {
                if let Err(e) = c.writer.finish_send().await {
                    // A server that responds early (unknown method, rate limit,
                    // handler error) may STOP_SENDING the request stream while
                    // its response STATUS is still pending on the response
                    // stream. Continue to read that terminal STATUS.
                    if c.writer.stream.stop_sending_code().is_none() {
                        c.state.finish_err(&e);
                        reset_request_stream(&c.writer.stream, &e).await;
                        return Err(e);
                    }
                }
                if c.reader.is_none() {
                    let Some(rx) = c.pending_response.take() else {
                        let err = RpcError::local_message(
                            StatusCode::Internal,
                            "missing response channel state",
                        );
                        c.state.finish_err(&err);
                        return Err(err);
                    };
                    let resolved = await_pending_response(&c.state, rx, &c.writer.stream).await;
                    let response = match resolved {
                        Ok(r) => r,
                        Err(e) => {
                            c.state.finish_err(&e);
                            reset_request_stream(&c.writer.stream, &e).await;
                            return Err(e);
                        }
                    };
                    c.state.set_cancel_response(Arc::clone(&response));
                    c.reader = Some(TcpResponseReader::new(
                        response,
                        c.limits,
                        c.max_detail,
                        Arc::clone(&c.state),
                    ));
                }
                let first = match c.reader.as_mut() {
                    Some(r) => r.next_message().await?,
                    None => {
                        let err = RpcError::local_message(
                            StatusCode::Internal,
                            "missing response reader",
                        );
                        c.state.finish_err(&err);
                        return Err(err);
                    }
                };
                let msg = match first {
                    Some(m) => m,
                    None => {
                        let err = RpcError::local_message(
                            StatusCode::Internal,
                            "response missing message",
                        );
                        c.state.finish_err(&err);
                        return Err(err);
                    }
                };
                let second = match c.reader.as_mut() {
                    Some(r) => r.next_message().await,
                    None => Ok(None),
                };
                match second {
                    Ok(None) => Ok(msg),
                    Ok(Some(_)) => {
                        let err = RpcError::local_message(
                            StatusCode::Internal,
                            "unexpected extra response message",
                        );
                        if let Some(r) = c.reader.as_ref() {
                            let _ = r.stream.reset(reset_code::PROTOCOL_ERROR).await;
                        }
                        c.state.finish_err(&err);
                        Err(err)
                    }
                    Err(e) => Err(e),
                }
            }
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => c.finish_in_place().await,
        };
        self.done = true;
        result
    }

    pub(crate) fn cancel(&self) {
        match &self.backend {
            ClientStreamBackend::Tcp(c) => {
                c.state.cancel_now(reset_code::CANCELLED);
                c.state.finish_err(&RpcError::cancelled());
            }
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => c.cancel(),
        }
    }
}

impl Drop for RawClientStreamCall {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        match &self.backend {
            ClientStreamBackend::Tcp(c) => {
                if !c.state.is_finished() {
                    c.state.cancel_now(reset_code::CANCELLED);
                    c.state.finish_err(&RpcError::cancelled());
                }
            }
            #[cfg(feature = "ipc")]
            ClientStreamBackend::Ipc(c) => {
                if !c.state.is_finished() {
                    c.state.cancel_now(reset_code::CANCELLED);
                    c.state.finish_err(&RpcError::cancelled());
                }
            }
        }
    }
}

struct TcpBidi {
    writer: TcpRequestWriter,
    reader: TcpResponseReader,
    state: Arc<CallState>,
}

enum BidiBackend {
    Tcp(TcpBidi),
    #[cfg(feature = "ipc")]
    Ipc(crate::transport::ipc::client::IpcBidi),
}

pub(crate) struct RawBidiCall {
    backend: BidiBackend,
    done: bool,
}

impl RawBidiCall {
    pub(crate) fn fail_decode(&self, err: &RpcError) {
        match &self.backend {
            BidiBackend::Tcp(c) => {
                c.state.cancel_now(reset_code::CANCELLED);
                c.state.finish_err(err);
            }
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => {
                c.state.cancel_now(reset_code::CANCELLED);
                c.state.finish_err(err);
            }
        }
    }

    pub(crate) fn max_message_size(&self) -> usize {
        match &self.backend {
            BidiBackend::Tcp(c) => c.state.max_message_size(),
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => c.state.max_message_size(),
        }
    }

    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        if self.done {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        match &mut self.backend {
            BidiBackend::Tcp(c) => c.writer.send_message(payload).await,
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => c.send_message(payload).await,
        }
    }

    pub(crate) async fn send_messages_batch<M: crate::message::Encode>(
        &mut self,
        msgs: impl IntoIterator<Item = M>,
    ) -> Result<(), RpcError> {
        if self.done {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        let max = self.max_message_size();
        match &mut self.backend {
            BidiBackend::Tcp(c) => {
                let mut enc = crate::message::StreamBatchEncoder::new(max);
                for msg in msgs {
                    if let Some((bytes, count)) = enc.push(&msg)? {
                        c.writer.send_encoded_batch(bytes, count as u64).await?;
                    }
                }
                if let Some((bytes, count)) = enc.finish() {
                    c.writer.send_encoded_batch(bytes, count as u64).await?;
                }
                Ok(())
            }
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => {
                for msg in msgs {
                    let payload = crate::message::encode_message(&msg, max)?;
                    c.send_message(Bytes::from(payload)).await?;
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn send_encoded_frames<I, F>(&mut self, frames: I) -> Result<(), RpcError>
    where
        I: IntoIterator<Item = F>,
        F: AsRef<[u8]>,
    {
        if self.done {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        let max = self.max_message_size();
        match &mut self.backend {
            BidiBackend::Tcp(c) => {
                let mut out: Vec<u8> = Vec::new();
                let mut count = 0usize;
                for frame in frames {
                    let frame = frame.as_ref();
                    crate::message::validate_encoded_message_frame(frame, max)?;
                    if !out.is_empty()
                        && out.len().saturating_add(frame.len())
                            > crate::message::MAX_BATCH_WIRE_BYTES
                    {
                        let bytes = Bytes::from(std::mem::take(&mut out));
                        c.writer.send_encoded_batch(bytes, count as u64).await?;
                        count = 0;
                    }
                    out.try_reserve(frame.len()).map_err(|_| {
                        RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                            .with_message("encoded batch allocation failed")
                    })?;
                    out.extend_from_slice(frame);
                    count += 1;
                    if out.len() >= crate::message::MAX_BATCH_WIRE_BYTES {
                        let bytes = Bytes::from(std::mem::take(&mut out));
                        c.writer.send_encoded_batch(bytes, count as u64).await?;
                        count = 0;
                    }
                }
                if count > 0 {
                    c.writer
                        .send_encoded_batch(Bytes::from(out), count as u64)
                        .await?;
                }
                Ok(())
            }
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => {
                for frame in frames {
                    let frame = frame.as_ref();
                    crate::message::validate_encoded_message_frame(frame, max)?;
                    c.writer.send_preencoded_frame(frame).await?;
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn finish_send(&mut self) -> Result<(), RpcError> {
        match &mut self.backend {
            BidiBackend::Tcp(c) => c.writer.finish_send().await,
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => c.finish_send().await,
        }
    }

    /// Half-close the request direction and terminate the handle without
    /// cancelling the call on drop (used by `RequestSink::finish`).
    pub(crate) async fn finish_request_only(&mut self) -> Result<(), RpcError> {
        self.finish_send().await?;
        self.done = true;
        match &mut self.backend {
            BidiBackend::Tcp(c) => {
                let _ = c.reader.stream.stop_sending(reset_code::CANCELLED).await;
                c.reader.stream.release().await;
                c.writer.stream.release().await;
                c.state.finish_ok();
            }
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => {
                c.writer.resources.send_control_sync(
                    crate::transport::ipc::ControlMessage::stop_sending(reset_code::CANCELLED),
                );
                c.writer.resources.mark_unusable();
                c.state.finish_ok();
            }
        }
        Ok(())
    }

    pub(crate) async fn next_message(&mut self) -> Result<Option<Message>, RpcError> {
        let res = match &mut self.backend {
            BidiBackend::Tcp(c) => c.reader.next_message().await,
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => c.next_message().await,
        };
        if matches!(res, Ok(None)) {
            match &self.backend {
                BidiBackend::Tcp(c) => c.state.finish_ok(),
                #[cfg(feature = "ipc")]
                BidiBackend::Ipc(c) => c.state.finish_ok(),
            }
        }
        res
    }

    pub(crate) fn cancel(&self) {
        match &self.backend {
            BidiBackend::Tcp(c) => {
                c.state.cancel_now(reset_code::CANCELLED);
                c.state.finish_err(&RpcError::cancelled());
            }
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => c.cancel(),
        }
    }
}

impl Drop for RawBidiCall {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        match &self.backend {
            BidiBackend::Tcp(c) => {
                if !c.state.is_finished() {
                    c.state.cancel_now(reset_code::CANCELLED);
                    c.state.finish_err(&RpcError::cancelled());
                }
            }
            #[cfg(feature = "ipc")]
            BidiBackend::Ipc(c) => {
                if !c.state.is_finished() {
                    c.state.cancel_now(reset_code::CANCELLED);
                    c.state.finish_err(&RpcError::cancelled());
                }
            }
        }
    }
}

// ---- Call entry points ----

pub(crate) async fn unary_tcp(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    req: Vec<u8>,
    opts: super::CallOptions,
    suppress_span: bool,
) -> Result<(Message, Arc<CallState>), RpcError> {
    let opt = options_like(inner, &opts);
    let call_id = inner.next_call_id();
    let (state, trace_ctx) = make_client_state(
        inner,
        route,
        CallMode::Unary,
        call_id,
        TransportKind::Tcp,
        &opt,
        suppress_span,
    );
    state.set_max_message_size(inner.config.max_message_size);
    if req.len() > inner.config.max_message_size {
        let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("request message exceeds max_message_size")
            .mark_pre_send();
        state.finish_err(&err);
        return Err(err);
    }
    trace::emit_request_encoded(&state.span, state.event_level, req.len());

    let conn = match interruptible(&state, get_tcp_client(inner, entry)).await {
        Ok(c) => c,
        Err(e) => {
            let e = e.mark_pre_send();
            state.finish_err(&e);
            return Err(e);
        }
    };
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let frames: [Bytes; 1] = match (|| -> Result<[Bytes; 1], RpcError> {
        let mut out = Vec::with_capacity(256 + req.len());
        crate::proto::preamble::encode_request_frame_into(
            &mut out,
            CallMode::Unary,
            call_id,
            remaining_ms(opt.deadline),
            route,
            trace_ctx.as_ref(),
        )
        .map_err(proto_rpc)?;
        let len = u32::try_from(req.len())
            .map_err(|_| RpcError::local_message(StatusCode::Internal, "encode error: overflow"))?;
        let header = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Message.as_u8(),
            flags: 0,
            len,
        };
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(&req);
        Ok([Bytes::from(out)])
    })() {
        Ok(f) => f,
        Err(e) => {
            let e = if e.origin() == Origin::Local {
                e.mark_pre_send()
            } else {
                e
            };
            state.finish_err(&e);
            return Err(e);
        }
    };
    let opened = interruptible(
        &state,
        conn.open_stream_batch_split_with_drop_code(
            StreamKind::Bidi,
            frames,
            true,
            Some(state.cancel_code_handle()),
        ),
    )
    .await;

    // The request write may be blocked on stream credit while the server has
    // already produced a response (e.g. unknown method, rate limit, or an
    // early handler return).  Response reading must therefore run
    // concurrently with any pending request write/ack instead of waiting for
    // the write to drain first.
    let (stream, phase) = match opened {
        Ok(crate::mux::conn::OpenBatch::Ready(stream)) => {
            state.set_cancel(CancelAction::Tcp(TcpCancelAction::new(
                Some(Arc::clone(&stream)),
                None,
                true,
                None,
            )));
            (stream, UnarySendPhase::Ready)
        }
        Ok(crate::mux::conn::OpenBatch::Pending(stream, rx)) => {
            state.set_cancel(CancelAction::Tcp(TcpCancelAction::new(
                Some(Arc::clone(&stream)),
                None,
                true,
                None,
            )));
            (stream, UnarySendPhase::Ack(rx))
        }
        Ok(crate::mux::conn::OpenBatch::Fallback(frames)) => {
            let stream = match interruptible(
                &state,
                conn.open_stream_with_drop_code(StreamKind::Bidi, Some(state.cancel_code_handle())),
            )
            .await
            {
                Ok(s) => s,
                Err(e) => {
                    state.finish_err(&e);
                    return Err(e);
                }
            };
            state.set_cancel(CancelAction::Tcp(TcpCancelAction::new(
                Some(Arc::clone(&stream)),
                None,
                true,
                None,
            )));
            (stream, UnarySendPhase::Frames(frames.into_iter().collect()))
        }
        Err(e) => {
            state.finish_err(&e);
            return Err(e);
        }
    };

    let mut reader = TcpResponseReader::new(
        Arc::clone(&stream),
        limits,
        inner.config.max_status_detail_size,
        Arc::clone(&state),
    );
    let result = drive_unary_response(&mut reader, &stream, &state, phase).await;
    let out = match result {
        Ok(msg) => Ok((msg, Arc::clone(&state))),
        Err(e) => {
            state.finish_err(&e);
            Err(e)
        }
    };
    let _ = stream.release().await;
    out
}

enum UnarySendPhase {
    Ready,
    Ack(oneshot::Receiver<Result<(), RpcError>>),
    Frames(Vec<Bytes>),
}

async fn drive_unary_response(
    reader: &mut TcpResponseReader,
    stream: &Arc<MuxStream>,
    state: &Arc<CallState>,
    phase: UnarySendPhase,
) -> Result<Message, RpcError> {
    match phase {
        UnarySendPhase::Ready => {
            drive_unary_with_send(reader, stream, state, async { Ok(()) }).await
        }
        UnarySendPhase::Ack(rx) => {
            let send = async move {
                match rx.await {
                    Ok(res) => res,
                    Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("mux writer dropped frame")),
                }
            };
            drive_unary_with_send(reader, stream, state, send).await
        }
        UnarySendPhase::Frames(frames) => {
            let send_stream = Arc::clone(stream);
            let send = async move { send_stream.send_frames_and_finish(frames, true).await };
            drive_unary_with_send(reader, stream, state, send).await
        }
    }
}

async fn drive_unary_with_send<S>(
    reader: &mut TcpResponseReader,
    stream: &Arc<MuxStream>,
    state: &Arc<CallState>,
    send: S,
) -> Result<Message, RpcError>
where
    S: Future<Output = Result<(), RpcError>>,
{
    tokio::pin!(send);
    let response = read_unary_response(reader, stream);
    tokio::pin!(response);
    let mut send_done = false;
    loop {
        if send_done {
            return match response.await {
                Err(e)
                    if !stream.has_sent_data()
                        && e.origin() == Origin::Transport
                        && matches!(e.code(), StatusCode::Unavailable | StatusCode::Internal) =>
                {
                    Err(e.mark_pre_send())
                }
                other => other,
            };
        }
        tokio::select! {
            biased;
            res = &mut response => {
                return match res {
                    Err(e)
                        if !stream.has_sent_data()
                            && e.origin() == Origin::Transport
                            && matches!(
                                e.code(),
                                StatusCode::Unavailable | StatusCode::Internal
                            ) =>
                    {
                        Err(e.mark_pre_send())
                    }
                    other => other,
                };
            }
            res = &mut send => {
                send_done = true;
                if res.is_ok() {
                    state.messages_sent.fetch_add(1, Ordering::Relaxed);
                }
                // A request-side error (e.g. STOP_SENDING after an early
                // response) is not authoritative while a response may be
                // queued; the response reader surfaces the status or the
                // connection/stream error.
            }
        }
    }
}

async fn read_unary_response(
    reader: &mut TcpResponseReader,
    stream: &Arc<MuxStream>,
) -> Result<Message, RpcError> {
    let first = reader.next_message().await?;
    let msg = match first {
        Some(m) => m,
        None => {
            return Err(RpcError::local_message(
                StatusCode::Internal,
                "response missing message",
            ));
        }
    };
    match reader.next_message().await {
        Ok(None) => Ok(msg),
        Ok(Some(_)) => {
            let err =
                RpcError::local_message(StatusCode::Internal, "unexpected extra response message");
            let _ = stream.reset(reset_code::PROTOCOL_ERROR).await;
            Err(err)
        }
        Err(e) => Err(e),
    }
}

async fn await_pending_response(
    state: &Arc<CallState>,
    mut rx: oneshot::Receiver<Result<Arc<MuxStream>, RpcError>>,
    request_stream: &Arc<MuxStream>,
) -> Result<Arc<MuxStream>, RpcError> {
    state.check_interrupt()?;
    let mut stop_only =
        request_stream.stop_sending_code().is_some() && request_stream.peer_reset_code().is_none();
    loop {
        if stop_only {
            tokio::select! {
                biased;
                res = &mut rx => {
                    return match res {
                        Ok(Ok(r)) => {
                            state.check_interrupt()?;
                            Ok(r)
                        }
                        Ok(Err(e)) => Err(e),
                        Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                            .with_message("response channel closed")),
                    };
                }
                err = state.wait_interrupt() => return Err(err),
            }
        }
        let reset = request_stream.wait_reset();
        tokio::pin!(reset);
        tokio::select! {
            biased;
            res = &mut rx => {
                return match res {
                    Ok(Ok(r)) => {
                        // Preserve interrupt priority if a deadline/cancel became ready
                        // in the same poll as the response stream.
                        state.check_interrupt()?;
                        Ok(r)
                    }
                    Ok(Err(e)) => Err(e),
                    Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("response channel closed")),
                };
            }
            err = state.wait_interrupt() => return Err(err),
            res = &mut reset => match res {
                Ok(code) => {
                    if request_stream.stop_sending_code().is_some()
                        && request_stream.peer_reset_code().is_none()
                    {
                        stop_only = true;
                    } else {
                        return Err(RpcError::from_reset_code(code));
                    }
                }
                Err(e) => return Err(e),
            },
        }
    }
}

pub(crate) async fn start_server_stream_tcp(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    req: Vec<u8>,
    opts: super::CallOptions,
) -> Result<RawResponseStream, RpcError> {
    let opt = options_like(inner, &opts);
    let call_id = inner.next_call_id();
    let (state, trace_ctx) = make_client_state(
        inner,
        route,
        CallMode::ServerStream,
        call_id,
        TransportKind::Tcp,
        &opt,
        false,
    );
    state.set_stream_outcome(
        Arc::clone(inner),
        Arc::clone(entry),
        TransportKind::Tcp,
        pick_token,
    );
    state.set_max_message_size(inner.config.max_message_size);
    if req.len() > inner.config.max_message_size {
        let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("request message exceeds max_message_size")
            .mark_pre_send();
        state.finish_err(&err);
        return Err(err);
    }
    let req_len = req.len();
    let conn = match interruptible(&state, get_tcp_client(inner, entry)).await {
        Ok(c) => c,
        Err(e) => {
            let e = e.mark_pre_send();
            state.finish_err(&e);
            return Err(e);
        }
    };
    let pre = match preamble_frame(
        CallMode::ServerStream,
        call_id,
        opt.deadline,
        route,
        trace_ctx,
    ) {
        Ok(p) => p,
        Err(e) => {
            let e = if e.origin() == Origin::Local {
                e.mark_pre_send()
            } else {
                e
            };
            state.finish_err(&e);
            return Err(e);
        }
    };
    let stream = match interruptible(
        &state,
        conn.open_stream_with_drop_code(StreamKind::Uni, Some(state.cancel_code_handle())),
    )
    .await
    {
        Ok(s) => s,
        Err(e) => {
            state.finish_err(&e);
            return Err(e);
        }
    };
    let pending_map = entry.pending();
    let (tx, rx) = oneshot::channel();
    {
        let mut map = lock(&pending_map);
        map.insert(
            call_id,
            PendingResponse {
                mode: CallMode::ServerStream,
                tx,
                request_stream: Some(Arc::clone(&stream)),
            },
        );
    }
    let mut pending_guard = PendingStreamGuard::new(Arc::clone(&pending_map), call_id);
    state.set_cancel(CancelAction::Tcp(TcpCancelAction::new(
        Some(Arc::clone(&stream)),
        None,
        false,
        Some((Arc::clone(&pending_map), call_id)),
    )));
    pending_guard.disarm();

    let send_res = {
        let send_fut = async {
            stream.send_bytes(pre).await?;
            let len = u32::try_from(req.len()).map_err(|_| {
                RpcError::local_message(StatusCode::Internal, "encode error: overflow")
            })?;
            let header = crate::proto::FrameHeader {
                ty: crate::proto::FrameType::Message.as_u8(),
                flags: 0,
                len,
            }
            .encode();
            stream
                .send_encoded_frame(header, Bytes::from(req), false)
                .await?;
            stream.finish().await?;
            Ok::<(), RpcError>(())
        };
        interruptible(&state, send_fut).await
    };
    match send_res {
        Ok(()) => {
            state.messages_sent.fetch_add(1, Ordering::Relaxed);
            trace::emit_request_encoded(&state.span, state.event_level, req_len);
        }
        Err(e) => {
            // A server that finishes early may STOP_SENDING the request direction
            // while still opening the response stream with a terminal STATUS.
            // Only a reset (REFUSED/UNIMPLEMENTED) or local failure aborts here.
            let peer_stopped = stream.stop_sending_code().is_some();
            if !peer_stopped {
                state.finish_err(&e);
                reset_request_stream(&stream, &e).await;
                return Err(e);
            }
        }
    }
    let response = match await_pending_response(&state, rx, &stream).await {
        Ok(r) => r,
        Err(e) => {
            state.finish_err(&e);
            reset_request_stream(&stream, &e).await;
            return Err(e);
        }
    };
    if let Some(req_stream) = state.clear_cancel_request() {
        req_stream.release().await;
    }
    state.set_cancel_response(Arc::clone(&response));
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let reader =
        TcpResponseReader::new(response, limits, inner.config.max_status_detail_size, state);
    Ok(RawResponseStream::Tcp(reader))
}

struct StreamingTcpRequest {
    state: Arc<CallState>,
    stream: Arc<MuxStream>,
    response_rx: oneshot::Receiver<Result<Arc<MuxStream>, RpcError>>,
    limits: FrameLimits,
    max_detail: usize,
}

async fn open_streaming_tcp_request(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    mode: CallMode,
    opts: super::CallOptions,
) -> Result<StreamingTcpRequest, RpcError> {
    let opt = options_like(inner, &opts);
    let call_id = inner.next_call_id();
    let (state, trace_ctx) =
        make_client_state(inner, route, mode, call_id, TransportKind::Tcp, &opt, false);
    state.set_stream_outcome(
        Arc::clone(inner),
        Arc::clone(entry),
        TransportKind::Tcp,
        pick_token,
    );
    state.set_max_message_size(inner.config.max_message_size);
    let conn = match interruptible(&state, get_tcp_client(inner, entry)).await {
        Ok(c) => c,
        Err(e) => {
            let e = e.mark_pre_send();
            state.finish_err(&e);
            return Err(e);
        }
    };
    let pre = match preamble_frame(mode, call_id, opt.deadline, route, trace_ctx) {
        Ok(p) => p,
        Err(e) => {
            let e = if e.origin() == Origin::Local {
                e.mark_pre_send()
            } else {
                e
            };
            state.finish_err(&e);
            return Err(e);
        }
    };
    let pending_map = entry.pending();
    let (tx, rx) = oneshot::channel();
    {
        let mut map = lock(&pending_map);
        map.insert(
            call_id,
            PendingResponse {
                mode,
                tx,
                request_stream: None,
            },
        );
    }
    let mut pending_guard = PendingStreamGuard::new(Arc::clone(&pending_map), call_id);
    let opened = interruptible(
        &state,
        conn.open_stream_batch_split_with_drop_code(
            StreamKind::Uni,
            [pre],
            false,
            Some(state.cancel_code_handle()),
        ),
    )
    .await;
    let stream = match opened {
        Ok(crate::mux::conn::OpenBatch::Ready(stream)) => {
            state.set_cancel(CancelAction::Tcp(TcpCancelAction::new(
                Some(Arc::clone(&stream)),
                None,
                false,
                Some((pending_map.clone(), call_id)),
            )));
            stream
        }
        Ok(crate::mux::conn::OpenBatch::Pending(stream, rx)) => {
            state.set_cancel(CancelAction::Tcp(TcpCancelAction::new(
                Some(Arc::clone(&stream)),
                None,
                false,
                Some((pending_map.clone(), call_id)),
            )));
            let ack_res = interruptible(&state, async move {
                match rx.await {
                    Ok(res) => res,
                    Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("mux writer dropped frame")),
                }
            })
            .await;
            if let Err(e) = ack_res {
                state.finish_err(&e);
                lock(&pending_map).cancel(call_id);
                reset_request_stream(&stream, &e).await;
                return Err(e);
            }
            stream
        }
        Ok(crate::mux::conn::OpenBatch::Fallback(frames)) => {
            let stream = match interruptible(
                &state,
                conn.open_stream_with_drop_code(StreamKind::Uni, Some(state.cancel_code_handle())),
            )
            .await
            {
                Ok(s) => s,
                Err(e) => {
                    state.finish_err(&e);
                    lock(&pending_map).cancel(call_id);
                    return Err(e);
                }
            };
            state.set_cancel(CancelAction::Tcp(TcpCancelAction::new(
                Some(Arc::clone(&stream)),
                None,
                false,
                Some((pending_map.clone(), call_id)),
            )));
            let pre = frames.into_iter().next().unwrap_or_default();
            if !pre.is_empty() {
                if let Err(e) = interruptible(&state, stream.send_bytes(pre)).await {
                    state.finish_err(&e);
                    lock(&pending_map).cancel(call_id);
                    reset_request_stream(&stream, &e).await;
                    return Err(e);
                }
            }
            stream
        }
        Err(e) => {
            state.finish_err(&e);
            lock(&pending_map).cancel(call_id);
            return Err(e);
        }
    };
    lock(&pending_map).set_request_stream(call_id, Arc::clone(&stream));
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    pending_guard.disarm();
    Ok(StreamingTcpRequest {
        state,
        stream,
        response_rx: rx,
        limits,
        max_detail: inner.config.max_status_detail_size,
    })
}

async fn start_streaming_tcp(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    mode: CallMode,
    opts: super::CallOptions,
) -> Result<(TcpRequestWriter, TcpResponseReader, Arc<CallState>), RpcError> {
    let req = open_streaming_tcp_request(inner, entry, pick_token, route, mode, opts).await?;
    let response = match await_pending_response(&req.state, req.response_rx, &req.stream).await {
        Ok(r) => r,
        Err(e) => {
            req.state.finish_err(&e);
            reset_request_stream(&req.stream, &e).await;
            return Err(e);
        }
    };
    req.state.set_cancel_response(Arc::clone(&response));
    let writer = TcpRequestWriter::new(req.stream, Arc::clone(&req.state));
    let reader =
        TcpResponseReader::new(response, req.limits, req.max_detail, Arc::clone(&req.state));
    Ok((writer, reader, req.state))
}

pub(crate) async fn start_client_stream_tcp(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    opts: super::CallOptions,
) -> Result<RawClientStreamCall, RpcError> {
    let req = open_streaming_tcp_request(
        inner,
        entry,
        pick_token,
        route,
        CallMode::ClientStream,
        opts,
    )
    .await?;
    let writer = TcpRequestWriter::new(req.stream, Arc::clone(&req.state));
    Ok(RawClientStreamCall {
        backend: ClientStreamBackend::Tcp(TcpClientStream {
            writer,
            reader: None,
            pending_response: Some(req.response_rx),
            state: req.state,
            limits: req.limits,
            max_detail: req.max_detail,
        }),
        done: false,
    })
}

pub(crate) async fn start_bidi_tcp(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    opts: super::CallOptions,
) -> Result<RawBidiCall, RpcError> {
    let (writer, reader, state) =
        start_streaming_tcp(inner, entry, pick_token, route, CallMode::Bidi, opts).await?;
    Ok(RawBidiCall {
        backend: BidiBackend::Tcp(TcpBidi {
            writer,
            reader,
            state,
        }),
        done: false,
    })
}

// ---- IPC entry points (implemented in transport/ipc when feature enabled) ----

#[cfg(feature = "ipc")]
pub(crate) async fn unary_ipc(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    req: Vec<u8>,
    opts: super::CallOptions,
    suppress_span: bool,
) -> Result<(Message, Arc<CallState>), RpcError> {
    crate::transport::ipc::client::client_unary(inner, entry, route, req, opts, suppress_span).await
}

#[cfg(feature = "ipc")]
pub(crate) async fn start_server_stream_ipc(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    req: Vec<u8>,
    opts: super::CallOptions,
) -> Result<RawResponseStream, RpcError> {
    crate::transport::ipc::client::client_server_stream(inner, entry, pick_token, route, req, opts)
        .await
}

#[cfg(feature = "ipc")]
pub(crate) async fn start_client_stream_ipc(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    opts: super::CallOptions,
) -> Result<RawClientStreamCall, RpcError> {
    crate::transport::ipc::client::client_client_stream(inner, entry, pick_token, route, opts).await
}

#[cfg(feature = "ipc")]
pub(crate) async fn start_bidi_ipc(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    opts: super::CallOptions,
) -> Result<RawBidiCall, RpcError> {
    crate::transport::ipc::client::client_bidi(inner, entry, pick_token, route, opts).await
}
