//! Server-side call state and transport-agnostic call operations.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use tokio::sync::Mutex as AsyncMutex;

use crate::cancel::CancelToken;
use crate::config::EventLevel;
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::{encode_message, Encode, Message, OwnedPayload};
use crate::mux::{MuxConnection, MuxStream};
use crate::proto::{reset_code as rc, CallMode, Frame, FrameLimits, FrameType, Status};
use crate::trace;
use crate::transport::TransportKind;

/// TCP implementation details for a server call.
pub(crate) struct TcpServerBackend {
    pub request: Arc<MuxStream>,
    pub response: Arc<MuxStream>,
    pub same_stream: bool,
    pub limits: FrameLimits,
    pub recv_lock: AsyncMutex<()>,
    pub send_lock: AsyncMutex<()>,
    pub status_done: AtomicBool,
}

/// Transport-specific backend of a server call.
#[allow(clippy::large_enum_variant)]
pub(crate) enum CallBackend {
    Tcp(TcpServerBackend),
    #[cfg(feature = "ipc")]
    Ipc(crate::transport::ipc::IpcServerBackend),
}

pub(crate) struct CallShared {
    pub mode: CallMode,
    pub route: String,
    pub call_id: u64,
    pub transport: TransportKind,
    pub deadline: Option<tokio::time::Instant>,
    pub cancel_token: CancelToken,
    pub max_message_size: usize,
    pub max_status_detail_size: usize,
    pub backend: CallBackend,
    pub status_done: AtomicBool,
    pub terminal_sent: AtomicBool,
    pub messages_sent: AtomicU64,
    pub messages_received: AtomicU64,
    pub started: Instant,
    pub span: tracing::Span,
    pub event_level: EventLevel,
    pub terminal: std::sync::Mutex<Option<(StatusCode, u32, Option<String>)>>,
    pub unary_response_buf: std::sync::Mutex<Vec<Bytes>>,
}

/// Handle passed to service dispatch functions (public API for manual
/// dispatch implementations).
#[derive(Clone)]
pub struct ServerCall {
    pub(crate) inner: Arc<CallShared>,
}

impl std::fmt::Debug for ServerCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerCall")
            .field("route", &self.inner.route)
            .field("mode", &self.inner.mode)
            .field("call_id", &self.inner.call_id)
            .field("transport", &self.inner.transport)
            .finish()
    }
}

impl ServerCall {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_tcp(
        mode: CallMode,
        route: String,
        call_id: u64,
        transport: TransportKind,
        deadline: Option<tokio::time::Instant>,
        cancel_token: CancelToken,
        limits: FrameLimits,
        request: Arc<MuxStream>,
        response: Arc<MuxStream>,
        same_stream: bool,
        _conn: MuxConnection,
        span: tracing::Span,
        event_level: EventLevel,
    ) -> Self {
        let max_status_detail_size = limits.max_status_detail_size;
        let _ = &cancel_token;
        let inner = Arc::new(CallShared {
            mode,
            route,
            call_id,
            transport,
            deadline,
            cancel_token,
            max_message_size: limits.max_message_size,
            max_status_detail_size,
            backend: CallBackend::Tcp(TcpServerBackend {
                request,
                response,
                same_stream,
                limits,
                recv_lock: AsyncMutex::new(()),
                send_lock: AsyncMutex::new(()),
                status_done: AtomicBool::new(false),
            }),
            status_done: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            messages_sent: AtomicU64::new(0),
            messages_received: AtomicU64::new(0),
            started: Instant::now(),
            span,
            event_level,
            terminal: std::sync::Mutex::new(None),
            unary_response_buf: std::sync::Mutex::new(Vec::new()),
        });
        ServerCall { inner }
    }

    #[cfg(feature = "ipc")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_ipc(
        mode: CallMode,
        route: String,
        call_id: u64,
        deadline: Option<tokio::time::Instant>,
        cancel_token: CancelToken,
        limits: FrameLimits,
        backend: crate::transport::ipc::IpcServerBackend,
        span: tracing::Span,
        event_level: EventLevel,
    ) -> Self {
        let max_status_detail_size = limits.max_status_detail_size;
        let inner = Arc::new(CallShared {
            mode,
            route,
            call_id,
            transport: TransportKind::Ipc,
            deadline,
            cancel_token,
            max_message_size: limits.max_message_size,
            max_status_detail_size,
            backend: CallBackend::Ipc(backend),
            status_done: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            messages_sent: AtomicU64::new(0),
            messages_received: AtomicU64::new(0),
            started: Instant::now(),
            span,
            event_level,
            terminal: std::sync::Mutex::new(None),
            unary_response_buf: std::sync::Mutex::new(Vec::new()),
        });
        ServerCall { inner }
    }

    pub fn mode(&self) -> CallMode {
        self.inner.mode
    }

    pub fn route(&self) -> &str {
        &self.inner.route
    }

    pub fn call_id(&self) -> u64 {
        self.inner.call_id
    }

    pub fn transport(&self) -> TransportKind {
        self.inner.transport
    }

    pub fn max_message_size(&self) -> usize {
        self.inner.max_message_size
    }

    pub fn deadline(&self) -> Option<tokio::time::Instant> {
        self.inner.deadline
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancel_token.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.inner.cancel_token.cancelled().await
    }

    pub(crate) fn span(&self) -> &tracing::Span {
        &self.inner.span
    }

    pub(crate) fn event_level(&self) -> EventLevel {
        self.inner.event_level
    }

    pub(crate) fn started(&self) -> Instant {
        self.inner.started
    }

    pub(crate) fn messages_sent(&self) -> u64 {
        self.inner.messages_sent.load(Ordering::Relaxed)
    }

    pub(crate) fn messages_received(&self) -> u64 {
        self.inner.messages_received.load(Ordering::Relaxed)
    }

    fn check_deadline(&self) -> Result<(), RpcError> {
        if let Some(deadline) = self.inner.deadline {
            if tokio::time::Instant::now() >= deadline {
                return Err(RpcError::deadline_exceeded());
            }
        }
        Ok(())
    }

    /// Receive the next request MESSAGE payload.
    pub async fn recv_message(&self) -> Result<Option<Message>, RpcError> {
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let _guard = b.recv_lock.lock().await;
                let _ = self.check_deadline();
                let frame = match b.request.read_frame(&b.limits).await {
                    Ok(f) => f,
                    Err(e) => {
                        if e.code() == StatusCode::ResourceExhausted {
                            b.request.reset(rc::MESSAGE_TOO_LARGE).await;
                        } else if e.code() == StatusCode::Internal {
                            b.request.reset(rc::PROTOCOL_ERROR).await;
                        }
                        return Err(e);
                    }
                };
                match frame {
                    None => Ok(None),
                    Some(frame) => {
                        if frame.ty != FrameType::Message.as_u8() {
                            let _ = b.request.reset(rc::PROTOCOL_ERROR).await;
                            return Err(RpcError::local_message(
                                StatusCode::Internal,
                                "unexpected frame type in request stream",
                            ));
                        }
                        self.inner.messages_received.fetch_add(1, Ordering::Relaxed);
                        Ok(Some(Message::new(OwnedPayload::Bytes(frame.payload))))
                    }
                }
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => {
                let msg = b.recv_message(&self.inner).await?;
                if msg.is_some() {
                    self.inner.messages_received.fetch_add(1, Ordering::Relaxed);
                }
                Ok(msg)
            }
        }
    }

    /// Receive the single request message of a unary call, ensuring the
    /// request direction contains exactly one MESSAGE and then ends.
    pub async fn recv_unary_message(&self) -> Result<Message, RpcError> {
        let first = self.recv_message().await?;
        let Some(msg) = first else {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "unary request missing message",
            ));
        };
        match self.recv_message().await {
            Ok(None) => Ok(msg),
            Ok(Some(_)) => Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "unary request contains multiple messages",
            )),
            Err(e) => Err(e),
        }
    }

    /// Encode and send a response message.
    pub async fn send_message<M: Encode + ?Sized>(&self, msg: &M) -> Result<(), RpcError> {
        let mut bytes = encode_message(msg, self.inner.max_message_size).map_err(|e| {
            RpcError::new(StatusCode::Internal, Origin::Local)
                .with_message(e.message().unwrap_or("response encoding failed"))
        })?;
        let payload = Bytes::from(std::mem::take(&mut bytes));
        self.send_encoded(payload).await
    }

    pub(crate) async fn send_encoded(&self, payload: Bytes) -> Result<(), RpcError> {
        self.check_deadline()?;
        if self.inner.cancel_token.is_cancelled() {
            return Err(RpcError::cancelled());
        }
        if payload.len() > self.inner.max_message_size {
            return Err(RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("response message too large"));
        }
        self.inner.messages_sent.fetch_add(1, Ordering::Relaxed);
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let len = payload.len();
                if self.inner.mode == CallMode::Unary {
                    let flush = {
                        let mut guard = match self.inner.unary_response_buf.lock() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        guard.push(payload);
                        let total: usize = guard.iter().map(|p| p.len()).sum();
                        if guard.len() < 8 && total < 64 * 1024 {
                            None
                        } else {
                            Some(std::mem::take(&mut *guard))
                        }
                    };
                    if let Some(pending) = flush {
                        let _guard = b.send_lock.lock().await;
                        let mut frames = Vec::with_capacity(pending.len());
                        for p in pending {
                            let bytes = Frame::message(p).encode().map_err(|e| {
                                RpcError::local_message(
                                    StatusCode::Internal,
                                    format!("encode error: {e}"),
                                )
                            })?;
                            frames.push(Bytes::from(bytes));
                        }
                        b.response.send_frames_and_finish(frames, false).await?;
                    }
                    trace::emit_response_decoded(&self.inner.span, self.inner.event_level, len);
                    return Ok(());
                }
                let _guard = b.send_lock.lock().await;
                let frame = Frame::message(payload);
                let bytes = frame.encode().map_err(|e| {
                    RpcError::local_message(StatusCode::Internal, format!("encode error: {e}"))
                })?;
                b.response.send_bytes(Bytes::from(bytes)).await?;
                trace::emit_response_decoded(&self.inner.span, self.inner.event_level, len);
                Ok(())
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => b.send_stream_frame(&self.inner, payload).await,
        }
    }

    /// Finish with STATUS Ok and `STREAM_FIN`.
    pub async fn finish_ok(&self) -> Result<(), RpcError> {
        self.finish_status(Status::ok()).await
    }

    /// Finish with the status derived from `err`.
    pub async fn finish_error(&self, err: &RpcError) -> Result<(), RpcError> {
        let status = Status::from_error(err);
        self.finish_status(status).await
    }

    /// Finish the call with an explicit status payload.
    pub async fn finish_status(&self, mut status: Status) -> Result<(), RpcError> {
        if self.inner.status_done.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        // STATUS message text is capped at 512 bytes on the wire.
        if status.message.len() > crate::proto::MAX_STATUS_MESSAGE_LEN {
            let mut end = crate::proto::MAX_STATUS_MESSAGE_LEN;
            while end > 0 && !status.message.is_char_boundary(end) {
                end -= 1;
            }
            status.message.truncate(end);
        }
        if status.code == StatusCode::Ok && status.detail.is_some() {
            status.detail = None;
        }
        let mut encoded = match status.encode(self.inner.max_status_detail_size) {
            Ok(v) => v,
            Err(_) => {
                status = Status::new(StatusCode::ResourceExhausted)
                    .with_message("status payload exceeds configured limit");
                match status.encode(self.inner.max_status_detail_size) {
                    Ok(v) => v,
                    Err(_) => {
                        status = Status::new(StatusCode::Internal)
                            .with_message("status encoding failed");
                        status
                            .encode(self.inner.max_status_detail_size)
                            .unwrap_or_else(|_| {
                                let mut raw = Vec::with_capacity(10);
                                raw.extend_from_slice(
                                    &(StatusCode::Internal.as_u32()).to_le_bytes(),
                                );
                                raw.extend_from_slice(&0u16.to_le_bytes());
                                raw.extend_from_slice(&0u32.to_le_bytes());
                                raw
                            })
                    }
                }
            }
        };
        {
            let mut guard = match self.inner.terminal.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            *guard = Some((
                status.code,
                status.raw_code,
                if status.message.is_empty() {
                    None
                } else {
                    Some(status.message.clone())
                },
            ));
        }
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let _guard = b.send_lock.lock().await;
                let mut frames = Vec::new();
                if self.inner.mode == CallMode::Unary {
                    let pending = {
                        let mut guard = match self.inner.unary_response_buf.lock() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        std::mem::take(&mut *guard)
                    };
                    for p in pending {
                        let bytes = Frame::message(p).encode().map_err(|e| {
                            RpcError::local_message(
                                StatusCode::Internal,
                                format!("encode error: {e}"),
                            )
                        })?;
                        frames.push(Bytes::from(bytes));
                    }
                }
                let frame = Frame::status(Bytes::from(std::mem::take(&mut encoded)));
                let bytes = frame.encode().map_err(|e| {
                    RpcError::local_message(StatusCode::Internal, format!("encode error: {e}"))
                })?;
                frames.push(Bytes::from(bytes));
                let res = b.response.send_frames_and_finish(frames, true).await;
                if res.is_ok() {
                    self.inner.terminal_sent.store(true, Ordering::Release);
                }
                b.status_done.store(true, Ordering::Release);
                res
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => {
                let res = b.finish_status(&self.inner, encoded).await;
                if res.is_ok() {
                    self.inner.terminal_sent.store(true, Ordering::Release);
                }
                res
            }
        }
    }

    pub(crate) fn terminal_sent_flag(&self) -> bool {
        self.inner.terminal_sent.load(Ordering::Acquire)
    }

    pub(crate) fn status_done_flag(&self) -> bool {
        self.inner.status_done.load(Ordering::Acquire)
    }

    pub(crate) fn terminal_status_info(&self) -> (StatusCode, u32, Option<String>) {
        let guard = match self.inner.terminal.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        match guard.as_ref() {
            Some((c, r, m)) => (*c, *r, m.clone()),
            None => (StatusCode::Ok, 0, None),
        }
    }

    /// Reset code observed on the request or response stream (used to map
    /// peer-initiated cancellation to a status).
    pub(crate) fn peer_reset_code(&self) -> Option<u32> {
        match &self.inner.backend {
            CallBackend::Tcp(b) => b.request.reset_code().or_else(|| b.response.reset_code()),
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => b.reset_code(),
        }
    }

    /// Release backend stream resources after the call completes.
    pub(crate) async fn cleanup(&self) {
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                b.response.release().await;
                if !b.same_stream {
                    b.request.release().await;
                }
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => b.cleanup().await,
        }
    }

    pub(crate) async fn abort_response(&self, code: u32) {
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                if !b.status_done.load(Ordering::Acquire) {
                    b.response.reset(code).await;
                }
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => b.abort_response(code).await,
        }
    }
}
