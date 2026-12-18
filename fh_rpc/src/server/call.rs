//! Server-side call state and transport-agnostic call operations.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;

use crate::cancel::CancelToken;
use crate::config::EventLevel;
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::{encode_message, Encode, Message, OwnedPayload};
use crate::mux::{MuxConnection, MuxStream};
use crate::proto::{reset_code as rc, CallMode, FrameLimits, FrameType, Status};
use crate::trace;
use crate::transport::TransportKind;

/// Allocation-free fast-path async mutex flag for short critical sections.
/// Uncontended acquisition is a single atomic CAS; the Notify waiter is only
/// created when there is actual contention.
pub(crate) struct AsyncFlag {
    locked: AtomicBool,
    waiting: AtomicBool,
    notify: tokio::sync::Notify,
}

pub(crate) struct AsyncFlagGuard<'a>(&'a AsyncFlag);

impl AsyncFlag {
    pub(crate) fn new() -> Self {
        AsyncFlag {
            locked: AtomicBool::new(false),
            waiting: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }

    pub(crate) async fn lock(&self) -> AsyncFlagGuard<'_> {
        loop {
            if self
                .locked
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return AsyncFlagGuard(self);
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.locked.load(Ordering::Acquire) {
                continue;
            }
            self.waiting.store(true, Ordering::Release);
            if !self.locked.load(Ordering::Acquire) {
                continue;
            }
            notified.await;
        }
    }
}

impl Drop for AsyncFlagGuard<'_> {
    fn drop(&mut self) {
        self.0.locked.store(false, Ordering::Release);
        if self.0.waiting.swap(false, Ordering::AcqRel) {
            self.0.notify.notify_waiters();
        }
    }
}

/// Small-route storage avoiding a heap allocation for typical
/// `Service/method` names on the server hot path.
#[derive(Clone)]
pub(crate) enum RouteString {
    Inline { len: u8, buf: [u8; 64] },
    Heap(Box<str>),
}

impl RouteString {
    pub(crate) fn from_str(s: &str) -> Self {
        if s.len() <= 64 {
            let mut buf = [0u8; 64];
            buf[..s.len()].copy_from_slice(s.as_bytes());
            RouteString::Inline {
                len: s.len() as u8,
                buf,
            }
        } else {
            RouteString::Heap(s.into())
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            RouteString::Inline { len, buf } => {
                std::str::from_utf8(&buf[..*len as usize]).unwrap_or("")
            }
            RouteString::Heap(s) => s,
        }
    }
}

/// TCP implementation details for a server call.
pub(crate) struct TcpServerBackend {
    pub request: Arc<MuxStream>,
    pub response: Arc<MuxStream>,
    pub same_stream: bool,
    pub limits: FrameLimits,
    pub recv_lock: AsyncFlag,
    pub send_lock: AsyncFlag,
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
    pub route: RouteString,
    pub call_id: u64,
    pub transport: TransportKind,
    pub deadline: Option<tokio::time::Instant>,
    pub cancel_token: Option<CancelToken>,
    pub max_message_size: usize,
    pub max_status_detail_size: usize,
    pub backend: CallBackend,
    pub status_done: AtomicBool,
    pub terminal_sent: AtomicBool,
    pub abort_sent: AtomicBool,
    pub messages_sent: AtomicU64,
    pub messages_received: AtomicU64,
    pub started: Instant,
    pub span: tracing::Span,
    pub event_level: EventLevel,
    pub terminal: std::sync::OnceLock<(StatusCode, u32, Option<String>)>,
    pub unary_response_buf: std::sync::OnceLock<Bytes>,
    #[cfg(feature = "ipc")]
    pub unary_message_sent: AtomicBool,
}

impl CallShared {
    pub(crate) fn is_cancelled(&self) -> bool {
        if let Some(token) = &self.cancel_token {
            return token.is_cancelled();
        }
        #[cfg(feature = "ipc")]
        if let CallBackend::Ipc(b) = &self.backend {
            return b.is_peer_cancelled();
        }
        false
    }

    pub(crate) async fn cancelled(&self) {
        if let Some(token) = &self.cancel_token {
            token.cancelled().await;
            return;
        }
        #[cfg(feature = "ipc")]
        if let CallBackend::Ipc(b) = &self.backend {
            b.wait_peer_cancelled().await;
            return;
        }
        std::future::pending::<()>().await;
    }
}

fn encode_status_payload_fallback(status: &mut Status, max_detail: usize) -> Vec<u8> {
    match status.encode(max_detail) {
        Ok(v) => v,
        Err(_) => {
            *status = Status::new(StatusCode::ResourceExhausted)
                .with_message("status payload exceeds configured limit");
            match status.encode(max_detail) {
                Ok(v) => v,
                Err(_) => {
                    *status =
                        Status::new(StatusCode::Internal).with_message("status encoding failed");
                    status.encode(max_detail).unwrap_or_else(|_| {
                        let mut raw = Vec::with_capacity(10);
                        raw.extend_from_slice(&(StatusCode::Internal.as_u32()).to_le_bytes());
                        raw.extend_from_slice(&0u16.to_le_bytes());
                        raw.extend_from_slice(&0u32.to_le_bytes());
                        raw
                    })
                }
            }
        }
    }
}

fn encode_status_frame_fallback(status: &mut Status, max_detail: usize) -> Vec<u8> {
    match status.encode_frame(max_detail) {
        Ok(v) => v,
        Err(_) => {
            *status = Status::new(StatusCode::ResourceExhausted)
                .with_message("status payload exceeds configured limit");
            match status.encode_frame(max_detail) {
                Ok(v) => v,
                Err(_) => {
                    *status =
                        Status::new(StatusCode::Internal).with_message("status encoding failed");
                    status.encode_frame(max_detail).unwrap_or_else(|_| {
                        let mut raw = Vec::with_capacity(16);
                        raw.push(crate::proto::FrameType::Status.as_u8());
                        raw.push(0);
                        raw.extend_from_slice(&10u32.to_le_bytes());
                        raw.extend_from_slice(&(StatusCode::Internal.as_u32()).to_le_bytes());
                        raw.extend_from_slice(&0u16.to_le_bytes());
                        raw.extend_from_slice(&0u32.to_le_bytes());
                        raw
                    })
                }
            }
        }
    }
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
            .field("route", &self.inner.route.as_str())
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
        route: RouteString,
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
        let inner = Arc::new(CallShared {
            mode,
            route,
            call_id,
            transport,
            deadline,
            cancel_token: Some(cancel_token),
            max_message_size: limits.max_message_size,
            max_status_detail_size,
            backend: CallBackend::Tcp(TcpServerBackend {
                request,
                response,
                same_stream,
                limits,
                recv_lock: AsyncFlag::new(),
                send_lock: AsyncFlag::new(),
                status_done: AtomicBool::new(false),
            }),
            status_done: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            abort_sent: AtomicBool::new(false),
            messages_sent: AtomicU64::new(0),
            messages_received: AtomicU64::new(0),
            started: Instant::now(),
            span,
            event_level,
            terminal: std::sync::OnceLock::new(),
            unary_response_buf: std::sync::OnceLock::new(),
            #[cfg(feature = "ipc")]
            unary_message_sent: AtomicBool::new(false),
        });
        ServerCall { inner }
    }

    #[cfg(feature = "ipc")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_ipc(
        mode: CallMode,
        route: RouteString,
        call_id: u64,
        deadline: Option<tokio::time::Instant>,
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
            cancel_token: None,
            max_message_size: limits.max_message_size,
            max_status_detail_size,
            backend: CallBackend::Ipc(backend),
            status_done: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            abort_sent: AtomicBool::new(false),
            messages_sent: AtomicU64::new(0),
            messages_received: AtomicU64::new(0),
            started: Instant::now(),
            span,
            event_level,
            terminal: std::sync::OnceLock::new(),
            unary_response_buf: std::sync::OnceLock::new(),
            #[cfg(feature = "ipc")]
            unary_message_sent: AtomicBool::new(false),
        });
        ServerCall { inner }
    }

    pub fn mode(&self) -> CallMode {
        self.inner.mode
    }

    pub fn route(&self) -> &str {
        self.inner.route.as_str()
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
        self.inner.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.inner.cancelled().await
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

    fn check_response_open(&self) -> Result<(), RpcError> {
        if self.inner.status_done.load(Ordering::Acquire)
            || self.inner.terminal_sent.load(Ordering::Acquire)
        {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "response already finished",
            ));
        }
        Ok(())
    }

    /// Receive the next request MESSAGE payload.
    pub async fn recv_message(&self) -> Result<Option<Message>, RpcError> {
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let _guard = b.recv_lock.lock().await;
                self.check_deadline()?;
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
        #[cfg(feature = "ipc")]
        let msg = match &self.inner.backend {
            CallBackend::Ipc(b) if b.max_borrowed_samples() <= 1 => {
                let bytes = msg.into_payload().into_bytes();
                Message::new(crate::message::OwnedPayload::Bytes(bytes))
            }
            _ => msg,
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
        let mut bytes = encode_message(msg, self.inner.max_message_size)?;
        let payload = Bytes::from(std::mem::take(&mut bytes));
        self.send_encoded(payload).await
    }

    pub(crate) async fn send_encoded(&self, payload: Bytes) -> Result<(), RpcError> {
        self.check_deadline()?;
        if self.inner.is_cancelled() {
            return Err(RpcError::cancelled());
        }
        self.check_response_open()?;
        if payload.len() > self.inner.max_message_size {
            return Err(RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("response message too large"));
        }
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let len = payload.len();
                if self.inner.mode == CallMode::Unary {
                    // Serialize with finish_status so a concurrent STATUS
                    // cannot observe an empty unary buffer and drop the message.
                    let _guard = b.send_lock.lock().await;
                    self.check_response_open()?;
                    if self.inner.unary_response_buf.set(payload).is_err() {
                        return Err(RpcError::local_message(
                            StatusCode::InvalidArgument,
                            "unary response permits at most one message",
                        ));
                    }
                    trace::emit_response_decoded(&self.inner.span, self.inner.event_level, len);
                    return Ok(());
                }
                let _guard = b.send_lock.lock().await;
                self.check_response_open()?;
                let hdr_len = u32::try_from(len).map_err(|_| {
                    RpcError::local_message(StatusCode::Internal, "encode error: overflow")
                })?;
                let header = crate::proto::FrameHeader {
                    ty: crate::proto::FrameType::Message.as_u8(),
                    flags: 0,
                    len: hdr_len,
                }
                .encode();
                b.response
                    .send_encoded_frame(header, payload, false)
                    .await?;
                self.inner.messages_sent.fetch_add(1, Ordering::Relaxed);
                trace::emit_response_decoded(&self.inner.span, self.inner.event_level, len);
                Ok(())
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => {
                if self.inner.mode == CallMode::Unary
                    && self.inner.unary_message_sent.swap(true, Ordering::AcqRel)
                {
                    return Err(RpcError::local_message(
                        StatusCode::InvalidArgument,
                        "unary response permits at most one message",
                    ));
                }
                let len = payload.len();
                b.send_stream_frame(&self.inner, payload).await?;
                self.inner.messages_sent.fetch_add(1, Ordering::Relaxed);
                trace::emit_response_decoded(&self.inner.span, self.inner.event_level, len);
                Ok(())
            }
        }
    }

    async fn send_tcp_wire_batch(
        &self,
        response: &MuxStream,
        bytes: Bytes,
        count: usize,
    ) -> Result<(), RpcError> {
        self.check_response_open()?;
        let len = bytes.len();
        response.send_bytes_batched(bytes, false).await?;
        self.inner
            .messages_sent
            .fetch_add(count as u64, Ordering::Relaxed);
        if count > 0 {
            let per = len.checked_div(count).unwrap_or(0);
            for _ in 0..count {
                trace::emit_response_decoded(&self.inner.span, self.inner.event_level, per);
            }
        }
        Ok(())
    }

    /// Encode and send a batch of messages. TCP builds all stream frames in
    /// one contiguous buffer and writes them as one batch; IPC sends each
    /// message through the per-call sample channel with credit flow control.
    pub(crate) async fn send_messages_batch<M: Encode>(
        &self,
        msgs: impl IntoIterator<Item = M>,
    ) -> Result<(), RpcError> {
        self.check_deadline()?;
        if self.inner.is_cancelled() {
            return Err(RpcError::cancelled());
        }
        self.check_response_open()?;
        if self.inner.mode == CallMode::Unary {
            for msg in msgs {
                self.send_message(&msg).await?;
            }
            return Ok(());
        }
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let max = self.inner.max_message_size;
                let mut enc = crate::message::StreamBatchEncoder::new(max);
                let _guard = b.send_lock.lock().await;
                for msg in msgs {
                    if let Some((bytes, count)) = enc.push(&msg)? {
                        self.send_tcp_wire_batch(&b.response, bytes, count).await?;
                    }
                }
                if let Some((bytes, count)) = enc.finish() {
                    self.send_tcp_wire_batch(&b.response, bytes, count).await?;
                }
                Ok(())
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => {
                for msg in msgs {
                    let payload =
                        crate::message::encode_message(&msg, self.inner.max_message_size)?;
                    let len = payload.len();
                    b.send_stream_frame(&self.inner, Bytes::from(payload))
                        .await?;
                    self.inner.messages_sent.fetch_add(1, Ordering::Relaxed);
                    trace::emit_response_decoded(&self.inner.span, self.inner.event_level, len);
                }
                Ok(())
            }
        }
    }

    /// Send a batch of pre-encoded MESSAGE stream frames (see
    /// `ResponseSink::send_encoded_batch`).
    pub(crate) async fn send_encoded_stream_frames<I, F>(&self, frames: I) -> Result<(), RpcError>
    where
        I: IntoIterator<Item = F>,
        F: AsRef<[u8]>,
    {
        self.check_deadline()?;
        if self.inner.is_cancelled() {
            return Err(RpcError::cancelled());
        }
        self.check_response_open()?;
        if self.inner.mode == CallMode::Unary {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "send_encoded_batch is not supported for unary responses",
            ));
        }
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let max = self.inner.max_message_size;
                let _guard = b.send_lock.lock().await;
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
                        self.send_tcp_wire_batch(&b.response, bytes, count).await?;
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
                        self.send_tcp_wire_batch(&b.response, bytes, count).await?;
                        count = 0;
                    }
                }
                if count > 0 {
                    self.send_tcp_wire_batch(&b.response, Bytes::from(out), count)
                        .await?;
                }
                Ok(())
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => {
                for frame in frames {
                    let frame = frame.as_ref();
                    crate::message::validate_encoded_message_frame(
                        frame,
                        self.inner.max_message_size,
                    )?;
                    b.send_preencoded_frame(&self.inner, frame).await?;
                    self.inner.messages_sent.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }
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
    #[cfg_attr(
        not(feature = "ipc"),
        allow(unused_variables, unused_assignments, unused_mut)
    )]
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
        let is_tcp = matches!(&self.inner.backend, CallBackend::Tcp(_));
        let mut status_stack = [0u8; 640];
        let mut status_stack_len = 0usize;
        let mut encoded_payload_vec: Vec<u8> = Vec::new();
        let encoded_frame = if is_tcp {
            encode_status_frame_fallback(&mut status, self.inner.max_status_detail_size)
        } else {
            match status.encode_into_slice(self.inner.max_status_detail_size, &mut status_stack) {
                Ok(n) => {
                    status_stack_len = n;
                    Vec::new()
                }
                Err(_) => {
                    encoded_payload_vec = encode_status_payload_fallback(
                        &mut status,
                        self.inner.max_status_detail_size,
                    );
                    Vec::new()
                }
            }
        };
        let status_ok = status.code == StatusCode::Ok;
        let _ = self.inner.terminal.set((
            status.code,
            status.raw_code,
            if status.message.is_empty() {
                None
            } else {
                Some(status.message.clone())
            },
        ));
        let res = match &self.inner.backend {
            CallBackend::Tcp(b) => {
                let _guard = b.send_lock.lock().await;
                let status_bytes = Bytes::from(encoded_frame);
                let send_fut = async {
                    if self.inner.mode == CallMode::Unary {
                        if let Some(p) = self.inner.unary_response_buf.get().filter(|_| status_ok) {
                            if p.len() > 2048 {
                                let header = crate::message::encode_message_header(p.len())?;
                                b.response
                                    .send_bytes_parts(&[header, p.clone(), status_bytes], true)
                                    .await
                            } else {
                                let mut out = Vec::with_capacity(
                                    crate::proto::STREAM_FRAME_HEADER_LEN
                                        + p.len()
                                        + status_bytes.len(),
                                );
                                out.extend_from_slice(
                                    &crate::proto::FrameHeader {
                                        ty: crate::proto::FrameType::Message.as_u8(),
                                        flags: 0,
                                        len: p.len() as u32,
                                    }
                                    .encode(),
                                );
                                out.extend_from_slice(p);
                                out.extend_from_slice(&status_bytes);
                                b.response.send_bytes_batched(Bytes::from(out), true).await
                            }
                        } else {
                            b.response.send_bytes_batched(status_bytes, true).await
                        }
                    } else {
                        b.response
                            .send_two_frames_and_finish(None, Some(status_bytes), true)
                            .await
                    }
                };
                // Terminal error/deadline statuses must not block forever on
                // exhausted flow-control credit; normal OK responses honor the
                // call deadline (bounded) or peer backpressure when none exists.
                let deadline = if status_ok {
                    self.inner.deadline
                } else {
                    tokio::time::Instant::now().checked_add(std::time::Duration::from_millis(500))
                };
                let res = match deadline {
                    Some(limit) => {
                        tokio::pin!(send_fut);
                        tokio::select! {
                            biased;
                            r = &mut send_fut => r,
                            _ = async {
                                tokio::time::sleep_until(limit).await;
                            } => Err(RpcError::deadline_exceeded()),
                        }
                    }
                    None => send_fut.await,
                };
                if res.is_ok() {
                    self.inner.terminal_sent.store(true, Ordering::Release);
                }
                b.status_done.store(true, Ordering::Release);
                if res.is_ok()
                    && self.inner.mode == CallMode::Unary
                    && status_ok
                    && self.inner.unary_response_buf.get().is_some()
                {
                    self.inner.messages_sent.fetch_add(1, Ordering::Relaxed);
                }
                res
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => {
                // Retire the request reader before the terminal STATUS is
                // published so a cloned ServerCall from this call cannot race
                // the next call on a reused slot for its PREAMBLE.
                b.retire_request_reader();
                let payload: &[u8] = if !encoded_payload_vec.is_empty() {
                    &encoded_payload_vec
                } else {
                    &status_stack[..status_stack_len]
                };
                let sample_limit = b.sample_payload_limit();
                let capped_payload: Vec<u8>;
                let payload = if payload.len() <= sample_limit {
                    payload
                } else {
                    // Preserve code/message while dropping detail if the full
                    // STATUS payload cannot fit one IPC sample.
                    let minimal = Status::from_wire(status.raw_code, status.message.clone(), None);
                    capped_payload = minimal.encode(0).unwrap_or_else(|_| {
                        let mut raw = Vec::with_capacity(10);
                        raw.extend_from_slice(&(StatusCode::Internal.as_u32()).to_le_bytes());
                        raw.extend_from_slice(&0u16.to_le_bytes());
                        raw.extend_from_slice(&0u32.to_le_bytes());
                        raw
                    });
                    &capped_payload
                };
                let timeout =
                    tokio::time::Instant::now().checked_add(std::time::Duration::from_millis(1000));
                let finish = b.finish_status(&self.inner, payload);
                tokio::pin!(finish);
                let res = match timeout {
                    Some(limit) => tokio::select! {
                        biased;
                        r = &mut finish => r,
                        _ = async {
                            tokio::time::sleep_until(limit).await;
                        } => Err(RpcError::deadline_exceeded()),
                    },
                    None => finish.await,
                };
                if res.is_ok() {
                    self.inner.terminal_sent.store(true, Ordering::Release);
                }
                res
            }
        };
        if let Err(err) = &res {
            // Use the single centralized error -> reset-code mapping based on
            // the actual send failure, never the STATUS code being sent.
            let reset = crate::proto::reset_code_for_error(err);
            self.abort_response(reset).await;
        }
        res
    }

    pub(crate) fn terminal_sent_flag(&self) -> bool {
        self.inner.terminal_sent.load(Ordering::Acquire)
    }

    pub(crate) fn status_done_flag(&self) -> bool {
        self.inner.status_done.load(Ordering::Acquire)
    }

    pub(crate) fn terminal_status_info(&self) -> (StatusCode, u32, Option<String>) {
        match self.inner.terminal.get() {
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

    /// Stop accepting further request samples for this call (IPC terminal
    /// phase) while keeping the slot's control routing alive until cleanup.
    #[cfg_attr(not(feature = "ipc"), allow(dead_code))]
    pub(crate) fn retire_request_reader(&self) {
        #[cfg(feature = "ipc")]
        if let CallBackend::Ipc(b) = &self.inner.backend {
            b.retire_request_reader();
        }
    }

    pub(crate) async fn abort_response(&self, code: u32) {
        if self.inner.terminal_sent.load(Ordering::Acquire)
            || self.inner.abort_sent.swap(true, Ordering::AcqRel)
        {
            return;
        }
        match &self.inner.backend {
            CallBackend::Tcp(b) => {
                if !b.response.was_reset() && b.response.peer_reset_code().is_none() {
                    b.response.reset(code).await;
                }
            }
            #[cfg(feature = "ipc")]
            CallBackend::Ipc(b) => b.abort_response(code).await,
        }
    }
}
