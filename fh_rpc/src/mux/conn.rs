//! TCP multiplexing connection runtime: reader/writer tasks, logical streams,
//! credit flow control and reset handling (DESIGN 6.2, 6.9).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Notify};

use crate::cancel::CancelHandle;
use crate::config::MuxConfig;
use crate::error::{Origin, RpcError, StatusCode};
use crate::proto::{self, Frame, FrameHeader, FrameLimits, ProtoError, STATUS_FIXED_OVERHEAD};

use super::flow::RecvWindow;
use super::frame::{
    ConnectionPreface, MuxFrame, MuxFrameHeader, StreamKind, MAX_MUX_FRAME_PAYLOAD,
    MUX_FRAME_HEADER_LEN,
};

const OUTBOUND_CAPACITY: usize = 1024;
const COMPLETED_HISTORY: usize = 4096;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

enum OutboundFrames {
    Single(MuxFrame),
    Batch(Vec<MuxFrame>),
}

struct Outbound {
    frames: OutboundFrames,
    ack: Option<oneshot::Sender<Result<(), RpcError>>>,
}

impl Outbound {
    fn single(frame: MuxFrame, ack: Option<oneshot::Sender<Result<(), RpcError>>>) -> Self {
        Outbound {
            frames: OutboundFrames::Single(frame),
            ack,
        }
    }

    fn batch(frames: Vec<MuxFrame>, ack: Option<oneshot::Sender<Result<(), RpcError>>>) -> Self {
        Outbound {
            frames: OutboundFrames::Batch(frames),
            ack,
        }
    }
}

struct StreamState {
    kind: StreamKind,
    local_initiator: bool,
    local_fin: bool,
    remote_fin: bool,
    reset: Option<u32>,
    stop_sending: Option<u32>,
    recv_buf: VecDeque<Bytes>,
    recv_window: RecvWindow,
    send_credit_stream: u32,
    cancel: Option<CancelHandle>,
}

impl StreamState {
    fn terminal(&self) -> bool {
        self.reset.is_some() || (self.local_fin && self.remote_fin)
    }
}

/// Flush accumulated connection-level consumed credit when it reaches the
/// half-window threshold (or when forced on stream teardown). Returns the
/// increment to send in a connection `WINDOW_UPDATE`.
fn take_conn_credit_locked(st: &mut SharedState, force: bool) -> u32 {
    if st.conn_pending_credit == 0 {
        return 0;
    }
    let threshold = (st.local_conn_recv_window / 2).max(1);
    if !force && st.conn_pending_credit < threshold {
        return 0;
    }
    let inc = st.conn_pending_credit;
    st.conn_pending_credit = 0;
    st.conn_recv_available = st
        .conn_recv_available
        .saturating_add(inc)
        .min(st.local_conn_recv_window);
    inc
}

/// Mark a stream reset, discard any buffered receive data and return the
/// dropped bytes to the connection receive window. Also triggers the stream's
/// attached cancel handle.
fn abort_stream_locked(st: &mut SharedState, id: u64, code: u32, stop: bool) -> (u32, bool) {
    let mut buffered = 0u32;
    let mut newly = false;
    let cancel;
    {
        let Some(stream) = st.streams.get_mut(&id) else {
            return (0, false);
        };
        if stop && stream.stop_sending.is_none() {
            stream.stop_sending = Some(code);
        }
        if stream.reset.is_none() {
            stream.reset = Some(code);
            newly = true;
            buffered = stream.recv_window.buffered();
            stream.recv_window.discard();
            stream.recv_buf.clear();
            cancel = stream.cancel.take();
        } else {
            cancel = None;
        }
    }
    if newly {
        st.conn_recv_available = st
            .conn_recv_available
            .saturating_add(buffered)
            .min(st.local_conn_recv_window);
        let pending = take_conn_credit_locked(st, true);
        if let Some(h) = cancel {
            h.cancel();
        }
        return (buffered.saturating_add(pending), newly);
    }
    (0, false)
}

struct SharedState {
    closed: Option<RpcError>,
    streams: HashMap<u64, StreamState>,
    completed: HashMap<u64, ()>,
    completed_order: VecDeque<u64>,
    local_next_stream_id: u64,
    last_inbound_stream_id: u64,
    peer_max_incoming_streams: u32,
    local_max_incoming_streams: u32,
    peer_initial_stream_window: u32,
    conn_send_credit: u32,
    conn_recv_available: u32,
    conn_pending_credit: u32,
    local_conn_recv_window: u32,
    stream_recv_window: u32,
    max_mux_frame_payload: usize,
    goaway_last_accepted: Option<u64>,
    sent_goaway_last: Option<u64>,
    pending_pings: u32,
}

struct MuxConn {
    state: Mutex<SharedState>,
    notify: Notify,
    close_notify: Notify,
    pong_notify: Notify,
    write_tx: mpsc::Sender<Outbound>,
    open_lock: tokio::sync::Mutex<()>,
    is_client: bool,
}

impl MuxConn {
    fn is_closed(&self) -> bool {
        lock(&self.state).closed.is_some()
    }

    fn closed_error(&self) -> Option<RpcError> {
        lock(&self.state).closed.clone()
    }

    fn close_with(&self, err: RpcError) {
        let handles: Vec<CancelHandle>;
        {
            let mut st = lock(&self.state);
            if st.closed.is_some() {
                return;
            }
            st.closed = Some(err);
            handles = st
                .streams
                .values_mut()
                .filter_map(|s| s.cancel.take())
                .collect();
        }
        for h in handles {
            h.cancel();
        }
        self.notify.notify_waiters();
        self.close_notify.notify_waiters();
    }

    fn record_completed(st: &mut SharedState, id: u64) {
        if st.completed.insert(id, ()).is_none() {
            st.completed_order.push_back(id);
            while st.completed_order.len() > COMPLETED_HISTORY {
                if let Some(old) = st.completed_order.pop_front() {
                    st.completed.remove(&old);
                }
            }
        }
    }

    async fn enqueue_control(&self, frame: MuxFrame) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        self.write_tx
            .send(Outbound::single(frame, None))
            .await
            .map_err(|_| {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("mux writer closed")
            })
    }

    fn enqueue_control_sync(&self, frame: MuxFrame) {
        if self.is_closed() {
            return;
        }
        match self.write_tx.try_reserve() {
            Ok(permit) => permit.send(Outbound::single(frame, None)),
            Err(tokio::sync::mpsc::error::TrySendError::Full(())) => {
                // Fall back to a spawned task so no frame is silently lost.
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let tx = self.write_tx.clone();
                    handle.spawn(async move {
                        let _ = tx.send(Outbound::single(frame, None)).await;
                    });
                }
            }
            Err(_) => {}
        }
    }

    async fn send_frame_ack(&self, frame: MuxFrame) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let (tx, rx) = oneshot::channel();
        self.write_tx
            .send(Outbound::single(frame, Some(tx)))
            .await
            .map_err(|_| {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("mux writer closed")
            })?;
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer dropped frame")),
        }
    }

    async fn send_frames_ack(&self, frames: Vec<MuxFrame>) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let (tx, rx) = oneshot::channel();
        self.write_tx
            .send(Outbound::batch(frames, Some(tx)))
            .await
            .map_err(|_| {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("mux writer closed")
            })?;
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer dropped frame")),
        }
    }

    fn remove_failed_stream(&self, id: u64) {
        let mut st = lock(&self.state);
        st.streams.remove(&id);
        Self::record_completed(&mut st, id);
    }

    async fn send_ping(&self) -> Result<(), RpcError> {
        {
            let mut st = lock(&self.state);
            if let Some(err) = &st.closed {
                return Err(err.clone());
            }
            if st.pending_pings >= 2 {
                drop(st);
                self.close_with(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("too many unanswered PING frames"),
                );
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("too many unanswered PING frames"));
            }
            st.pending_pings += 1;
        }
        self.enqueue_control(MuxFrame::Ping).await
    }

    fn goaway(&self, last_accepted: u64) {
        {
            let mut st = lock(&self.state);
            st.sent_goaway_last = Some(last_accepted);
        }
        self.enqueue_control_sync(MuxFrame::GoAway {
            last_accepted_stream_id: last_accepted,
        });
    }

    fn last_inbound_stream_id(&self) -> u64 {
        lock(&self.state).last_inbound_stream_id
    }
}

fn allocate_stream(conn: &MuxConn, kind: StreamKind) -> Result<u64, RpcError> {
    let mut st = lock(&conn.state);
    if let Some(err) = &st.closed {
        return Err(err.clone());
    }
    let active_outgoing = st
        .streams
        .values()
        .filter(|s| s.local_initiator && !s.terminal())
        .count() as u32;
    if active_outgoing >= st.peer_max_incoming_streams {
        return Err(
            RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                .with_message("peer incoming stream limit reached"),
        );
    }
    let base = if conn.is_client { 2 } else { 3 };
    let mut candidate = st.local_next_stream_id;
    if candidate == 0 || candidate % 2 != base % 2 {
        candidate = base;
    }
    let start = candidate;
    let mut chosen = None;
    loop {
        if candidate != 0
            && !st.streams.contains_key(&candidate)
            && !st.completed.contains_key(&candidate)
        {
            chosen = Some(candidate);
            break;
        }
        candidate = if candidate >= u64::MAX - 2 {
            base
        } else {
            candidate + 2
        };
        if candidate == start {
            break;
        }
    }
    let Some(chosen) = chosen else {
        return Err(
            RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                .with_message("no stream ids available"),
        );
    };
    if let Some(last) = st.goaway_last_accepted {
        if chosen > last {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("peer sent GOAWAY; new streams refused"));
        }
    }
    if let Some(sent) = st.sent_goaway_last {
        if chosen > sent {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("GOAWAY sent; new streams refused"));
        }
    }
    st.local_next_stream_id = if chosen >= u64::MAX - 2 {
        base
    } else {
        chosen + 2
    };
    let stream_window = st.peer_initial_stream_window;
    let stream_recv_window = st.stream_recv_window;
    st.streams.insert(
        chosen,
        StreamState {
            kind,
            local_initiator: true,
            local_fin: false,
            remote_fin: false,
            reset: None,
            stop_sending: None,
            recv_buf: VecDeque::new(),
            recv_window: RecvWindow::new(stream_recv_window),
            send_credit_stream: stream_window,
            cancel: None,
        },
    );
    Ok(chosen)
}

/// Clonable handle to a multiplexed TCP connection.
#[derive(Clone)]
pub struct MuxConnection {
    inner: Arc<MuxConn>,
}

impl MuxConnection {
    /// Start a multiplexed connection after the preface handshake completed.
    pub(crate) fn start(
        stream: TcpStream,
        local: &MuxConfig,
        peer: &ConnectionPreface,
        is_client: bool,
        incoming_tx: mpsc::Sender<Arc<MuxStream>>,
        keepalive: bool,
    ) -> MuxConnection {
        let (read_half, write_half) = stream.into_split();
        let (write_tx, write_rx) = mpsc::channel(OUTBOUND_CAPACITY);
        let initial_next = if is_client { 2 } else { 3 };
        let inner = Arc::new(MuxConn {
            state: Mutex::new(SharedState {
                closed: None,
                streams: HashMap::new(),
                completed: HashMap::new(),
                completed_order: VecDeque::new(),
                local_next_stream_id: initial_next,
                last_inbound_stream_id: 0,
                peer_max_incoming_streams: peer.max_incoming_streams,
                local_max_incoming_streams: local.max_incoming_streams,
                peer_initial_stream_window: peer.initial_stream_window,
                conn_send_credit: peer.initial_conn_window,
                conn_recv_available: local.conn_recv_window,
                conn_pending_credit: 0,
                local_conn_recv_window: local.conn_recv_window,
                stream_recv_window: local.stream_recv_window,
                max_mux_frame_payload: local.max_mux_frame_payload.max(1) as usize,
                goaway_last_accepted: None,
                sent_goaway_last: None,
                pending_pings: 0,
            }),
            notify: Notify::new(),
            close_notify: Notify::new(),
            pong_notify: Notify::new(),
            write_tx,
            open_lock: tokio::sync::Mutex::new(()),
            is_client,
        });
        let write_timeout = local.write_timeout;
        let reader_conn = Arc::clone(&inner);
        tokio::spawn(async move {
            reader_task(read_half, reader_conn, incoming_tx).await;
        });
        let writer_conn = Arc::clone(&inner);
        tokio::spawn(async move {
            writer_task(write_half, write_rx, writer_conn, write_timeout).await;
        });
        if keepalive {
            if let Some(interval) = local.keepalive_interval {
                let conn = Arc::clone(&inner);
                let timeout = local.keepalive_timeout;
                tokio::spawn(async move {
                    keepalive_task(conn, interval, timeout).await;
                });
            }
        }
        MuxConnection { inner }
    }

    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Wait until the connection closes and return the closing error.
    pub async fn closed(&self) -> RpcError {
        loop {
            let notified = self.inner.close_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(err) = self.inner.closed_error() {
                return err;
            }
            notified.await;
        }
    }

    pub fn close(&self, err: RpcError) {
        self.inner.close_with(err);
    }

    /// Open a new locally initiated logical stream.
    pub async fn open_stream(&self, kind: StreamKind) -> Result<Arc<MuxStream>, RpcError> {
        let _open_guard = self.inner.open_lock.lock().await;
        let id = allocate_stream(&self.inner, kind)?;
        if let Err(err) = self
            .inner
            .enqueue_control(MuxFrame::StreamOpen {
                stream_id: id,
                kind,
            })
            .await
        {
            self.inner.remove_failed_stream(id);
            return Err(err);
        }
        Ok(Arc::new(MuxStream {
            conn: self.clone(),
            id,
            kind,
            local_initiator: true,
            assembler: tokio::sync::Mutex::new(FrameAssembler::default()),
            released: AtomicBool::new(false),
        }))
    }

    /// Open a stream and send an initial batch of stream frames (and optional
    /// FIN) in a single writer transaction. Falls back to sequential sends when
    /// the payload does not fit in the current stream/connection window.
    pub async fn open_stream_with_frames(
        &self,
        kind: StreamKind,
        payload_frames: Vec<Bytes>,
        finish: bool,
    ) -> Result<Arc<MuxStream>, RpcError> {
        let _open_guard = self.inner.open_lock.lock().await;
        let id = allocate_stream(&self.inner, kind)?;
        let stream = Arc::new(MuxStream {
            conn: self.clone(),
            id,
            kind,
            local_initiator: true,
            assembler: tokio::sync::Mutex::new(FrameAssembler::default()),
            released: AtomicBool::new(false),
        });
        let total: usize = payload_frames
            .iter()
            .fold(0usize, |acc, b| acc.saturating_add(b.len()));
        let fits = {
            let mut st = lock(&self.inner.state);
            if let Some(err) = st.closed.clone() {
                drop(st);
                self.inner.remove_failed_stream(id);
                return Err(err);
            }
            let conn_credit = st.conn_send_credit;
            let stream_credit = st.streams.get(&id).map(|s| s.send_credit_stream);
            let Some(stream_credit) = stream_credit else {
                return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("stream vanished during open"));
            };
            if total <= stream_credit.min(conn_credit) as usize {
                if let Some(stream_state) = st.streams.get_mut(&id) {
                    stream_state.send_credit_stream -= total as u32;
                    if finish {
                        stream_state.local_fin = true;
                    }
                }
                st.conn_send_credit -= total as u32;
                true
            } else {
                false
            }
        };
        if fits {
            let chunk_limit = lock(&self.inner.state).max_mux_frame_payload.max(1);
            let mut frames = Vec::with_capacity(payload_frames.len() + 2);
            frames.push(MuxFrame::StreamOpen {
                stream_id: id,
                kind,
            });
            for payload in payload_frames {
                let mut off = 0usize;
                while off < payload.len() {
                    let end = (off + chunk_limit).min(payload.len());
                    frames.push(MuxFrame::StreamData {
                        stream_id: id,
                        data: payload.slice(off..end),
                    });
                    off = end;
                }
            }
            if finish {
                frames.push(MuxFrame::StreamFin { stream_id: id });
            }
            if let Err(err) = self.inner.send_frames_ack(frames).await {
                self.inner.remove_failed_stream(id);
                return Err(err);
            }
            return Ok(stream);
        }
        if let Err(err) = self
            .inner
            .send_frame_ack(MuxFrame::StreamOpen {
                stream_id: id,
                kind,
            })
            .await
        {
            self.inner.remove_failed_stream(id);
            return Err(err);
        }
        for payload in payload_frames {
            stream.send_bytes(payload).await?;
        }
        if finish {
            stream.finish().await?;
        }
        Ok(stream)
    }

    /// Send a PING frame (used by keepalive and tests).
    pub async fn send_ping(&self) -> Result<(), RpcError> {
        self.inner.send_ping().await
    }

    /// Announce that no new streams above `last_accepted` will be accepted.
    pub fn send_goaway(&self, last_accepted: u64) {
        self.inner.goaway(last_accepted);
    }

    pub fn last_inbound_stream_id(&self) -> u64 {
        self.inner.last_inbound_stream_id()
    }

    /// Wait until a PONG is received or timeout elapses (internal keepalive).
    #[allow(dead_code)]
    async fn wait_pong(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.inner.pong_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if lock(&self.inner.state).pending_pings == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return false;
            }
        }
    }
}

impl std::fmt::Debug for MuxConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MuxConnection")
            .field("client", &self.inner.is_client)
            .field("closed", &self.inner.is_closed())
            .finish()
    }
}

#[derive(Default)]
struct FrameAssembler {
    chunks: VecDeque<Bytes>,
    queued: usize,
    header: Option<FrameHeader>,
    eof: bool,
}

impl FrameAssembler {
    fn push(&mut self, chunk: Bytes) {
        if !chunk.is_empty() {
            self.queued += chunk.len();
            self.chunks.push_back(chunk);
        }
    }

    fn take(&mut self, n: usize) -> Option<Bytes> {
        if n == 0 {
            return Some(Bytes::new());
        }
        if self.queued < n {
            return None;
        }
        self.queued -= n;
        let first_len = self.chunks.front().map_or(0, |b| b.len());
        if first_len == n {
            return self.chunks.pop_front();
        }
        if first_len > n {
            let mut front = self.chunks.pop_front()?;
            let head = front.split_to(n);
            if !front.is_empty() {
                self.chunks.push_front(front);
            }
            return Some(head);
        }
        let mut buf = BytesMut::with_capacity(n);
        let mut remaining = n;
        while remaining > 0 {
            let Some(mut front) = self.chunks.pop_front() else {
                break;
            };
            if front.len() <= remaining {
                remaining -= front.len();
                buf.extend_from_slice(&front);
            } else {
                let head = front.split_to(remaining);
                remaining = 0;
                buf.extend_from_slice(&head);
                if !front.is_empty() {
                    self.chunks.push_front(front);
                }
            }
        }
        if remaining == 0 {
            Some(buf.freeze())
        } else {
            None
        }
    }
}

/// One logical stream within a [`MuxConnection`].
pub struct MuxStream {
    conn: MuxConnection,
    id: u64,
    kind: StreamKind,
    local_initiator: bool,
    assembler: tokio::sync::Mutex<FrameAssembler>,
    released: AtomicBool,
}

impl std::fmt::Debug for MuxStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MuxStream")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .field("local_initiator", &self.local_initiator)
            .finish()
    }
}

impl MuxStream {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn kind(&self) -> StreamKind {
        self.kind
    }

    pub fn is_local_initiator(&self) -> bool {
        self.local_initiator
    }

    pub fn connection(&self) -> &MuxConnection {
        &self.conn
    }

    /// Reset error code if this stream was reset/stopped, if any.
    pub fn reset_code(&self) -> Option<u32> {
        let st = lock(&self.conn.inner.state);
        st.streams
            .get(&self.id)
            .and_then(|s| s.reset.or(s.stop_sending))
    }

    /// Whether the remote side has half-closed its send direction.
    pub fn is_remote_finished(&self) -> bool {
        let st = lock(&self.conn.inner.state);
        st.streams
            .get(&self.id)
            .map(|s| s.remote_fin)
            .unwrap_or(true)
    }

    pub fn attach_cancel(&self, handle: CancelHandle) {
        let mut st = lock(&self.conn.inner.state);
        let closed = st.closed.is_some();
        let mut cancel_now = closed;
        if !closed {
            if let Some(stream) = st.streams.get_mut(&self.id) {
                if stream.reset.is_some() {
                    cancel_now = true;
                } else {
                    stream.cancel = Some(handle.clone());
                }
            } else {
                cancel_now = true;
            }
        }
        if cancel_now {
            handle.cancel();
        }
    }

    /// Send bytes on this logical stream, honoring stream and connection
    /// window credit and waiting for the socket write to complete per frame.
    pub async fn send_bytes(&self, data: Bytes) -> Result<(), RpcError> {
        if data.is_empty() {
            return Ok(());
        }
        let mut offset = 0usize;
        while offset < data.len() {
            let chunk_len;
            loop {
                let notified = self.conn.inner.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let outcome: Result<Option<usize>, RpcError> = {
                    let mut st = lock(&self.conn.inner.state);
                    if let Some(err) = &st.closed {
                        Err(err.clone())
                    } else if let Some(stream) = st.streams.get(&self.id) {
                        if let Some(code) = stream.reset {
                            Err(RpcError::from_reset_code(code))
                        } else if let Some(code) = stream.stop_sending {
                            Err(RpcError::from_reset_code(code))
                        } else if stream.local_fin {
                            Err(RpcError::new(StatusCode::Internal, Origin::Local)
                                .with_message("send after FIN on logical stream"))
                        } else {
                            let want = (data.len() - offset).min(st.max_mux_frame_payload);
                            let avail = stream.send_credit_stream.min(st.conn_send_credit) as usize;
                            if avail > 0 {
                                let n = want.min(avail);
                                if let Some(stream) = st.streams.get_mut(&self.id) {
                                    stream.send_credit_stream -= n as u32;
                                }
                                st.conn_send_credit -= n as u32;
                                Ok(Some(n))
                            } else {
                                Ok(None)
                            }
                        }
                    } else {
                        Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                            .with_message("stream no longer exists"))
                    }
                };
                match outcome {
                    Ok(Some(n)) => {
                        chunk_len = n;
                        break;
                    }
                    Ok(None) => notified.await,
                    Err(e) => return Err(e),
                }
            }
            let mut guard = CreditGuard {
                conn: self.conn.inner.clone(),
                stream_id: self.id,
                stream_credit: chunk_len as u32,
                conn_credit: chunk_len as u32,
                committed: false,
            };
            let frame = MuxFrame::StreamData {
                stream_id: self.id,
                data: data.slice(offset..offset + chunk_len),
            };
            match self.conn.inner.send_frame_ack(frame).await {
                Ok(()) => {
                    guard.committed = true;
                    offset += chunk_len;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub async fn send_data(&self, data: &[u8]) -> Result<(), RpcError> {
        self.send_bytes(Bytes::copy_from_slice(data)).await
    }

    /// Send a batch of complete stream frames (and optional FIN) in one writer
    /// transaction when the connection/stream window allows it; otherwise
    /// falls back to sequential credit-aware sends.
    pub async fn send_frames_and_finish(
        &self,
        payload_frames: Vec<Bytes>,
        finish: bool,
    ) -> Result<(), RpcError> {
        let total: usize = payload_frames
            .iter()
            .fold(0usize, |acc, b| acc.saturating_add(b.len()));
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let fits = {
            let mut st = lock(&self.conn.inner.state);
            if let Some(err) = st.closed.clone() {
                return Err(err);
            }
            let conn_credit = st.conn_send_credit;
            let Some(stream) = st.streams.get(&self.id) else {
                return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("stream no longer exists"));
            };
            if let Some(code) = stream.reset.or(stream.stop_sending) {
                return Err(RpcError::from_reset_code(code));
            }
            if stream.local_fin {
                return Err(RpcError::new(StatusCode::Internal, Origin::Local)
                    .with_message("send after FIN on logical stream"));
            }
            let stream_credit = stream.send_credit_stream;
            if total <= stream_credit.min(conn_credit) as usize {
                if let Some(stream) = st.streams.get_mut(&self.id) {
                    stream.send_credit_stream -= total as u32;
                    if finish {
                        stream.local_fin = true;
                    }
                }
                st.conn_send_credit -= total as u32;
                true
            } else {
                false
            }
        };
        if !fits {
            for frame in payload_frames {
                self.send_bytes(frame).await?;
            }
            if finish {
                self.finish().await?;
            }
            return Ok(());
        }
        let mut frames = Vec::with_capacity(payload_frames.len() + 1);
        for payload in payload_frames {
            let mut off = 0usize;
            while off < payload.len() {
                let end = (off + chunk_limit).min(payload.len());
                frames.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: payload.slice(off..end),
                });
                off = end;
            }
        }
        if finish {
            frames.push(MuxFrame::StreamFin { stream_id: self.id });
        }
        if frames.is_empty() {
            return Ok(());
        }
        self.conn.inner.send_frames_ack(frames).await
    }

    /// Send a `STREAM_FIN` frame (half-close send direction).
    pub async fn finish(&self) -> Result<(), RpcError> {
        {
            let mut st = lock(&self.conn.inner.state);
            if let Some(err) = &st.closed {
                return Err(err.clone());
            }
            let Some(stream) = st.streams.get_mut(&self.id) else {
                return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("stream no longer exists"));
            };
            if let Some(code) = stream.reset {
                return Err(RpcError::from_reset_code(code));
            }
            if stream.local_fin {
                return Ok(());
            }
            stream.local_fin = true;
        }
        self.conn
            .inner
            .send_frame_ack(MuxFrame::StreamFin { stream_id: self.id })
            .await
    }

    /// Send `STREAM_RESET(code)` and discard local receive state, returning
    /// connection credit for any dropped buffered bytes.
    pub async fn reset(&self, code: u32) {
        let buffered = {
            let mut st = lock(&self.conn.inner.state);
            abort_stream_locked(&mut st, self.id, code, false).0
        };
        self.conn.inner.notify.notify_waiters();
        let _ = self
            .conn
            .inner
            .enqueue_control(MuxFrame::StreamReset {
                stream_id: self.id,
                error_code: code,
            })
            .await;
        if buffered > 0 {
            let _ = self
                .conn
                .inner
                .enqueue_control(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                })
                .await;
        }
    }

    /// Send `STOP_SENDING(code)` and stop receiving on this stream.
    pub async fn stop_sending(&self, code: u32) {
        let buffered = {
            let mut st = lock(&self.conn.inner.state);
            abort_stream_locked(&mut st, self.id, code, true).0
        };
        self.conn.inner.notify.notify_waiters();
        let _ = self
            .conn
            .inner
            .enqueue_control(MuxFrame::StopSending {
                stream_id: self.id,
                error_code: code,
            })
            .await;
        if buffered > 0 {
            let _ = self
                .conn
                .inner
                .enqueue_control(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                })
                .await;
        }
    }

    /// Read the next stream frame (`PREAMBLE`/`MESSAGE`/`STATUS`), reassembling
    /// frames split across `STREAM_DATA` chunks. Returns `Ok(None)` on clean
    /// end of stream.
    pub async fn read_frame(&self, limits: &FrameLimits) -> Result<Option<Frame>, RpcError> {
        let mut asm = self.assembler.lock().await;
        loop {
            if asm.header.is_none() {
                loop {
                    if asm.queued >= FrameHeader::LEN {
                        break;
                    }
                    if asm.eof {
                        if asm.queued == 0 {
                            return Ok(None);
                        }
                        return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                            .with_message("truncated stream frame header"));
                    }
                    match self.recv_raw_chunk().await? {
                        Some(chunk) => asm.push(chunk),
                        None => asm.eof = true,
                    }
                }
                let hbytes = asm.take(FrameHeader::LEN).ok_or_else(|| {
                    RpcError::new(StatusCode::Internal, Origin::Transport)
                        .with_message("truncated stream frame header")
                })?;
                let header = FrameHeader::decode(&hbytes).map_err(proto_to_rpc)?;
                header.validate(limits).map_err(proto_to_rpc)?;
                asm.header = Some(header);
            }
            let header = asm.header;
            let Some(header) = header else {
                continue;
            };
            let len = header.len as usize;
            loop {
                if asm.queued >= len {
                    break;
                }
                if asm.eof {
                    return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                        .with_message("truncated stream frame payload"));
                }
                match self.recv_raw_chunk().await? {
                    Some(chunk) => asm.push(chunk),
                    None => asm.eof = true,
                }
            }
            let payload = asm.take(len).unwrap_or_default();
            asm.header = None;
            return Ok(Some(Frame {
                ty: header.ty,
                flags: header.flags,
                payload,
            }));
        }
    }

    async fn recv_raw_chunk(&self) -> Result<Option<Bytes>, RpcError> {
        loop {
            let notified = self.conn.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            enum Popped {
                None,
                Finished,
                Reset(u32),
                Closed(RpcError),
                Missing,
                Chunk {
                    chunk: Bytes,
                    len: u32,
                    stream_update: Option<u32>,
                },
            }
            let popped: Option<(Bytes, u32, Option<u32>)> = {
                let mut st = lock(&self.conn.inner.state);
                // Drain frames that were already received before surfacing a
                // connection-close error, so an orderly close after the final
                // response frame cannot race ahead of buffered data.
                let closed_err = st.closed.clone();
                let outcome = if let Some(stream) = st.streams.get_mut(&self.id) {
                    if let Some(code) = stream.reset {
                        Popped::Reset(code)
                    } else if let Some(chunk) = stream.recv_buf.pop_front() {
                        let len = chunk.len();
                        stream.recv_window.on_consumed(len as u32);
                        let stream_update = stream.recv_window.take_update(false);
                        Popped::Chunk {
                            chunk,
                            len: len as u32,
                            stream_update,
                        }
                    } else if stream.remote_fin {
                        Popped::Finished
                    } else if let Some(err) = closed_err {
                        Popped::Closed(err)
                    } else {
                        Popped::None
                    }
                } else if st.completed.contains_key(&self.id) {
                    Popped::Finished
                } else if let Some(err) = closed_err {
                    Popped::Closed(err)
                } else {
                    Popped::Missing
                };
                match outcome {
                    Popped::None => None,
                    Popped::Finished => return Ok(None),
                    Popped::Reset(code) => return Err(RpcError::from_reset_code(code)),
                    Popped::Closed(err) => return Err(err),
                    Popped::Missing => {
                        return Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                            .with_message("stream closed"));
                    }
                    Popped::Chunk {
                        chunk,
                        len,
                        stream_update,
                    } => {
                        st.conn_pending_credit = st.conn_pending_credit.saturating_add(len);
                        let conn_update = take_conn_credit_locked(&mut st, false);
                        Some((chunk, conn_update, stream_update))
                    }
                }
            };
            if let Some((chunk, conn_update, stream_update)) = popped {
                // Return connection credit in half-window batches and stream
                // credit once the stream half-window threshold is crossed.
                if conn_update > 0 {
                    let _ = self
                        .conn
                        .inner
                        .enqueue_control(MuxFrame::WindowUpdate {
                            stream_id: 0,
                            increment: conn_update,
                        })
                        .await;
                }
                if let Some(inc) = stream_update {
                    let _ = self
                        .conn
                        .inner
                        .enqueue_control(MuxFrame::WindowUpdate {
                            stream_id: self.id,
                            increment: inc,
                        })
                        .await;
                }
                return Ok(Some(chunk));
            }
            notified.await;
        }
    }

    /// Release stream state after normal completion. Safe to call multiple
    /// times; returns buffered connection credit if any data was unread.
    pub async fn release(&self) {
        if self.released.swap(true, Ordering::AcqRel) {
            return;
        }
        let buffered = {
            let mut st = lock(&self.conn.inner.state);
            let mut buffered = 0u32;
            if let Some(stream) = st.streams.remove(&self.id) {
                buffered = stream.recv_window.buffered();
                let mut stream = stream;
                stream.recv_window.discard();
                stream.recv_buf.clear();
                st.conn_recv_available = st
                    .conn_recv_available
                    .saturating_add(buffered)
                    .min(st.local_conn_recv_window);
            }
            buffered = buffered.saturating_add(take_conn_credit_locked(&mut st, true));
            MuxConn::record_completed(&mut st, self.id);
            buffered
        };
        self.conn.inner.notify.notify_waiters();
        if buffered > 0 {
            let _ = self
                .conn
                .inner
                .enqueue_control(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                })
                .await;
        }
    }

    /// Best-effort synchronous cancellation for Drop paths (sends
    /// STREAM_RESET, plus STOP_SENDING for bidirectional streams).
    pub fn cancel_sync(&self, code: u32) {
        self.cancel_direction_sync(code, true);
        if self.kind == StreamKind::Bidi {
            self.conn.inner.enqueue_control_sync(MuxFrame::StopSending {
                stream_id: self.id,
                error_code: code,
            });
        }
    }

    /// Cancel one direction synchronously: either sends STREAM_RESET or
    /// STOP_SENDING. Marks the stream reset locally and returns buffered
    /// connection credit.
    pub fn cancel_direction_sync(&self, code: u32, send_reset: bool) {
        let buffered = {
            let mut st = lock(&self.conn.inner.state);
            abort_stream_locked(&mut st, self.id, code, !send_reset).0
        };
        self.conn.inner.notify.notify_waiters();
        if send_reset {
            self.conn.inner.enqueue_control_sync(MuxFrame::StreamReset {
                stream_id: self.id,
                error_code: code,
            });
        } else {
            self.conn.inner.enqueue_control_sync(MuxFrame::StopSending {
                stream_id: self.id,
                error_code: code,
            });
        }
        if buffered > 0 {
            self.conn
                .inner
                .enqueue_control_sync(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                });
        }
    }

    /// Best-effort STOP_SENDING frame without altering local stream state
    /// (used when cancellation also requires a reset frame).
    pub fn send_stop_sending_sync(&self, code: u32) {
        self.conn.inner.enqueue_control_sync(MuxFrame::StopSending {
            stream_id: self.id,
            error_code: code,
        });
    }
}

impl Drop for MuxStream {
    fn drop(&mut self) {
        if self.released.load(Ordering::Acquire) {
            return;
        }
        let released = self.released.swap(true, Ordering::AcqRel);
        let mut send_reset = false;
        let mut buffered = 0u32;
        {
            let mut st = lock(&self.conn.inner.state);
            if st.closed.is_some() {
                if let Some(stream) = st.streams.remove(&self.id) {
                    let mut stream = stream;
                    stream.recv_window.discard();
                    stream.recv_buf.clear();
                }
                MuxConn::record_completed(&mut st, self.id);
                return;
            }
            if let Some(stream) = st.streams.remove(&self.id) {
                buffered = stream.recv_window.buffered();
                let mut stream = stream;
                send_reset = !released && !stream.terminal();
                if send_reset {
                    stream.reset = Some(proto::reset_code::CANCELLED);
                }
                stream.recv_window.discard();
                stream.recv_buf.clear();
                st.conn_recv_available = st
                    .conn_recv_available
                    .saturating_add(buffered)
                    .min(st.local_conn_recv_window);
                if let Some(h) = stream.cancel.take() {
                    h.cancel();
                }
            }
            buffered = buffered.saturating_add(take_conn_credit_locked(&mut st, true));
            MuxConn::record_completed(&mut st, self.id);
        }
        self.conn.inner.notify.notify_waiters();
        if send_reset {
            self.conn.inner.enqueue_control_sync(MuxFrame::StreamReset {
                stream_id: self.id,
                error_code: proto::reset_code::CANCELLED,
            });
            if self.kind == StreamKind::Bidi {
                self.conn.inner.enqueue_control_sync(MuxFrame::StopSending {
                    stream_id: self.id,
                    error_code: proto::reset_code::CANCELLED,
                });
            }
        }
        if buffered > 0 {
            self.conn
                .inner
                .enqueue_control_sync(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                });
        }
    }
}

struct CreditGuard {
    conn: Arc<MuxConn>,
    stream_id: u64,
    stream_credit: u32,
    conn_credit: u32,
    committed: bool,
}

impl Drop for CreditGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut st = lock(&self.conn.state);
        if st.closed.is_some() {
            return;
        }
        if let Some(stream) = st.streams.get_mut(&self.stream_id) {
            if stream.reset.is_none() {
                stream.send_credit_stream =
                    stream.send_credit_stream.saturating_add(self.stream_credit);
                st.conn_send_credit = st.conn_send_credit.saturating_add(self.conn_credit);
            }
        }
        drop(st);
        self.conn.notify.notify_waiters();
    }
}

fn proto_to_rpc(err: ProtoError) -> RpcError {
    match err {
        ProtoError::TooLarge { .. } => {
            RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                .with_message("stream frame exceeds configured size limit")
        }
        other => RpcError::new(StatusCode::Internal, Origin::Transport)
            .with_message(format!("stream protocol error: {other}")),
    }
}

fn mux_error_message(err: super::MuxError) -> String {
    format!("mux protocol error: {err}")
}

fn protocol_error(msg: impl Into<String>) -> RpcError {
    RpcError::new(StatusCode::Unavailable, Origin::Transport)
        .with_message(format!("connection protocol error: {}", msg.into()))
}

async fn read_with_close<R: AsyncRead + Unpin>(
    conn: &MuxConn,
    read: &mut R,
    buf: &mut [u8],
) -> Result<(), Option<RpcError>> {
    let notified = conn.close_notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if let Some(err) = conn.closed_error() {
        return Err(Some(err));
    }
    tokio::select! {
        biased;
        _ = &mut notified => {
            if let Some(err) = conn.closed_error() {
                Err(Some(err))
            } else {
                Err(None)
            }
        }
        res = read.read_exact(buf) => match res {
            Ok(_) => Ok(()),
            Err(_) => Err(Some(RpcError::new(
                StatusCode::Unavailable,
                Origin::Transport,
            ).with_message("connection closed by peer"))),
        },
    }
}

async fn reader_task(
    read_half: OwnedReadHalf,
    conn: Arc<MuxConn>,
    incoming_tx: mpsc::Sender<Arc<MuxStream>>,
) {
    let mut read = BufReader::with_capacity(16 * 1024, read_half);
    loop {
        if conn.is_closed() {
            break;
        }
        let mut header_bytes = [0u8; MUX_FRAME_HEADER_LEN];
        match read_with_close(&conn, &mut read, &mut header_bytes).await {
            Ok(()) => {}
            Err(Some(err)) => {
                conn.close_with(err);
                break;
            }
            Err(None) => break,
        }
        let header = match MuxFrameHeader::decode(&header_bytes) {
            Ok(h) => h,
            Err(_) => {
                conn.close_with(protocol_error("invalid mux frame header"));
                break;
            }
        };
        if let Err(e) = header.validate() {
            conn.close_with(protocol_error(mux_error_message(e)));
            let _ = conn
                .enqueue_control(MuxFrame::GoAway {
                    last_accepted_stream_id: conn.last_inbound_stream_id(),
                })
                .await;
            break;
        }
        let payload_len = header.payload_len as usize;
        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            match read_with_close(&conn, &mut read, &mut payload).await {
                Ok(()) => {}
                Err(Some(err)) => {
                    conn.close_with(err);
                    break;
                }
                Err(None) => break,
            }
        }
        let payload = Bytes::from(payload);
        let frame = match MuxFrame::decode_owned(&header, payload) {
            Ok(f) => f,
            Err(e) => {
                conn.close_with(protocol_error(mux_error_message(e)));
                let _ = conn
                    .enqueue_control(MuxFrame::GoAway {
                        last_accepted_stream_id: conn.last_inbound_stream_id(),
                    })
                    .await;
                break;
            }
        };
        if let Err(err) = handle_inbound_frame(&conn, frame, &incoming_tx).await {
            conn.close_with(err);
            let _ = conn
                .enqueue_control(MuxFrame::GoAway {
                    last_accepted_stream_id: conn.last_inbound_stream_id(),
                })
                .await;
            break;
        }
    }
}

async fn handle_inbound_frame(
    conn: &Arc<MuxConn>,
    frame: MuxFrame,
    incoming_tx: &mpsc::Sender<Arc<MuxStream>>,
) -> Result<(), RpcError> {
    match frame {
        MuxFrame::StreamOpen { stream_id, kind } => {
            let expected_parity = if conn.is_client { 1 } else { 0 };
            let mut refused = false;
            let mut insert = false;
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if stream_id % 2 != expected_parity
                    || stream_id <= st.last_inbound_stream_id
                    || st.streams.contains_key(&stream_id)
                    || st.completed.contains_key(&stream_id)
                {
                    return Err(protocol_error(format!(
                        "invalid stream id {stream_id} in STREAM_OPEN"
                    )));
                }
                if let Some(sent_last) = st.sent_goaway_last {
                    if stream_id > sent_last {
                        return Err(protocol_error(format!(
                            "STREAM_OPEN {stream_id} exceeds GOAWAY last_accepted {sent_last}"
                        )));
                    }
                }
                st.last_inbound_stream_id = stream_id;
                let active_remote = st
                    .streams
                    .values()
                    .filter(|s| !s.local_initiator && !s.terminal())
                    .count() as u32;
                if active_remote >= st.local_max_incoming_streams {
                    MuxConn::record_completed(&mut st, stream_id);
                    refused = true;
                } else {
                    let stream_recv_window = st.stream_recv_window;
                    let send_window = st.peer_initial_stream_window;
                    st.streams.insert(
                        stream_id,
                        StreamState {
                            kind,
                            local_initiator: false,
                            local_fin: false,
                            remote_fin: false,
                            reset: None,
                            stop_sending: None,
                            recv_buf: VecDeque::new(),
                            recv_window: RecvWindow::new(stream_recv_window),
                            send_credit_stream: send_window,
                            cancel: None,
                        },
                    );
                    insert = true;
                }
            }
            if refused {
                conn.enqueue_control(MuxFrame::StreamReset {
                    stream_id,
                    error_code: proto::reset_code::REFUSED,
                })
                .await?;
                return Ok(());
            }
            if insert {
                let stream = Arc::new(MuxStream {
                    conn: MuxConnection {
                        inner: Arc::clone(conn),
                    },
                    id: stream_id,
                    kind,
                    local_initiator: false,
                    assembler: tokio::sync::Mutex::new(FrameAssembler::default()),
                    released: AtomicBool::new(false),
                });
                if incoming_tx.send(stream).await.is_err() {
                    return Err(protocol_error("incoming stream channel closed"));
                }
            }
        }
        MuxFrame::StreamData { stream_id, data } => {
            let n = data.len();
            let mut frames: Vec<MuxFrame> = Vec::new();
            let mut notify = false;
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if st.streams.contains_key(&stream_id) {
                    let (kind, local_initiator, reset, remote_fin, stream_avail) = {
                        let Some(stream) = st.streams.get(&stream_id) else {
                            return Err(protocol_error("stream vanished"));
                        };
                        (
                            stream.kind,
                            stream.local_initiator,
                            stream.reset,
                            stream.remote_fin,
                            stream.recv_window.available(),
                        )
                    };
                    if kind == StreamKind::Uni && local_initiator {
                        return Err(protocol_error(
                            "peer sent DATA on a locally initiated unidirectional stream",
                        ));
                    }
                    if reset.is_some() {
                        // Late data on reset stream: return connection credit.
                        if n as u32 > st.conn_recv_available {
                            return Err(protocol_error("connection window exceeded"));
                        }
                        if n > 0 {
                            frames.push(MuxFrame::WindowUpdate {
                                stream_id: 0,
                                increment: n as u32,
                            });
                        }
                    } else if remote_fin {
                        // DATA after FIN is a stream protocol error.
                        let (buffered, cancel) = {
                            let Some(stream) = st.streams.get_mut(&stream_id) else {
                                return Err(protocol_error("stream vanished"));
                            };
                            let buffered = stream.recv_window.buffered();
                            stream.recv_window.discard();
                            stream.recv_buf.clear();
                            stream.reset = Some(proto::reset_code::PROTOCOL_ERROR);
                            (buffered, stream.cancel.take())
                        };
                        st.conn_recv_available = st
                            .conn_recv_available
                            .saturating_add(buffered)
                            .min(st.local_conn_recv_window);
                        if let Some(h) = cancel {
                            h.cancel();
                        }
                        frames.push(MuxFrame::StreamReset {
                            stream_id,
                            error_code: proto::reset_code::PROTOCOL_ERROR,
                        });
                        if buffered > 0 {
                            frames.push(MuxFrame::WindowUpdate {
                                stream_id: 0,
                                increment: buffered,
                            });
                        }
                        if n as u32 > st.conn_recv_available {
                            return Err(protocol_error("connection window exceeded"));
                        }
                        if n > 0 {
                            frames.push(MuxFrame::WindowUpdate {
                                stream_id: 0,
                                increment: n as u32,
                            });
                        }
                        notify = true;
                    } else {
                        if n as u32 > st.conn_recv_available {
                            return Err(protocol_error("connection receive window exceeded"));
                        }
                        if n as u32 > stream_avail {
                            return Err(protocol_error("stream receive window exceeded"));
                        }
                        if n > 0 {
                            let Some(stream) = st.streams.get_mut(&stream_id) else {
                                return Err(protocol_error("stream vanished"));
                            };
                            if stream.recv_window.on_data(n as u32).is_err() {
                                return Err(protocol_error("stream receive window exceeded"));
                            }
                            stream.recv_buf.push_back(data);
                            st.conn_recv_available -= n as u32;
                        }
                        notify = true;
                    }
                } else if st.completed.contains_key(&stream_id) {
                    if n as u32 > st.conn_recv_available {
                        return Err(protocol_error("connection window exceeded"));
                    }
                    if n > 0 {
                        frames.push(MuxFrame::WindowUpdate {
                            stream_id: 0,
                            increment: n as u32,
                        });
                    }
                } else {
                    return Err(protocol_error(format!(
                        "STREAM_DATA on unopened stream {stream_id}"
                    )));
                }
            }
            for f in frames {
                conn.enqueue_control(f).await?;
            }
            if notify {
                conn.notify.notify_waiters();
            }
        }
        MuxFrame::StreamFin { stream_id } => {
            let mut frames: Vec<MuxFrame> = Vec::new();
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                let mut protocol_stream_error = false;
                let mut found = false;
                if let Some(stream) = st.streams.get_mut(&stream_id) {
                    found = true;
                    if stream.kind == StreamKind::Uni && stream.local_initiator {
                        return Err(protocol_error(
                            "peer sent FIN on a locally initiated unidirectional stream",
                        ));
                    }
                    if stream.reset.is_some() {
                        // ignore on reset stream
                    } else if stream.remote_fin {
                        protocol_stream_error = true;
                    } else {
                        stream.remote_fin = true;
                    }
                }
                if !found {
                    if st.completed.contains_key(&stream_id) {
                        return Ok(());
                    }
                    return Err(protocol_error(format!(
                        "STREAM_FIN on unopened stream {stream_id}"
                    )));
                }
                if protocol_stream_error {
                    let buffered = abort_stream_locked(
                        &mut st,
                        stream_id,
                        proto::reset_code::PROTOCOL_ERROR,
                        false,
                    )
                    .0;
                    frames.push(MuxFrame::StreamReset {
                        stream_id,
                        error_code: proto::reset_code::PROTOCOL_ERROR,
                    });
                    if buffered > 0 {
                        frames.push(MuxFrame::WindowUpdate {
                            stream_id: 0,
                            increment: buffered,
                        });
                    }
                }
            }
            for f in frames {
                conn.enqueue_control(f).await?;
            }
            conn.notify.notify_waiters();
        }
        MuxFrame::StreamReset {
            stream_id,
            error_code,
        } => {
            let buffered;
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if st.streams.contains_key(&stream_id) {
                    buffered = abort_stream_locked(&mut st, stream_id, error_code, false).0;
                } else if st.completed.contains_key(&stream_id) {
                    return Ok(());
                } else {
                    return Err(protocol_error(format!(
                        "STREAM_RESET on unopened stream {stream_id}"
                    )));
                }
            }
            conn.notify.notify_waiters();
            if buffered > 0 {
                conn.enqueue_control(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                })
                .await?;
            }
        }
        MuxFrame::StopSending {
            stream_id,
            error_code,
        } => {
            let buffered;
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if st.streams.contains_key(&stream_id) {
                    buffered = abort_stream_locked(&mut st, stream_id, error_code, true).0;
                } else if st.completed.contains_key(&stream_id) {
                    return Ok(());
                } else {
                    return Err(protocol_error(format!(
                        "STOP_SENDING on unopened stream {stream_id}"
                    )));
                }
            }
            conn.notify.notify_waiters();
            conn.enqueue_control(MuxFrame::StreamReset {
                stream_id,
                error_code,
            })
            .await?;
            if buffered > 0 {
                conn.enqueue_control(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                })
                .await?;
            }
        }
        MuxFrame::WindowUpdate {
            stream_id,
            increment,
        } => {
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if stream_id == 0 {
                    let (v, overflow) = st.conn_send_credit.overflowing_add(increment);
                    st.conn_send_credit = if overflow { u32::MAX } else { v };
                    if overflow {
                        tracing::error!(
                            target: "fh_rpc",
                            "connection WINDOW_UPDATE overflow; saturating at u32::MAX"
                        );
                    }
                } else if let Some(stream) = st.streams.get_mut(&stream_id) {
                    if stream.reset.is_none() {
                        let (v, overflow) = stream.send_credit_stream.overflowing_add(increment);
                        stream.send_credit_stream = if overflow { u32::MAX } else { v };
                        if overflow {
                            tracing::error!(
                                target: "fh_rpc",
                                "stream WINDOW_UPDATE overflow; saturating at u32::MAX"
                            );
                        }
                    }
                } else if st.completed.contains_key(&stream_id) {
                    // ignore updates for completed streams
                } else {
                    return Err(protocol_error(format!(
                        "WINDOW_UPDATE on unopened stream {stream_id}"
                    )));
                }
            }
            conn.notify.notify_waiters();
        }
        MuxFrame::Ping => {
            conn.enqueue_control(MuxFrame::Pong).await?;
        }
        MuxFrame::Pong => {
            {
                let mut st = lock(&conn.state);
                st.pending_pings = st.pending_pings.saturating_sub(1);
            }
            conn.pong_notify.notify_waiters();
        }
        MuxFrame::GoAway {
            last_accepted_stream_id,
        } => {
            let mut st = lock(&conn.state);
            st.goaway_last_accepted = Some(match st.goaway_last_accepted {
                Some(prev) => prev.min(last_accepted_stream_id),
                None => last_accepted_stream_id,
            });
        }
    }
    Ok(())
}

async fn write_frame_scatter(write: &mut OwnedWriteHalf, frame: &MuxFrame) -> std::io::Result<()> {
    use std::io::IoSlice;
    let plen = frame.payload_len();
    if plen > MAX_MUX_FRAME_PAYLOAD {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "mux frame payload too large",
        ));
    }
    let header = MuxFrameHeader {
        ty: frame.ty(),
        flags: 0,
        stream_id: frame.stream_id(),
        payload_len: plen as u32,
    }
    .encode();
    let mut small = [0u8; 8];
    let payload: &[u8] = match frame {
        MuxFrame::StreamOpen { kind, .. } => {
            small[0] = *kind as u8;
            &small[..1]
        }
        MuxFrame::StreamData { data, .. } => data.as_ref(),
        MuxFrame::StreamFin { .. } | MuxFrame::Ping | MuxFrame::Pong => &[],
        MuxFrame::StreamReset { error_code, .. } | MuxFrame::StopSending { error_code, .. } => {
            small[..4].copy_from_slice(&error_code.to_le_bytes());
            &small[..4]
        }
        MuxFrame::WindowUpdate { increment, .. } => {
            small[..4].copy_from_slice(&increment.to_le_bytes());
            &small[..4]
        }
        MuxFrame::GoAway {
            last_accepted_stream_id,
        } => {
            small.copy_from_slice(&last_accepted_stream_id.to_le_bytes());
            &small[..8]
        }
    };
    let mut h_off = 0usize;
    let mut p_off = 0usize;
    while h_off < header.len() || p_off < payload.len() {
        let n = if h_off < header.len() {
            if p_off < payload.len() {
                let bufs = [
                    IoSlice::new(&header[h_off..]),
                    IoSlice::new(&payload[p_off..]),
                ];
                write.write_vectored(&bufs).await?
            } else {
                write.write(&header[h_off..]).await?
            }
        } else {
            write.write(&payload[p_off..]).await?
        };
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write mux frame",
            ));
        }
        let mut remaining = n;
        let h_rem = header.len() - h_off;
        let h_take = remaining.min(h_rem);
        h_off += h_take;
        remaining -= h_take;
        if remaining > 0 {
            p_off = (p_off + remaining).min(payload.len());
        }
    }
    Ok(())
}

async fn write_frames_scatter(
    write: &mut OwnedWriteHalf,
    frames: &[MuxFrame],
) -> std::io::Result<()> {
    if frames.len() == 1 {
        return match frames.first() {
            Some(frame) => write_frame_scatter(write, frame).await,
            None => Ok(()),
        };
    }
    let total = frames.iter().fold(0usize, |acc, f| {
        acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
    });
    if total <= 128 * 1024 {
        let mut buf = Vec::with_capacity(total);
        for frame in frames {
            frame.encode_into(&mut buf).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("mux frame encode failed: {e}"),
                )
            })?;
        }
        return write.write_all(&buf).await;
    }
    for frame in frames {
        write_frame_scatter(write, frame).await?;
    }
    Ok(())
}

async fn writer_task(
    mut write: OwnedWriteHalf,
    mut rx: mpsc::Receiver<Outbound>,
    conn: Arc<MuxConn>,
    write_timeout: Option<Duration>,
) {
    loop {
        let notified = conn.close_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if conn.is_closed() {
            break;
        }
        let out = tokio::select! {
            biased;
            _ = &mut notified => break,
            item = rx.recv() => match item {
                Some(o) => o,
                None => break,
            },
        };
        let write_fut = async {
            match &out.frames {
                OutboundFrames::Single(frame) => write_frame_scatter(&mut write, frame)
                    .await
                    .map_err(|e| e.to_string()),
                OutboundFrames::Batch(frames) => write_frames_scatter(&mut write, frames)
                    .await
                    .map_err(|e| e.to_string()),
            }
        };
        let write_res = match write_timeout {
            Some(t) => match tokio::time::timeout(t, write_fut).await {
                Ok(r) => r,
                Err(_) => Err("write timeout".to_string()),
            },
            None => write_fut.await,
        };
        let res: Result<(), RpcError> = match write_res {
            Ok(()) => Ok(()),
            Err(e) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message(format!("mux write failed: {e}"))),
        };
        match res {
            Ok(()) => {
                if let Some(ack) = out.ack {
                    let _ = ack.send(Ok(()));
                }
            }
            Err(err) => {
                if let Some(ack) = out.ack {
                    let _ = ack.send(Err(err.clone()));
                }
                conn.close_with(err);
                break;
            }
        }
    }
}

async fn keepalive_task(conn: Arc<MuxConn>, interval: Duration, timeout: Duration) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let notified = conn.close_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if conn.is_closed() {
            break;
        }
        tokio::select! {
            biased;
            _ = &mut notified => break,
            _ = ticker.tick() => {}
        }
        // First tick fires immediately; skip sending until after one interval?
        // Sending a keepalive ping on each tick is acceptable.
        if let Err(err) = send_ping_and_wait(&conn, timeout).await {
            if conn.is_closed() {
                break;
            }
            conn.close_with(err);
            break;
        }
    }
}

async fn send_ping_and_wait(conn: &Arc<MuxConn>, timeout: Duration) -> Result<(), RpcError> {
    {
        let mut st = lock(&conn.state);
        if let Some(err) = &st.closed {
            return Err(err.clone());
        }
        if st.pending_pings >= 2 {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("keepalive: too many unanswered PING frames"));
        }
        st.pending_pings += 1;
    }
    conn.enqueue_control(MuxFrame::Ping).await?;
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let notified = conn.pong_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if lock(&conn.state).pending_pings == 0 {
            return Ok(());
        }
        if conn.is_closed() {
            return Err(conn.closed_error().unwrap_or_else(RpcError::unavailable));
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("keepalive PONG timeout"));
        }
    }
}

// Keep unused imports referenced for docs/tests.
#[allow(dead_code)]
fn _constant_refs() -> usize {
    STATUS_FIXED_OVERHEAD + proto::DEFAULT_MAX_STATUS_DETAIL_SIZE
}

#[allow(dead_code)]
fn _frame_limits_default() -> FrameLimits {
    FrameLimits::default()
}

/// Create a client-side incoming stream channel sized for a connection.
pub fn incoming_stream_channel(
    max_streams: u32,
) -> (mpsc::Sender<Arc<MuxStream>>, mpsc::Receiver<Arc<MuxStream>>) {
    let cap = (max_streams as usize).saturating_add(16).max(16);
    mpsc::channel(cap)
}
