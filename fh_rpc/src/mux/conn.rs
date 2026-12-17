//! TCP multiplexing connection runtime: reader/writer tasks, logical streams,
//! credit flow control and reset handling (DESIGN 6.2, 6.9).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Notify};

use crate::cancel::CancelHandle;
use crate::config::MuxConfig;
use crate::error::{Origin, RpcError, StatusCode};
use crate::proto::{self, Frame, FrameHeader, FrameLimits, ProtoError, STATUS_FIXED_OVERHEAD};

use super::flow::RecvWindow;
use super::frame::{
    ConnectionPreface, MuxFrame, MuxFrameHeader, StreamKind, FRAME_STREAM_DATA,
    MAX_MUX_FRAME_PAYLOAD, MUX_FRAME_HEADER_LEN,
};

const OUTBOUND_CAPACITY: usize = 1024;
const COMPLETED_HISTORY: usize = 4096;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

const SMALL_FRAMES: usize = 4;
const MAX_SCATTER_FRAMES: usize = 32;

struct SmallFrames {
    frames: [Option<MuxFrame>; SMALL_FRAMES],
    len: u8,
}

impl SmallFrames {
    fn new() -> Self {
        SmallFrames {
            frames: [const { None }; SMALL_FRAMES],
            len: 0,
        }
    }

    fn push(&mut self, frame: MuxFrame) -> bool {
        let idx = self.len as usize;
        if idx >= SMALL_FRAMES {
            return false;
        }
        self.frames[idx] = Some(frame);
        self.len += 1;
        true
    }
}

#[allow(clippy::large_enum_variant)]
enum WireBuf {
    Stack { buf: [u8; 2048], len: usize },
    Vec(Vec<u8>),
}

impl WireBuf {
    fn as_slice(&self) -> &[u8] {
        match self {
            WireBuf::Stack { buf, len } => &buf[..*len],
            WireBuf::Vec(v) => v,
        }
    }
}

fn encode_refs_wire(refs: &[&MuxFrame]) -> Option<WireBuf> {
    let total = refs.iter().fold(0usize, |acc, f| {
        acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
    });
    if total <= 2048 {
        let mut buf = [0u8; 2048];
        let mut off = 0usize;
        for frame in refs {
            let n = frame.encode_into_slice(&mut buf[off..]).ok()?;
            off += n;
        }
        Some(WireBuf::Stack { buf, len: off })
    } else if total <= 128 * 1024 {
        let mut buf = Vec::with_capacity(total);
        for frame in refs {
            frame.encode_into(&mut buf).ok()?;
        }
        Some(WireBuf::Vec(buf))
    } else {
        None
    }
}

fn small_refs(small: &SmallFrames) -> ([&MuxFrame; SMALL_FRAMES], usize) {
    const EMPTY: MuxFrame = MuxFrame::Ping;
    let mut refs: [&MuxFrame; SMALL_FRAMES] = [&EMPTY; SMALL_FRAMES];
    let mut count = 0usize;
    for frame in small.frames.iter().flatten() {
        if count < SMALL_FRAMES {
            refs[count] = frame;
            count += 1;
        }
    }
    (refs, count)
}

fn encode_small_wire(small: &SmallFrames) -> Option<WireBuf> {
    let (refs, count) = small_refs(small);
    encode_refs_wire(&refs[..count])
}

enum OutboundFrames {
    Single(MuxFrame),
    Small(SmallFrames),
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

    fn small(frames: SmallFrames, ack: Option<oneshot::Sender<Result<(), RpcError>>>) -> Self {
        Outbound {
            frames: OutboundFrames::Small(frames),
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

#[derive(Default)]
struct ChunkQueue {
    first: Option<Bytes>,
    first_off: usize,
    rest: VecDeque<Bytes>,
}

impl ChunkQueue {
    fn push_back(&mut self, chunk: Bytes) {
        if chunk.is_empty() {
            return;
        }
        if self.first.is_none() {
            self.first = Some(chunk);
            self.first_off = 0;
        } else {
            self.rest.push_back(chunk);
        }
    }

    fn push_front(&mut self, chunk: Bytes) {
        if chunk.is_empty() {
            return;
        }
        if let Some(old) = self.first.take() {
            let old_off = self.first_off;
            self.first_off = 0;
            if old_off == 0 {
                self.rest.push_front(old);
            } else if old_off < old.len() {
                self.rest.push_front(old.slice(old_off..));
            }
        }
        self.first_off = 0;
        self.first = Some(chunk);
    }

    fn pop_front(&mut self) -> Option<Bytes> {
        let first = self.first.take()?;
        let off = self.first_off;
        self.first_off = 0;
        if !self.rest.is_empty() {
            self.first = self.rest.pop_front();
        }
        if off == 0 {
            Some(first)
        } else if off < first.len() {
            Some(first.slice(off..))
        } else {
            None
        }
    }

    fn is_empty(&self) -> bool {
        self.front_len() == 0
    }

    fn front_len(&self) -> usize {
        self.first
            .as_ref()
            .map_or(0, |b| b.len().saturating_sub(self.first_off))
    }

    fn copy_out(&mut self, n: usize, out: &mut [u8]) -> bool {
        if self.front_len() < n {
            return false;
        }
        let Some(first) = self.first.as_ref() else {
            return false;
        };
        let start = self.first_off;
        out[..n].copy_from_slice(&first[start..start + n]);
        self.first_off += n;
        let finished = self.first_off >= first.len();
        if finished {
            self.first = None;
            self.first_off = 0;
            if !self.rest.is_empty() {
                self.first = self.rest.pop_front();
            }
        }
        true
    }

    fn clear(&mut self) {
        self.first = None;
        self.first_off = 0;
        self.rest.clear();
    }
}

struct StreamState {
    kind: StreamKind,
    local_initiator: bool,
    local_fin: bool,
    remote_fin: bool,
    reset: Option<u32>,
    stop_sending: Option<u32>,
    recv_buf: ChunkQueue,
    assembler: FrameAssembler,
    recv_window: RecvWindow,
    send_credit_stream: u32,
    cancel: Option<CancelHandle>,
    recv_waker: Option<Waker>,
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
fn abort_stream_locked(
    st: &mut SharedState,
    id: u64,
    code: u32,
    stop: bool,
) -> (u32, bool, Option<Waker>) {
    let mut buffered = 0u32;
    let mut newly = false;
    let cancel;
    let waker;
    {
        let Some(stream) = st.streams.get_mut(&id) else {
            return (0, false, None);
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
            waker = stream.recv_waker.take();
        } else {
            cancel = None;
            waker = None;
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
        return (buffered.saturating_add(pending), newly, waker);
    }
    (0, false, waker)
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
    closed_flag: AtomicBool,
    notify: Notify,
    close_notify: Notify,
    pong_notify: Notify,
    write: Arc<tokio::sync::Mutex<Option<OwnedWriteHalf>>>,
    write_timeout: Option<Duration>,
    pending_outbound: Arc<AtomicUsize>,
    write_tx: mpsc::Sender<Outbound>,
    open_lock: tokio::sync::Mutex<()>,
    is_client: bool,
}

impl MuxConn {
    fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire)
    }

    fn closed_error(&self) -> Option<RpcError> {
        if !self.closed_flag.load(Ordering::Acquire) {
            return None;
        }
        lock(&self.state).closed.clone()
    }

    fn close_with(&self, err: RpcError) {
        let handles: Vec<CancelHandle>;
        let wakers: Vec<Waker>;
        {
            let mut st = lock(&self.state);
            if st.closed.is_some() {
                return;
            }
            st.closed = Some(err);
            self.closed_flag.store(true, Ordering::Release);
            handles = st
                .streams
                .values_mut()
                .filter_map(|s| s.cancel.take())
                .collect();
            wakers = st
                .streams
                .values_mut()
                .filter_map(|s| s.recv_waker.take())
                .collect();
        }
        for h in handles {
            h.cancel();
        }
        for w in wakers {
            w.wake();
        }
        self.notify.notify_waiters();
        self.close_notify.notify_waiters();
        if let Ok(mut guard) = self.write.try_lock() {
            let _ = guard.take();
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let write = Arc::clone(&self.write);
            handle.spawn(async move {
                let mut guard = write.lock().await;
                let _ = guard.take();
            });
        }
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

    fn mark_outbound(&self) {
        self.pending_outbound.fetch_add(1, Ordering::AcqRel);
    }

    fn unmark_outbound(&self) {
        self.pending_outbound.fetch_sub(1, Ordering::AcqRel);
    }

    async fn send_outbound(
        &self,
        out: Outbound,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<Outbound>> {
        self.mark_outbound();
        match self.write_tx.send(out).await {
            Ok(()) => Ok(()),
            Err(e) => {
                self.unmark_outbound();
                Err(e)
            }
        }
    }

    async fn enqueue_control(&self, frame: MuxFrame) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        self.send_outbound(Outbound::single(frame, None))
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
        self.mark_outbound();
        match self.write_tx.try_reserve() {
            Ok(permit) => permit.send(Outbound::single(frame, None)),
            Err(tokio::sync::mpsc::error::TrySendError::Full(())) => {
                // Fall back to a spawned task so no frame is silently lost.
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let tx = self.write_tx.clone();
                    let pending = Arc::clone(&self.pending_outbound);
                    handle.spawn(async move {
                        if tx.send(Outbound::single(frame, None)).await.is_err() {
                            pending.fetch_sub(1, Ordering::AcqRel);
                        }
                    });
                } else {
                    self.unmark_outbound();
                }
            }
            Err(_) => {
                self.unmark_outbound();
            }
        }
    }

    async fn fast_write_wire(self: &Arc<Self>, wire: WireBuf) -> Result<bool, RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if self.pending_outbound.load(Ordering::Acquire) != 0 {
            return Ok(false);
        }
        let write_arc = Arc::clone(&self.write);
        let Ok(mut guard) = write_arc.try_lock_owned() else {
            return Ok(false);
        };
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let Some(writer) = guard.as_mut() else {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer closed"));
        };
        let bytes = wire.as_slice();
        if bytes.is_empty() {
            return Ok(true);
        }
        let write_res = match writer.try_write(bytes) {
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if let Err(e) = writer.writable().await {
                    let _ = guard.take();
                    drop(guard);
                    let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message(format!("mux write failed: {e}"));
                    self.close_with(err.clone());
                    return Err(err);
                }
                writer.try_write(bytes)
            }
            other => other,
        };
        match write_res {
            Ok(n) if n == bytes.len() => Ok(true),
            Ok(0) => Ok(false),
            Ok(n) => {
                let remaining = bytes[n..].to_vec();
                let conn = Arc::clone(self);
                let timeout = self.write_timeout;
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    let res = {
                        let Some(w) = guard.as_mut() else {
                            let _ = tx.send(Err(RpcError::new(
                                StatusCode::Unavailable,
                                Origin::Transport,
                            )
                            .with_message("mux writer closed")));
                            return;
                        };
                        let fut = w.write_all(&remaining);
                        let write_res = match timeout {
                            Some(t) => match tokio::time::timeout(t, fut).await {
                                Ok(r) => r.map_err(|e| e.to_string()),
                                Err(_) => Err("write timeout".to_string()),
                            },
                            None => fut.await.map_err(|e| e.to_string()),
                        };
                        match write_res {
                            Ok(()) => Ok(()),
                            Err(e) => {
                                let _ = guard.take();
                                Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                    .with_message(format!("mux write failed: {e}")))
                            }
                        }
                    };
                    drop(guard);
                    let failed = res.as_ref().err().cloned();
                    let _ = tx.send(res);
                    if let Some(err) = failed {
                        conn.close_with(err);
                    }
                });
                match rx.await {
                    Ok(res) => res.map(|_| true),
                    Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("mux writer dropped frame")),
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(false),
            Err(e) => {
                let _ = guard.take();
                drop(guard);
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message(format!("mux write failed: {e}"));
                self.close_with(err.clone());
                Err(err)
            }
        }
    }

    async fn fast_write_encoded_frame(
        self: &Arc<Self>,
        stream_id: u64,
        frame_header: [u8; crate::proto::STREAM_FRAME_HEADER_LEN],
        payload: &Bytes,
    ) -> Result<bool, RpcError> {
        use std::io::IoSlice;
        let total = 6usize.saturating_add(payload.len());
        if total > MAX_MUX_FRAME_PAYLOAD {
            return Ok(false);
        }
        let Ok(payload_len) = u32::try_from(total) else {
            return Ok(false);
        };
        let mut header = [0u8; MUX_FRAME_HEADER_LEN + crate::proto::STREAM_FRAME_HEADER_LEN];
        header[..MUX_FRAME_HEADER_LEN].copy_from_slice(
            &MuxFrameHeader {
                ty: FRAME_STREAM_DATA,
                flags: 0,
                stream_id,
                payload_len,
            }
            .encode(),
        );
        header[MUX_FRAME_HEADER_LEN..].copy_from_slice(&frame_header);
        let wire_len = header.len().saturating_add(payload.len());
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if self.pending_outbound.load(Ordering::Acquire) != 0 {
            return Ok(false);
        }
        let write_arc = Arc::clone(&self.write);
        let Ok(mut guard) = write_arc.try_lock_owned() else {
            return Ok(false);
        };
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let Some(writer) = guard.as_mut() else {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer closed"));
        };
        let iov = [IoSlice::new(&header), IoSlice::new(payload.as_ref())];
        let iov = if payload.is_empty() {
            &iov[..1]
        } else {
            &iov[..]
        };
        let write_res = match writer.try_write_vectored(iov) {
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if let Err(e) = writer.writable().await {
                    let _ = guard.take();
                    drop(guard);
                    let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message(format!("mux write failed: {e}"));
                    self.close_with(err.clone());
                    return Err(err);
                }
                writer.try_write_vectored(iov)
            }
            other => other,
        };
        match write_res {
            Ok(n) if n == wire_len => Ok(true),
            Ok(0) => Ok(false),
            Ok(n) => {
                let mut remaining = Vec::with_capacity(wire_len - n);
                if n < header.len() {
                    remaining.extend_from_slice(&header[n..]);
                    remaining.extend_from_slice(payload);
                } else {
                    remaining.extend_from_slice(&payload[n - header.len()..]);
                }
                let conn = Arc::clone(self);
                let timeout = self.write_timeout;
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    let res = {
                        let Some(w) = guard.as_mut() else {
                            let _ = tx.send(Err(RpcError::new(
                                StatusCode::Unavailable,
                                Origin::Transport,
                            )
                            .with_message("mux writer closed")));
                            return;
                        };
                        let fut = w.write_all(&remaining);
                        let write_res = match timeout {
                            Some(t) => match tokio::time::timeout(t, fut).await {
                                Ok(r) => r.map_err(|e| e.to_string()),
                                Err(_) => Err("write timeout".to_string()),
                            },
                            None => fut.await.map_err(|e| e.to_string()),
                        };
                        match write_res {
                            Ok(()) => Ok(()),
                            Err(e) => {
                                let _ = guard.take();
                                Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                    .with_message(format!("mux write failed: {e}")))
                            }
                        }
                    };
                    drop(guard);
                    let failed = res.as_ref().err().cloned();
                    let _ = tx.send(res);
                    if let Some(err) = failed {
                        conn.close_with(err);
                    }
                });
                match rx.await {
                    Ok(res) => res.map(|_| true),
                    Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("mux writer dropped frame")),
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(false),
            Err(e) => {
                let _ = guard.take();
                drop(guard);
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message(format!("mux write failed: {e}"));
                self.close_with(err.clone());
                Err(err)
            }
        }
    }

    async fn fast_write_frame_refs(self: &Arc<Self>, refs: &[&MuxFrame]) -> Result<bool, RpcError> {
        use std::io::IoSlice;
        if refs.is_empty() {
            return Ok(true);
        }
        if refs.len() > MAX_SCATTER_FRAMES {
            return Ok(false);
        }
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if self.pending_outbound.load(Ordering::Acquire) != 0 {
            return Ok(false);
        }
        let count = refs.len();
        let mut headers = [[0u8; MUX_FRAME_HEADER_LEN]; MAX_SCATTER_FRAMES];
        let mut inline = [[0u8; 8]; MAX_SCATTER_FRAMES];
        let mut inline_len = [0usize; MAX_SCATTER_FRAMES];
        let mut total = 0usize;
        for i in 0..count {
            let frame = refs[i];
            let plen = frame.payload_len();
            if plen > MAX_MUX_FRAME_PAYLOAD {
                return Ok(false);
            }
            headers[i] = MuxFrameHeader {
                ty: frame.ty(),
                flags: 0,
                stream_id: frame.stream_id(),
                payload_len: plen as u32,
            }
            .encode();
            match frame {
                MuxFrame::StreamOpen { kind, .. } => {
                    inline[i][0] = *kind as u8;
                    inline_len[i] = 1;
                }
                MuxFrame::StreamReset { error_code, .. }
                | MuxFrame::StopSending { error_code, .. } => {
                    inline[i][..4].copy_from_slice(&error_code.to_le_bytes());
                    inline_len[i] = 4;
                }
                MuxFrame::WindowUpdate { increment, .. } => {
                    inline[i][..4].copy_from_slice(&increment.to_le_bytes());
                    inline_len[i] = 4;
                }
                MuxFrame::GoAway {
                    last_accepted_stream_id,
                } => {
                    inline[i].copy_from_slice(&last_accepted_stream_id.to_le_bytes());
                    inline_len[i] = 8;
                }
                MuxFrame::StreamData { .. }
                | MuxFrame::StreamFin { .. }
                | MuxFrame::Ping
                | MuxFrame::Pong => {}
            }
            total = total.saturating_add(MUX_FRAME_HEADER_LEN + plen);
        }
        let write_arc = Arc::clone(&self.write);
        let Ok(mut guard) = write_arc.try_lock_owned() else {
            return Ok(false);
        };
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let Some(writer) = guard.as_mut() else {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer closed"));
        };
        let mut iov = [IoSlice::new(&[]); MAX_SCATTER_FRAMES * 2];
        let mut n_iov = 0usize;
        for i in 0..count {
            iov[n_iov] = IoSlice::new(&headers[i]);
            n_iov += 1;
            let payload: &[u8] = match refs[i] {
                MuxFrame::StreamData { data, .. } => data.as_ref(),
                _ => &inline[i][..inline_len[i]],
            };
            if !payload.is_empty() {
                iov[n_iov] = IoSlice::new(payload);
                n_iov += 1;
            }
        }
        let write_res = match writer.try_write_vectored(&iov[..n_iov]) {
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if let Err(e) = writer.writable().await {
                    let _ = guard.take();
                    drop(guard);
                    let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message(format!("mux write failed: {e}"));
                    self.close_with(err.clone());
                    return Err(err);
                }
                writer.try_write_vectored(&iov[..n_iov])
            }
            other => other,
        };
        match write_res {
            Ok(n) if n == total => Ok(true),
            Ok(0) => Ok(false),
            Ok(n) => {
                // Some bytes are already on the wire; never report "nothing
                // written" here. Materialize the full batch even above the
                // 128 KiB wire-buffer fast limit and send only the remainder.
                let mut wire = Vec::with_capacity(total);
                for frame in refs {
                    if frame.encode_into(&mut wire).is_err() {
                        let _ = guard.take();
                        drop(guard);
                        let err = RpcError::new(StatusCode::Internal, Origin::Transport)
                            .with_message("mux frame encode failed");
                        self.close_with(err.clone());
                        return Err(err);
                    }
                }
                if n >= wire.len() {
                    return Ok(true);
                }
                let remaining = wire.split_off(n);
                let conn = Arc::clone(self);
                let timeout = self.write_timeout;
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    let res = {
                        let Some(w) = guard.as_mut() else {
                            let _ = tx.send(Err(RpcError::new(
                                StatusCode::Unavailable,
                                Origin::Transport,
                            )
                            .with_message("mux writer closed")));
                            return;
                        };
                        let fut = w.write_all(&remaining);
                        let write_res = match timeout {
                            Some(t) => match tokio::time::timeout(t, fut).await {
                                Ok(r) => r.map_err(|e| e.to_string()),
                                Err(_) => Err("write timeout".to_string()),
                            },
                            None => fut.await.map_err(|e| e.to_string()),
                        };
                        match write_res {
                            Ok(()) => Ok(()),
                            Err(e) => {
                                let _ = guard.take();
                                Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                    .with_message(format!("mux write failed: {e}")))
                            }
                        }
                    };
                    drop(guard);
                    let failed = res.as_ref().err().cloned();
                    let _ = tx.send(res);
                    if let Some(err) = failed {
                        conn.close_with(err);
                    }
                });
                match rx.await {
                    Ok(res) => res.map(|_| true),
                    Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("mux writer dropped frame")),
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(false),
            Err(e) => {
                let _ = guard.take();
                drop(guard);
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message(format!("mux write failed: {e}"));
                self.close_with(err.clone());
                Err(err)
            }
        }
    }

    async fn fast_write_small_scatter(
        self: &Arc<Self>,
        small: &SmallFrames,
    ) -> Result<bool, RpcError> {
        let (refs, count) = small_refs(small);
        self.fast_write_frame_refs(&refs[..count]).await
    }

    async fn send_frame_ack(self: &Arc<Self>, frame: MuxFrame) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if let Some(wire) = encode_refs_wire(&[&frame]) {
            if self.fast_write_wire(wire).await? {
                return Ok(());
            }
        }
        let (tx, rx) = oneshot::channel();
        self.send_outbound(Outbound::single(frame, Some(tx)))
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

    async fn enqueue_frames_ack(
        &self,
        frames: Vec<MuxFrame>,
    ) -> Result<oneshot::Receiver<Result<(), RpcError>>, RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let (tx, rx) = oneshot::channel();
        self.send_outbound(Outbound::batch(frames, Some(tx)))
            .await
            .map_err(|_| {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("mux writer closed")
            })?;
        Ok(rx)
    }

    async fn enqueue_small_ack(
        &self,
        frames: SmallFrames,
    ) -> Result<oneshot::Receiver<Result<(), RpcError>>, RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let (tx, rx) = oneshot::channel();
        self.send_outbound(Outbound::small(frames, Some(tx)))
            .await
            .map_err(|_| {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("mux writer closed")
            })?;
        Ok(rx)
    }

    async fn send_small_ack(self: &Arc<Self>, frames: SmallFrames) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let total = frames.frames.iter().flatten().fold(0usize, |acc, f| {
            acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
        });
        if total <= 2048 {
            if let Some(wire) = encode_small_wire(&frames) {
                if self.fast_write_wire(wire).await? {
                    return Ok(());
                }
            }
        } else if self.fast_write_small_scatter(&frames).await? {
            return Ok(());
        }
        let rx = self.enqueue_small_ack(frames).await?;
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer dropped frame")),
        }
    }

    async fn send_frames_ack(self: &Arc<Self>, frames: Vec<MuxFrame>) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let total = frames.iter().fold(0usize, |acc, f| {
            acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
        });
        let refs: Vec<&MuxFrame> = frames.iter().collect();
        if total > 2048 && refs.len() <= MAX_SCATTER_FRAMES {
            if self.fast_write_frame_refs(&refs).await? {
                return Ok(());
            }
        } else if let Some(wire) = encode_refs_wire(&refs) {
            if self.fast_write_wire(wire).await? {
                return Ok(());
            }
        }
        let rx = self.enqueue_frames_ack(frames).await?;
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

/// Result of attempting to open a stream with an initial batched frame write.
pub(crate) enum OpenBatch<const N: usize> {
    Ready(Arc<MuxStream>),
    Pending(Arc<MuxStream>, oneshot::Receiver<Result<(), RpcError>>),
    Fallback([Bytes; N]),
}

fn allocate_stream(conn: &MuxConn, kind: StreamKind) -> Result<u64, RpcError> {
    let mut st = lock(&conn.state);
    allocate_stream_locked(&mut st, conn.is_client, kind)
}

fn allocate_stream_locked(
    st: &mut SharedState,
    is_client: bool,
    kind: StreamKind,
) -> Result<u64, RpcError> {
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
    let base = if is_client { 2 } else { 3 };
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
            recv_buf: ChunkQueue::default(),
            assembler: FrameAssembler::default(),
            recv_window: RecvWindow::new(stream_recv_window),
            send_credit_stream: stream_window,
            cancel: None,
            recv_waker: None,
        },
    );
    Ok(chosen)
}

/// Sink for newly accepted inbound streams.
enum IncomingSink {
    Channel(mpsc::Sender<Arc<MuxStream>>),
    Handler(Arc<dyn Fn(Arc<MuxStream>) + Send + Sync>),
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
        Self::start_inner(
            stream,
            local,
            peer,
            is_client,
            IncomingSink::Channel(incoming_tx),
            keepalive,
        )
    }

    /// Start a server-side connection that delivers accepted streams directly
    /// to a callback (avoiding an intermediate mpsc hop/task wakeup).
    pub(crate) fn start_with_handler(
        stream: TcpStream,
        local: &MuxConfig,
        peer: &ConnectionPreface,
        is_client: bool,
        handler: Arc<dyn Fn(Arc<MuxStream>) + Send + Sync>,
        keepalive: bool,
    ) -> MuxConnection {
        Self::start_inner(
            stream,
            local,
            peer,
            is_client,
            IncomingSink::Handler(handler),
            keepalive,
        )
    }

    fn start_inner(
        stream: TcpStream,
        local: &MuxConfig,
        peer: &ConnectionPreface,
        is_client: bool,
        incoming: IncomingSink,
        keepalive: bool,
    ) -> MuxConnection {
        let (read_half, write_half) = stream.into_split();
        let write = Arc::new(tokio::sync::Mutex::new(Some(write_half)));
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
            closed_flag: AtomicBool::new(false),
            notify: Notify::new(),
            close_notify: Notify::new(),
            pong_notify: Notify::new(),
            write: Arc::clone(&write),
            write_timeout: local.write_timeout,
            pending_outbound: Arc::new(AtomicUsize::new(0)),
            write_tx,
            open_lock: tokio::sync::Mutex::new(()),
            is_client,
        });
        let write_timeout = local.write_timeout;
        let reader_conn = Arc::clone(&inner);
        tokio::spawn(async move {
            reader_task(read_half, reader_conn, incoming).await;
        });
        let writer_conn = Arc::clone(&inner);
        tokio::spawn(async move {
            writer_task(write, write_rx, writer_conn, write_timeout).await;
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
                if payload.len() <= chunk_limit {
                    if !payload.is_empty() {
                        frames.push(MuxFrame::StreamData {
                            stream_id: id,
                            data: payload,
                        });
                    }
                } else {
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

    /// Open a stream and enqueue its initial frame batch, returning the
    /// stream plus a receiver for the write-completion ack. The caller can
    /// attach cancellation before awaiting the ack; the writer task still
    /// completes the queued write even if the waiting future is dropped.
    pub(crate) async fn open_stream_batch_split<const N: usize>(
        &self,
        kind: StreamKind,
        payload_frames: [Bytes; N],
        finish: bool,
    ) -> Result<OpenBatch<N>, RpcError> {
        let _open_guard = self.inner.open_lock.lock().await;
        let total: usize = payload_frames
            .iter()
            .fold(0usize, |acc, b| acc.saturating_add(b.len()));
        let (id, chunk_limit) = {
            let mut st = lock(&self.inner.state);
            if let Some(err) = st.closed.clone() {
                return Err(err);
            }
            if total > st.peer_initial_stream_window.min(st.conn_send_credit) as usize {
                return Ok(OpenBatch::Fallback(payload_frames));
            }
            let id = allocate_stream_locked(&mut st, self.inner.is_client, kind)?;
            let stream_credit = st
                .streams
                .get(&id)
                .map(|s| s.send_credit_stream)
                .unwrap_or(0);
            let conn_credit = st.conn_send_credit;
            if total > stream_credit.min(conn_credit) as usize {
                drop(st);
                self.inner.remove_failed_stream(id);
                return Ok(OpenBatch::Fallback(payload_frames));
            }
            if let Some(stream_state) = st.streams.get_mut(&id) {
                stream_state.send_credit_stream -= total as u32;
                if finish {
                    stream_state.local_fin = true;
                }
            }
            st.conn_send_credit -= total as u32;
            let chunk_limit = st.max_mux_frame_payload.max(1);
            (id, chunk_limit)
        };
        let stream = Arc::new(MuxStream {
            conn: self.clone(),
            id,
            kind,
            local_initiator: true,
            released: AtomicBool::new(false),
        });
        let non_empty = payload_frames.iter().filter(|p| !p.is_empty()).count();
        let use_small = non_empty + 1 + usize::from(finish) <= SMALL_FRAMES
            && payload_frames.iter().all(|p| p.len() <= chunk_limit);
        if use_small {
            let mut small = SmallFrames::new();
            let _ = small.push(MuxFrame::StreamOpen {
                stream_id: id,
                kind,
            });
            for payload in payload_frames {
                if payload.is_empty() {
                    continue;
                }
                let _ = small.push(MuxFrame::StreamData {
                    stream_id: id,
                    data: payload,
                });
            }
            if finish {
                let _ = small.push(MuxFrame::StreamFin { stream_id: id });
            }
            if self.inner.pending_outbound.load(Ordering::Acquire) == 0 {
                if let Some(wire) = encode_small_wire(&small) {
                    if self.inner.fast_write_wire(wire).await? {
                        return Ok(OpenBatch::Ready(stream));
                    }
                }
            }
            return match self.inner.enqueue_small_ack(small).await {
                Ok(rx) => Ok(OpenBatch::Pending(stream, rx)),
                Err(err) => {
                    self.inner.remove_failed_stream(id);
                    Err(err)
                }
            };
        }
        let mut frames = Vec::with_capacity(non_empty + 2);
        frames.push(MuxFrame::StreamOpen {
            stream_id: id,
            kind,
        });
        for payload in payload_frames {
            if payload.len() <= chunk_limit {
                if !payload.is_empty() {
                    frames.push(MuxFrame::StreamData {
                        stream_id: id,
                        data: payload,
                    });
                }
            } else {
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
        }
        if finish {
            frames.push(MuxFrame::StreamFin { stream_id: id });
        }
        if self.inner.pending_outbound.load(Ordering::Acquire) == 0 {
            let total = frames.iter().fold(0usize, |acc, f| {
                acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
            });
            let refs: Vec<&MuxFrame> = frames.iter().collect();
            if total > 2048 && refs.len() <= MAX_SCATTER_FRAMES {
                if self.inner.fast_write_frame_refs(&refs).await? {
                    return Ok(OpenBatch::Ready(stream));
                }
            } else if let Some(wire) = encode_refs_wire(&refs) {
                if self.inner.fast_write_wire(wire).await? {
                    return Ok(OpenBatch::Ready(stream));
                }
            }
        }
        match self.inner.enqueue_frames_ack(frames).await {
            Ok(rx) => Ok(OpenBatch::Pending(stream, rx)),
            Err(err) => {
                self.inner.remove_failed_stream(id);
                Err(err)
            }
        }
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
    chunks: ChunkQueue,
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
        let first_len = self.chunks.front_len();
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

enum ParseStep {
    Frame(Frame),
    Eof,
    NeedMore,
}

fn parse_assembler(asm: &mut FrameAssembler, limits: &FrameLimits) -> Result<ParseStep, RpcError> {
    if asm.header.is_none() {
        if asm.queued < FrameHeader::LEN {
            if asm.eof {
                if asm.queued == 0 {
                    return Ok(ParseStep::Eof);
                }
                return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("truncated stream frame header"));
            }
            return Ok(ParseStep::NeedMore);
        }
        let mut hbytes = [0u8; FrameHeader::LEN];
        if asm.chunks.copy_out(FrameHeader::LEN, &mut hbytes) {
            asm.queued -= FrameHeader::LEN;
        } else {
            let taken = asm.take(FrameHeader::LEN).ok_or_else(|| {
                RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("truncated stream frame header")
            })?;
            if taken.len() != FrameHeader::LEN {
                return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("truncated stream frame header"));
            }
            hbytes.copy_from_slice(&taken);
        }
        let header = FrameHeader::decode(&hbytes).map_err(proto_to_rpc)?;
        header.validate(limits).map_err(proto_to_rpc)?;
        asm.header = Some(header);
    }
    let header = asm.header;
    let Some(header) = header else {
        return Ok(ParseStep::NeedMore);
    };
    let len = header.len as usize;
    if asm.queued < len {
        if asm.eof {
            return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                .with_message("truncated stream frame payload"));
        }
        return Ok(ParseStep::NeedMore);
    }
    let payload = asm.take(len).unwrap_or_default();
    asm.header = None;
    Ok(ParseStep::Frame(Frame {
        ty: header.ty,
        flags: header.flags,
        payload,
    }))
}

/// One logical stream within a [`MuxConnection`].
pub struct MuxStream {
    conn: MuxConnection,
    id: u64,
    kind: StreamKind,
    local_initiator: bool,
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
        let non_empty = payload_frames.iter().filter(|p| !p.is_empty()).count();
        let use_small = non_empty + usize::from(finish) <= SMALL_FRAMES
            && payload_frames.iter().all(|p| p.len() <= chunk_limit);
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
        if use_small {
            let mut small = SmallFrames::new();
            for payload in payload_frames {
                if payload.is_empty() {
                    continue;
                }
                let _ = small.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: payload,
                });
            }
            if finish {
                let _ = small.push(MuxFrame::StreamFin { stream_id: self.id });
            }
            if small.len == 0 {
                return Ok(());
            }
            return self.conn.inner.send_small_ack(small).await;
        }
        let mut frames = Vec::with_capacity(non_empty + 1);
        for payload in payload_frames {
            if payload.len() <= chunk_limit {
                if !payload.is_empty() {
                    frames.push(MuxFrame::StreamData {
                        stream_id: self.id,
                        data: payload,
                    });
                }
            } else {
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
        }
        if finish {
            frames.push(MuxFrame::StreamFin { stream_id: self.id });
        }
        if frames.is_empty() {
            return Ok(());
        }
        self.conn.inner.send_frames_ack(frames).await
    }

    /// Send a contiguous byte buffer containing one or more complete stream
    /// frames using as few MuxFrame chunks as allowed by
    /// `max_mux_frame_payload`, awaiting credit and write completion once for
    /// the whole batch when it fits the current windows.
    /// Send a complete 6-byte stream-frame header plus payload. Payloads whose
    /// stream frame fits in one MuxFrame are written directly (stack-copied for
    /// small frames, scatter-gathered zero-copy for larger ones); others fall
    /// back to the general segmented path.
    pub(crate) async fn send_encoded_frame(
        &self,
        frame_header: [u8; crate::proto::STREAM_FRAME_HEADER_LEN],
        payload: Bytes,
        finish: bool,
    ) -> Result<(), RpcError> {
        let total = crate::proto::STREAM_FRAME_HEADER_LEN.saturating_add(payload.len());
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        if !finish && total <= chunk_limit.min(MAX_MUX_FRAME_PAYLOAD) {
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
                    }
                    st.conn_send_credit -= total as u32;
                    true
                } else {
                    false
                }
            };
            if fits {
                if self
                    .conn
                    .inner
                    .fast_write_encoded_frame(self.id, frame_header, &payload)
                    .await?
                {
                    return Ok(());
                }
                // Fast path did not write any bytes (busy/would-block); refund
                // the locally reserved credit and use the general writer path.
                let mut st = lock(&self.conn.inner.state);
                if let Some(stream) = st.streams.get_mut(&self.id) {
                    if stream.reset.is_none() {
                        stream.send_credit_stream =
                            stream.send_credit_stream.saturating_add(total as u32);
                        st.conn_send_credit = st.conn_send_credit.saturating_add(total as u32);
                    }
                }
            }
        }
        let header = Bytes::copy_from_slice(&frame_header);
        self.send_bytes_parts(&[header, payload], finish).await
    }

    /// Send one or more byte segments as a contiguous logical stream payload
    /// (optionally followed by FIN) in a single write transaction when window
    /// credit allows. Segments are split into `STREAM_DATA` chunks without
    /// copying their bytes; small frame counts are written with scatter-gather.
    pub(crate) async fn send_bytes_parts(
        &self,
        parts: &[Bytes],
        finish: bool,
    ) -> Result<(), RpcError> {
        let total = parts
            .iter()
            .fold(0usize, |acc, part| acc.saturating_add(part.len()));
        if total == 0 {
            return if finish { self.finish().await } else { Ok(()) };
        }
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let mut chunk_count = 0usize;
        for part in parts {
            if !part.is_empty() {
                chunk_count = chunk_count.saturating_add(part.len().div_ceil(chunk_limit));
            }
        }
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
            let data = if parts.len() == 1 {
                parts[0].clone()
            } else {
                let mut buf = Vec::new();
                buf.try_reserve_exact(total).map_err(|_| {
                    RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                        .with_message("stream payload allocation failed")
                })?;
                for part in parts {
                    buf.extend_from_slice(part);
                }
                Bytes::from(buf)
            };
            self.send_bytes(data).await?;
            if finish {
                self.finish().await?;
            }
            return Ok(());
        }
        if chunk_count.saturating_add(usize::from(finish)) <= SMALL_FRAMES {
            let mut small = SmallFrames::new();
            for part in parts {
                if part.is_empty() {
                    continue;
                }
                if part.len() <= chunk_limit {
                    let _ = small.push(MuxFrame::StreamData {
                        stream_id: self.id,
                        data: part.clone(),
                    });
                    continue;
                }
                let mut rest = part.clone();
                while !rest.is_empty() {
                    let n = rest.len().min(chunk_limit);
                    let chunk = if n == rest.len() {
                        rest.split_off(0)
                    } else {
                        rest.split_to(n)
                    };
                    let _ = small.push(MuxFrame::StreamData {
                        stream_id: self.id,
                        data: chunk,
                    });
                }
            }
            if finish {
                let _ = small.push(MuxFrame::StreamFin { stream_id: self.id });
            }
            if small.len == 0 {
                return Ok(());
            }
            return self.conn.inner.send_small_ack(small).await;
        }
        let mut frames = Vec::with_capacity(chunk_count.saturating_add(usize::from(finish)));
        for part in parts {
            if part.is_empty() {
                continue;
            }
            if part.len() <= chunk_limit {
                frames.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: part.clone(),
                });
                continue;
            }
            let mut rest = part.clone();
            while !rest.is_empty() {
                let n = rest.len().min(chunk_limit);
                let chunk = if n == rest.len() {
                    rest.split_off(0)
                } else {
                    rest.split_to(n)
                };
                frames.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: chunk,
                });
            }
        }
        if finish {
            frames.push(MuxFrame::StreamFin { stream_id: self.id });
        }
        self.conn.inner.send_frames_ack(frames).await
    }

    pub(crate) async fn send_bytes_batched(
        &self,
        data: Bytes,
        finish: bool,
    ) -> Result<(), RpcError> {
        if data.is_empty() {
            return if finish { self.finish().await } else { Ok(()) };
        }
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let total = data.len();
        let chunk_count = total.div_ceil(chunk_limit);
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
            self.send_bytes(data).await?;
            if finish {
                self.finish().await?;
            }
            return Ok(());
        }
        let mut rest = data;
        if chunk_count + usize::from(finish) <= SMALL_FRAMES {
            let mut small = SmallFrames::new();
            while !rest.is_empty() {
                let n = rest.len().min(chunk_limit);
                let chunk = rest.split_to(n);
                let _ = small.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: chunk,
                });
            }
            if finish {
                let _ = small.push(MuxFrame::StreamFin { stream_id: self.id });
            }
            if small.len == 0 {
                return Ok(());
            }
            return self.conn.inner.send_small_ack(small).await;
        }
        let mut frames = Vec::with_capacity(chunk_count + usize::from(finish));
        while !rest.is_empty() {
            let n = rest.len().min(chunk_limit);
            let chunk = rest.split_to(n);
            frames.push(MuxFrame::StreamData {
                stream_id: self.id,
                data: chunk,
            });
        }
        if finish {
            frames.push(MuxFrame::StreamFin { stream_id: self.id });
        }
        self.conn.inner.send_frames_ack(frames).await
    }

    /// Optimized two-frame finish path for unary-style response batches
    /// (optional MESSAGE frame + STATUS frame + FIN) with inline storage.
    pub(crate) async fn send_two_frames_and_finish(
        &self,
        first: Option<Bytes>,
        second: Option<Bytes>,
        finish: bool,
    ) -> Result<(), RpcError> {
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let first_len = first.as_ref().map_or(0, |b| b.len());
        let second_len = second.as_ref().map_or(0, |b| b.len());
        let total = first_len.saturating_add(second_len);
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
            let fits_credit = total <= stream_credit.min(conn_credit) as usize;
            if fits_credit && first_len <= chunk_limit && second_len <= chunk_limit {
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
            if let Some(frame) = first {
                self.send_bytes(frame).await?;
            }
            if let Some(frame) = second {
                self.send_bytes(frame).await?;
            }
            if finish {
                self.finish().await?;
            }
            return Ok(());
        }
        let mut small = SmallFrames::new();
        if let Some(frame) = first {
            if !frame.is_empty() {
                let _ = small.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: frame,
                });
            }
        }
        if let Some(frame) = second {
            if !frame.is_empty() {
                let _ = small.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: frame,
                });
            }
        }
        if finish {
            let _ = small.push(MuxFrame::StreamFin { stream_id: self.id });
        }
        if small.len == 0 {
            return Ok(());
        }
        self.conn.inner.send_small_ack(small).await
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
        let (buffered, _, waker) = {
            let mut st = lock(&self.conn.inner.state);
            abort_stream_locked(&mut st, self.id, code, false)
        };
        if let Some(w) = waker {
            w.wake();
        }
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
        let (buffered, _, waker) = {
            let mut st = lock(&self.conn.inner.state);
            abort_stream_locked(&mut st, self.id, code, true)
        };
        if let Some(w) = waker {
            w.wake();
        }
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
    /// Attempt to assemble a frame from already-buffered data without
    /// awaiting. Returns `Ok(Some(Some(frame)))`, `Ok(Some(None))` for EOF,
    /// or `Ok(None)` when more socket data is needed.
    pub fn try_read_frame(&self, limits: &FrameLimits) -> Result<Option<Option<Frame>>, RpcError> {
        let mut st = lock(&self.conn.inner.state);
        if let Some(stream) = st.streams.get_mut(&self.id) {
            match parse_assembler(&mut stream.assembler, limits)? {
                ParseStep::Frame(frame) => Ok(Some(Some(frame))),
                ParseStep::Eof => Ok(Some(None)),
                ParseStep::NeedMore => Ok(None),
            }
        } else if st.completed.contains_key(&self.id) {
            Ok(Some(None))
        } else if let Some(err) = st.closed.clone() {
            Err(err)
        } else {
            Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                .with_message("stream closed"))
        }
    }

    pub async fn read_frame(&self, limits: &FrameLimits) -> Result<Option<Frame>, RpcError> {
        loop {
            if let Some(res) = self.try_read_frame(limits)? {
                return Ok(res);
            }
            let chunk = self.recv_raw_chunk().await?;
            let mut st = lock(&self.conn.inner.state);
            if let Some(stream) = st.streams.get_mut(&self.id) {
                match chunk {
                    Some(c) => stream.assembler.push(c),
                    None => stream.assembler.eof = true,
                }
            } else if st.completed.contains_key(&self.id) {
                return Ok(None);
            } else if let Some(err) = st.closed.clone() {
                return Err(err);
            } else {
                return Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                    .with_message("stream closed"));
            }
        }
    }

    fn poll_recv_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut st = lock(&self.conn.inner.state);
        if st.closed.is_some() {
            return Poll::Ready(());
        }
        if let Some(stream) = st.streams.get_mut(&self.id) {
            if stream.reset.is_some() || stream.remote_fin || !stream.recv_buf.is_empty() {
                return Poll::Ready(());
            }
            stream.recv_waker = Some(cx.waker().clone());
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    async fn recv_raw_chunk(&self) -> Result<Option<Bytes>, RpcError> {
        loop {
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
            std::future::poll_fn(|cx| self.poll_recv_ready(cx)).await;
        }
    }

    /// Release stream state after normal completion. Safe to call multiple
    /// times; returns buffered connection credit if any data was unread.
    pub async fn release(&self) {
        if self.released.swap(true, Ordering::AcqRel) {
            return;
        }
        let (buffered, waker) = {
            let mut st = lock(&self.conn.inner.state);
            let mut buffered = 0u32;
            let mut waker = None;
            if let Some(stream) = st.streams.remove(&self.id) {
                buffered = stream.recv_window.buffered();
                let mut stream = stream;
                waker = stream.recv_waker.take();
                stream.recv_window.discard();
                stream.recv_buf.clear();
                st.conn_recv_available = st
                    .conn_recv_available
                    .saturating_add(buffered)
                    .min(st.local_conn_recv_window);
            }
            buffered = buffered.saturating_add(take_conn_credit_locked(&mut st, true));
            MuxConn::record_completed(&mut st, self.id);
            (buffered, waker)
        };
        if let Some(w) = waker {
            w.wake();
        }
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
        let (buffered, _, waker) = {
            let mut st = lock(&self.conn.inner.state);
            abort_stream_locked(&mut st, self.id, code, !send_reset)
        };
        if let Some(w) = waker {
            w.wake();
        }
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
        let mut waker = None;
        {
            let mut st = lock(&self.conn.inner.state);
            if st.closed.is_some() {
                if let Some(stream) = st.streams.remove(&self.id) {
                    let mut stream = stream;
                    waker = stream.recv_waker.take();
                    stream.recv_window.discard();
                    stream.recv_buf.clear();
                }
                MuxConn::record_completed(&mut st, self.id);
                drop(st);
                if let Some(w) = waker {
                    w.wake();
                }
                return;
            }
            if let Some(stream) = st.streams.remove(&self.id) {
                buffered = stream.recv_window.buffered();
                let mut stream = stream;
                waker = stream.recv_waker.take();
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
        if let Some(w) = waker {
            w.wake();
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

async fn ensure_read_bytes(
    conn: &Arc<MuxConn>,
    read: &mut OwnedReadHalf,
    buf: &mut BytesMut,
    needed: usize,
) -> Result<(), Option<RpcError>> {
    while buf.len() < needed {
        buf.reserve((needed - buf.len()).max(4096));
        let notified = conn.close_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(err) = conn.closed_error() {
            return Err(Some(err));
        }
        let res = tokio::select! {
            biased;
            _ = &mut notified => return Err(None),
            res = read.read_buf(buf) => res,
        };
        match res {
            Ok(0) => {
                return Err(Some(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("connection closed by peer"),
                ))
            }
            Ok(_) => {}
            Err(e) => {
                return Err(Some(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message(format!("read failed: {e}")),
                ))
            }
        }
    }
    Ok(())
}

async fn reader_task(mut read: OwnedReadHalf, conn: Arc<MuxConn>, incoming: IncomingSink) {
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut wakers: Vec<Waker> = Vec::new();
    loop {
        if conn.is_closed() {
            break;
        }
        if let Err(err) =
            ensure_read_bytes(&conn, &mut read, &mut read_buf, MUX_FRAME_HEADER_LEN).await
        {
            if let Some(err) = err {
                conn.close_with(err);
            }
            break;
        }
        let mut notify_after = false;
        let mut header_error = false;
        wakers.clear();
        loop {
            if read_buf.len() < MUX_FRAME_HEADER_LEN {
                break;
            }
            let header = match MuxFrameHeader::decode(&read_buf[..MUX_FRAME_HEADER_LEN]) {
                Ok(h) => h,
                Err(_) => {
                    header_error = true;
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
                return;
            }
            let payload_len = header.payload_len as usize;
            let total = MUX_FRAME_HEADER_LEN.saturating_add(payload_len);
            if read_buf.len() < total {
                break;
            }
            let mut frame_bytes = read_buf.split_to(total);
            let payload = if payload_len > 0 {
                let _header_bytes = frame_bytes.split_to(MUX_FRAME_HEADER_LEN);
                frame_bytes.freeze()
            } else {
                Bytes::new()
            };
            let frame = match MuxFrame::decode_owned(&header, payload) {
                Ok(f) => f,
                Err(e) => {
                    conn.close_with(protocol_error(mux_error_message(e)));
                    let _ = conn
                        .enqueue_control(MuxFrame::GoAway {
                            last_accepted_stream_id: conn.last_inbound_stream_id(),
                        })
                        .await;
                    return;
                }
            };
            if let Err(err) = handle_inbound_frame(&conn, frame, &incoming, &mut wakers).await {
                for w in wakers.drain(..) {
                    w.wake();
                }
                conn.close_with(err);
                let _ = conn
                    .enqueue_control(MuxFrame::GoAway {
                        last_accepted_stream_id: conn.last_inbound_stream_id(),
                    })
                    .await;
                return;
            }
            notify_after = true;
        }
        for w in wakers.drain(..) {
            w.wake();
        }
        if notify_after {
            conn.notify.notify_waiters();
        }
        if header_error {
            conn.close_with(protocol_error("invalid mux frame header"));
            break;
        }
        if read_buf.len() >= MUX_FRAME_HEADER_LEN {
            if let Ok(header) = MuxFrameHeader::decode(&read_buf[..MUX_FRAME_HEADER_LEN]) {
                if header.validate().is_ok() {
                    let total = MUX_FRAME_HEADER_LEN.saturating_add(header.payload_len as usize);
                    if read_buf.len() < total {
                        if let Err(err) =
                            ensure_read_bytes(&conn, &mut read, &mut read_buf, total).await
                        {
                            if let Some(err) = err {
                                conn.close_with(err);
                            }
                            break;
                        }
                    }
                } else {
                    conn.close_with(protocol_error("invalid mux frame header"));
                    let _ = conn
                        .enqueue_control(MuxFrame::GoAway {
                            last_accepted_stream_id: conn.last_inbound_stream_id(),
                        })
                        .await;
                    break;
                }
            } else {
                conn.close_with(protocol_error("invalid mux frame header"));
                break;
            }
        }
    }
}

async fn handle_inbound_frame(
    conn: &Arc<MuxConn>,
    frame: MuxFrame,
    incoming: &IncomingSink,
    wakers: &mut Vec<Waker>,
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
                            recv_buf: ChunkQueue::default(),
                            assembler: FrameAssembler::default(),
                            recv_window: RecvWindow::new(stream_recv_window),
                            send_credit_stream: send_window,
                            cancel: None,
                            recv_waker: None,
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
                    released: AtomicBool::new(false),
                });
                match incoming {
                    IncomingSink::Channel(tx) => {
                        if tx.send(stream).await.is_err() {
                            return Err(protocol_error("incoming stream channel closed"));
                        }
                    }
                    IncomingSink::Handler(handler) => handler(stream),
                }
            }
        }
        MuxFrame::StreamData { stream_id, data } => {
            let n = data.len();
            let mut frames: Vec<MuxFrame> = Vec::new();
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
                            if let Some(w) = stream.recv_waker.take() {
                                wakers.push(w);
                            }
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
                            if let Some(w) = stream.recv_waker.take() {
                                wakers.push(w);
                            }
                            st.conn_recv_available -= n as u32;
                        }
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
                    if let Some(w) = stream.recv_waker.take() {
                        wakers.push(w);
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
                    let (buffered, _, w) = abort_stream_locked(
                        &mut st,
                        stream_id,
                        proto::reset_code::PROTOCOL_ERROR,
                        false,
                    );
                    if let Some(w) = w {
                        wakers.push(w);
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
                }
            }
            for f in frames {
                conn.enqueue_control(f).await?;
            }
        }
        MuxFrame::StreamReset {
            stream_id,
            error_code,
        } => {
            let (buffered, waker);
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if st.streams.contains_key(&stream_id) {
                    let (b, _, w) = abort_stream_locked(&mut st, stream_id, error_code, false);
                    buffered = b;
                    waker = w;
                } else if st.completed.contains_key(&stream_id) {
                    return Ok(());
                } else {
                    return Err(protocol_error(format!(
                        "STREAM_RESET on unopened stream {stream_id}"
                    )));
                }
            }
            if let Some(w) = waker {
                wakers.push(w);
            }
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
            let (buffered, waker);
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if st.streams.contains_key(&stream_id) {
                    let (b, _, w) = abort_stream_locked(&mut st, stream_id, error_code, true);
                    buffered = b;
                    waker = w;
                } else if st.completed.contains_key(&stream_id) {
                    return Ok(());
                } else {
                    return Err(protocol_error(format!(
                        "STOP_SENDING on unopened stream {stream_id}"
                    )));
                }
            }
            if let Some(w) = waker {
                wakers.push(w);
            }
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

async fn write_small_frames_scatter(
    write: &mut OwnedWriteHalf,
    small: &SmallFrames,
) -> std::io::Result<()> {
    const EMPTY: MuxFrame = MuxFrame::Ping;
    let mut refs: [&MuxFrame; SMALL_FRAMES] = [&EMPTY; SMALL_FRAMES];
    let mut count = 0usize;
    for frame in small.frames.iter().flatten() {
        if count < SMALL_FRAMES {
            refs[count] = frame;
            count += 1;
        }
    }
    if count == 1 {
        return write_frame_scatter(write, refs[0]).await;
    }
    let total = refs[..count].iter().fold(0usize, |acc, f| {
        acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
    });
    if total <= 2048 {
        let mut buf = [0u8; 2048];
        let mut off = 0usize;
        for frame in &refs[..count] {
            let n = frame.encode_into_slice(&mut buf[off..]).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("mux frame encode failed: {e}"),
                )
            })?;
            off += n;
        }
        return write.write_all(&buf[..off]).await;
    }
    if total <= 128 * 1024 {
        let mut buf = Vec::with_capacity(total);
        for frame in &refs[..count] {
            frame.encode_into(&mut buf).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("mux frame encode failed: {e}"),
                )
            })?;
        }
        return write.write_all(&buf).await;
    }
    for frame in &refs[..count] {
        write_frame_scatter(write, frame).await?;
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
    if total <= 2048 {
        let mut buf = [0u8; 2048];
        let mut off = 0usize;
        for frame in frames {
            let n = frame.encode_into_slice(&mut buf[off..]).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("mux frame encode failed: {e}"),
                )
            })?;
            off += n;
        }
        return write.write_all(&buf[..off]).await;
    }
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
    write: Arc<tokio::sync::Mutex<Option<OwnedWriteHalf>>>,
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
        let mut guard = write.lock().await;
        if let Some(err) = conn.closed_error() {
            conn.unmark_outbound();
            if let Some(ack) = out.ack {
                let _ = ack.send(Err(err));
            }
            break;
        }
        let Some(writer) = guard.as_mut() else {
            conn.unmark_outbound();
            if let Some(ack) = out.ack {
                let _ = ack.send(Err(RpcError::new(
                    StatusCode::Unavailable,
                    Origin::Transport,
                )
                .with_message("mux writer closed")));
            }
            break;
        };
        let write_fut = async {
            match &out.frames {
                OutboundFrames::Single(frame) => write_frame_scatter(writer, frame)
                    .await
                    .map_err(|e| e.to_string()),
                OutboundFrames::Small(small) => write_small_frames_scatter(writer, small)
                    .await
                    .map_err(|e| e.to_string()),
                OutboundFrames::Batch(frames) => write_frames_scatter(writer, frames)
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
        match write_res {
            Ok(()) => {
                drop(guard);
                conn.unmark_outbound();
                if let Some(ack) = out.ack {
                    let _ = ack.send(Ok(()));
                }
            }
            Err(e) => {
                let _ = guard.take();
                drop(guard);
                conn.unmark_outbound();
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message(format!("mux write failed: {e}"));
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
