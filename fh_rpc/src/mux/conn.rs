//! TCP multiplexing connection runtime: reader/writer tasks, logical streams,
//! credit flow control and reset handling (DESIGN 6.2, 6.9).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Notify};

use crate::cancel::CancelHandle;
use crate::config::{CompressionAlgorithm, MuxConfig};
use crate::error::{Origin, RpcError, StatusCode};
use crate::proto::compression::GrowBudget;
use crate::proto::{
    self, Frame, FrameHeader, FrameLimits, FrameType, ProtoError, FRAME_FLAG_COMPRESSED,
    STATUS_FIXED_OVERHEAD,
};

use super::flow::RecvWindow;
use super::frame::{
    ConnectionPreface, MuxFrame, MuxFrameHeader, StreamKind, FRAME_STREAM_DATA,
    MAX_MUX_FRAME_PAYLOAD, MUX_FRAME_HEADER_LEN,
};

const OUTBOUND_CAPACITY: usize = 1024;
const CONTROL_OVERFLOW_LIMIT: usize = 256;
const COMPLETED_HISTORY: usize = 4096;
/// Largest MuxFrame control payload (GOAWAY 8 bytes); control frames do not
/// consume the logical stream window and need this extra read allowance when
/// stream buffers are full.
const MAX_MUX_CONTROL_PAYLOAD: usize = 8;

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
enum FastOutcome {
    Done,
    Pending(oneshot::Receiver<Result<(), RpcError>>),
    Fallback,
}

/// Locally reserved stream/connection send credit. Dropping an uncommitted
/// guard refunds the reservation; committing transfers ownership to bytes that
/// were written/enqueued (even if the caller is cancelled while awaiting ack).
#[derive(Clone, Copy)]
struct CreditPart {
    stream_bytes: u32,
    conn_bytes: u32,
    opened: bool,
    fin: bool,
}

struct CreditGuard {
    conn: Arc<MuxConn>,
    stream_id: u64,
    /// Outstanding (still refundable) reservation for this stream/connection.
    stream_credit: u32,
    conn_credit: u32,
    finish: bool,
    finish_committed: bool,
    mark_opened: bool,
    opened_committed: bool,
}

impl CreditGuard {
    fn new(conn: Arc<MuxConn>, stream_id: u64, stream_credit: u32, conn_credit: u32) -> Self {
        CreditGuard {
            conn,
            stream_id,
            stream_credit,
            conn_credit,
            finish: false,
            finish_committed: false,
            mark_opened: false,
            opened_committed: false,
        }
    }

    fn with_finish(mut self, finish: bool) -> Self {
        self.finish = finish;
        self
    }

    fn mark_opened(mut self) -> Self {
        self.mark_opened = true;
        self
    }

    /// Commit the entire remaining reservation and any open/FIN markers.
    fn commit(&mut self) {
        self.commit_parts(
            self.stream_credit,
            self.conn_credit,
            self.mark_opened && !self.opened_committed,
            self.finish && !self.finish_committed,
        );
    }

    /// Commit a portion of the reservation after a bounded batch has been
    /// written/enqueued. Any remaining bytes stay refundable if the sending
    /// future is cancelled/dropped before later batches are handed off.
    fn commit_parts(&mut self, stream_bytes: u32, conn_bytes: u32, opened: bool, fin: bool) {
        let stream_bytes = stream_bytes.min(self.stream_credit);
        let conn_bytes = conn_bytes.min(self.conn_credit);
        self.stream_credit -= stream_bytes;
        self.conn_credit -= conn_bytes;
        let did_open = opened && self.mark_opened && !self.opened_committed;
        let did_fin = fin && self.finish && !self.finish_committed;
        if did_open {
            self.opened_committed = true;
        }
        if did_fin {
            self.finish_committed = true;
        }
        if stream_bytes > 0 || did_open || did_fin {
            let mut st = lock(&self.conn.state);
            if let Some(stream) = st.streams.get_mut(&self.stream_id) {
                if stream_bytes > 0 {
                    stream.sent_data = true;
                }
                if did_open {
                    stream.opened = true;
                }
                if did_fin {
                    stream.local_fin_committed = true;
                }
            }
            drop(st);
            if did_fin {
                self.conn.notify.notify_waiters();
            }
        }
    }
}

impl Drop for CreditGuard {
    fn drop(&mut self) {
        let refund_stream = self.stream_credit;
        let refund_conn = self.conn_credit;
        let remove_fin = self.finish && !self.finish_committed;
        self.stream_credit = 0;
        self.conn_credit = 0;
        if refund_stream == 0 && refund_conn == 0 && !remove_fin {
            return;
        }
        let mut st = lock(&self.conn.state);
        st.conn_send_credit = st.conn_send_credit.saturating_add(refund_conn);
        if let Some(stream) = st.streams.get_mut(&self.stream_id) {
            if stream.reset.is_none() && stream.stop_sending.is_none() {
                stream.send_credit_stream = stream.send_credit_stream.saturating_add(refund_stream);
            }
            if remove_fin {
                stream.local_fin = false;
                stream.local_fin_committed = false;
            }
        }
        drop(st);
        self.conn.notify.notify_waiters();
    }
}

struct LocalFinGuard<'a> {
    stream: &'a MuxStream,
    armed: bool,
}

impl<'a> LocalFinGuard<'a> {
    fn new(stream: &'a MuxStream) -> Self {
        LocalFinGuard {
            stream,
            armed: true,
        }
    }
    fn commit(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        {
            let mut st = lock(&self.stream.conn.inner.state);
            if let Some(s) = st.streams.get_mut(&self.stream.id) {
                s.local_fin_committed = true;
            }
        }
        self.stream.conn.inner.notify.notify_waiters();
    }
}

impl Drop for LocalFinGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            {
                let mut st = lock(&self.stream.conn.inner.state);
                if let Some(s) = st.streams.get_mut(&self.stream.id) {
                    s.local_fin = false;
                    s.local_fin_committed = false;
                }
            }
            self.stream.conn.inner.notify.notify_waiters();
        }
    }
}

/// Removes a locally allocated stream if opening is cancelled before
/// STREAM_OPEN is committed to the writer queue.
struct OpenStreamGuard {
    conn: Arc<MuxConn>,
    id: u64,
    armed: bool,
}

impl OpenStreamGuard {
    fn new(conn: Arc<MuxConn>, id: u64) -> Self {
        OpenStreamGuard {
            conn,
            id,
            armed: true,
        }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for OpenStreamGuard {
    fn drop(&mut self) {
        if self.armed {
            self.conn.remove_failed_stream(self.id);
        }
    }
}

// Stack variant intentionally inlines 2 KiB to avoid a heap allocation on the
// common small-frame write path.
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
    /// Tail buffer coalescing many small stream chunks so that 1-byte
    /// `STREAM_DATA` frames cannot amplify queue metadata unboundedly.
    small: BytesMut,
}

const SMALL_CHUNK_COALESCE_LIMIT: usize = 16 * 1024;
const SMALL_CHUNK_MAX: usize = 1024;
const SMALL_SLAB_SIZE: usize = 512;

impl ChunkQueue {
    fn push_raw_back(&mut self, chunk: Bytes) {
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

    fn flush_small(&mut self) {
        if !self.small.is_empty() {
            let b = std::mem::take(&mut self.small).freeze();
            self.push_raw_back(b);
        }
    }

    fn promote_small(&mut self) {
        if self.first.is_none() && !self.small.is_empty() {
            let b = std::mem::take(&mut self.small).freeze();
            self.first = Some(b);
            self.first_off = 0;
        }
    }

    fn push_back(&mut self, chunk: Bytes) {
        if chunk.is_empty() {
            return;
        }
        // Keep the first few chunks zero-copy (the common case for small RPC
        // frames); once many tiny chunks accumulate, coalesce subsequent ones
        // into a bounded staging buffer so metadata cannot grow with frame
        // count.
        if chunk.len() <= SMALL_CHUNK_MAX && (!self.small.is_empty() || self.rest.len() >= 16) {
            self.small.extend_from_slice(&chunk);
            if self.small.len() >= SMALL_CHUNK_COALESCE_LIMIT {
                self.flush_small();
            }
        } else {
            self.flush_small();
            self.push_raw_back(chunk);
        }
    }

    fn push_front(&mut self, chunk: Bytes) {
        if chunk.is_empty() {
            return;
        }
        self.flush_small();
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
        self.promote_small();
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

    fn total_len(&self) -> usize {
        let first = self
            .first
            .as_ref()
            .map_or(0, |b| b.len().saturating_sub(self.first_off));
        first
            .saturating_add(self.rest.iter().map(|b| b.len()).sum::<usize>())
            .saturating_add(self.small.len())
    }

    fn is_empty(&self) -> bool {
        self.front_len() == 0
    }

    fn front_len(&self) -> usize {
        if let Some(b) = self.first.as_ref() {
            b.len().saturating_sub(self.first_off)
        } else {
            self.small.len()
        }
    }

    /// Copy `out.len()` bytes starting at logical offset `start` without
    /// consuming or mutating the queue. Returns false when fewer bytes exist.
    fn copy_range(&self, start: usize, out: &mut [u8]) -> bool {
        let mut skip = start;
        let mut written = 0usize;
        let mut take_seg = |seg: &[u8]| -> bool {
            let mut seg = seg;
            if skip >= seg.len() {
                skip -= seg.len();
                return true;
            }
            seg = &seg[skip..];
            skip = 0;
            let n = seg.len().min(out.len() - written);
            out[written..written + n].copy_from_slice(&seg[..n]);
            written += n;
            written == out.len()
        };
        if let Some(first) = self.first.as_ref() {
            if take_seg(&first[self.first_off..]) {
                return true;
            }
        }
        for chunk in &self.rest {
            if take_seg(chunk) {
                return true;
            }
        }
        take_seg(&self.small)
    }

    fn copy_out(&mut self, n: usize, out: &mut [u8]) -> bool {
        if self.front_len() < n {
            return false;
        }
        self.promote_small();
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
        self.small = BytesMut::new();
    }
}

struct StreamState {
    kind: StreamKind,
    local_initiator: bool,
    local_fin: bool,
    local_fin_committed: bool,
    remote_fin: bool,
    reset: Option<u32>,
    received_reset: Option<u32>,
    /// call_id decoded from a buffered response PREAMBLE when a remote RESET
    /// arrives before the stream's first frame was consumed.
    reset_preamble_call_id: Option<u64>,
    stop_sending: Option<u32>,
    opened: bool,
    /// True after at least one request/payload data frame was committed to
    /// the wire (or writer queue) on this stream. Used to decide whether a
    /// transport failure happened before any request bytes left the client.
    sent_data: bool,
    recv_buf: ChunkQueue,
    assembler: FrameAssembler,
    recv_window: RecvWindow,
    send_credit_stream: u32,
    cancel: Option<CancelHandle>,
    recv_waker: Option<Waker>,
}

impl StreamState {
    fn terminal(&self) -> bool {
        if self.reset.is_some() {
            return true;
        }
        match self.kind {
            StreamKind::Uni => {
                if self.local_initiator {
                    self.local_fin
                } else {
                    self.remote_fin
                }
            }
            StreamKind::Bidi => self.local_fin && self.remote_fin,
        }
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
            stream.assembler = FrameAssembler::default();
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
    last_accepted_inbound_stream_id: u64,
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

struct DecompressionBudget {
    limit: usize,
    inflight: AtomicUsize,
    released: Notify,
}

impl DecompressionBudget {
    /// Reserve an exact memory charge while keeping `wire_live` (currently
    /// buffered wire bytes) plus all live decompression reservations within
    /// `conn_recv_window`.
    #[cfg(test)]
    fn try_reserve_delta(&self, additional: usize, wire_live: usize) -> Option<usize> {
        if additional == 0 {
            return Some(0);
        }
        if wire_live >= self.limit {
            return None;
        }
        let cap = self.limit - wire_live;
        loop {
            let cur = self.inflight.load(Ordering::Acquire);
            let next = cur.checked_add(additional)?;
            if next > cap {
                return None;
            }
            if self
                .inflight
                .compare_exchange(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(additional);
            }
        }
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            self.inflight.fetch_sub(bytes, Ordering::AcqRel);
            self.released.notify_waiters();
        }
    }

    fn wait_released(&self) -> tokio::sync::futures::Notified<'_> {
        self.released.notified()
    }
}

/// Per-decompression RAII reservation session. It implements [`GrowBudget`]
/// so incremental output growth is charged before allocation; dropping an
/// unfinished session releases all committed bytes.
struct DecompressionSession<'a> {
    conn: &'a MuxConn,
    budget: &'a DecompressionBudget,
    committed: usize,
    armed: bool,
}

impl<'a> DecompressionSession<'a> {
    fn new(conn: &'a MuxConn, budget: &'a DecompressionBudget) -> Self {
        DecompressionSession {
            conn,
            budget,
            committed: 0,
            armed: true,
        }
    }

    /// Create a session whose upfront input+workspace charge was already
    /// reserved atomically with the frame pop under the connection state lock.
    fn with_committed(
        conn: &'a MuxConn,
        budget: &'a DecompressionBudget,
        committed: usize,
    ) -> Self {
        DecompressionSession {
            conn,
            budget,
            committed,
            armed: true,
        }
    }

    fn reserve(&mut self, additional: usize) -> bool {
        if additional == 0 {
            return true;
        }
        if !self.conn.try_reserve_decompression(self.budget, additional) {
            return false;
        }
        self.committed = self.committed.saturating_add(additional);
        true
    }

    /// Retain exactly `keep` bytes for the returned decompressed owner.
    fn finish(mut self, keep: usize) -> Option<usize> {
        if keep > self.committed {
            let extra = keep - self.committed;
            if !self.conn.try_reserve_decompression(self.budget, extra) {
                return None;
            }
            self.committed = self.committed.saturating_add(extra);
        }
        let release = self.committed.saturating_sub(keep);
        if release > 0 {
            self.budget.release(release);
        }
        self.committed = keep;
        self.armed = false;
        Some(keep)
    }
}

impl GrowBudget for DecompressionSession<'_> {
    fn grow(&mut self, additional: usize) -> bool {
        self.reserve(additional)
    }
}

impl Drop for DecompressionSession<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.budget.release(self.committed);
        }
    }
}

struct DecompressedOwner {
    data: Vec<u8>,
}

impl AsRef<[u8]> for DecompressedOwner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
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
    control_overflow: Mutex<VecDeque<MuxFrame>>,
    control_flushing: AtomicBool,
    compression: Option<CompressionAlgorithm>,
    compression_threshold: usize,
    is_client: bool,
    handle_refs: AtomicUsize,
    decompression_budget: Arc<DecompressionBudget>,
    read_buffered: AtomicUsize,
}

impl MuxConn {
    fn compress_stream_frames(&self, bytes: Bytes) -> Result<Bytes, RpcError> {
        let Some(algorithm) = self.compression else {
            return Ok(bytes);
        };
        if bytes.len() < proto::STREAM_FRAME_HEADER_LEN {
            return Ok(bytes);
        }
        let mut offset = 0usize;
        let mut out: Option<Vec<u8>> = None;
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            if remaining.len() < proto::STREAM_FRAME_HEADER_LEN {
                return Ok(bytes);
            }
            let header = match FrameHeader::decode(remaining) {
                Ok(h) => h,
                Err(_) => return Ok(bytes),
            };
            let payload_start = offset + proto::STREAM_FRAME_HEADER_LEN;
            let Some(end) = payload_start.checked_add(header.len as usize) else {
                return Ok(bytes);
            };
            if end > bytes.len() {
                return Ok(bytes);
            }
            let payload = &bytes[payload_start..end];
            let eligible = (header.ty == FrameType::Message.as_u8()
                || header.ty == FrameType::Status.as_u8())
                && header.flags == 0
                && payload.len() >= self.compression_threshold;
            let mut compressed_payload: Option<(FrameHeader, Vec<u8>)> = None;
            if eligible {
                let compressed = proto::compression::compress(algorithm, payload)
                    .map_err(|e| RpcError::local_message(StatusCode::Internal, e.message()))?;
                if compressed.len() < payload.len() {
                    if let Ok(new_len) = u32::try_from(compressed.len()) {
                        compressed_payload = Some((
                            FrameHeader {
                                ty: header.ty,
                                flags: header.flags | FRAME_FLAG_COMPRESSED,
                                len: new_len,
                            },
                            compressed,
                        ));
                    }
                }
            }
            if let Some((new_header, compressed)) = compressed_payload {
                let out = out.get_or_insert_with(|| {
                    let mut v = Vec::new();
                    // Copy the unchanged prefix only once, and only when
                    // compression actually changed a frame.
                    v.extend_from_slice(&bytes[..offset]);
                    v
                });
                out.extend_from_slice(&new_header.encode());
                out.extend_from_slice(&compressed);
            } else if let Some(out) = out.as_mut() {
                out.extend_from_slice(&bytes[offset..end]);
            }
            offset = end;
        }
        match out {
            Some(out) => Ok(Bytes::from(out)),
            None => Ok(bytes),
        }
    }

    /// Current live wire bytes (stream receive buffers plus actual read-buffer
    /// occupancy), computed under the connection state lock so reservation and
    /// inbound admission are serialized.
    fn live_wire_locked(st: &SharedState, read_buffered: usize) -> usize {
        st.streams
            .values()
            .map(|s| s.recv_window.buffered() as usize)
            .sum::<usize>()
            .saturating_add(read_buffered)
    }

    /// Reserve decompression memory dynamically against the current live wire
    /// bytes so concurrent inbound/read progress cannot stack beyond
    /// `conn_recv_window`. Holding the state lock makes the check atomic with
    /// `handle_inbound_frame` admission.
    fn try_reserve_decompression_locked(
        &self,
        st: &SharedState,
        budget: &DecompressionBudget,
        additional: usize,
    ) -> bool {
        if additional == 0 {
            return true;
        }
        let wire_live = Self::live_wire_locked(st, self.read_buffered.load(Ordering::Acquire));
        let limit = budget.limit.min(st.local_conn_recv_window as usize);
        let mut cur = budget.inflight.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(additional) else {
                return false;
            };
            if wire_live.saturating_add(next) > limit {
                return false;
            }
            if budget
                .inflight
                .compare_exchange(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
            cur = budget.inflight.load(Ordering::Acquire);
        }
    }

    fn try_reserve_decompression(&self, budget: &DecompressionBudget, additional: usize) -> bool {
        if additional == 0 {
            return true;
        }
        let st = lock(&self.state);
        self.try_reserve_decompression_locked(&st, budget, additional)
    }

    fn decompress_plan_for(
        &self,
        frame: &Frame,
        limits: &FrameLimits,
        max_window_payload: usize,
    ) -> Result<proto::compression::DecompressionPlan, RpcError> {
        let Some(algorithm) = self.compression else {
            return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                .with_message("compressed stream frame without negotiated compression"));
        };
        let max_output = match frame.ty {
            t if t == FrameType::Message.as_u8() => limits.max_message_size,
            t if t == FrameType::Status.as_u8() => limits.max_status_len(),
            _ => {
                return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("compressed non-payload stream frame"))
            }
        }
        .min(max_window_payload);
        if max_output == 0 {
            return Err(
                RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                    .with_message("decompressed payload exceeds receive window"),
            );
        }
        proto::compression::decompression_plan(algorithm, &frame.payload, max_output).map_err(|e| {
            match e {
                proto::compression::CompressionError::TooLarge { .. }
                | proto::compression::CompressionError::BudgetExhausted { .. } => {
                    RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                        .with_message(e.message())
                }
                other => RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message(other.message()),
            }
        })
    }

    fn decompress_stream_frame(
        &self,
        frame: Frame,
        limits: &FrameLimits,
        max_window_payload: usize,
    ) -> Result<Frame, RpcError> {
        self.decompress_stream_frame_with_plan(frame, limits, max_window_payload, None, 0)
    }

    fn decompress_stream_frame_with_plan(
        &self,
        frame: Frame,
        limits: &FrameLimits,
        max_window_payload: usize,
        precomputed: Option<proto::compression::DecompressionPlan>,
        precommitted: usize,
    ) -> Result<Frame, RpcError> {
        if frame.ty != FrameType::Message.as_u8() && frame.ty != FrameType::Status.as_u8() {
            return Ok(frame);
        }
        if frame.flags & FRAME_FLAG_COMPRESSED == 0 {
            return Ok(frame);
        }
        let Some(algorithm) = self.compression else {
            return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                .with_message("compressed stream frame without negotiated compression"));
        };
        let max_output = match frame.ty {
            t if t == FrameType::Message.as_u8() => limits.max_message_size,
            t if t == FrameType::Status.as_u8() => limits.max_status_len(),
            _ => {
                return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                    .with_message("compressed non-payload stream frame"))
            }
        }
        .min(max_window_payload);
        if max_output == 0 {
            return Err(
                RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                    .with_message("decompressed payload exceeds receive window"),
            );
        }
        // Compute the decoder workspace and any declared content size, then
        // reserve compressed input + workspace upfront (or reuse the charge
        // already reserved atomically when the frame was popped) and grow
        // output incrementally through `DecompressionSession`.
        let plan = match precomputed {
            Some(plan) => plan,
            None => self.decompress_plan_for(&frame, limits, max_window_payload)?,
        };
        let input_len = frame.payload.len();
        let mut session = if precommitted > 0 {
            DecompressionSession::with_committed(self, &self.decompression_budget, precommitted)
        } else {
            let mut session = DecompressionSession::new(self, &self.decompression_budget);
            if !session.reserve(input_len) || !session.reserve(plan.workspace) {
                return Err(
                    RpcError::new(StatusCode::ResourceExhausted, Origin::Transport).with_message(
                        "decompressed payload exceeds connection receive window budget",
                    ),
                );
            }
            session
        };
        let payload = match proto::compression::decompress_with_budget(
            algorithm,
            &frame.payload,
            max_output,
            &mut session,
        ) {
            Ok(payload) => payload,
            Err(e) => {
                return Err(match e {
                    proto::compression::CompressionError::TooLarge { .. }
                    | proto::compression::CompressionError::BudgetExhausted { .. } => {
                        RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                            .with_message(e.message())
                    }
                    other => RpcError::new(StatusCode::Internal, Origin::Transport)
                        .with_message(other.message()),
                });
            }
        };
        if frame.ty == FrameType::Message.as_u8() && payload.len() > limits.max_message_size {
            return Err(
                RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                    .with_message("decompressed message exceeds max_message_size"),
            );
        }
        if payload.is_empty() {
            let _ = session.finish(0);
            return Ok(Frame::new(frame.ty, 0, Bytes::new()));
        }
        // Release the decompression reservation once the frame is produced.
        // Delivered payloads are caller-owned exactly like uncompressed
        // Messages; retaining the charge here would let a unary/stream caller
        // holding the first message starve the gate for the terminal STATUS.
        let _ = session.finish(0);
        let owner = DecompressedOwner { data: payload };
        Ok(Frame::new(frame.ty, 0, Bytes::from_owner(owner)))
    }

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
        self.pong_notify.notify_waiters();
        self.close_notify.notify_waiters();
        if let Ok(mut guard) = self.write.try_lock() {
            let _ = guard.take();
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let write = Arc::clone(&self.write);
            handle.spawn(async move {
                let mut guard = write.lock().await;
                let _ = guard.take();
            });
        } else {
            let mut guard = self.write.blocking_lock();
            let _ = guard.take();
        }
    }

    /// Reserve the monotonic GOAWAY `last_accepted_stream_id` value. The
    /// accepted-stream snapshot is taken under the same state lock as the
    /// update so refused streams cannot raise it and repeated GOAWAYs cannot
    /// increase it.
    fn reserve_goaway_last(&self, requested: Option<u64>) -> Option<u64> {
        let mut st = lock(&self.state);
        if st.closed.is_some() {
            return None;
        }
        let target = match requested {
            Some(v) => v.min(st.last_accepted_inbound_stream_id),
            None => st.last_accepted_inbound_stream_id,
        };
        let effective = match st.sent_goaway_last {
            Some(prev) => prev.min(target),
            None => target,
        };
        st.sent_goaway_last = Some(effective);
        Some(effective)
    }

    /// Enqueue a best-effort GOAWAY, wait for the writer to flush it, then
    /// close the connection with `err`. Must be called before `close_with`
    /// (which marks the connection closed and refuses further enqueues).
    async fn fail_with_goaway(self: &Arc<Self>, err: RpcError) {
        if self.closed_error().is_some() {
            return;
        }
        let Some(last) = self.reserve_goaway_last(None) else {
            return;
        };
        // GOAWAY is best effort: bound both queueing and flushing so a stuck
        // writer or a peer that stops reading can never delay connection
        // close/waker notification indefinitely.
        let goaway_fut = async {
            let (tx, rx) = oneshot::channel();
            if self
                .send_outbound(Outbound::single(
                    MuxFrame::GoAway {
                        last_accepted_stream_id: last,
                    },
                    Some(tx),
                ))
                .await
                .is_ok()
            {
                let _ = rx.await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_millis(100), goaway_fut).await;
        self.close_with(err);
    }

    async fn goaway_and_wait(self: &Arc<Self>, requested: Option<u64>) {
        let Some(last) = self.reserve_goaway_last(requested) else {
            return;
        };
        let fut = async {
            let (tx, rx) = oneshot::channel();
            if self
                .send_outbound(Outbound::single(
                    MuxFrame::GoAway {
                        last_accepted_stream_id: last,
                    },
                    Some(tx),
                ))
                .await
                .is_ok()
            {
                let _ = rx.await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_millis(100), fut).await;
    }

    /// True if `id` belonged to an already-retired stream (completed, reset or
    /// skipped within the monotonic per-initiator ID space). This keeps late
    /// frames safe even after the bounded completion history evicts old IDs.
    fn stream_is_retired(&self, st: &SharedState, id: u64) -> bool {
        if st.completed.contains_key(&id) {
            return true;
        }
        let local_parity = if self.is_client { 0 } else { 1 };
        let (local_base, peer_base) = if self.is_client { (2, 3) } else { (3, 2) };
        if id % 2 == local_parity {
            // IDs below the initiator's base (e.g. server-owned id 1) are
            // illegal, not retired streams.
            id >= local_base && id < st.local_next_stream_id
        } else {
            id >= peer_base && id <= st.last_inbound_stream_id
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

    async fn send_outbound(&self, out: Outbound) -> Result<(), ()> {
        let permit = self.write_tx.reserve().await.map_err(|_| ())?;
        self.mark_outbound();
        permit.send(out);
        Ok(())
    }

    /// Reserve an outbound writer-queue slot before taking `open_lock`, so a
    /// full writer queue (peer/socket backpressure) never blocks stream-open
    /// serialization for other streams while the slot is awaited.
    async fn reserve_outbound_permit(
        self: &Arc<Self>,
    ) -> Result<mpsc::OwnedPermit<Outbound>, RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err.mark_pre_send());
        }
        self.write_tx.clone().reserve_owned().await.map_err(|_| {
            RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer closed")
                .mark_pre_send()
        })
    }

    fn send_outbound_permit(&self, permit: mpsc::OwnedPermit<Outbound>, out: Outbound) {
        self.mark_outbound();
        let _ = permit.send(out);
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

    fn enqueue_control_sync(self: &Arc<Self>, frame: MuxFrame) {
        if self.is_closed() {
            return;
        }
        let mut spawn_flusher = false;
        {
            let mut queue = lock(&self.control_overflow);
            if queue.is_empty() && !self.control_flushing.load(Ordering::Acquire) {
                match self.write_tx.try_reserve() {
                    Ok(permit) => {
                        self.mark_outbound();
                        permit.send(Outbound::single(frame, None));
                        return;
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Full(())) => {}
                    Err(_) => return,
                }
            }
            if queue.len() >= CONTROL_OVERFLOW_LIMIT {
                drop(queue);
                self.close_with(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("control frame backlog overflow"),
                );
                return;
            }
            queue.push_back(frame);
            if !self.control_flushing.swap(true, Ordering::AcqRel) {
                spawn_flusher = true;
            }
        }
        if spawn_flusher {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let conn = Arc::clone(self);
                handle.spawn(async move {
                    conn.flush_control_overflow().await;
                });
            } else {
                self.flush_control_overflow_blocking();
            }
        }
    }

    async fn flush_control_overflow(self: &Arc<Self>) {
        loop {
            let next = {
                let mut queue = lock(&self.control_overflow);
                if let Some(frame) = queue.pop_front() {
                    Some(frame)
                } else {
                    self.control_flushing.store(false, Ordering::Release);
                    None
                }
            };
            let Some(frame) = next else {
                break;
            };
            if self.is_closed() {
                let mut queue = lock(&self.control_overflow);
                queue.clear();
                self.control_flushing.store(false, Ordering::Release);
                break;
            }
            self.mark_outbound();
            match self.write_tx.reserve().await {
                Ok(permit) => permit.send(Outbound::single(frame, None)),
                Err(_) => {
                    self.unmark_outbound();
                    let mut queue = lock(&self.control_overflow);
                    queue.clear();
                    self.control_flushing.store(false, Ordering::Release);
                    break;
                }
            }
        }
    }

    fn flush_control_overflow_blocking(self: &Arc<Self>) {
        loop {
            let next = {
                let mut queue = lock(&self.control_overflow);
                if let Some(frame) = queue.pop_front() {
                    Some(frame)
                } else {
                    self.control_flushing.store(false, Ordering::Release);
                    None
                }
            };
            let Some(frame) = next else {
                break;
            };
            self.mark_outbound();
            if self
                .write_tx
                .blocking_send(Outbound::single(frame, None))
                .is_err()
            {
                self.unmark_outbound();
            }
        }
    }

    fn spawn_remaining_write(
        self: &Arc<Self>,
        mut guard: tokio::sync::OwnedMutexGuard<Option<OwnedWriteHalf>>,
        remaining: Vec<u8>,
        timeout: Option<Duration>,
    ) -> FastOutcome {
        let conn = Arc::clone(self);
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let res = if let Some(err) = conn.closed_error() {
                let _ = guard.take();
                Err(err)
            } else {
                let close = conn.close_notify.notified();
                tokio::pin!(close);
                close.as_mut().enable();
                // Notify does not retain notifications issued before enable,
                // so re-check close state after registering.
                if let Some(err) = conn.closed_error() {
                    let _ = guard.take();
                    Err(err)
                } else if let Some(w) = guard.as_mut() {
                    let write_all = async {
                        let fut = w.write_all(&remaining);
                        match timeout {
                            Some(t) => match tokio::time::timeout(t, fut).await {
                                Ok(r) => r.map_err(|e| e.to_string()),
                                Err(_) => Err("write timeout".to_string()),
                            },
                            None => fut.await.map_err(|e| e.to_string()),
                        }
                    };
                    let write_res = tokio::select! {
                        biased;
                        _ = &mut close => Err("connection closed".to_string()),
                        res = write_all => res,
                    };
                    match write_res {
                        Ok(()) => Ok(()),
                        Err(e) => {
                            let _ = guard.take();
                            Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                .with_message(format!("mux write failed: {e}")))
                        }
                    }
                } else {
                    let _ = guard.take();
                    Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("mux writer closed"))
                }
            };
            drop(guard);
            let failed = res.as_ref().err().cloned();
            let _ = tx.send(res);
            if let Some(err) = failed {
                conn.close_with(err);
            }
        });
        FastOutcome::Pending(rx)
    }

    fn fast_write_wire(self: &Arc<Self>, wire: WireBuf) -> Result<FastOutcome, RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if self.pending_outbound.load(Ordering::Acquire) != 0 {
            return Ok(FastOutcome::Fallback);
        }
        let write_arc = Arc::clone(&self.write);
        let Ok(mut guard) = write_arc.try_lock_owned() else {
            return Ok(FastOutcome::Fallback);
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
            return Ok(FastOutcome::Done);
        }
        match writer.try_write(bytes) {
            Ok(n) if n == bytes.len() => Ok(FastOutcome::Done),
            Ok(0) => Ok(FastOutcome::Fallback),
            Ok(n) => {
                let remaining = bytes[n..].to_vec();
                Ok(self.spawn_remaining_write(guard, remaining, self.write_timeout))
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(FastOutcome::Fallback),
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

    fn fast_write_encoded_frame(
        self: &Arc<Self>,
        stream_id: u64,
        frame_header: [u8; crate::proto::STREAM_FRAME_HEADER_LEN],
        payload: &Bytes,
    ) -> Result<FastOutcome, RpcError> {
        use std::io::IoSlice;
        let total = 6usize.saturating_add(payload.len());
        if total > MAX_MUX_FRAME_PAYLOAD {
            return Ok(FastOutcome::Fallback);
        }
        let Ok(payload_len) = u32::try_from(total) else {
            return Ok(FastOutcome::Fallback);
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
            return Ok(FastOutcome::Fallback);
        }
        let write_arc = Arc::clone(&self.write);
        let Ok(mut guard) = write_arc.try_lock_owned() else {
            return Ok(FastOutcome::Fallback);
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
        match writer.try_write_vectored(iov) {
            Ok(n) if n == wire_len => Ok(FastOutcome::Done),
            Ok(0) => Ok(FastOutcome::Fallback),
            Ok(n) => {
                let mut remaining = Vec::with_capacity(wire_len - n);
                if n < header.len() {
                    remaining.extend_from_slice(&header[n..]);
                    remaining.extend_from_slice(payload);
                } else {
                    remaining.extend_from_slice(&payload[n - header.len()..]);
                }
                Ok(self.spawn_remaining_write(guard, remaining, self.write_timeout))
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(FastOutcome::Fallback),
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

    fn fast_write_frame_refs(
        self: &Arc<Self>,
        refs: &[&MuxFrame],
    ) -> Result<FastOutcome, RpcError> {
        use std::io::IoSlice;
        if refs.is_empty() {
            return Ok(FastOutcome::Done);
        }
        if refs.len() > MAX_SCATTER_FRAMES {
            return Ok(FastOutcome::Fallback);
        }
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if self.pending_outbound.load(Ordering::Acquire) != 0 {
            return Ok(FastOutcome::Fallback);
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
                return Ok(FastOutcome::Fallback);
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
            return Ok(FastOutcome::Fallback);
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
        match writer.try_write_vectored(&iov[..n_iov]) {
            Ok(n) if n == total => Ok(FastOutcome::Done),
            Ok(0) => Ok(FastOutcome::Fallback),
            Ok(n) => {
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
                    return Ok(FastOutcome::Done);
                }
                let remaining = wire.split_off(n);
                Ok(self.spawn_remaining_write(guard, remaining, self.write_timeout))
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(FastOutcome::Fallback),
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

    fn fast_write_small_scatter(
        self: &Arc<Self>,
        small: &SmallFrames,
    ) -> Result<FastOutcome, RpcError> {
        let (refs, count) = small_refs(small);
        self.fast_write_frame_refs(&refs[..count])
    }

    async fn await_ack(rx: oneshot::Receiver<Result<(), RpcError>>) -> Result<(), RpcError> {
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("mux writer dropped frame")),
        }
    }

    fn remove_failed_stream(self: &Arc<Self>, id: u64) {
        let mut cancel = None;
        let mut waker = None;
        let mut reset = None;
        let mut buffered = 0u32;
        {
            let mut st = lock(&self.state);
            if let Some(mut stream) = st.streams.remove(&id) {
                buffered = stream.recv_window.buffered();
                waker = stream.recv_waker.take();
                cancel = stream.cancel.take();
                if stream.opened && !stream.terminal() {
                    let code = stream
                        .reset
                        .or(stream.stop_sending)
                        .unwrap_or(proto::reset_code::CANCELLED);
                    stream.reset = Some(code);
                    reset = Some((code, stream.kind));
                }
                stream.recv_window.discard();
                stream.recv_buf.clear();
                stream.assembler = FrameAssembler::default();
                st.conn_recv_available = st
                    .conn_recv_available
                    .saturating_add(buffered)
                    .min(st.local_conn_recv_window);
            }
            buffered = buffered.saturating_add(take_conn_credit_locked(&mut st, true));
            MuxConn::record_completed(&mut st, id);
        }
        if let Some(h) = cancel {
            h.cancel();
        }
        if let Some(w) = waker {
            w.wake();
        }
        self.notify.notify_waiters();
        if let Some((code, kind)) = reset {
            self.enqueue_control_sync(MuxFrame::StreamReset {
                stream_id: id,
                error_code: code,
            });
            if kind == StreamKind::Bidi {
                self.enqueue_control_sync(MuxFrame::StopSending {
                    stream_id: id,
                    error_code: code,
                });
            }
        }
        if buffered > 0 {
            self.enqueue_control_sync(MuxFrame::WindowUpdate {
                stream_id: 0,
                increment: buffered,
            });
        }
    }

    fn mark_error_if_unsent(&self, stream_id: u64, err: RpcError) -> RpcError {
        if err.origin() == Origin::Transport
            && matches!(err.code(), StatusCode::Unavailable | StatusCode::Internal)
        {
            let unsent = lock(&self.state)
                .streams
                .get(&stream_id)
                .is_some_and(|s| !s.sent_data);
            if unsent {
                return err.mark_pre_send();
            }
        }
        err
    }

    fn commit_credit(credit: &mut Option<(&mut CreditGuard, Option<CreditPart>)>) {
        if let Some((c, part)) = credit.as_mut() {
            if let Some(part) = part.as_ref() {
                c.commit_parts(part.stream_bytes, part.conn_bytes, part.opened, part.fin);
            } else {
                c.commit();
            }
        }
    }

    async fn send_frame_ack(
        self: &Arc<Self>,
        frame: MuxFrame,
        credit: Option<&mut CreditGuard>,
    ) -> Result<(), RpcError> {
        let stream_id = frame.stream_id();
        let result = self
            .send_frame_ack_inner(frame, credit.map(|g| (g, None)))
            .await;
        result.map_err(|e| self.mark_error_if_unsent(stream_id, e))
    }

    async fn send_frame_ack_inner(
        self: &Arc<Self>,
        frame: MuxFrame,
        mut credit: Option<(&mut CreditGuard, Option<CreditPart>)>,
    ) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if let Some(wire) = encode_refs_wire(&[&frame]) {
            match self.fast_write_wire(wire)? {
                FastOutcome::Done => {
                    Self::commit_credit(&mut credit);
                    return Ok(());
                }
                FastOutcome::Pending(rx) => {
                    Self::commit_credit(&mut credit);
                    return Self::await_ack(rx).await;
                }
                FastOutcome::Fallback => {}
            }
        }
        let (tx, rx) = oneshot::channel();
        self.send_outbound(Outbound::single(frame, Some(tx)))
            .await
            .map_err(|_| {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("mux writer closed")
            })?;
        Self::commit_credit(&mut credit);
        Self::await_ack(rx).await
    }

    async fn send_fin_frame_ack(
        self: &Arc<Self>,
        stream_id: u64,
        fin: &mut LocalFinGuard<'_>,
    ) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let frame = MuxFrame::StreamFin { stream_id };
        if let Some(wire) = encode_refs_wire(&[&frame]) {
            match self.fast_write_wire(wire)? {
                FastOutcome::Done => {
                    fin.commit();
                    return Ok(());
                }
                FastOutcome::Pending(rx) => {
                    fin.commit();
                    return Self::await_ack(rx).await;
                }
                FastOutcome::Fallback => {}
            }
        }
        let (tx, rx) = oneshot::channel();
        self.send_outbound(Outbound::single(frame, Some(tx)))
            .await
            .map_err(|_| {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("mux writer closed")
            })?;
        fin.commit();
        Self::await_ack(rx).await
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

    async fn send_small_ack(
        self: &Arc<Self>,
        frames: SmallFrames,
        credit: Option<&mut CreditGuard>,
    ) -> Result<(), RpcError> {
        let stream_id = frames
            .frames
            .iter()
            .flatten()
            .next()
            .map(|f| f.stream_id())
            .or_else(|| credit.as_ref().map(|g| g.stream_id));
        let result = self
            .send_small_ack_inner(frames, credit.map(|g| (g, None)))
            .await;
        match stream_id {
            Some(id) => result.map_err(|e| self.mark_error_if_unsent(id, e)),
            None => result,
        }
    }

    async fn send_small_ack_inner(
        self: &Arc<Self>,
        frames: SmallFrames,
        mut credit: Option<(&mut CreditGuard, Option<CreditPart>)>,
    ) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let total = frames.frames.iter().flatten().fold(0usize, |acc, f| {
            acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
        });
        let outcome = if total <= 2048 {
            match encode_small_wire(&frames) {
                Some(wire) => Some(self.fast_write_wire(wire)?),
                None => None,
            }
        } else {
            Some(self.fast_write_small_scatter(&frames)?)
        };
        match outcome {
            Some(FastOutcome::Done) => {
                Self::commit_credit(&mut credit);
                return Ok(());
            }
            Some(FastOutcome::Pending(rx)) => {
                Self::commit_credit(&mut credit);
                return Self::await_ack(rx).await;
            }
            _ => {}
        }
        let rx = self.enqueue_small_ack(frames).await?;
        Self::commit_credit(&mut credit);
        Self::await_ack(rx).await
    }

    #[allow(dead_code)]
    async fn send_frames_ack(
        self: &Arc<Self>,
        frames: Vec<MuxFrame>,
        credit: Option<&mut CreditGuard>,
    ) -> Result<(), RpcError> {
        self.send_frames_ack_with(frames, credit.map(|g| (g, None)))
            .await
    }

    async fn send_frames_ack_part(
        self: &Arc<Self>,
        frames: Vec<MuxFrame>,
        credit: &mut CreditGuard,
        stream_bytes: u32,
        opened: bool,
        fin: bool,
    ) -> Result<(), RpcError> {
        self.send_frames_ack_with(
            frames,
            Some((
                credit,
                Some(CreditPart {
                    stream_bytes,
                    conn_bytes: stream_bytes,
                    opened,
                    fin,
                }),
            )),
        )
        .await
    }

    async fn send_frames_ack_with(
        self: &Arc<Self>,
        frames: Vec<MuxFrame>,
        credit: Option<(&mut CreditGuard, Option<CreditPart>)>,
    ) -> Result<(), RpcError> {
        let stream_id = frames
            .first()
            .map(|f| f.stream_id())
            .or_else(|| credit.as_ref().map(|(g, _)| g.stream_id));
        let result = self.send_frames_ack_inner(frames, credit).await;
        match stream_id {
            Some(id) => result.map_err(|e| self.mark_error_if_unsent(id, e)),
            None => result,
        }
    }

    async fn send_frames_ack_inner(
        self: &Arc<Self>,
        frames: Vec<MuxFrame>,
        mut credit: Option<(&mut CreditGuard, Option<CreditPart>)>,
    ) -> Result<(), RpcError> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let total = frames.iter().fold(0usize, |acc, f| {
            acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
        });
        let refs: Vec<&MuxFrame> = frames.iter().collect();
        let outcome = if total > 2048 && refs.len() <= MAX_SCATTER_FRAMES {
            Some(self.fast_write_frame_refs(&refs)?)
        } else {
            encode_refs_wire(&refs)
                .map(|wire| self.fast_write_wire(wire))
                .transpose()?
        };
        match outcome {
            Some(FastOutcome::Done) => {
                Self::commit_credit(&mut credit);
                return Ok(());
            }
            Some(FastOutcome::Pending(rx)) => {
                Self::commit_credit(&mut credit);
                return Self::await_ack(rx).await;
            }
            _ => {}
        }
        let rx = self.enqueue_frames_ack(frames).await?;
        Self::commit_credit(&mut credit);
        Self::await_ack(rx).await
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
        struct PingGuard<'a> {
            conn: &'a MuxConn,
            armed: bool,
        }
        impl Drop for PingGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let mut st = lock(&self.conn.state);
                    st.pending_pings = st.pending_pings.saturating_sub(1);
                }
            }
        }
        let mut guard = PingGuard {
            conn: self,
            armed: true,
        };
        match self.enqueue_control(MuxFrame::Ping).await {
            Ok(()) => {
                guard.armed = false;
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    fn goaway(self: &Arc<Self>, last_accepted: u64) {
        if let Some(effective) = self.reserve_goaway_last(Some(last_accepted)) {
            self.enqueue_control_sync(MuxFrame::GoAway {
                last_accepted_stream_id: effective,
            });
        }
    }

    fn last_accepted_inbound_stream_id(&self) -> u64 {
        lock(&self.state).last_accepted_inbound_stream_id
    }
}

/// Result of attempting to open a stream with an initial batched frame write.
pub(crate) enum OpenBatch<const N: usize> {
    Ready(Arc<MuxStream>),
    Pending(Arc<MuxStream>, oneshot::Receiver<Result<(), RpcError>>),
    Fallback([Bytes; N]),
}

fn reserve_stream_credit(
    st: &mut SharedState,
    id: u64,
    total: usize,
    finish: bool,
) -> Result<bool, RpcError> {
    if let Some(err) = st.closed.clone() {
        return Err(err);
    }
    let conn_credit = st.conn_send_credit;
    let Some(stream) = st.streams.get(&id) else {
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
        if let Some(stream) = st.streams.get_mut(&id) {
            stream.send_credit_stream -= total as u32;
            if finish {
                stream.local_fin = true;
                stream.local_fin_committed = false;
            }
        }
        st.conn_send_credit -= total as u32;
        Ok(true)
    } else {
        Ok(false)
    }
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
        .filter(|s| s.local_initiator && s.reset.is_none())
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
                .with_message("peer sent GOAWAY; new streams refused")
                .mark_pre_send());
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
            local_fin_committed: false,
            remote_fin: false,
            reset: None,
            received_reset: None,
            reset_preamble_call_id: None,
            stop_sending: None,
            opened: false,
            sent_data: false,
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
pub struct MuxConnection {
    inner: Arc<MuxConn>,
}

impl Clone for MuxConnection {
    fn clone(&self) -> Self {
        self.inner.handle_refs.fetch_add(1, Ordering::AcqRel);
        MuxConnection {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Drop for MuxConnection {
    fn drop(&mut self) {
        if self.inner.handle_refs.fetch_sub(1, Ordering::AcqRel) == 1 && !self.inner.is_closed() {
            self.inner.close_with(
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("connection handle dropped"),
            );
        }
    }
}

impl MuxConnection {
    fn from_inner(inner: Arc<MuxConn>) -> Self {
        inner.handle_refs.fetch_add(1, Ordering::AcqRel);
        MuxConnection { inner }
    }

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
        let compression = crate::mux::negotiated_compression(&local.compression, peer.flags);
        let compression_threshold = local.compression.threshold;
        let initial_next = if is_client { 2 } else { 3 };
        let inner = Arc::new(MuxConn {
            state: Mutex::new(SharedState {
                closed: None,
                streams: HashMap::new(),
                completed: HashMap::new(),
                completed_order: VecDeque::new(),
                local_next_stream_id: initial_next,
                last_inbound_stream_id: 0,
                last_accepted_inbound_stream_id: 0,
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
            control_overflow: Mutex::new(VecDeque::new()),
            control_flushing: AtomicBool::new(false),
            compression,
            compression_threshold,
            is_client,
            handle_refs: AtomicUsize::new(1),
            decompression_budget: Arc::new(DecompressionBudget {
                limit: local.conn_recv_window as usize,
                inflight: AtomicUsize::new(0),
                released: Notify::new(),
            }),
            read_buffered: AtomicUsize::new(0),
        });
        let write_timeout = local.write_timeout;
        let reader_conn = Arc::clone(&inner);
        spawn_critical_task(&inner, "reader", async move {
            reader_task(read_half, reader_conn, incoming).await;
        });
        let writer_conn = Arc::clone(&inner);
        spawn_critical_task(&inner, "writer", async move {
            writer_task(write, write_rx, writer_conn, write_timeout).await;
        });
        if keepalive {
            if let Some(interval) = local.keepalive_interval {
                let conn = Arc::clone(&inner);
                let timeout = local.keepalive_timeout;
                spawn_critical_task(&inner, "keepalive", async move {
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
        self.open_stream_with_policy(kind, None).await
    }

    pub(crate) async fn open_stream_with_policy(
        &self,
        kind: StreamKind,
        drop_deadline: Option<tokio::time::Instant>,
    ) -> Result<Arc<MuxStream>, RpcError> {
        // Reserve writer-queue space before acquiring the open lock: when the
        // outbound queue is full, waiting here never blocks stream-open
        // serialization or fast-path writes for other streams.
        let permit = self.inner.reserve_outbound_permit().await?;
        let open_lock = self.inner.open_lock.lock().await;
        let id = allocate_stream(&self.inner, kind).map_err(|e| e.mark_pre_send())?;
        let mut open_guard = OpenStreamGuard::new(Arc::clone(&self.inner), id);
        self.inner.send_outbound_permit(
            permit,
            Outbound::single(
                MuxFrame::StreamOpen {
                    stream_id: id,
                    kind,
                },
                None,
            ),
        );
        {
            let mut st = lock(&self.inner.state);
            if let Some(s) = st.streams.get_mut(&id) {
                s.opened = true;
            }
        }
        open_guard.disarm();
        drop(open_lock);
        Ok(Arc::new(MuxStream {
            conn: self.clone(),
            id,
            kind,
            local_initiator: true,
            released: AtomicBool::new(false),
            sent_data: AtomicBool::new(false),
            drop_code: None,
            drop_deadline,
        }))
    }

    /// Wait until a batch of `total` stream-frame bytes can be reserved
    /// against the peer's stream and connection send windows (or the
    /// connection closes). Used by server response-stream setup so STREAM_OPEN
    /// and its PREAMBLE are enqueued atomically even when credit is briefly
    /// exhausted.
    pub(crate) async fn wait_open_batch_capacity(&self, total: usize) -> Result<(), RpcError> {
        loop {
            let notified = self.inner.notify.notified();
            let closed = self.inner.close_notify.notified();
            tokio::pin!(notified);
            tokio::pin!(closed);
            notified.as_mut().enable();
            closed.as_mut().enable();
            if let Some(err) = self.inner.closed_error() {
                return Err(err.mark_pre_send());
            }
            let has_capacity = {
                let st = lock(&self.inner.state);
                total <= st.peer_initial_stream_window.min(st.conn_send_credit) as usize
            };
            if has_capacity {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = &mut closed => {
                    return Err(self
                        .inner
                        .closed_error()
                        .unwrap_or_else(|| {
                            RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                .with_message("connection closed")
                        })
                        .mark_pre_send());
                }
                _ = &mut notified => {}
            }
        }
    }

    /// Open a stream and send an initial batch of stream frames (and optional
    /// FIN) in a single writer transaction. Falls back to sequential sends when
    /// the payload does not fit in the current stream/connection window.
    pub async fn open_stream_with_frames(
        &self,
        kind: StreamKind,
        mut payload_frames: Vec<Bytes>,
        finish: bool,
    ) -> Result<Arc<MuxStream>, RpcError> {
        if self.inner.compression.is_some() {
            for frame in payload_frames.iter_mut() {
                let old = std::mem::take(frame);
                *frame = self.inner.compress_stream_frames(old)?;
            }
        }
        // Reserve writer-queue space before taking open_lock (and before
        // allocating a stream id), so queued opens never leave phantom ids or
        // block other opens behind a full outbound queue.
        let permit = self.inner.reserve_outbound_permit().await?;
        let open_lock = self.inner.open_lock.lock().await;
        let id = allocate_stream(&self.inner, kind).map_err(|e| e.mark_pre_send())?;
        let mut cleanup = OpenStreamGuard::new(Arc::clone(&self.inner), id);
        let stream = Arc::new(MuxStream {
            conn: self.clone(),
            id,
            kind,
            local_initiator: true,
            released: AtomicBool::new(false),
            sent_data: AtomicBool::new(false),
            drop_code: None,
            drop_deadline: None,
        });
        let total: usize = payload_frames
            .iter()
            .fold(0usize, |acc, b| acc.saturating_add(b.len()));
        let reserved = {
            let mut st = lock(&self.inner.state);
            reserve_stream_credit(&mut st, id, total, finish)
        };
        let mut guard = match reserved {
            Ok(true) => Some(
                CreditGuard::new(Arc::clone(&self.inner), id, total as u32, total as u32)
                    .with_finish(finish)
                    .mark_opened(),
            ),
            Ok(false) => None,
            Err(err) => {
                let err = self.inner.mark_error_if_unsent(id, err);
                return Err(err.mark_pre_send());
            }
        };
        let Some(guard_ref) = guard.as_mut() else {
            let (tx, rx) = oneshot::channel();
            self.inner.send_outbound_permit(
                permit,
                Outbound::single(
                    MuxFrame::StreamOpen {
                        stream_id: id,
                        kind,
                    },
                    Some(tx),
                ),
            );
            {
                let mut st = lock(&self.inner.state);
                if let Some(s) = st.streams.get_mut(&id) {
                    s.opened = true;
                }
            }
            cleanup.disarm();
            drop(open_lock);
            if let Err(err) = MuxConn::await_ack(rx).await {
                self.inner.remove_failed_stream(id);
                return Err(err);
            }
            for frame in payload_frames {
                if let Err(err) = stream.send_bytes(frame).await {
                    self.inner.remove_failed_stream(id);
                    return Err(err);
                }
            }
            if finish {
                if let Err(err) = stream.finish().await {
                    self.inner.remove_failed_stream(id);
                    return Err(self.inner.mark_error_if_unsent(id, err));
                }
            }
            return Ok(stream);
        };
        let chunk_limit = lock(&self.inner.state).max_mux_frame_payload.max(1);
        let non_empty = payload_frames.iter().filter(|p| !p.is_empty()).count();
        let use_small = non_empty + 1 + usize::from(finish) <= SMALL_FRAMES
            && payload_frames.iter().all(|p| p.len() <= chunk_limit);
        if use_small {
            let mut small = SmallFrames::new();
            let _ = small.push(MuxFrame::StreamOpen {
                stream_id: id,
                kind,
            });
            for payload in &payload_frames {
                if payload.is_empty() {
                    continue;
                }
                let _ = small.push(MuxFrame::StreamData {
                    stream_id: id,
                    data: payload.clone(),
                });
            }
            if finish {
                let _ = small.push(MuxFrame::StreamFin { stream_id: id });
            }
            let (tx, rx) = oneshot::channel();
            self.inner
                .send_outbound_permit(permit, Outbound::small(small, Some(tx)));
            guard_ref.commit();
            cleanup.disarm();
            drop(guard);
            drop(open_lock);
            if let Err(err) = MuxConn::await_ack(rx).await {
                self.inner.remove_failed_stream(id);
                return Err(err);
            }
            return Ok(stream);
        }
        // Send STREAM_OPEN under the open lock (preserving stream-id
        // ordering), then release the lock before streaming payload batches so
        // backpressure on this stream cannot block other opens.
        let (tx, rx) = oneshot::channel();
        self.inner.send_outbound_permit(
            permit,
            Outbound::single(
                MuxFrame::StreamOpen {
                    stream_id: id,
                    kind,
                },
                Some(tx),
            ),
        );
        guard_ref.commit_parts(0, 0, true, false);
        cleanup.disarm();
        drop(open_lock);
        if let Err(err) = MuxConn::await_ack(rx).await {
            self.inner.remove_failed_stream(id);
            return Err(err);
        }
        if let Err(err) = stream
            .send_parts_batched(None, &payload_frames, finish, guard_ref, chunk_limit)
            .await
        {
            self.inner.remove_failed_stream(id);
            return Err(err);
        }
        guard_ref.commit();
        drop(guard);
        Ok(stream)
    }

    /// Open a stream and enqueue its initial frame batch, returning the
    /// stream plus a receiver for the write-completion ack. The caller can
    /// attach cancellation before awaiting the ack; the writer task still
    /// completes the queued write even if the waiting future is dropped.
    pub(crate) async fn open_stream_batch_split_with_policy<const N: usize>(
        &self,
        kind: StreamKind,
        payload_frames: [Bytes; N],
        finish: bool,
        drop_deadline: Option<tokio::time::Instant>,
    ) -> Result<OpenBatch<N>, RpcError> {
        self.open_stream_batch_split_with_policy_and_drop_code(
            kind,
            payload_frames,
            finish,
            None,
            drop_deadline,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_stream_batch_split_with_policy_and_drop_code<const N: usize>(
        &self,
        kind: StreamKind,
        mut payload_frames: [Bytes; N],
        finish: bool,
        drop_code: Option<Arc<AtomicU32>>,
        drop_deadline: Option<tokio::time::Instant>,
    ) -> Result<OpenBatch<N>, RpcError> {
        if self.inner.compression.is_some() {
            for frame in payload_frames.iter_mut() {
                let old = std::mem::take(frame);
                *frame = self.inner.compress_stream_frames(old)?;
            }
        }
        let total: usize = payload_frames
            .iter()
            .fold(0usize, |acc, b| acc.saturating_add(b.len()));
        let mut prefetched: Option<mpsc::OwnedPermit<Outbound>> = None;
        loop {
            let open_lock = self.inner.open_lock.lock().await;
            let chunk_limit_now = lock(&self.inner.state).max_mux_frame_payload.max(1);
            let estimated_chunks = payload_frames.iter().fold(0usize, |acc, b| {
                acc.saturating_add(b.len().div_ceil(chunk_limit_now))
            });
            if estimated_chunks > 256 && !(drop_code.is_some() && total <= 1024) {
                return Ok(OpenBatch::Fallback(payload_frames));
            }
            let (id, chunk_limit, mut guard) = {
                let mut st = lock(&self.inner.state);
                if let Some(err) = st.closed.clone() {
                    return Err(err.mark_pre_send());
                }
                if total > st.peer_initial_stream_window.min(st.conn_send_credit) as usize {
                    return Ok(OpenBatch::Fallback(payload_frames));
                }
                let id = allocate_stream_locked(&mut st, self.inner.is_client, kind)
                    .map_err(|e| e.mark_pre_send())?;
                match reserve_stream_credit(&mut st, id, total, finish) {
                    Ok(true) => {}
                    Ok(false) => {
                        drop(st);
                        self.inner.remove_failed_stream(id);
                        return Ok(OpenBatch::Fallback(payload_frames));
                    }
                    Err(err) => {
                        drop(st);
                        self.inner.remove_failed_stream(id);
                        return Err(err.mark_pre_send());
                    }
                }
                let chunk_limit = st.max_mux_frame_payload.max(1);
                let guard =
                    CreditGuard::new(Arc::clone(&self.inner), id, total as u32, total as u32)
                        .with_finish(finish)
                        .mark_opened();
                (id, chunk_limit, guard)
            };
            let mut cleanup = OpenStreamGuard::new(Arc::clone(&self.inner), id);
            let stream = Arc::new(MuxStream {
                conn: self.clone(),
                id,
                kind,
                local_initiator: true,
                released: AtomicBool::new(false),
                sent_data: AtomicBool::new(false),
                drop_code: drop_code.clone(),
                drop_deadline,
            });
            let non_empty = payload_frames.iter().filter(|p| !p.is_empty()).count();
            let use_small = non_empty + 1 + usize::from(finish) <= SMALL_FRAMES
                && payload_frames.iter().all(|p| p.len() <= chunk_limit);
            if prefetched.is_none() {
                if self.inner.pending_outbound.load(Ordering::Acquire) == 0 {
                    let fast = if use_small {
                        let mut small = SmallFrames::new();
                        let _ = small.push(MuxFrame::StreamOpen {
                            stream_id: id,
                            kind,
                        });
                        for payload in &payload_frames {
                            if payload.is_empty() {
                                continue;
                            }
                            let _ = small.push(MuxFrame::StreamData {
                                stream_id: id,
                                data: payload.clone(),
                            });
                        }
                        if finish {
                            let _ = small.push(MuxFrame::StreamFin { stream_id: id });
                        }
                        match encode_small_wire(&small) {
                            Some(wire) => self.inner.fast_write_wire(wire),
                            None => Ok(FastOutcome::Fallback),
                        }
                    } else {
                        let mut frames = Vec::with_capacity(non_empty + 2);
                        frames.push(MuxFrame::StreamOpen {
                            stream_id: id,
                            kind,
                        });
                        for payload in &payload_frames {
                            if payload.len() <= chunk_limit {
                                if !payload.is_empty() {
                                    frames.push(MuxFrame::StreamData {
                                        stream_id: id,
                                        data: payload.clone(),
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
                        let total_wire = frames.iter().fold(0usize, |acc, f| {
                            acc.saturating_add(MUX_FRAME_HEADER_LEN + f.payload_len())
                        });
                        let refs: Vec<&MuxFrame> = frames.iter().collect();
                        if total_wire > 2048 && refs.len() <= MAX_SCATTER_FRAMES {
                            self.inner.fast_write_frame_refs(&refs)
                        } else {
                            match encode_refs_wire(&refs) {
                                Some(wire) => self.inner.fast_write_wire(wire),
                                None => Ok(FastOutcome::Fallback),
                            }
                        }
                    };
                    match fast.map_err(|e| e.mark_pre_send())? {
                        FastOutcome::Done => {
                            guard.commit();
                            cleanup.disarm();
                            return Ok(OpenBatch::Ready(stream));
                        }
                        FastOutcome::Pending(rx) => {
                            guard.commit();
                            cleanup.disarm();
                            return Ok(OpenBatch::Pending(stream, rx));
                        }
                        FastOutcome::Fallback => {}
                    }
                }
                drop(guard);
                drop(cleanup);
                drop(open_lock);
                prefetched = Some(self.inner.reserve_outbound_permit().await?);
                continue;
            }
            let permit = prefetched.take().expect("permit checked");
            let (tx, rx) = oneshot::channel();
            if use_small {
                let mut small = SmallFrames::new();
                let _ = small.push(MuxFrame::StreamOpen {
                    stream_id: id,
                    kind,
                });
                for payload in &payload_frames {
                    if payload.is_empty() {
                        continue;
                    }
                    let _ = small.push(MuxFrame::StreamData {
                        stream_id: id,
                        data: payload.clone(),
                    });
                }
                if finish {
                    let _ = small.push(MuxFrame::StreamFin { stream_id: id });
                }
                self.inner
                    .send_outbound_permit(permit, Outbound::small(small, Some(tx)));
            } else {
                let mut frames = Vec::with_capacity(non_empty + 2);
                frames.push(MuxFrame::StreamOpen {
                    stream_id: id,
                    kind,
                });
                for payload in &payload_frames {
                    if payload.len() <= chunk_limit {
                        if !payload.is_empty() {
                            frames.push(MuxFrame::StreamData {
                                stream_id: id,
                                data: payload.clone(),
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
                self.inner
                    .send_outbound_permit(permit, Outbound::batch(frames, Some(tx)));
            }
            guard.commit();
            cleanup.disarm();
            return Ok(OpenBatch::Pending(stream, rx));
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

    /// Atomically snapshot the accepted inbound stream id, send GOAWAY and
    /// wait (bounded) for the writer to flush it. Used before immediate close
    /// on shutdown so the GOAWAY frame is not dropped by the closing writer.
    pub(crate) async fn send_goaway_current(&self) {
        self.inner.goaway_and_wait(None).await;
    }

    pub fn last_inbound_stream_id(&self) -> u64 {
        self.inner.last_accepted_inbound_stream_id()
    }

    /// Wait until a PONG is received or timeout elapses (internal keepalive).
    #[allow(dead_code)]
    async fn wait_pong(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        loop {
            let notified = self.inner.pong_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if lock(&self.inner.state).pending_pings == 0 {
                return true;
            }
            let timed_out = match deadline {
                Some(limit) => tokio::time::timeout_at(limit, notified).await.is_err(),
                None => {
                    notified.await;
                    false
                }
            };
            if timed_out {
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

    /// If the first buffered complete frame is a PREAMBLE, return its call_id
    /// without consuming it. `extra` is the stream's raw recv_buf (bytes not
    /// yet moved into the assembler), so a PREAMBLE split across assembler
    /// and recv_buf is recognized as well. Used when a response stream is
    /// reset before its first frame was consumed.
    fn peek_preamble_call_id_with(&self, extra: &ChunkQueue) -> Option<u64> {
        let assembler_len = self.queued;
        let extra_len = extra.total_len();
        let combined_len = assembler_len.saturating_add(extra_len);
        let (header, header_consumed) = if let Some(header) = self.header {
            (header, true)
        } else {
            if combined_len < FrameHeader::LEN {
                return None;
            }
            let mut hb = [0u8; FrameHeader::LEN];
            let from_asm = assembler_len.min(FrameHeader::LEN);
            if from_asm > 0 && !self.chunks.copy_range(0, &mut hb[..from_asm]) {
                return None;
            }
            if from_asm < FrameHeader::LEN
                && !extra.copy_range(0, &mut hb[from_asm..FrameHeader::LEN])
            {
                return None;
            }
            (FrameHeader::decode(&hb).ok()?, false)
        };
        if header.ty != FrameType::Preamble.as_u8() || header.flags != 0 {
            return None;
        }
        let len = header.len as usize;
        if !(20..=proto::MAX_PREAMBLE_LEN).contains(&len) {
            return None;
        }
        let payload_start = if header_consumed { 0 } else { FrameHeader::LEN };
        // The fixed PREAMBLE prefix places call_id at payload bytes 4..12;
        // extract it as soon as those bytes are buffered, even if the rest of
        // the PREAMBLE (method/trace fields) has not arrived before a reset.
        const CALL_ID_OFFSET: usize = 4;
        const CALL_ID_LEN: usize = 12;
        let need_prefix_end = payload_start.saturating_add(CALL_ID_LEN);
        if combined_len < need_prefix_end {
            return None;
        }
        let mut prefix = [0u8; CALL_ID_LEN];
        let from_asm = assembler_len.saturating_sub(payload_start).min(CALL_ID_LEN);
        if from_asm > 0
            && !self
                .chunks
                .copy_range(payload_start, &mut prefix[..from_asm])
        {
            return None;
        }
        if from_asm < CALL_ID_LEN {
            let extra_start = if assembler_len > payload_start {
                0
            } else {
                payload_start.saturating_sub(assembler_len)
            };
            if !extra.copy_range(extra_start, &mut prefix[from_asm..CALL_ID_LEN]) {
                return None;
            }
        }
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&prefix[CALL_ID_OFFSET..CALL_ID_LEN]);
        let call_id = u64::from_le_bytes(raw);
        let _ = len;
        Some(call_id)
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

fn parse_assembler(
    asm: &mut FrameAssembler,
    limits: &FrameLimits,
    max_frame_bytes: usize,
) -> Result<ParseStep, RpcError> {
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
        let frame_len = FrameHeader::LEN.saturating_add(header.len as usize);
        if frame_len > max_frame_bytes {
            return Err(
                RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                    .with_message("stream frame exceeds receive window"),
            );
        }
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
    /// Local record that payload data was committed on this stream,
    /// synchronized from connection state on release so it survives removal.
    sent_data: AtomicBool,
    /// Optional externally supplied reset code (server response streams):
    /// lets cancellation propagate the actual peer/deadline code on Drop
    /// without allocating on the unary client hot path.
    drop_code: Option<Arc<AtomicU32>>,
    drop_deadline: Option<tokio::time::Instant>,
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
    pub fn stop_sending_code(&self) -> Option<u32> {
        let st = lock(&self.conn.inner.state);
        st.streams.get(&self.id).and_then(|s| s.stop_sending)
    }

    /// Error code received from a peer `STREAM_RESET`, if any.
    pub fn peer_reset_code(&self) -> Option<u32> {
        let st = lock(&self.conn.inner.state);
        st.streams.get(&self.id).and_then(|s| s.received_reset)
    }

    /// If the peer reset this stream before delivering its response PREAMBLE
    /// but a complete PREAMBLE was already buffered, returns its call_id so
    /// the pending caller can be failed without affecting other streams.
    pub(crate) fn reset_preamble_call_id(&self) -> Option<u64> {
        let st = lock(&self.conn.inner.state);
        st.streams
            .get(&self.id)
            .and_then(|s| s.reset_preamble_call_id)
    }

    pub fn was_reset(&self) -> bool {
        let st = lock(&self.conn.inner.state);
        st.streams.get(&self.id).is_none_or(|s| s.reset.is_some())
    }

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

    fn is_opened(&self) -> bool {
        let st = lock(&self.conn.inner.state);
        st.streams
            .get(&self.id)
            .is_some_and(|s| s.opened || s.remote_fin || s.local_fin)
    }

    pub fn attach_cancel(&self, handle: CancelHandle) {
        let mut st = lock(&self.conn.inner.state);
        let closed = st.closed.is_some();
        let mut cancel_now = closed;
        if !closed {
            if let Some(stream) = st.streams.get_mut(&self.id) {
                if stream.reset.is_some() || stream.stop_sending.is_some() {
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

    fn check_send_direction(&self) -> Result<(), RpcError> {
        if self.kind == StreamKind::Uni && !self.local_initiator {
            return Err(RpcError::local_message(
                StatusCode::Internal,
                "cannot send on a peer-initiated unidirectional stream",
            ));
        }
        Ok(())
    }

    pub(crate) fn has_sent_data(&self) -> bool {
        if self.sent_data.load(Ordering::Acquire) {
            return true;
        }
        let st = lock(&self.conn.inner.state);
        st.streams.get(&self.id).is_some_and(|s| s.sent_data)
    }

    /// Stream an arbitrary number of logical payload parts (optionally with a
    /// leading STREAM_OPEN and/or trailing FIN) in bounded batches so huge
    /// payloads never materialize an unbounded `Vec<MuxFrame>`. Partial credit
    /// commits keep unsent credit refundable on cancellation.
    async fn send_parts_batched(
        &self,
        open_kind: Option<StreamKind>,
        parts: &[Bytes],
        finish: bool,
        guard: &mut CreditGuard,
        chunk_limit: usize,
    ) -> Result<(), RpcError> {
        const MAX_BATCH_FRAMES: usize = 64;
        const MAX_BATCH_WIRE: usize = 1024 * 1024;
        let mut batch: Vec<MuxFrame> = Vec::with_capacity(MAX_BATCH_FRAMES);
        let mut batch_wire = 0usize;
        let mut batch_data = 0u32;
        let mut opened_pending = open_kind.is_some();
        if let Some(kind) = open_kind {
            batch.push(MuxFrame::StreamOpen {
                stream_id: self.id,
                kind,
            });
            batch_wire = MUX_FRAME_HEADER_LEN;
        }
        macro_rules! flush_batch {
            ($is_fin:expr) => {{
                if !batch.is_empty() {
                    let frames =
                        std::mem::replace(&mut batch, Vec::with_capacity(MAX_BATCH_FRAMES));
                    let opened = opened_pending;
                    opened_pending = false;
                    let _ = opened_pending;
                    self.conn
                        .inner
                        .send_frames_ack_part(frames, guard, batch_data, opened, $is_fin)
                        .await?;
                    batch_data = 0;
                    let _ = batch_data;
                    batch_wire = 0;
                    let _ = batch_wire;
                }
            }};
        }
        for part in parts {
            if part.is_empty() {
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
                batch_wire = batch_wire.saturating_add(MUX_FRAME_HEADER_LEN + chunk.len());
                batch_data = batch_data.saturating_add(chunk.len() as u32);
                batch.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: chunk,
                });
                if batch.len() >= MAX_BATCH_FRAMES || batch_wire >= MAX_BATCH_WIRE {
                    flush_batch!(false);
                }
            }
        }
        if finish {
            batch.push(MuxFrame::StreamFin { stream_id: self.id });
            flush_batch!(true);
        } else if !batch.is_empty() {
            flush_batch!(false);
        }
        Ok(())
    }

    /// Send bytes on this logical stream, honoring stream and connection
    /// window credit and waiting for the socket write to complete per frame.
    pub async fn send_bytes(&self, data: Bytes) -> Result<(), RpcError> {
        self.check_send_direction()?;
        if data.is_empty() {
            return Ok(());
        }
        let data = self.conn.inner.compress_stream_frames(data)?;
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
                    Err(e) => {
                        return Err(self.conn.inner.mark_error_if_unsent(self.id, e));
                    }
                }
            }
            let mut guard = CreditGuard::new(
                self.conn.inner.clone(),
                self.id,
                chunk_len as u32,
                chunk_len as u32,
            );
            let frame = MuxFrame::StreamData {
                stream_id: self.id,
                data: data.slice(offset..offset + chunk_len),
            };
            match self
                .conn
                .inner
                .send_frame_ack(frame, Some(&mut guard))
                .await
            {
                Ok(()) => {
                    guard.commit();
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
        mut payload_frames: Vec<Bytes>,
        finish: bool,
    ) -> Result<(), RpcError> {
        self.check_send_direction()?;
        if self.conn.inner.compression.is_some() {
            for frame in payload_frames.iter_mut() {
                let old = std::mem::take(frame);
                *frame = self.conn.inner.compress_stream_frames(old)?;
            }
        }
        let total: usize = payload_frames
            .iter()
            .fold(0usize, |acc, b| acc.saturating_add(b.len()));
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let non_empty = payload_frames.iter().filter(|p| !p.is_empty()).count();
        let use_small = non_empty + usize::from(finish) <= SMALL_FRAMES
            && payload_frames.iter().all(|p| p.len() <= chunk_limit);
        let reserved = {
            let mut st = lock(&self.conn.inner.state);
            reserve_stream_credit(&mut st, self.id, total, finish)
        };
        let mut guard = match reserved {
            Ok(true) => Some(
                CreditGuard::new(self.conn.inner.clone(), self.id, total as u32, total as u32)
                    .with_finish(finish),
            ),
            Ok(false) => None,
            Err(err) => {
                return Err(self.conn.inner.mark_error_if_unsent(self.id, err));
            }
        };
        let Some(guard_ref) = guard.as_mut() else {
            for frame in payload_frames {
                self.send_bytes(frame).await?;
            }
            if finish {
                self.finish().await?;
            }
            return Ok(());
        };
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
            return self.conn.inner.send_small_ack(small, Some(guard_ref)).await;
        }
        self.send_parts_batched(None, &payload_frames, finish, guard_ref, chunk_limit)
            .await
    }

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
        self.check_send_direction()?;
        if let Some(algorithm) = self.conn.inner.compression {
            if payload.len() >= self.conn.inner.compression_threshold {
                let compressed = proto::compression::compress(algorithm, &payload)
                    .map_err(|e| RpcError::local_message(StatusCode::Internal, e.message()))?;
                if compressed.len() < payload.len() {
                    if let Ok(new_len) = u32::try_from(compressed.len()) {
                        let mut header = frame_header;
                        header[1] |= FRAME_FLAG_COMPRESSED;
                        header[2..6].copy_from_slice(&new_len.to_le_bytes());
                        let mut out = Vec::with_capacity(
                            crate::proto::STREAM_FRAME_HEADER_LEN + compressed.len(),
                        );
                        out.extend_from_slice(&header);
                        out.extend_from_slice(&compressed);
                        return self.send_bytes_parts_raw(&[Bytes::from(out)], finish).await;
                    }
                }
            }
            // Not compressed: fall through to the zero-copy uncompressed fast
            // path instead of materializing a concatenated frame buffer.
        }
        let total = crate::proto::STREAM_FRAME_HEADER_LEN.saturating_add(payload.len());
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let mut guard = if !finish && total <= chunk_limit.min(MAX_MUX_FRAME_PAYLOAD) {
            let reserved = {
                let mut st = lock(&self.conn.inner.state);
                reserve_stream_credit(&mut st, self.id, total, false)
            };
            match reserved {
                Ok(true) => Some(
                    CreditGuard::new(self.conn.inner.clone(), self.id, total as u32, total as u32)
                        .with_finish(finish),
                ),
                Ok(false) => None,
                Err(err) => return Err(err),
            }
        } else {
            None
        };
        if let Some(guard_ref) = guard.as_mut() {
            match self
                .conn
                .inner
                .fast_write_encoded_frame(self.id, frame_header, &payload)?
            {
                FastOutcome::Done => {
                    guard_ref.commit();
                    return Ok(());
                }
                FastOutcome::Pending(rx) => {
                    guard_ref.commit();
                    return MuxConn::await_ack(rx).await;
                }
                FastOutcome::Fallback => {
                    drop(guard.take());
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
        self.check_send_direction()?;
        if self.conn.inner.compression.is_some() {
            let total = parts
                .iter()
                .fold(0usize, |acc, part| acc.saturating_add(part.len()));
            if total == 0 {
                return if finish { self.finish().await } else { Ok(()) };
            }
            let mut buf = Vec::new();
            buf.try_reserve_exact(total).map_err(|_| {
                RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                    .with_message("stream payload allocation failed")
            })?;
            for part in parts {
                buf.extend_from_slice(part);
            }
            let transformed = self.conn.inner.compress_stream_frames(Bytes::from(buf))?;
            return self.send_bytes_parts_raw(&[transformed], finish).await;
        }
        self.send_bytes_parts_raw(parts, finish).await
    }

    async fn send_bytes_parts_raw(&self, parts: &[Bytes], finish: bool) -> Result<(), RpcError> {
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
        let reserved = {
            let mut st = lock(&self.conn.inner.state);
            reserve_stream_credit(&mut st, self.id, total, finish)
        };
        let mut guard = match reserved {
            Ok(true) => Some(
                CreditGuard::new(self.conn.inner.clone(), self.id, total as u32, total as u32)
                    .with_finish(finish),
            ),
            Ok(false) => None,
            Err(err) => {
                return Err(self.conn.inner.mark_error_if_unsent(self.id, err));
            }
        };
        let Some(guard_ref) = guard.as_mut() else {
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
        };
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
            return self.conn.inner.send_small_ack(small, Some(guard_ref)).await;
        }
        const MAX_BATCH_FRAMES: usize = 64;
        const MAX_BATCH_WIRE: usize = 1024 * 1024;
        let mut batch: Vec<MuxFrame> = Vec::with_capacity(chunk_count.min(MAX_BATCH_FRAMES));
        let mut batch_wire = 0usize;
        let mut batch_data = 0u32;
        macro_rules! flush_batch {
            ($is_fin:expr) => {{
                if !batch.is_empty() {
                    let frames =
                        std::mem::replace(&mut batch, Vec::with_capacity(MAX_BATCH_FRAMES));
                    self.conn
                        .inner
                        .send_frames_ack_part(frames, guard_ref, batch_data, false, $is_fin)
                        .await?;
                    batch_data = 0;
                    let _ = batch_data;
                    batch_wire = 0;
                    let _ = batch_wire;
                }
            }};
        }
        for part in parts {
            if part.is_empty() {
                continue;
            }
            if part.len() <= chunk_limit {
                batch_wire = batch_wire.saturating_add(MUX_FRAME_HEADER_LEN + part.len());
                batch_data = batch_data.saturating_add(part.len() as u32);
                batch.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: part.clone(),
                });
                if batch.len() >= MAX_BATCH_FRAMES || batch_wire >= MAX_BATCH_WIRE {
                    flush_batch!(false);
                }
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
                batch_wire = batch_wire.saturating_add(MUX_FRAME_HEADER_LEN + chunk.len());
                batch_data = batch_data.saturating_add(chunk.len() as u32);
                batch.push(MuxFrame::StreamData {
                    stream_id: self.id,
                    data: chunk,
                });
                if batch.len() >= MAX_BATCH_FRAMES || batch_wire >= MAX_BATCH_WIRE {
                    flush_batch!(false);
                }
            }
        }
        if finish {
            batch.push(MuxFrame::StreamFin { stream_id: self.id });
            flush_batch!(true);
        } else if !batch.is_empty() {
            flush_batch!(false);
        }
        Ok(())
    }

    pub(crate) async fn send_bytes_batched(
        &self,
        data: Bytes,
        finish: bool,
    ) -> Result<(), RpcError> {
        self.check_send_direction()?;
        if data.is_empty() {
            return if finish { self.finish().await } else { Ok(()) };
        }
        let data = self.conn.inner.compress_stream_frames(data)?;
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let total = data.len();
        let chunk_count = total.div_ceil(chunk_limit);
        let reserved = {
            let mut st = lock(&self.conn.inner.state);
            reserve_stream_credit(&mut st, self.id, total, finish)
        };
        let mut guard = match reserved {
            Ok(true) => Some(
                CreditGuard::new(self.conn.inner.clone(), self.id, total as u32, total as u32)
                    .with_finish(finish),
            ),
            Ok(false) => None,
            Err(err) => {
                return Err(self.conn.inner.mark_error_if_unsent(self.id, err));
            }
        };
        let Some(guard_ref) = guard.as_mut() else {
            self.send_bytes(data).await?;
            if finish {
                self.finish().await?;
            }
            return Ok(());
        };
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
            return self.conn.inner.send_small_ack(small, Some(guard_ref)).await;
        }
        const MAX_BATCH_FRAMES: usize = 64;
        const MAX_BATCH_WIRE: usize = 1024 * 1024;
        let mut batch: Vec<MuxFrame> = Vec::with_capacity(chunk_count.min(MAX_BATCH_FRAMES));
        let mut batch_wire = 0usize;
        let mut batch_data = 0u32;
        macro_rules! flush_batch {
            ($is_fin:expr) => {{
                if !batch.is_empty() {
                    let frames =
                        std::mem::replace(&mut batch, Vec::with_capacity(MAX_BATCH_FRAMES));
                    self.conn
                        .inner
                        .send_frames_ack_part(frames, guard_ref, batch_data, false, $is_fin)
                        .await?;
                    batch_data = 0;
                    let _ = batch_data;
                    batch_wire = 0;
                    let _ = batch_wire;
                }
            }};
        }
        while !rest.is_empty() {
            let n = rest.len().min(chunk_limit);
            let chunk = rest.split_to(n);
            batch_wire = batch_wire.saturating_add(MUX_FRAME_HEADER_LEN + chunk.len());
            batch_data = batch_data.saturating_add(chunk.len() as u32);
            batch.push(MuxFrame::StreamData {
                stream_id: self.id,
                data: chunk,
            });
            if batch.len() >= MAX_BATCH_FRAMES || batch_wire >= MAX_BATCH_WIRE {
                flush_batch!(false);
            }
        }
        if finish {
            batch.push(MuxFrame::StreamFin { stream_id: self.id });
            flush_batch!(true);
        } else if !batch.is_empty() {
            flush_batch!(false);
        }
        Ok(())
    }

    /// Optimized two-frame finish path for unary-style response batches
    /// (optional MESSAGE frame + STATUS frame + FIN) with inline storage.
    pub(crate) async fn send_two_frames_and_finish(
        &self,
        first: Option<Bytes>,
        second: Option<Bytes>,
        finish: bool,
    ) -> Result<(), RpcError> {
        self.check_send_direction()?;
        let first = match first {
            Some(b) => Some(self.conn.inner.compress_stream_frames(b)?),
            None => None,
        };
        let second = match second {
            Some(b) => Some(self.conn.inner.compress_stream_frames(b)?),
            None => None,
        };
        let chunk_limit = lock(&self.conn.inner.state).max_mux_frame_payload.max(1);
        let first_len = first.as_ref().map_or(0, |b| b.len());
        let second_len = second.as_ref().map_or(0, |b| b.len());
        let total = first_len.saturating_add(second_len);
        let reserved = {
            let mut st = lock(&self.conn.inner.state);
            if first_len <= chunk_limit && second_len <= chunk_limit {
                reserve_stream_credit(&mut st, self.id, total, finish)
            } else {
                Ok(false)
            }
        };
        let mut guard = match reserved {
            Ok(true) => Some(
                CreditGuard::new(self.conn.inner.clone(), self.id, total as u32, total as u32)
                    .with_finish(finish),
            ),
            Ok(false) => None,
            Err(err) => {
                return Err(self.conn.inner.mark_error_if_unsent(self.id, err));
            }
        };
        let Some(guard_ref) = guard.as_mut() else {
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
        };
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
        self.conn.inner.send_small_ack(small, Some(guard_ref)).await
    }

    /// Send a `STREAM_FIN` frame (half-close send direction).
    pub async fn finish(&self) -> Result<(), RpcError> {
        self.check_send_direction()?;
        loop {
            let notified = self.conn.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let mut send_now = false;
            {
                let mut st = lock(&self.conn.inner.state);
                if let Some(err) = &st.closed {
                    return Err(err.clone());
                }
                let Some(stream) = st.streams.get_mut(&self.id) else {
                    return Err(RpcError::new(StatusCode::Internal, Origin::Transport)
                        .with_message("stream no longer exists"));
                };
                if let Some(code) = stream.reset.or(stream.stop_sending) {
                    return Err(RpcError::from_reset_code(code));
                }
                if stream.local_fin {
                    if stream.local_fin_committed {
                        return Ok(());
                    }
                    // Another task is currently enqueueing/writing the FIN;
                    // wait until it commits or rolls back on cancellation.
                } else {
                    stream.local_fin = true;
                    stream.local_fin_committed = false;
                    send_now = true;
                }
            }
            if !send_now {
                notified.await;
                continue;
            }
            let mut fin_guard = LocalFinGuard::new(self);
            let res = self
                .conn
                .inner
                .send_fin_frame_ack(self.id, &mut fin_guard)
                .await;
            return res;
        }
    }

    /// Send `STREAM_RESET(code)` and discard local receive state, returning
    /// connection credit for any dropped buffered bytes.
    pub async fn reset(&self, code: u32) {
        let (buffered, send_reset, waker) = {
            let mut st = lock(&self.conn.inner.state);
            let opened = st
                .streams
                .get(&self.id)
                .is_some_and(|s| s.opened || s.remote_fin || s.local_fin);
            let (buffered, newly, waker) = abort_stream_locked(&mut st, self.id, code, false);
            (buffered, newly && opened, waker)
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
        if self.is_opened() {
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

    /// Read the next stream frame (`PREAMBLE`/`MESSAGE`/`STATUS`), reassembling
    /// frames split across `STREAM_DATA` chunks. Returns `Ok(None)` on clean
    /// end of stream.
    /// Attempt to assemble a frame from already-buffered data without
    /// awaiting. Returns `Ok(Some(Some(frame)))`, `Ok(Some(None))` for EOF,
    /// or `Ok(None)` when more socket data is needed.
    pub fn try_read_frame(&self, limits: &FrameLimits) -> Result<Option<Option<Frame>>, RpcError> {
        enum DecompressJob {
            Plain(Frame, usize),
            Reserved {
                frame: Frame,
                max_window_payload: usize,
                plan: proto::compression::DecompressionPlan,
                precommitted: usize,
            },
        }
        let mut to_decompress: Option<DecompressJob> = None;
        let mut decompress_error: Option<RpcError> = None;
        let (result, stream_update, conn_update) = {
            let mut st = lock(&self.conn.inner.state);
            let stream_limit = st
                .streams
                .get(&self.id)
                .map(|s| (s.recv_window.limit() as usize).min(st.local_conn_recv_window as usize))
                .unwrap_or(0);
            if let Some(stream) = st.streams.get_mut(&self.id) {
                // STOP_SENDING only stops our send direction; the receive
                // direction (e.g. a unary Bidi response STATUS sent after an
                // early STOP_SENDING) must still be readable. Only RESET
                // aborts reception.
                if let Some(code) = stream.reset {
                    stream.assembler = FrameAssembler::default();
                    stream.recv_buf.clear();
                    (Err(RpcError::from_reset_code(code)), None, 0)
                } else {
                    match parse_assembler(&mut stream.assembler, limits, stream_limit)? {
                        ParseStep::Frame(frame) => {
                            let frame_bytes = FrameHeader::LEN.saturating_add(frame.payload.len());
                            stream.recv_window.on_consumed(frame_bytes as u32);
                            let stream_update = stream.recv_window.take_update(false);
                            st.conn_pending_credit =
                                st.conn_pending_credit.saturating_add(frame_bytes as u32);
                            let conn_update = take_conn_credit_locked(&mut st, false);
                            // Atomically pop + reserve the compressed input and
                            // decoder workspace under the same state lock so
                            // concurrent consumers can never observe the popped
                            // payload outside the connection memory budget.
                            let cap = stream_limit.saturating_sub(FrameHeader::LEN);
                            let is_compressed_payload = (frame.ty == FrameType::Message.as_u8()
                                || frame.ty == FrameType::Status.as_u8())
                                && (frame.flags & FRAME_FLAG_COMPRESSED) != 0;
                            if is_compressed_payload && self.conn.inner.compression.is_some() {
                                match self.conn.inner.decompress_plan_for(&frame, limits, cap) {
                                    Ok(plan) => {
                                        let upfront =
                                            frame.payload.len().saturating_add(plan.workspace);
                                        if self.conn.inner.try_reserve_decompression_locked(
                                            &st,
                                            &self.conn.inner.decompression_budget,
                                            upfront,
                                        ) {
                                            to_decompress = Some(DecompressJob::Reserved {
                                                frame,
                                                max_window_payload: cap,
                                                plan,
                                                precommitted: upfront,
                                            });
                                        } else {
                                            decompress_error = Some(
                                                RpcError::new(
                                                    StatusCode::ResourceExhausted,
                                                    Origin::Transport,
                                                )
                                                .with_message(
                                                    "decompressed payload exceeds connection receive window budget",
                                                ),
                                            );
                                        }
                                    }
                                    Err(err) => decompress_error = Some(err),
                                }
                            } else {
                                to_decompress = Some(DecompressJob::Plain(frame, cap));
                            }
                            (Ok(None), stream_update, conn_update)
                        }
                        ParseStep::Eof => (Ok(Some(None)), None, 0),
                        ParseStep::NeedMore => {
                            // Only when a partial frame is already buffered can the
                            // sender be blocked mid-frame by sub-threshold credit.
                            // Flushing pending credit then prevents a valid large
                            // frame from deadlocking, without emitting per-call
                            // WINDOW_UPDATE frames on an idle/terminal stream.
                            let partial =
                                stream.assembler.header.is_some() || stream.assembler.queued > 0;
                            if partial {
                                let su = stream.recv_window.take_update(true);
                                let cu = take_conn_credit_locked(&mut st, true);
                                (Ok(None), su, cu)
                            } else {
                                (Ok(None), None, 0)
                            }
                        }
                    }
                }
            } else if st.completed.contains_key(&self.id) {
                (Ok(Some(None)), None, 0)
            } else if let Some(err) = st.closed.clone() {
                (Err(err), None, 0)
            } else {
                (
                    Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                        .with_message("stream closed")),
                    None,
                    0,
                )
            }
        };
        if conn_update > 0 {
            self.conn
                .inner
                .enqueue_control_sync(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: conn_update,
                });
        }
        if let Some(inc) = stream_update {
            self.conn
                .inner
                .enqueue_control_sync(MuxFrame::WindowUpdate {
                    stream_id: self.id,
                    increment: inc,
                });
        }
        if self.conn.inner.compression.is_some() {
            // Wire buffered bytes were consumed (or a frame parsed); wake a
            // reader paused on the decompression memory budget.
            self.conn.inner.notify.notify_waiters();
        }
        if let Some(err) = decompress_error {
            return Err(err);
        }
        if let Some(job) = to_decompress {
            let frame = match job {
                DecompressJob::Plain(frame, cap) => self
                    .conn
                    .inner
                    .decompress_stream_frame(frame, limits, cap)?,
                DecompressJob::Reserved {
                    frame,
                    max_window_payload,
                    plan,
                    precommitted,
                } => self.conn.inner.decompress_stream_frame_with_plan(
                    frame,
                    limits,
                    max_window_payload,
                    Some(plan),
                    precommitted,
                )?,
            };
            return Ok(Some(Some(frame)));
        }
        result
    }

    /// Wait until this stream is reset/stopped by the peer (or the connection
    /// closes). Returns the peer reset error code.
    pub async fn wait_reset(&self) -> Result<u32, RpcError> {
        loop {
            let notified = self.conn.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = lock(&self.conn.inner.state);
                if let Some(stream) = st.streams.get(&self.id) {
                    if let Some(code) = stream
                        .reset
                        .or(stream.received_reset)
                        .or(stream.stop_sending)
                    {
                        return Ok(code);
                    }
                }
                if let Some(err) = &st.closed {
                    return Err(err.clone());
                }
                if !st.streams.contains_key(&self.id)
                    && (st.completed.contains_key(&self.id)
                        || self.conn.inner.stream_is_retired(&st, self.id))
                {
                    return Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                        .with_message("stream closed"));
                }
            }
            notified.await;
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
                        Popped::Chunk {
                            chunk,
                            len: 0,
                            stream_update: None,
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
                    self.conn
                        .inner
                        .enqueue_control_sync(MuxFrame::WindowUpdate {
                            stream_id: 0,
                            increment: conn_update,
                        });
                }
                if let Some(inc) = stream_update {
                    self.conn
                        .inner
                        .enqueue_control_sync(MuxFrame::WindowUpdate {
                            stream_id: self.id,
                            increment: inc,
                        });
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
        let (buffered, waker, stop_peer) = {
            let mut st = lock(&self.conn.inner.state);
            let mut buffered = 0u32;
            let mut waker = None;
            let mut stop_peer = false;
            if let Some(stream) = st.streams.remove(&self.id) {
                buffered = stream.recv_window.buffered();
                if stream.sent_data {
                    self.sent_data.store(true, Ordering::Release);
                }
                let mut stream = stream;
                waker = stream.recv_waker.take();
                // Inbound Uni request streams and unary Bidi streams can be
                // released before the peer finishes sending (early response /
                // error). Tell the peer to stop sending so its credit-blocked
                // writer wakes instead of deadlocking.
                stop_peer = !self.conn.inner.is_client
                    && !self.local_initiator
                    && matches!(stream.kind, StreamKind::Uni | StreamKind::Bidi)
                    && !stream.remote_fin
                    && !stream.terminal();
                stream.recv_window.discard();
                stream.recv_buf.clear();
                stream.assembler = FrameAssembler::default();
                st.conn_recv_available = st
                    .conn_recv_available
                    .saturating_add(buffered)
                    .min(st.local_conn_recv_window);
            }
            buffered = buffered.saturating_add(take_conn_credit_locked(&mut st, true));
            MuxConn::record_completed(&mut st, self.id);
            (buffered, waker, stop_peer)
        };
        if let Some(w) = waker {
            w.wake();
        }
        self.conn.inner.notify.notify_waiters();
        if stop_peer {
            self.conn.inner.enqueue_control_sync(MuxFrame::StopSending {
                stream_id: self.id,
                error_code: proto::reset_code::CANCELLED,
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

    /// Best-effort synchronous cancellation for Drop paths (sends
    /// STREAM_RESET, plus STOP_SENDING for bidirectional streams). Duplicate
    /// calls on an already-reset stream emit no additional control frames.
    pub fn cancel_sync(&self, code: u32) {
        let newly_opened = self.cancel_direction_newly(code, true);
        if newly_opened && self.kind == StreamKind::Bidi {
            self.conn.inner.enqueue_control_sync(MuxFrame::StopSending {
                stream_id: self.id,
                error_code: code,
            });
        }
    }

    /// Cancel one direction synchronously: either sends STREAM_RESET or
    /// STOP_SENDING. Marks the stream reset locally and returns buffered
    /// connection credit. Returns whether a new reset/stop frame was sent.
    fn cancel_direction_newly(&self, code: u32, send_reset: bool) -> bool {
        let (buffered, send_frame, waker) = {
            let mut st = lock(&self.conn.inner.state);
            let opened = st
                .streams
                .get(&self.id)
                .is_some_and(|s| s.opened || s.remote_fin || s.local_fin);
            let (buffered, newly, waker) = abort_stream_locked(&mut st, self.id, code, !send_reset);
            (buffered, newly && opened, waker)
        };
        if let Some(w) = waker {
            w.wake();
        }
        self.conn.inner.notify.notify_waiters();
        if send_frame {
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
        }
        if buffered > 0 {
            self.conn
                .inner
                .enqueue_control_sync(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                });
        }
        send_frame
    }

    pub fn cancel_direction_sync(&self, code: u32, send_reset: bool) {
        let _ = self.cancel_direction_newly(code, send_reset);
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
        let mut drop_code_value = proto::reset_code::CANCELLED;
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
                    stream.assembler = FrameAssembler::default();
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
                if stream.sent_data {
                    self.sent_data.store(true, Ordering::Release);
                }
                let mut stream = stream;
                waker = stream.recv_waker.take();
                send_reset = stream.opened && !released && !stream.terminal();
                if send_reset {
                    let code = stream
                        .reset
                        .or(stream.stop_sending)
                        .or_else(|| {
                            self.drop_code
                                .as_ref()
                                .map(|c| c.load(Ordering::Acquire))
                                .filter(|c| *c != 0)
                        })
                        .unwrap_or_else(|| {
                            if self
                                .drop_deadline
                                .is_some_and(|d| tokio::time::Instant::now() >= d)
                            {
                                proto::reset_code::DEADLINE_EXCEEDED
                            } else {
                                proto::reset_code::CANCELLED
                            }
                        });
                    drop_code_value = code;
                    stream.reset = Some(code);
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
                error_code: drop_code_value,
            });
            if self.kind == StreamKind::Bidi {
                self.conn.inner.enqueue_control_sync(MuxFrame::StopSending {
                    stream_id: self.id,
                    error_code: drop_code_value,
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

fn store_read_buffered(conn: &Arc<MuxConn>, len: usize) {
    let _st = lock(&conn.state);
    conn.read_buffered.store(len, Ordering::Release);
}

/// Release a data-payload read reservation atomically under the connection
/// state lock (used when data is admitted into a stream buffer).
fn release_read_reservation_locked(conn: &Arc<MuxConn>, reserved: usize) {
    if reserved > 0 {
        let cur = conn.read_buffered.load(Ordering::Acquire);
        conn.read_buffered
            .store(cur.saturating_sub(reserved), Ordering::Release);
    }
}

fn release_data_read_budget(conn: &Arc<MuxConn>, reserved: usize) {
    if reserved > 0 {
        let _st = lock(&conn.state);
        release_read_reservation_locked(conn, reserved);
    }
    conn.notify.notify_waiters();
}

/// Atomically reserve `n` bytes of STREAM_DATA payload memory against
/// `conn_recv_window` (stream buffers + in-flight decompression + unparsed
/// data reads). Control/header slack is tracked separately and never borrowed
/// by data payloads.
fn try_reserve_data_read_budget(conn: &Arc<MuxConn>, n: usize) -> bool {
    if n == 0 {
        return true;
    }
    let st = lock(&conn.state);
    let streams = MuxConn::live_wire_locked(&st, 0);
    let local = st.local_conn_recv_window as usize;
    let inflight = conn.decompression_budget.inflight.load(Ordering::Acquire);
    let cur = conn.read_buffered.load(Ordering::Acquire);
    let used = streams.saturating_add(inflight).saturating_add(cur);
    let Some(total) = used.checked_add(n) else {
        return false;
    };
    if total > local {
        return false;
    }
    conn.read_buffered
        .store(cur.saturating_add(n), Ordering::Release);
    true
}

async fn wait_reserve_data_read_budget(
    conn: &Arc<MuxConn>,
    n: usize,
) -> Result<(), Option<RpcError>> {
    if n == 0 {
        return Ok(());
    }
    loop {
        if conn.is_closed() {
            return Err(conn.closed_error().map(Some).unwrap_or(None));
        }
        if try_reserve_data_read_budget(conn, n) {
            return Ok(());
        }
        let closed = conn.close_notify.notified();
        let stream_wake = conn.notify.notified();
        let budget_wake = conn.decompression_budget.wait_released();
        tokio::pin!(closed);
        tokio::pin!(stream_wake);
        tokio::pin!(budget_wake);
        closed.as_mut().enable();
        stream_wake.as_mut().enable();
        budget_wake.as_mut().enable();
        if conn.is_closed() {
            return Err(conn.closed_error().map(Some).unwrap_or(None));
        }
        if try_reserve_data_read_budget(conn, n) {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = &mut closed => return Err(conn.closed_error().map(Some).unwrap_or(None)),
            _ = &mut stream_wake => {}
            _ = &mut budget_wake => {}
        }
    }
}

/// Read exactly up to `needed` bytes into `buf` without reading ahead past the
/// requested boundary (bounds buffering for headers/control frames). Header
/// and control payload bytes are covered by fixed read slack, not by the data
/// window reservation.
async fn read_exact_buffered(
    conn: &Arc<MuxConn>,
    read: &mut OwnedReadHalf,
    buf: &mut BytesMut,
    needed: usize,
) -> Result<(), Option<RpcError>> {
    while buf.len() < needed {
        let remaining = needed - buf.len();
        let cap = remaining.min(8192);
        let mut tmp = [0u8; 8192];
        let notified = conn.close_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(err) = conn.closed_error() {
            return Err(Some(err));
        }
        let res = tokio::select! {
            biased;
            _ = &mut notified => return Err(conn.closed_error().map(Some).unwrap_or(None)),
            res = read.read(&mut tmp[..cap]) => res,
        };
        match res {
            Ok(0) => {
                return Err(Some(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("connection closed by peer"),
                ));
            }
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e) => {
                return Err(Some(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message(format!("read failed: {e}")),
                ));
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InboundDataPrecheck {
    Normal,
    Discard,
}

/// Validate a STREAM_DATA header against flow-control/stream windows before
/// waiting for payload memory or reading the payload bytes. Oversized frames
/// and frames for unknown streams become protocol errors immediately instead
/// of blocking behind a full window/read gate.
fn precheck_inbound_data_header(
    conn: &Arc<MuxConn>,
    stream_id: u64,
    n: usize,
) -> Result<Option<InboundDataPrecheck>, RpcError> {
    let st = lock(&conn.state);
    if st.closed.is_some() {
        return Ok(None);
    }
    if n as u32 > st.conn_recv_available {
        return Err(protocol_error("connection receive window exceeded"));
    }
    if let Some(stream) = st.streams.get(&stream_id) {
        if stream.kind == StreamKind::Uni && stream.local_initiator {
            return Err(protocol_error(
                "peer sent DATA on a locally initiated unidirectional stream",
            ));
        }
        if stream.reset.is_some() || stream.remote_fin {
            return Ok(Some(InboundDataPrecheck::Discard));
        }
        if n as u32 > stream.recv_window.available() {
            return Err(protocol_error("stream receive window exceeded"));
        }
        Ok(Some(InboundDataPrecheck::Normal))
    } else if conn.stream_is_retired(&st, stream_id) {
        Ok(Some(InboundDataPrecheck::Discard))
    } else {
        Err(protocol_error(format!(
            "STREAM_DATA on unopened stream {stream_id}"
        )))
    }
}

/// Read and discard exactly `n` bytes without buffering or reserving the
/// data receive budget (used for late STREAM_DATA on reset/retired streams).
async fn discard_exact_buffered(
    conn: &Arc<MuxConn>,
    read: &mut OwnedReadHalf,
    mut n: usize,
) -> Result<(), Option<RpcError>> {
    let mut tmp = [0u8; 8192];
    while n > 0 {
        let cap = n.min(tmp.len());
        let notified = conn.close_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(err) = conn.closed_error() {
            return Err(Some(err));
        }
        let res = tokio::select! {
            biased;
            _ = &mut notified => return Err(conn.closed_error().map(Some).unwrap_or(None)),
            res = read.read(&mut tmp[..cap]) => res,
        };
        match res {
            Ok(0) => {
                return Err(Some(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("connection closed by peer"),
                ));
            }
            Ok(read_n) => n -= read_n,
            Err(e) => {
                return Err(Some(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message(format!("read failed: {e}")),
                ));
            }
        }
    }
    Ok(())
}

fn handle_discard_inbound_data(
    conn: &Arc<MuxConn>,
    stream_id: u64,
    n: usize,
    wakers: &mut Vec<Waker>,
) -> Result<(), RpcError> {
    let mut frames: Vec<MuxFrame> = Vec::new();
    {
        let mut st = lock(&conn.state);
        if st.closed.is_some() {
            return Ok(());
        }
        if let Some(stream) = st.streams.get(&stream_id) {
            let (kind, local_initiator, reset, remote_fin) = (
                stream.kind,
                stream.local_initiator,
                stream.reset,
                stream.remote_fin,
            );
            if kind == StreamKind::Uni && local_initiator {
                return Err(protocol_error(
                    "peer sent DATA on a locally initiated unidirectional stream",
                ));
            }
            if reset.is_some() {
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
                if n as u32 > st.conn_recv_available {
                    return Err(protocol_error("connection window exceeded"));
                }
                let (buffered, cancel) = {
                    let Some(stream) = st.streams.get_mut(&stream_id) else {
                        return Err(protocol_error("stream vanished"));
                    };
                    let buffered = stream.recv_window.buffered();
                    stream.recv_window.discard();
                    stream.recv_buf.clear();
                    stream.assembler = FrameAssembler::default();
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
                let pending_credit = take_conn_credit_locked(&mut st, true);
                let total_credit = buffered.saturating_add(pending_credit);
                if let Some(h) = cancel {
                    h.cancel();
                }
                if total_credit > 0 {
                    frames.push(MuxFrame::WindowUpdate {
                        stream_id: 0,
                        increment: total_credit,
                    });
                }
                frames.push(MuxFrame::StreamReset {
                    stream_id,
                    error_code: proto::reset_code::PROTOCOL_ERROR,
                });
                if n > 0 {
                    frames.push(MuxFrame::WindowUpdate {
                        stream_id: 0,
                        increment: n as u32,
                    });
                }
            } else {
                return Err(protocol_error("unexpected DATA on active stream"));
            }
        } else if conn.stream_is_retired(&st, stream_id) {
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
        conn.enqueue_control_sync(f);
    }
    Ok(())
}

async fn read_direct(
    conn: &Arc<MuxConn>,
    read: &mut OwnedReadHalf,
    buf: &mut BytesMut,
) -> Result<usize, Option<RpcError>> {
    let notified = conn.close_notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if let Some(err) = conn.closed_error() {
        store_read_buffered(conn, buf.len());
        return Err(Some(err));
    }
    let res = tokio::select! {
        biased;
        _ = &mut notified => {
            store_read_buffered(conn, buf.len());
            return Err(None);
        }
        res = read.read_buf(buf) => res,
    };
    store_read_buffered(conn, buf.len());
    match res {
        Ok(n) => Ok(n),
        Err(e) => Err(Some(
            RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message(format!("read failed: {e}")),
        )),
    }
}

async fn ensure_read_bytes(
    conn: &Arc<MuxConn>,
    read: &mut OwnedReadHalf,
    buf: &mut BytesMut,
    needed: usize,
) -> Result<(), Option<RpcError>> {
    while buf.len() < needed {
        buf.reserve((needed - buf.len()).max(4096));
        let n = read_direct(conn, read, buf).await?;
        if n == 0 {
            return Err(Some(
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("connection closed by peer"),
            ));
        }
    }
    Ok(())
}

fn spawn_critical_task<F>(conn: &Arc<MuxConn>, name: &'static str, fut: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let conn = Arc::clone(conn);
    tokio::spawn(async move {
        let inner = tokio::spawn(fut);
        if let Err(join_err) = inner.await {
            if conn.is_closed() {
                return;
            }
            let message = if join_err.is_panic() {
                format!("mux {name} task panicked")
            } else {
                format!("mux {name} task cancelled")
            };
            conn.close_with(
                RpcError::new(StatusCode::Internal, Origin::Transport).with_message(message),
            );
        }
    });
}

async fn reader_task(mut read: OwnedReadHalf, conn: Arc<MuxConn>, incoming: IncomingSink) {
    if conn.compression.is_some() {
        compressed_reader_task(read, conn, incoming).await;
        return;
    }
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    conn.read_buffered.store(0, Ordering::Release);
    let mut small_slab = BytesMut::with_capacity(SMALL_SLAB_SIZE);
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
                for w in wakers.drain(..) {
                    w.wake();
                }
                conn.fail_with_goaway(protocol_error(mux_error_message(e)))
                    .await;
                return;
            }
            let payload_len = header.payload_len as usize;
            let total = MUX_FRAME_HEADER_LEN.saturating_add(payload_len);
            if read_buf.len() < total {
                break;
            }
            let mut frame_bytes = read_buf.split_to(total);
            let read_after = read_buf.len();
            // Account the in-transit frame payload until it is either moved
            // into a stream receive buffer or dropped below.
            store_read_buffered(&conn, read_after.saturating_add(payload_len));
            let payload = if payload_len > 0 {
                let _header_bytes = frame_bytes.split_to(MUX_FRAME_HEADER_LEN);
                frame_bytes.freeze()
            } else {
                Bytes::new()
            };
            let frame = match MuxFrame::decode_owned(&header, payload) {
                Ok(f) => f,
                Err(e) => {
                    for w in wakers.drain(..) {
                        w.wake();
                    }
                    conn.fail_with_goaway(protocol_error(mux_error_message(e)))
                        .await;
                    return;
                }
            };
            // Copy small STREAM_DATA payloads into a compact per-connection
            // slab so queued per-stream chunks share small backing buffers
            // instead of pinning large 64 KiB socket read allocations.
            let frame = match frame {
                MuxFrame::StreamData { stream_id, data } if data.len() <= SMALL_CHUNK_MAX => {
                    if small_slab.capacity() - small_slab.len() < data.len() {
                        small_slab = BytesMut::with_capacity(SMALL_SLAB_SIZE);
                    }
                    small_slab.extend_from_slice(&data);
                    let copy = small_slab.split_to(data.len()).freeze();
                    MuxFrame::StreamData {
                        stream_id,
                        data: copy,
                    }
                }
                other => other,
            };
            if let Err(err) =
                handle_inbound_frame(&conn, frame, &incoming, &mut wakers, read_after, 0).await
            {
                for w in wakers.drain(..) {
                    w.wake();
                }
                store_read_buffered(&conn, read_buf.len());
                conn.fail_with_goaway(err).await;
                return;
            }
            store_read_buffered(&conn, read_buf.len());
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
                    conn.fail_with_goaway(protocol_error("invalid mux frame header"))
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

async fn compressed_reader_task(
    mut read: OwnedReadHalf,
    conn: Arc<MuxConn>,
    incoming: IncomingSink,
) {
    let mut read_buf = BytesMut::with_capacity(MUX_FRAME_HEADER_LEN + MAX_MUX_FRAME_PAYLOAD);
    conn.read_buffered.store(0, Ordering::Release);
    let mut small_slab = BytesMut::with_capacity(SMALL_SLAB_SIZE);
    let mut wakers: Vec<Waker> = Vec::new();
    loop {
        if conn.is_closed() {
            break;
        }
        if let Err(err) =
            read_exact_buffered(&conn, &mut read, &mut read_buf, MUX_FRAME_HEADER_LEN).await
        {
            if let Some(err) = err {
                conn.close_with(err);
            }
            break;
        }
        let header = match MuxFrameHeader::decode(&read_buf[..MUX_FRAME_HEADER_LEN]) {
            Ok(h) => h,
            Err(_) => {
                conn.fail_with_goaway(protocol_error("invalid mux frame header"))
                    .await;
                return;
            }
        };
        if let Err(e) = header.validate() {
            conn.fail_with_goaway(protocol_error(mux_error_message(e)))
                .await;
            return;
        }
        let payload_len = header.payload_len as usize;
        let total = MUX_FRAME_HEADER_LEN.saturating_add(payload_len);
        let mut reserved = 0usize;
        if header.ty == FRAME_STREAM_DATA {
            let precheck = match precheck_inbound_data_header(&conn, header.stream_id, payload_len)
            {
                Ok(Some(precheck)) => precheck,
                Ok(None) => return,
                Err(err) => {
                    conn.fail_with_goaway(err).await;
                    return;
                }
            };
            if precheck == InboundDataPrecheck::Discard {
                // Late data on a reset/retired stream (or after FIN) must not
                // wait behind the data memory budget; drain it directly and
                // return connection credit immediately.
                read_buf.clear();
                if let Err(err) = discard_exact_buffered(&conn, &mut read, payload_len).await {
                    if let Some(err) = err {
                        conn.close_with(err);
                    }
                    break;
                }
                if let Err(err) =
                    handle_discard_inbound_data(&conn, header.stream_id, payload_len, &mut wakers)
                {
                    for w in wakers.drain(..) {
                        w.wake();
                    }
                    conn.fail_with_goaway(err).await;
                    return;
                }
                for w in wakers.drain(..) {
                    w.wake();
                }
                conn.notify.notify_waiters();
                continue;
            }
            if let Err(err) = wait_reserve_data_read_budget(&conn, payload_len).await {
                if let Some(err) = err {
                    conn.close_with(err);
                }
                break;
            }
            reserved = payload_len;
        } else {
            // Control/header bytes use fixed slack only and never reserve
            // against the data receive window.
            debug_assert!(payload_len <= MAX_MUX_CONTROL_PAYLOAD);
        }
        if let Err(err) = read_exact_buffered(&conn, &mut read, &mut read_buf, total).await {
            release_data_read_budget(&conn, reserved);
            if let Some(err) = err {
                conn.close_with(err);
            }
            break;
        }
        let mut frame_bytes = read_buf.split_to(total);
        let read_after = read_buf.len();
        let payload = if payload_len > 0 {
            let _header_bytes = frame_bytes.split_to(MUX_FRAME_HEADER_LEN);
            frame_bytes.freeze()
        } else {
            Bytes::new()
        };
        let frame = match MuxFrame::decode_owned(&header, payload) {
            Ok(f) => f,
            Err(e) => {
                release_data_read_budget(&conn, reserved);
                for w in wakers.drain(..) {
                    w.wake();
                }
                conn.fail_with_goaway(protocol_error(mux_error_message(e)))
                    .await;
                return;
            }
        };
        let frame = match frame {
            MuxFrame::StreamData { stream_id, data } if data.len() <= SMALL_CHUNK_MAX => {
                if small_slab.capacity() - small_slab.len() < data.len() {
                    small_slab = BytesMut::with_capacity(SMALL_SLAB_SIZE);
                }
                small_slab.extend_from_slice(&data);
                let copy = small_slab.split_to(data.len()).freeze();
                MuxFrame::StreamData {
                    stream_id,
                    data: copy,
                }
            }
            other => other,
        };
        if let Err(err) =
            handle_inbound_frame(&conn, frame, &incoming, &mut wakers, read_after, reserved).await
        {
            release_data_read_budget(&conn, reserved);
            for w in wakers.drain(..) {
                w.wake();
            }
            conn.fail_with_goaway(err).await;
            return;
        }
        for w in wakers.drain(..) {
            w.wake();
        }
        conn.notify.notify_waiters();
    }
}

async fn handle_inbound_frame(
    conn: &Arc<MuxConn>,
    frame: MuxFrame,
    incoming: &IncomingSink,
    wakers: &mut Vec<Waker>,
    read_after: usize,
    reserved_data: usize,
) -> Result<(), RpcError> {
    match frame {
        MuxFrame::StreamOpen { stream_id, kind } => {
            let expected_parity = if conn.is_client { 1 } else { 0 };
            let peer_base = if conn.is_client { 3 } else { 2 };
            let mut refused = false;
            let mut insert = false;
            {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if stream_id % 2 != expected_parity
                    || stream_id < peer_base
                    || stream_id <= st.last_inbound_stream_id
                    || st.streams.contains_key(&stream_id)
                    || st.completed.contains_key(&stream_id)
                {
                    return Err(protocol_error(format!(
                        "invalid stream id {stream_id} in STREAM_OPEN"
                    )));
                }
                let after_goaway = st
                    .sent_goaway_last
                    .is_some_and(|sent_last| stream_id > sent_last);
                st.last_inbound_stream_id = stream_id;
                let active_remote = st
                    .streams
                    .values()
                    .filter(|s| !s.local_initiator && s.reset.is_none())
                    .count() as u32;
                if after_goaway || active_remote >= st.local_max_incoming_streams {
                    MuxConn::record_completed(&mut st, stream_id);
                    refused = true;
                } else {
                    st.last_accepted_inbound_stream_id = stream_id;
                    let stream_recv_window = st.stream_recv_window;
                    let send_window = st.peer_initial_stream_window;
                    st.streams.insert(
                        stream_id,
                        StreamState {
                            kind,
                            local_initiator: false,
                            local_fin: false,
                            local_fin_committed: false,
                            remote_fin: false,
                            reset: None,
                            received_reset: None,
                            reset_preamble_call_id: None,
                            stop_sending: None,
                            opened: true,
                            sent_data: false,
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
                conn.enqueue_control_sync(MuxFrame::StreamReset {
                    stream_id,
                    error_code: proto::reset_code::REFUSED,
                });
                return Ok(());
            }
            if insert {
                let stream = Arc::new(MuxStream {
                    conn: MuxConnection::from_inner(Arc::clone(conn)),
                    id: stream_id,
                    kind,
                    local_initiator: false,
                    released: AtomicBool::new(false),
                    sent_data: AtomicBool::new(false),
                    drop_code: None,
                    drop_deadline: None,
                });
                for w in wakers.drain(..) {
                    w.wake();
                }
                match incoming {
                    IncomingSink::Channel(tx) => {
                        match tx.try_send(stream) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(stream)) => {
                                // Never block the connection reader on a full
                                // incoming queue; the stream limit bounds the
                                // number of outstanding overflow deliveries.
                                let tx = tx.clone();
                                tokio::spawn(async move {
                                    let _ = tx.send(stream).await;
                                });
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                return Err(protocol_error("incoming stream channel closed"));
                            }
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
                    release_read_reservation_locked(conn, reserved_data);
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
                        release_read_reservation_locked(conn, reserved_data);
                    } else if remote_fin {
                        // DATA after FIN is a stream protocol error. Validate
                        // the new bytes against the pre-existing connection
                        // window before returning any discarded buffer credit.
                        if n as u32 > st.conn_recv_available {
                            return Err(protocol_error("connection window exceeded"));
                        }
                        let (buffered, cancel) = {
                            let Some(stream) = st.streams.get_mut(&stream_id) else {
                                return Err(protocol_error("stream vanished"));
                            };
                            let buffered = stream.recv_window.buffered();
                            stream.recv_window.discard();
                            stream.recv_buf.clear();
                            stream.assembler = FrameAssembler::default();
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
                        let pending_credit = take_conn_credit_locked(&mut st, true);
                        let total_credit = buffered.saturating_add(pending_credit);
                        if let Some(h) = cancel {
                            h.cancel();
                        }
                        if total_credit > 0 {
                            frames.push(MuxFrame::WindowUpdate {
                                stream_id: 0,
                                increment: total_credit,
                            });
                        }
                        frames.push(MuxFrame::StreamReset {
                            stream_id,
                            error_code: proto::reset_code::PROTOCOL_ERROR,
                        });
                        if n > 0 {
                            frames.push(MuxFrame::WindowUpdate {
                                stream_id: 0,
                                increment: n as u32,
                            });
                        }
                        release_read_reservation_locked(conn, reserved_data);
                    } else {
                        let inflight = conn.decompression_budget.inflight.load(Ordering::Acquire);
                        let streams_live = MuxConn::live_wire_locked(&st, 0);
                        // Logical stream bytes + in-flight decompression output
                        // stay within conn_recv_window; the unparsed read buffer
                        // is bounded by the read gate separately, so per-frame Mux
                        // headers must not overcount here.
                        let wire_after = streams_live.saturating_add(n);
                        if n as u32 > st.conn_recv_available {
                            return Err(protocol_error("connection receive window exceeded"));
                        }
                        if wire_after.saturating_add(inflight) > st.local_conn_recv_window as usize
                        {
                            // Local memory contention (peer obeyed flow
                            // control): reject only this stream instead of
                            // closing the shared connection. The reserved
                            // payload and the sender's connection credit are
                            // returned so other streams continue unaffected.
                            let (dropped, _, waker) = abort_stream_locked(
                                &mut st,
                                stream_id,
                                proto::reset_code::REFUSED,
                                false,
                            );
                            if let Some(w) = waker {
                                wakers.push(w);
                            }
                            release_read_reservation_locked(conn, reserved_data);
                            if dropped > 0 {
                                frames.push(MuxFrame::WindowUpdate {
                                    stream_id: 0,
                                    increment: dropped,
                                });
                            }
                            if n > 0 {
                                frames.push(MuxFrame::WindowUpdate {
                                    stream_id: 0,
                                    increment: n as u32,
                                });
                            }
                            frames.push(MuxFrame::StreamReset {
                                stream_id,
                                error_code: proto::reset_code::REFUSED,
                            });
                        } else {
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
                                let next = if reserved_data > 0 {
                                    conn.read_buffered
                                        .load(Ordering::Acquire)
                                        .saturating_sub(reserved_data)
                                } else {
                                    read_after
                                };
                                conn.read_buffered.store(next, Ordering::Release);
                            } else {
                                release_read_reservation_locked(conn, reserved_data);
                            }
                        }
                    }
                } else if conn.stream_is_retired(&st, stream_id) {
                    if n as u32 > st.conn_recv_available {
                        return Err(protocol_error("connection window exceeded"));
                    }
                    if n > 0 {
                        frames.push(MuxFrame::WindowUpdate {
                            stream_id: 0,
                            increment: n as u32,
                        });
                    }
                    release_read_reservation_locked(conn, reserved_data);
                } else {
                    return Err(protocol_error(format!(
                        "STREAM_DATA on unopened stream {stream_id}"
                    )));
                }
            }
            for f in frames {
                conn.enqueue_control_sync(f);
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
                    if conn.stream_is_retired(&st, stream_id) {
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
                conn.enqueue_control_sync(f);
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
                if let Some(stream) = st.streams.get_mut(&stream_id) {
                    if stream.received_reset.is_none() {
                        stream.received_reset = Some(error_code);
                    }
                    if stream.reset_preamble_call_id.is_none() {
                        stream.reset_preamble_call_id = stream
                            .assembler
                            .peek_preamble_call_id_with(&stream.recv_buf);
                    }
                    let code = stream.received_reset.unwrap_or(error_code);
                    let (b, _, w) = abort_stream_locked(&mut st, stream_id, code, false);
                    buffered = b;
                    waker = w;
                } else if conn.stream_is_retired(&st, stream_id) {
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
                conn.enqueue_control_sync(MuxFrame::WindowUpdate {
                    stream_id: 0,
                    increment: buffered,
                });
            }
        }
        MuxFrame::StopSending {
            stream_id,
            error_code,
        } => {
            let (cancel, waker) = {
                let mut st = lock(&conn.state);
                if st.closed.is_some() {
                    return Ok(());
                }
                if let Some(stream) = st.streams.get_mut(&stream_id) {
                    // STOP_SENDING only stops this side's send direction. It
                    // must not reset or discard the receive direction: a unary
                    // Bidi stream may still have a response STATUS queued.
                    if stream.stop_sending.is_none() {
                        stream.stop_sending = Some(error_code);
                    }
                    (stream.cancel.take(), stream.recv_waker.take())
                } else if conn.stream_is_retired(&st, stream_id) {
                    return Ok(());
                } else {
                    return Err(protocol_error(format!(
                        "STOP_SENDING on unopened stream {stream_id}"
                    )));
                }
            };
            if let Some(h) = cancel {
                h.cancel();
            }
            if let Some(w) = waker {
                wakers.push(w);
            }
            // Do not echo STREAM_RESET here; the receiver of STOP_SENDING only
            // needs to stop sending.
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
                } else if conn.stream_is_retired(&st, stream_id) {
                    // ignore updates for completed streams
                } else {
                    return Err(protocol_error(format!(
                        "WINDOW_UPDATE on unopened stream {stream_id}"
                    )));
                }
            }
        }
        MuxFrame::Ping => {
            conn.enqueue_control_sync(MuxFrame::Pong);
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
            let fut = async {
                match &out.frames {
                    OutboundFrames::Single(frame) => write_frame_scatter(writer, frame).await,
                    OutboundFrames::Small(small) => write_small_frames_scatter(writer, small).await,
                    OutboundFrames::Batch(frames) => write_frames_scatter(writer, frames).await,
                }
            };
            match write_timeout {
                Some(t) => match tokio::time::timeout(t, fut).await {
                    Ok(r) => r.map_err(|e| e.to_string()),
                    Err(_) => Err("write timeout".to_string()),
                },
                None => fut.await.map_err(|e| e.to_string()),
            }
        };
        let write_res = tokio::select! {
            biased;
            _ = &mut notified => {
                let err = conn.closed_error().unwrap_or_else(|| {
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("mux connection closed")
                });
                drop(guard);
                conn.unmark_outbound();
                if let Some(ack) = out.ack {
                    let _ = ack.send(Err(err));
                }
                break;
            }
            r = write_fut => r,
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
    struct PingGuard<'a> {
        conn: &'a MuxConn,
        armed: bool,
    }
    impl Drop for PingGuard<'_> {
        fn drop(&mut self) {
            if self.armed {
                let mut st = lock(&self.conn.state);
                st.pending_pings = st.pending_pings.saturating_sub(1);
            }
        }
    }
    let deadline = tokio::time::Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| {
            RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("keepalive timeout overflow")
        })?;
    let mut guard = PingGuard {
        conn: conn.as_ref(),
        armed: true,
    };
    {
        let enqueue = conn.enqueue_control(MuxFrame::Ping);
        tokio::pin!(enqueue);
        match tokio::time::timeout_at(deadline, &mut enqueue).await {
            Ok(Ok(())) => guard.armed = false,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("keepalive PING enqueue timeout"))
            }
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{FrameLimits, PROTOCOL_VERSION};
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn peer_initiated_unidirectional_stream_rejects_local_sends() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let peer = ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256);
        let cfg = crate::config::MuxConfig::default();
        let (client_tx, _client_rx) = incoming_stream_channel(256);
        let (server_tx, mut server_rx) = incoming_stream_channel(256);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);

        let outbound = client_conn.open_stream(StreamKind::Uni).await.unwrap();
        let inbound = tokio::time::timeout(Duration::from_secs(2), server_rx.recv())
            .await
            .expect("inbound stream open timed out")
            .expect("inbound stream missing");
        assert!(!inbound.is_local_initiator());
        let err = inbound
            .send_bytes(Bytes::from_static(b"reverse"))
            .await
            .expect_err("peer-initiated Uni stream must reject send");
        assert_eq!(err.code(), StatusCode::Internal);
        let err = inbound.finish().await.expect_err("finish must be rejected");
        assert_eq!(err.code(), StatusCode::Internal);

        let mut wire = FrameHeader {
            ty: crate::proto::FrameType::Message.as_u8(),
            flags: 0,
            len: 7,
        }
        .encode()
        .to_vec();
        wire.extend_from_slice(b"forward");
        outbound.send_bytes(Bytes::from(wire)).await.unwrap();
        outbound.finish().await.unwrap();
        let frame = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            inbound.read_frame(&FrameLimits::default()),
        )
        .await
        .expect("read timed out")
        .unwrap()
        .expect("frame missing");
        assert_eq!(frame.payload.as_ref(), b"forward");
        inbound.release().await;
        outbound.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    #[test]
    fn reset_preamble_peek_spans_assembler_and_recv_buf() {
        let payload = proto::Preamble::response(proto::CallMode::ServerStream, 77, u64::MAX, None)
            .encode()
            .unwrap();
        let wire = Frame::preamble(0, Bytes::from(payload)).encode().unwrap();
        // Header still in assembler chunks; split across assembler/recv_buf.
        let split = 11usize;
        let mut assembler = FrameAssembler::default();
        let mut recv = ChunkQueue::default();
        assembler.push(Bytes::copy_from_slice(&wire[..split]));
        recv.push_back(Bytes::copy_from_slice(&wire[split..]));
        assert_eq!(assembler.peek_preamble_call_id_with(&recv), Some(77));

        // Header already parsed out of chunks (header Some) and payload split.
        let header = FrameHeader::decode(&wire[..FrameHeader::LEN]).unwrap();
        let mut assembler = FrameAssembler {
            header: Some(header),
            ..Default::default()
        };
        let payload_start = FrameHeader::LEN;
        let part = 9usize;
        assembler.push(Bytes::copy_from_slice(
            &wire[payload_start..payload_start + part],
        ));
        let mut recv = ChunkQueue::default();
        recv.push_back(Bytes::copy_from_slice(&wire[payload_start + part..]));
        assert_eq!(assembler.peek_preamble_call_id_with(&recv), Some(77));

        // Incomplete PREAMBLE payload still yields call_id once the fixed
        // header + call_id prefix (6 + 12 bytes) is buffered.
        let mut assembler = FrameAssembler::default();
        let mut recv = ChunkQueue::default();
        assembler.push(Bytes::copy_from_slice(&wire[..10]));
        recv.push_back(Bytes::copy_from_slice(&wire[10..20]));
        assert_eq!(assembler.peek_preamble_call_id_with(&recv), Some(77));

        // Fewer than header + call_id bytes yields None.
        let mut assembler = FrameAssembler::default();
        let mut recv = ChunkQueue::default();
        assembler.push(Bytes::copy_from_slice(&wire[..10]));
        recv.push_back(Bytes::copy_from_slice(&wire[10..17]));
        assert_eq!(assembler.peek_preamble_call_id_with(&recv), None);
    }

    #[test]
    fn decompression_budget_accounts_wire_floor_and_release() {
        let budget = DecompressionBudget {
            limit: 100,
            inflight: AtomicUsize::new(0),
            released: Notify::new(),
        };
        assert!(budget.try_reserve_delta(80, 30).is_none());
        assert_eq!(budget.try_reserve_delta(60, 30), Some(60));
        assert!(budget.try_reserve_delta(11, 30).is_none());
        assert!(budget.try_reserve_delta(10, 40).is_none());
        budget.release(60);
        assert_eq!(budget.try_reserve_delta(100, 0), Some(100));
        budget.release(100);
        assert_eq!(budget.inflight.load(Ordering::Acquire), 0);
    }

    #[cfg(feature = "compression-gzip")]
    #[tokio::test]
    async fn decompression_budget_accounts_active_wire_and_held_results_do_not_block() {
        use crate::config::{CompressionAlgorithm, CompressionConfig};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let mut pref = ConnectionPreface::new(PROTOCOL_VERSION, 64 * 1024, 64 * 1024, 256).encode();
        pref[6..8].copy_from_slice(&crate::mux::PREFACE_FLAG_COMPRESS_GZIP.to_le_bytes());
        let peer = ConnectionPreface::decode(&pref).unwrap();
        let cfg = crate::config::MuxConfig {
            conn_recv_window: 64 * 1024,
            stream_recv_window: 64 * 1024,
            compression: CompressionConfig {
                enabled: true,
                algorithm: CompressionAlgorithm::Gzip,
                threshold: 1,
            },
            ..Default::default()
        };
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, _server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);

        let data = vec![b'a'; 1024];
        let compressed = proto::compression::compress(CompressionAlgorithm::Gzip, &data).unwrap();
        let make_frame = || {
            Frame::new(
                FrameType::Message.as_u8(),
                FRAME_FLAG_COMPRESSED,
                Bytes::from(compressed.clone()),
            )
        };
        let limits = FrameLimits::new(64 * 1024 * 1024, 64 * 1024);
        let cap = 64 * 1024 - 6;
        // A held decompressed Message must not retain connection budget (and
        // therefore cannot starve the follow-up STATUS/next frame).
        let held = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect("small gzip frame fits 64 KiB window");
        let held2 = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect("held decompressed result must not block next frame");
        assert_eq!(held.payload.as_ref(), data.as_slice());
        assert_eq!(held2.payload.as_ref(), data.as_slice());
        // Live wire bytes still reduce the active decompression budget.
        store_read_buffered(&server_conn.inner, 20 * 1024);
        let err = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect_err("live wire occupancy must block decompression workspace");
        assert_eq!(err.code(), StatusCode::ResourceExhausted);
        store_read_buffered(&server_conn.inner, 0);
        let frame = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect("budget available again after wire occupancy clears");
        assert_eq!(frame.payload.as_ref(), data.as_slice());
        drop((held, held2, frame));
        drop(client_conn);
        drop(server_conn);
    }

    #[cfg(feature = "compression-zstd")]
    #[tokio::test]
    async fn decompression_zstd_workspace_is_accounted_and_min_window_rejects_cleanly() {
        use crate::config::{CompressionAlgorithm, CompressionConfig};

        async fn start_pair(conn_window: u32) -> (MuxConnection, MuxConnection) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
            let client_sock = TcpStream::connect(addr).await.unwrap();
            let server_sock = accept.await.unwrap();
            let mut pref =
                ConnectionPreface::new(PROTOCOL_VERSION, 64 * 1024, conn_window, 256).encode();
            pref[6..8].copy_from_slice(&crate::mux::PREFACE_FLAG_COMPRESS_ZSTD.to_le_bytes());
            let peer = ConnectionPreface::decode(&pref).unwrap();
            let cfg = crate::config::MuxConfig {
                conn_recv_window: conn_window,
                stream_recv_window: 64 * 1024,
                compression: CompressionConfig {
                    enabled: true,
                    algorithm: CompressionAlgorithm::Zstd,
                    threshold: 1,
                },
                ..Default::default()
            };
            let (client_tx, _client_rx) = incoming_stream_channel(16);
            let (server_tx, _server_rx) = incoming_stream_channel(16);
            let client_conn =
                MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
            let server_conn =
                MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);
            (client_conn, server_conn)
        }

        let data = b"a".to_vec();
        let compressed = proto::compression::compress(CompressionAlgorithm::Zstd, &data).unwrap();
        let make_frame = || {
            Frame::new(
                FrameType::Message.as_u8(),
                FRAME_FLAG_COMPRESSED,
                Bytes::from(compressed.clone()),
            )
        };
        let limits = FrameLimits::new(64 * 1024 * 1024, 64 * 1024);
        let cap = 64 * 1024 - 6;
        let plan =
            proto::compression::decompression_plan(CompressionAlgorithm::Zstd, &compressed, cap)
                .unwrap();
        assert!(
            plan.workspace > 65_536,
            "zstd DCtx workspace must include its >64 KiB static buffers"
        );

        // The legal minimum connection window (64 KiB) cannot fit the zstd
        // decoder workspace; reject cleanly with ResourceExhausted rather
        // than silently mis-accounting.
        let (client_min, server_min) = start_pair(64 * 1024).await;
        let err = server_min
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect_err("64 KiB conn window cannot host zstd DCtx workspace");
        assert_eq!(err.code(), StatusCode::ResourceExhausted);
        drop(client_min);
        drop(server_min);

        // A connection window large enough for workspace + input + output
        // succeeds and charges retained outputs until exhausted.
        let window = 128 * 1024;
        let (client_conn, server_conn) = start_pair(window).await;
        assert_eq!(
            server_conn.inner.compression,
            Some(CompressionAlgorithm::Zstd)
        );
        let data = vec![b'a'; 12 * 1024];
        let compressed = proto::compression::compress(CompressionAlgorithm::Zstd, &data).unwrap();
        let make_frame = || {
            Frame::new(
                FrameType::Message.as_u8(),
                FRAME_FLAG_COMPRESSED,
                Bytes::from(compressed.clone()),
            )
        };
        let first = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect("zstd payload must fit conn window above workspace");
        assert_eq!(first.payload.as_ref(), data.as_slice());
        let second = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect("held zstd result must not block subsequent frames");
        assert_eq!(second.payload.as_ref(), data.as_slice());
        // Wire occupancy counts against the active workspace reservation.
        store_read_buffered(&server_conn.inner, 48 * 1024);
        let err = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect_err("live wire must consume connection memory budget");
        assert_eq!(err.code(), StatusCode::ResourceExhausted);
        store_read_buffered(&server_conn.inner, 0);
        let again = server_conn
            .inner
            .decompress_stream_frame(make_frame(), &limits, cap)
            .expect("budget available after wire occupancy clears");
        assert_eq!(again.payload.as_ref(), data.as_slice());
        drop((first, second, again));
        drop(client_conn);
        drop(server_conn);
    }

    #[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
    #[tokio::test]
    async fn full_window_mux_frame_reads_without_budget_deadlock() {
        use crate::config::{CompressionAlgorithm, CompressionConfig};
        use crate::proto::FrameLimits;

        let (alg, flag) = if cfg!(feature = "compression-gzip") {
            (
                CompressionAlgorithm::Gzip,
                crate::mux::PREFACE_FLAG_COMPRESS_GZIP,
            )
        } else {
            (
                CompressionAlgorithm::Zstd,
                crate::mux::PREFACE_FLAG_COMPRESS_ZSTD,
            )
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let mut pref = ConnectionPreface::new(PROTOCOL_VERSION, 64 * 1024, 64 * 1024, 256).encode();
        pref[6..8].copy_from_slice(&flag.to_le_bytes());
        let peer = ConnectionPreface::decode(&pref).unwrap();
        let cfg = crate::config::MuxConfig {
            conn_recv_window: 64 * 1024,
            stream_recv_window: 64 * 1024,
            max_mux_frame_payload: 64 * 1024,
            compression: CompressionConfig {
                enabled: true,
                algorithm: alg,
                // Below-threshold payload keeps the max-window test frame
                // uncompressed while compression remains negotiated.
                threshold: 64 * 1024,
            },
            ..Default::default()
        };
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, mut server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);
        assert!(server_conn.inner.compression.is_some());

        let outbound = client_conn.open_stream(StreamKind::Uni).await.unwrap();
        let inbound = tokio::time::timeout(std::time::Duration::from_secs(2), server_rx.recv())
            .await
            .expect("inbound stream open timed out")
            .expect("inbound stream missing");
        let payload = vec![0x5a_u8; 64 * 1024 - crate::proto::STREAM_FRAME_HEADER_LEN];
        let frame = Frame::new(FrameType::Message.as_u8(), 0, Bytes::from(payload.clone()))
            .encode()
            .unwrap();
        // Exactly one max-payload MuxFrame (14 + 65536 bytes) whose encoded
        // length exceeds conn_recv_window by the 14-byte Mux header.
        assert_eq!(frame.len(), 64 * 1024);
        outbound.send_bytes(Bytes::from(frame)).await.unwrap();
        let limits = FrameLimits::new(64 * 1024, 64 * 1024);
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            inbound.read_frame(&limits),
        )
        .await
        .expect("full-window mux frame deadlocked in read budget gate")
        .unwrap()
        .expect("stream frame missing");
        assert_eq!(read.payload.as_ref(), payload.as_slice());
        // Data payload reservations are bounded by conn_recv_window and are
        // released back to zero after admission.
        assert!(
            try_reserve_data_read_budget(&server_conn.inner, 1024),
            "data budget available again after frame admission"
        );
        assert_eq!(
            server_conn.inner.read_buffered.load(Ordering::Acquire),
            1024
        );
        release_data_read_budget(&server_conn.inner, 1024);
        assert_eq!(server_conn.inner.read_buffered.load(Ordering::Acquire), 0);
        inbound.release().await;
        outbound.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    #[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
    #[tokio::test]
    async fn compressed_read_budget_separates_control_slack_and_backpressures_data() {
        use crate::config::{CompressionAlgorithm, CompressionConfig};
        let (alg, flag) = if cfg!(feature = "compression-gzip") {
            (
                CompressionAlgorithm::Gzip,
                crate::mux::PREFACE_FLAG_COMPRESS_GZIP,
            )
        } else {
            (
                CompressionAlgorithm::Zstd,
                crate::mux::PREFACE_FLAG_COMPRESS_ZSTD,
            )
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let window = 64 * 1024;
        let mut pref =
            ConnectionPreface::new(PROTOCOL_VERSION, 64 * 1024, window as u32, 256).encode();
        pref[6..8].copy_from_slice(&flag.to_le_bytes());
        let peer = ConnectionPreface::decode(&pref).unwrap();
        let cfg = crate::config::MuxConfig {
            conn_recv_window: window as u32,
            stream_recv_window: 64 * 1024,
            max_mux_frame_payload: 64 * 1024,
            compression: CompressionConfig {
                enabled: true,
                algorithm: alg,
                threshold: 64 * 1024,
            },
            ..Default::default()
        };
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, mut server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);
        assert!(server_conn.inner.compression.is_some());
        let outbound = client_conn.open_stream(StreamKind::Uni).await.unwrap();
        let inbound = tokio::time::timeout(std::time::Duration::from_secs(2), server_rx.recv())
            .await
            .expect("inbound stream open timed out")
            .expect("inbound stream missing");
        // Occupy all but 10 bytes of the data budget (as a decompression
        // reservation would). Control frames still flow without touching it.
        conn_inflight_store(&server_conn.inner, window - 10);
        client_conn.send_ping().await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        loop {
            if lock(&client_conn.inner.state).pending_pings == 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "control PING/PONG blocked behind data budget"
            );
            tokio::task::yield_now().await;
        }
        // A legal 20-byte STREAM_DATA frame cannot reserve the 26 payload
        // bytes; it must wait (backpressure) instead of closing the healthy
        // connection or admitting beyond the window.
        let payload = vec![0x5a_u8; 20];
        let frame = Frame::new(FrameType::Message.as_u8(), 0, Bytes::from(payload.clone()))
            .encode()
            .unwrap();
        outbound.send_bytes(Bytes::from(frame)).await.unwrap();
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            !server_conn.is_closed(),
            "local memory backpressure must not close the connection"
        );
        assert_eq!(
            lock(&server_conn.inner.state)
                .streams
                .get(&inbound.id())
                .map(|s| s.recv_window.buffered())
                .unwrap_or(1),
            0,
            "data frame must wait until budget is available"
        );
        conn_inflight_store(&server_conn.inner, 0);
        server_conn
            .inner
            .decompression_budget
            .released
            .notify_waiters();
        let limits = FrameLimits::new(64 * 1024, 64 * 1024);
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            inbound.read_frame(&limits),
        )
        .await
        .expect("backpressured frame did not resume after budget release")
        .unwrap()
        .expect("stream frame missing");
        assert_eq!(read.payload.as_ref(), payload.as_slice());
        inbound.release().await;
        outbound.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    #[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
    #[tokio::test]
    async fn over_window_data_rejected_from_header_without_blocking() {
        use crate::config::{CompressionAlgorithm, CompressionConfig};
        let (alg, flag) = if cfg!(feature = "compression-gzip") {
            (
                CompressionAlgorithm::Gzip,
                crate::mux::PREFACE_FLAG_COMPRESS_GZIP,
            )
        } else {
            (
                CompressionAlgorithm::Zstd,
                crate::mux::PREFACE_FLAG_COMPRESS_ZSTD,
            )
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let mut pref = ConnectionPreface::new(PROTOCOL_VERSION, 64 * 1024, 64 * 1024, 256).encode();
        pref[6..8].copy_from_slice(&flag.to_le_bytes());
        let peer = ConnectionPreface::decode(&pref).unwrap();
        let cfg = crate::config::MuxConfig {
            conn_recv_window: 64 * 1024,
            stream_recv_window: 64 * 1024,
            max_mux_frame_payload: 64 * 1024,
            compression: CompressionConfig {
                enabled: true,
                algorithm: alg,
                threshold: 64 * 1024,
            },
            ..Default::default()
        };
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, mut server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);
        let outbound = client_conn.open_stream(StreamKind::Uni).await.unwrap();
        let inbound = tokio::time::timeout(std::time::Duration::from_secs(2), server_rx.recv())
            .await
            .expect("inbound stream open timed out")
            .expect("inbound stream missing");
        {
            let mut st = lock(&server_conn.inner.state);
            st.conn_recv_available = 0;
        }
        let frame = Frame::new(FrameType::Message.as_u8(), 0, Bytes::from(vec![0u8; 32]))
            .encode()
            .unwrap();
        let send = tokio::spawn(async move { outbound.send_bytes(Bytes::from(frame)).await });
        let closed = tokio::time::timeout(std::time::Duration::from_secs(2), server_conn.closed())
            .await
            .expect("over-window STREAM_DATA blocked instead of closing connection");
        assert_eq!(closed.code(), StatusCode::Unavailable);
        let _ = send.await;
        let _ = inbound.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    #[tokio::test]
    async fn inbound_data_memory_check_ignores_pending_credit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let peer = ConnectionPreface::new(PROTOCOL_VERSION, 64 * 1024, 128 * 1024, 256);
        let cfg = crate::config::MuxConfig {
            conn_recv_window: 128 * 1024,
            stream_recv_window: 64 * 1024,
            ..Default::default()
        };
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, mut server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn =
            MuxConnection::start(server_sock, &cfg, &peer, false, server_tx.clone(), false);
        let outbound = client_conn.open_stream(StreamKind::Uni).await.unwrap();
        let inbound = tokio::time::timeout(std::time::Duration::from_secs(2), server_rx.recv())
            .await
            .expect("stream open timed out")
            .expect("stream missing");
        let id = inbound.id();
        // Simulate already-consumed bytes still sitting in conn_pending_credit
        // (below flush threshold) plus a live 60 KiB decompressed output.
        {
            let mut st = lock(&server_conn.inner.state);
            st.conn_pending_credit = 60_000;
            st.conn_recv_available = 128 * 1024 - 60_000;
            conn_inflight_store(&server_conn.inner, 60_000);
            server_conn.inner.read_buffered.store(0, Ordering::Release);
        }
        let data = Bytes::from(vec![0u8; 12 * 1024]);
        let frame = MuxFrame::StreamData {
            stream_id: id,
            data: data.clone(),
        };
        let mut wakers = Vec::new();
        let sink = IncomingSink::Channel(server_tx);
        handle_inbound_frame(&server_conn.inner, frame, &sink, &mut wakers, 0, 0)
            .await
            .expect("pending credit must not count as live wire memory");
        {
            let st = lock(&server_conn.inner.state);
            let stream = st.streams.get(&id).expect("stream vanished");
            assert_eq!(stream.recv_window.buffered() as usize, data.len());
        }
        conn_inflight_store(&server_conn.inner, 0);
        inbound.release().await;
        outbound.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    #[tokio::test]
    async fn open_stream_with_frames_allocates_first_stream_id_without_skip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let peer = ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256);
        let cfg = crate::config::MuxConfig::default();
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, mut server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);
        let frame = Frame::new(FrameType::Message.as_u8(), 0, Bytes::from_static(b"hi"))
            .encode()
            .unwrap();
        let stream = client_conn
            .open_stream_with_frames(StreamKind::Uni, vec![Bytes::from(frame)], false)
            .await
            .unwrap();
        assert_eq!(stream.id(), 2, "first client stream id must not be skipped");
        let inbound = tokio::time::timeout(std::time::Duration::from_secs(2), server_rx.recv())
            .await
            .expect("stream open timed out")
            .expect("stream missing");
        assert_eq!(inbound.id(), 2);
        // The next legal open uses the next even id (no phantom completed id).
        let stream2 = client_conn
            .open_stream_with_frames(StreamKind::Uni, Vec::new(), false)
            .await
            .unwrap();
        assert_eq!(stream2.id(), 4);
        stream.release().await;
        stream2.release().await;
        inbound.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    #[tokio::test]
    async fn partial_credit_guard_refunds_unsent_batches() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let peer = ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 256 * 1024, 256);
        let cfg = crate::config::MuxConfig::default();
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, _server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);
        let stream = client_conn.open_stream(StreamKind::Uni).await.unwrap();
        let id = stream.id();
        let before_conn = {
            let st = lock(&client_conn.inner.state);
            st.conn_send_credit
        };
        let reserved = {
            let mut st = lock(&client_conn.inner.state);
            reserve_stream_credit(&mut st, id, 100, false).unwrap()
        };
        assert!(reserved);
        let mut guard = CreditGuard::new(Arc::clone(&client_conn.inner), id, 100, 100);
        guard.commit_parts(40, 40, false, false);
        {
            let st = lock(&client_conn.inner.state);
            assert!(st.streams.get(&id).is_some_and(|s| s.sent_data));
            assert_eq!(st.conn_send_credit, before_conn - 100);
        }
        drop(guard);
        {
            let st = lock(&client_conn.inner.state);
            assert_eq!(st.conn_send_credit, before_conn - 40);
            assert_eq!(
                st.streams.get(&id).map(|s| s.send_credit_stream),
                Some(256 * 1024 - 40)
            );
        }
        stream.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    #[tokio::test]
    async fn initial_open_batch_falls_back_instead_of_materializing_huge_frame_vec() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let peer = ConnectionPreface::new(PROTOCOL_VERSION, 1024 * 1024, 1024 * 1024, 256);
        let cfg = crate::config::MuxConfig {
            conn_recv_window: 1024 * 1024,
            stream_recv_window: 1024 * 1024,
            max_mux_frame_payload: 1,
            ..Default::default()
        };
        let (client_tx, _client_rx) = incoming_stream_channel(16);
        let (server_tx, mut server_rx) = incoming_stream_channel(16);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);
        let message_payload = Bytes::from(vec![b'x'; 300]);
        let payload = Bytes::from(
            Frame::new(FrameType::Message.as_u8(), 0, message_payload.clone())
                .encode()
                .unwrap(),
        );
        let batch = client_conn
            .open_stream_batch_split_with_policy(StreamKind::Uni, [payload.clone()], false, None)
            .await
            .unwrap();
        match batch {
            OpenBatch::Fallback(frames) => assert_eq!(frames[0], payload),
            OpenBatch::Ready(_) | OpenBatch::Pending(_, _) => {
                panic!("expected bounded open path to fall back for >256 chunks")
            }
        }
        // Fallback path sends the payload via bounded batches; server sees it.
        let stream = client_conn
            .open_stream_with_policy(StreamKind::Uni, None)
            .await
            .unwrap();
        let inbound = tokio::time::timeout(std::time::Duration::from_secs(2), server_rx.recv())
            .await
            .expect("stream open timed out")
            .expect("stream missing");
        stream
            .send_frames_and_finish(vec![payload.clone()], true)
            .await
            .unwrap();
        let limits = FrameLimits::default();
        let got = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            inbound.read_frame(&limits),
        )
        .await
        .expect("batched send timed out")
        .unwrap()
        .expect("frame missing");
        assert_eq!(got.payload, message_payload);
        inbound.release().await;
        stream.release().await;
        drop(client_conn);
        drop(server_conn);
    }

    fn conn_inflight_store(conn: &Arc<MuxConn>, value: usize) {
        conn.decompression_budget
            .inflight
            .store(value, Ordering::Release);
    }

    #[tokio::test]
    async fn attach_cancel_observes_already_received_stop_sending() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let peer = ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256);
        let cfg = crate::config::MuxConfig::default();
        let (client_tx, _client_rx) = incoming_stream_channel(256);
        let (server_tx, mut server_rx) = incoming_stream_channel(256);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);

        let outbound = client_conn.open_stream(StreamKind::Bidi).await.unwrap();
        let inbound = tokio::time::timeout(Duration::from_secs(2), server_rx.recv())
            .await
            .expect("inbound stream open timed out")
            .expect("inbound stream missing");
        outbound
            .stop_sending(proto::reset_code::UNIMPLEMENTED)
            .await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if inbound.stop_sending_code().is_some() {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("STOP_SENDING not received");

        let (handle, token) = crate::cancel::CancelToken::new();
        inbound.attach_cancel(handle);
        tokio::time::timeout(Duration::from_secs(2), token.cancelled())
            .await
            .expect("attach_cancel ignored prior STOP_SENDING");
        drop(outbound);
        drop(inbound);
        drop(client_conn);
        drop(server_conn);
    }

    #[tokio::test]
    async fn remove_failed_stream_returns_buffered_and_pending_credit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let server_sock = accept.await.unwrap();
        let peer = ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256);
        let cfg = crate::config::MuxConfig::default();
        let (client_tx, _client_rx) = incoming_stream_channel(256);
        let (server_tx, mut server_rx) = incoming_stream_channel(256);
        let client_conn = MuxConnection::start(client_sock, &cfg, &peer, true, client_tx, false);
        let server_conn = MuxConnection::start(server_sock, &cfg, &peer, false, server_tx, false);

        let outbound = client_conn.open_stream(StreamKind::Bidi).await.unwrap();
        let inbound = tokio::time::timeout(Duration::from_secs(2), server_rx.recv())
            .await
            .expect("inbound stream open timed out")
            .expect("inbound stream missing");
        let window = cfg.conn_recv_window;
        let credit_before = client_conn.inner.state.lock().unwrap().conn_send_credit;
        outbound
            .send_bytes(Bytes::from(vec![0u8; 100]))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let buffered = {
                    let st = server_conn.inner.state.lock().unwrap();
                    st.streams
                        .get(&inbound.id)
                        .is_some_and(|s| s.recv_window.buffered() == 100)
                };
                if buffered {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("data not buffered");
        server_conn.inner.remove_failed_stream(inbound.id);
        {
            let st = server_conn.inner.state.lock().unwrap();
            assert!(!st.streams.contains_key(&inbound.id));
            assert!(st.completed.contains_key(&inbound.id));
            assert_eq!(st.conn_recv_available, window);
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if client_conn.inner.state.lock().unwrap().conn_send_credit == credit_before {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("connection credit not returned after failed stream removal");
        drop(outbound);
        drop(inbound);
        drop(client_conn);
        drop(server_conn);
    }
}
