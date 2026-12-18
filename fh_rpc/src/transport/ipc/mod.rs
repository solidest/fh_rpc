//! iceoryx2 IPC transport backend (DESIGN 6.10, 8.4).

pub mod client;
pub mod envelope;
pub mod server;

pub(crate) use client::IpcClientRuntime;
pub use envelope::{
    ControlKind, ControlMessage, Envelope, EnvelopeError, FrameKind, ENVELOPE_HEADER_LEN,
    ENVELOPE_MAGIC, ENVELOPE_VERSION,
};
pub(crate) use server::{IpcServerBackend, IpcServerRuntime};

use std::collections::VecDeque;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use iceoryx2::port::publisher::Publisher;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::{
    AllocationStrategy, BackpressureStrategy, Node, NodeBuilder, ServiceName, SignalHandlingMode,
};
use iceoryx2::sample::Sample;
use tokio::sync::Notify;

use crate::config::IpcConfig;
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::OwnedPayload;
use crate::proto::{FrameHeader, FrameLimits, ProtoError};

pub(crate) type IpcNode = Node<iceoryx2::prelude::ipc_threadsafe::Service>;
pub(crate) type IpcServiceFactory = iceoryx2::service::port_factory::publish_subscribe::PortFactory<
    iceoryx2::prelude::ipc_threadsafe::Service,
    [u8],
    (),
>;
pub(crate) type IpcPublisher = Publisher<iceoryx2::prelude::ipc_threadsafe::Service, [u8], ()>;
pub(crate) type IpcSubscriber = Subscriber<iceoryx2::prelude::ipc_threadsafe::Service, [u8], ()>;
pub(crate) type IpcRawSample = Sample<iceoryx2::prelude::ipc_threadsafe::Service, [u8], ()>;

/// Fixed discovery message sent on `<namespace>/inbox`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Discovery {
    pub client_instance_id: u64,
    /// First call id of the slot (used for rejection channel id).
    pub call_id: u64,
    /// Reusable channel slot identifier owned by the client instance.
    pub slot_id: u64,
}

pub(crate) const DISCOVERY_MAGIC: [u8; 4] = *b"FHDS";
pub(crate) const DISCOVERY_LEN: usize = 28;

impl Discovery {
    pub fn encode(&self) -> [u8; DISCOVERY_LEN] {
        let mut out = [0u8; DISCOVERY_LEN];
        out[0..4].copy_from_slice(&DISCOVERY_MAGIC);
        out[4..12].copy_from_slice(&self.client_instance_id.to_le_bytes());
        out[12..20].copy_from_slice(&self.call_id.to_le_bytes());
        out[20..28].copy_from_slice(&self.slot_id.to_le_bytes());
        out
    }

    pub fn decode(src: &[u8]) -> Option<Discovery> {
        if src.len() != DISCOVERY_LEN || src[0..4] != DISCOVERY_MAGIC {
            return None;
        }
        let mut cid = [0u8; 8];
        cid.copy_from_slice(&src[4..12]);
        let mut call = [0u8; 8];
        call.copy_from_slice(&src[12..20]);
        let mut slot = [0u8; 8];
        slot.copy_from_slice(&src[20..28]);
        Some(Discovery {
            client_instance_id: u64::from_le_bytes(cid),
            call_id: u64::from_le_bytes(call),
            slot_id: u64::from_le_bytes(slot),
        })
    }
}

pub(crate) fn channel_id_for(client_id: u64, call_id: u64) -> u64 {
    let mut x = client_id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ call_id.rotate_left(17);
    x ^= x >> 33;
    x = x.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    x ^= x >> 33;
    if x == 0 {
        1
    } else {
        x
    }
}

/// Namespace prefix derived from configured namespace and TCP port.
fn ip_token(ip: IpAddr) -> String {
    let canonical = ip.to_canonical();
    canonical
        .to_string()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub(crate) fn namespace_for(config: &IpcConfig, ip: Option<IpAddr>, port: u16) -> String {
    let token = match ip {
        Some(ip) if !ip.is_unspecified() => ip_token(ip),
        _ => "any".to_string(),
    };
    format!("fh_rpc/{}/{token}/{port}", config.namespace)
}

#[derive(Debug, Clone)]
pub(crate) struct ChannelNames {
    pub req: String,
    pub resp: String,
    pub c2s: String,
    pub s2c: String,
}

pub(crate) fn channel_names(
    config: &IpcConfig,
    ip: Option<IpAddr>,
    port: u16,
    client_id: u64,
    slot_id: u64,
) -> ChannelNames {
    let ns = namespace_for(config, ip, port);
    let base = format!("{ns}/c/{client_id}/s{slot_id}");
    ChannelNames {
        req: format!("{base}/req"),
        resp: format!("{base}/resp"),
        c2s: format!("{base}/c2s"),
        s2c: format!("{base}/s2c"),
    }
}

pub(crate) fn inbox_name(config: &IpcConfig, ip: Option<IpAddr>, port: u16) -> String {
    format!("{}/inbox", namespace_for(config, ip, port))
}

pub(crate) fn ipc_supported() -> bool {
    crate::transport::ipc_feature_enabled()
}

pub(crate) fn create_node() -> Result<IpcNode, String> {
    let mut config = iceoryx2::prelude::Config::global_config().clone();
    // Keep expired-connection storage small; subscribers with large borrow
    // limits otherwise allocate a large per-subscriber connection table.
    config
        .defaults
        .publish_subscribe
        .subscriber_expired_connection_buffer = 4;
    NodeBuilder::new()
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .config(&config)
        .create::<iceoryx2::prelude::ipc_threadsafe::Service>()
        .map_err(|e| format!("iceoryx2 node creation failed: {e:?}"))
}

fn service_name(name: &str) -> Result<ServiceName, String> {
    ServiceName::new(name).map_err(|e| format!("invalid IPC service name '{name}': {e:?}"))
}

pub(crate) fn create_service(
    node: &IpcNode,
    name: &str,
    buffer_capacity: usize,
    max_publishers: usize,
    max_subscribers: usize,
    max_borrowed_samples: usize,
) -> Result<IpcServiceFactory, String> {
    let sname = service_name(name)?;
    node.service_builder(&sname)
        .publish_subscribe::<[u8]>()
        .subscriber_max_buffer_size(buffer_capacity.max(1))
        .subscriber_max_borrowed_samples(max_borrowed_samples.max(1))
        .max_publishers(max_publishers.max(1))
        .max_subscribers(max_subscribers.max(1))
        .max_nodes(64)
        .history_size(0)
        .enable_safe_overflow(false)
        .create()
        .map_err(|e| format!("create service '{name}' failed: {e:?}"))
}

pub(crate) fn create_or_open_service(
    node: &IpcNode,
    name: &str,
    buffer_capacity: usize,
    max_publishers: usize,
    max_subscribers: usize,
    max_borrowed_samples: usize,
) -> Result<IpcServiceFactory, String> {
    let sname = service_name(name)?;
    node.service_builder(&sname)
        .publish_subscribe::<[u8]>()
        .subscriber_max_buffer_size(buffer_capacity.max(1))
        .subscriber_max_borrowed_samples(max_borrowed_samples.max(1))
        .max_publishers(max_publishers.max(1))
        .max_subscribers(max_subscribers.max(1))
        .max_nodes(64)
        .history_size(0)
        .enable_safe_overflow(false)
        .open_or_create()
        .map_err(|e| format!("open_or_create service '{name}' failed: {e:?}"))
}

pub(crate) fn open_service(node: &IpcNode, name: &str) -> Result<IpcServiceFactory, String> {
    let sname = service_name(name)?;
    node.service_builder(&sname)
        .publish_subscribe::<[u8]>()
        .open()
        .map_err(|e| format!("open service '{name}' failed: {e:?}"))
}

pub(crate) fn create_publisher(
    factory: &IpcServiceFactory,
    initial_slice_len: usize,
    queue_capacity: usize,
) -> Result<IpcPublisher, String> {
    factory
        .publisher_builder()
        .initial_max_slice_len(initial_slice_len.max(64))
        .allocation_strategy(AllocationStrategy::BestFit)
        .max_loaned_samples(queue_capacity.max(4))
        .backpressure_strategy(BackpressureStrategy::DiscardData)
        .create()
        .map_err(|e| format!("create publisher failed: {e:?}"))
}

pub(crate) fn create_subscriber(
    factory: &IpcServiceFactory,
    buffer_capacity: usize,
) -> Result<IpcSubscriber, String> {
    use iceoryx2::prelude::PortFactory as _;
    let service_max = factory.static_config().subscriber_max_buffer_size().max(1);
    factory
        .subscriber_builder()
        .buffer_size(buffer_capacity.max(1).min(service_max))
        .create()
        .map_err(|e| format!("create subscriber failed: {e:?}"))
}

/// Effective per-direction queue capacity when the two peers configured
/// different `channel_queue_capacity` values. Each side learns the peer's
/// advertised service buffer size from the factory opened for the opposite
/// direction and both converge on `min(local, peer)`.
pub(crate) fn effective_queue_capacity(factory: &IpcServiceFactory, offered: usize) -> usize {
    use iceoryx2::prelude::PortFactory as _;
    let peer = factory
        .static_config()
        .subscriber_max_buffer_size()
        .saturating_sub(2)
        .max(1);
    offered.min(peer).max(1)
}

/// Effective borrow limit inherited by subscribers of an opened/created service.
pub(crate) fn service_borrow_limit(factory: &IpcServiceFactory) -> usize {
    use iceoryx2::prelude::PortFactory as _;
    factory
        .static_config()
        .subscriber_max_borrowed_samples()
        .max(1)
}

/// Owned iceoryx2 shared-memory sample backing a message payload.
pub enum IpcSample {
    Raw {
        sample: IpcRawSample,
        start: usize,
        len: usize,
        borrow_counter: Option<Arc<AtomicUsize>>,
    },
    Bytes(Bytes),
}

impl Drop for IpcSample {
    fn drop(&mut self) {
        if let IpcSample::Raw {
            borrow_counter: Some(counter),
            ..
        } = self
        {
            counter.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl std::fmt::Debug for IpcSample {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcSample")
            .field("len", &self.len())
            .finish()
    }
}

impl IpcSample {
    pub(crate) fn from_raw_with_counter(
        sample: IpcRawSample,
        start: usize,
        len: usize,
        borrow_counter: Option<Arc<AtomicUsize>>,
    ) -> Self {
        IpcSample::Raw {
            sample,
            start,
            len,
            borrow_counter,
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        match self {
            IpcSample::Raw {
                sample, start, len, ..
            } => {
                let bytes: &[u8] = &sample[..];
                let end = start.saturating_add(*len).min(bytes.len());
                if *start > end {
                    &[]
                } else {
                    &bytes[*start..end]
                }
            }
            IpcSample::Bytes(b) => b,
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }
}

/// Received stream frame whose payload may reference shared memory.
pub(crate) struct ReceivedFrame {
    pub ty: u8,
    pub payload: OwnedPayload,
}

pub(crate) struct RawEnvelope {
    pub kind: FrameKind,
    pub channel_id: u64,
    pub sample: IpcRawSample,
    pub payload_start: usize,
    pub payload_len: usize,
}

impl RawEnvelope {
    pub(crate) fn payload_slice(&self) -> &[u8] {
        let bytes: &[u8] = &self.sample[..];
        let end = self
            .payload_start
            .saturating_add(self.payload_len)
            .min(bytes.len());
        if self.payload_start > end {
            &[]
        } else {
            &bytes[self.payload_start..end]
        }
    }
}

/// Parse and validate envelope header directly on a received sample.
pub(crate) fn parse_raw_sample(
    sample: IpcRawSample,
    expected_channel: Option<u64>,
    max_payload: usize,
) -> Result<RawEnvelope, EnvelopeError> {
    let bytes: &[u8] = &sample[..];
    if bytes.len() < ENVELOPE_HEADER_LEN {
        return Err(EnvelopeError::Truncated);
    }
    let magic = u16::from_le_bytes([bytes[0], bytes[1]]);
    if magic != ENVELOPE_MAGIC {
        return Err(EnvelopeError::BadMagic(magic));
    }
    if bytes[2] != ENVELOPE_VERSION {
        return Err(EnvelopeError::UnsupportedVersion(bytes[2]));
    }
    let kind = FrameKind::from_u8(bytes[3]).ok_or(EnvelopeError::UnknownFrameKind(bytes[3]))?;
    let mut cid = [0u8; 8];
    cid.copy_from_slice(&bytes[4..12]);
    let channel_id = u64::from_le_bytes(cid);
    let payload_len = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]) as usize;
    if payload_len > max_payload {
        return Err(EnvelopeError::PayloadTooLarge);
    }
    let total = ENVELOPE_HEADER_LEN
        .checked_add(payload_len)
        .ok_or(EnvelopeError::PayloadTooLarge)?;
    if total != bytes.len() {
        return Err(EnvelopeError::LengthMismatch {
            expected: total,
            actual: bytes.len(),
        });
    }
    if let Some(expected) = expected_channel {
        if expected != channel_id {
            return Err(EnvelopeError::ChannelMismatch {
                expected,
                actual: channel_id,
            });
        }
    }
    Ok(RawEnvelope {
        kind,
        channel_id,
        sample,
        payload_start: ENVELOPE_HEADER_LEN,
        payload_len,
    })
}

pub(crate) fn validate_ipc_frame_header(header: &FrameHeader) -> Result<(), ProtoError> {
    if header.ty == crate::proto::FrameType::Preamble.as_u8() {
        if header.flags != 0 {
            return Err(ProtoError::InvalidFlags(header.flags));
        }
    } else if header.flags != 0 {
        // IPC has no compression negotiation; a compressed MESSAGE/STATUS
        // stream frame is a protocol violation rather than silently dropped.
        return Err(ProtoError::InvalidFlags(header.flags));
    }
    Ok(())
}

pub(crate) fn decode_stream_frame_from_raw(
    raw: RawEnvelope,
    limits: &FrameLimits,
    sample_payload_limit: usize,
    borrow_counter: Option<Arc<AtomicUsize>>,
    borrow_limit: Option<usize>,
) -> Result<ReceivedFrame, ProtoError> {
    if raw.kind != FrameKind::StreamFrame {
        return Err(ProtoError::Inconsistent);
    }
    let payload = raw.payload_slice();
    if payload.len() < crate::proto::STREAM_FRAME_HEADER_LEN {
        return Err(ProtoError::Truncated);
    }
    let header = FrameHeader::decode(payload)?;
    header.validate(limits)?;
    validate_ipc_frame_header(&header)?;
    let len = header.len as usize;
    if len > sample_payload_limit {
        return Err(ProtoError::TooLarge {
            len,
            max: sample_payload_limit,
        });
    }
    let total = crate::proto::STREAM_FRAME_HEADER_LEN
        .checked_add(len)
        .ok_or(ProtoError::EncodeOverflow)?;
    if total != payload.len() {
        return Err(ProtoError::TrailingData);
    }
    let data_start = raw.payload_start + crate::proto::STREAM_FRAME_HEADER_LEN;
    if let Some(counter) = &borrow_counter {
        counter.fetch_add(1, Ordering::AcqRel);
    }
    // Keep every frame payload as a view into the received shared-memory
    // sample; preamble/status decoding borrows the slice directly and drops
    // the sample immediately after, avoiding a copy per frame.
    let mut result_payload = OwnedPayload::Ipc(IpcSample::from_raw_with_counter(
        raw.sample,
        data_start,
        len,
        borrow_counter.clone(),
    ));
    // Adaptive borrowing: when this sample fills the service's effective
    // borrow limit, copy the payload into owned bytes and release the raw
    // shared-memory sample immediately. Streaming callers that retain decoded
    // values (DocBuf/Message) can then keep receiving indefinitely regardless
    // of max_borrowed_samples (including 1), while the common case below the
    // limit stays zero-copy.
    if let (Some(counter), Some(limit)) = (&borrow_counter, borrow_limit) {
        if limit > 0 && counter.load(Ordering::Acquire) >= limit {
            result_payload = OwnedPayload::Bytes(result_payload.into_bytes());
        }
    }
    Ok(ReceivedFrame {
        ty: header.ty,
        payload: result_payload,
    })
}

pub(crate) fn parse_control_from_raw(raw: RawEnvelope) -> Result<ControlMessage, EnvelopeError> {
    if raw.kind != FrameKind::Control {
        return Err(EnvelopeError::UnknownFrameKind(raw.kind as u8));
    }
    ControlMessage::decode(raw.payload_slice())
}

/// Encode a control envelope into a fixed 25-byte stack buffer.
pub(crate) fn encode_control_envelope_stack(
    channel_id: u64,
    msg: &ControlMessage,
) -> [u8; ENVELOPE_HEADER_LEN + crate::transport::ipc::envelope::CONTROL_PAYLOAD_LEN] {
    let payload = msg.encode();
    let mut out = [0u8; ENVELOPE_HEADER_LEN + crate::transport::ipc::envelope::CONTROL_PAYLOAD_LEN];
    out[0..2].copy_from_slice(&ENVELOPE_MAGIC.to_le_bytes());
    out[2] = ENVELOPE_VERSION;
    out[3] = FrameKind::Control as u8;
    out[4..12].copy_from_slice(&channel_id.to_le_bytes());
    out[12..16].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    out[ENVELOPE_HEADER_LEN..].copy_from_slice(&payload);
    out
}

pub(crate) async fn send_sample_parts_with_cancel(
    publisher: &IpcPublisher,
    parts: &[&[u8]],
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<(), IpcSendError> {
    let total = parts
        .iter()
        .fold(0usize, |acc, p| acc.saturating_add(p.len()));
    // Small multi-part frames are assembled on the stack; larger frames use a
    // contiguous buffer written into the loaned shared-memory sample in one
    // copy (keeps large-frame streaming fast; one temporary buffer per send).
    const STACK_PARTS_LIMIT: usize = 2048;
    let mut stack_buf = [0u8; STACK_PARTS_LIMIT];
    let heap_buf: Option<Vec<u8>> = if parts.len() > 1 && total > STACK_PARTS_LIMIT {
        let mut buf = Vec::with_capacity(total);
        for part in parts {
            buf.extend_from_slice(part);
        }
        Some(buf)
    } else {
        if parts.len() > 1 {
            let mut off = 0usize;
            for part in parts {
                stack_buf[off..off + part.len()].copy_from_slice(part);
                off += part.len();
            }
        }
        None
    };
    let contiguous: &[u8] = if let Some(buf) = &heap_buf {
        buf.as_slice()
    } else if parts.len() == 1 {
        parts.first().copied().unwrap_or(&[])
    } else {
        &stack_buf[..total]
    };
    let mut attempts = 0u32;
    loop {
        if cancel() {
            return Err(IpcSendError::Cancelled);
        }
        match publisher.loan_slice_uninit(total) {
            Ok(sample) => {
                let sample = sample.write_from_slice(contiguous);
                match sample.send() {
                    Ok(0) => {
                        attempts = attempts.saturating_add(1);
                        if attempts > 20_000 {
                            return Err(IpcSendError::SendFailed(
                                "no IPC subscriber accepted the sample".into(),
                            ));
                        }
                        tokio::time::sleep(Duration::from_micros(100)).await;
                        if cancel() {
                            return Err(IpcSendError::Cancelled);
                        }
                    }
                    Ok(_) => return Ok(()),
                    Err(e) => return Err(IpcSendError::SendFailed(format!("{e:?}"))),
                }
            }
            Err(_) => {
                attempts = attempts.saturating_add(1);
                if attempts > 20_000 {
                    return Err(IpcSendError::LoanFailed);
                }
                tokio::time::sleep(Duration::from_micros(100)).await;
                if cancel() {
                    return Err(IpcSendError::Cancelled);
                }
            }
        }
    }
}

fn envelope_header(
    channel_id: u64,
    kind: FrameKind,
    payload_len: usize,
) -> [u8; ENVELOPE_HEADER_LEN] {
    let mut header = [0u8; ENVELOPE_HEADER_LEN];
    header[0..2].copy_from_slice(&ENVELOPE_MAGIC.to_le_bytes());
    header[2] = ENVELOPE_VERSION;
    header[3] = kind as u8;
    header[4..12].copy_from_slice(&channel_id.to_le_bytes());
    header[12..16].copy_from_slice(&(payload_len as u32).to_le_bytes());
    header
}

/// Send a complete stream-frame byte buffer inside an envelope without an
/// intermediate envelope Vec allocation.
pub(crate) async fn send_stream_frame_bytes(
    publisher: &IpcPublisher,
    channel_id: u64,
    frame_bytes: &[u8],
) -> Result<(), IpcSendError> {
    let never = || false;
    send_stream_frame_bytes_with_cancel(publisher, channel_id, frame_bytes, &never).await
}

pub(crate) async fn send_stream_frame_bytes_with_cancel(
    publisher: &IpcPublisher,
    channel_id: u64,
    frame_bytes: &[u8],
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<(), IpcSendError> {
    if u32::try_from(frame_bytes.len()).is_err() {
        return Err(IpcSendError::LoanFailed);
    }
    let header = envelope_header(channel_id, FrameKind::StreamFrame, frame_bytes.len());
    send_sample_parts_with_cancel(publisher, &[&header, frame_bytes], cancel).await
}

/// Send one MESSAGE/STATUS stream frame by writing envelope and stream-frame
/// headers directly into the loaned sample (no intermediate frame Vec).
pub(crate) async fn send_stream_frame_parts(
    publisher: &IpcPublisher,
    channel_id: u64,
    ty: u8,
    flags: u8,
    payload: &[u8],
) -> Result<(), IpcSendError> {
    let never = || false;
    send_stream_frame_parts_with_cancel(publisher, channel_id, ty, flags, payload, &never).await
}

pub(crate) async fn send_stream_frame_parts_with_cancel(
    publisher: &IpcPublisher,
    channel_id: u64,
    ty: u8,
    flags: u8,
    payload: &[u8],
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<(), IpcSendError> {
    let payload_len = u32::try_from(payload.len()).map_err(|_| IpcSendError::LoanFailed)?;
    let frame_payload_len = 6usize
        .checked_add(payload.len())
        .ok_or(IpcSendError::LoanFailed)?;
    if u32::try_from(frame_payload_len).is_err() {
        return Err(IpcSendError::LoanFailed);
    }
    let header = envelope_header(channel_id, FrameKind::StreamFrame, frame_payload_len);
    let stream_header = crate::proto::FrameHeader {
        ty,
        flags,
        len: payload_len,
    }
    .encode();
    send_sample_parts_with_cancel(publisher, &[&header, &stream_header, payload], cancel).await
}

/// Error sending an IPC sample.
#[derive(Debug)]
pub(crate) enum IpcSendError {
    LoanFailed,
    SendFailed(String),
    Cancelled,
}

impl IpcSendError {
    pub(crate) fn to_rpc(&self) -> RpcError {
        match self {
            IpcSendError::LoanFailed => {
                RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
                    .with_message("IPC sample loan failed")
            }
            IpcSendError::SendFailed(msg) => {
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message(format!("IPC send failed: {msg}"))
            }
            IpcSendError::Cancelled => RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message("IPC send cancelled"),
        }
    }
}

/// Loan a publisher slice and copy `bytes` into shared memory, retrying
/// asynchronously when no loan is immediately available.
pub(crate) async fn send_sample_bytes(
    publisher: &IpcPublisher,
    bytes: &[u8],
) -> Result<(), IpcSendError> {
    let never = || false;
    send_sample_bytes_with_cancel(publisher, bytes, &never).await
}

pub(crate) async fn send_sample_bytes_with_cancel(
    publisher: &IpcPublisher,
    bytes: &[u8],
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<(), IpcSendError> {
    let mut attempts = 0u32;
    loop {
        if cancel() {
            return Err(IpcSendError::Cancelled);
        }
        match publisher.loan_slice_uninit(bytes.len()) {
            Ok(sample) => {
                let sample = sample.write_from_slice(bytes);
                match sample.send() {
                    Ok(0) => {
                        // No subscriber accepted the sample (full queue or
                        // transiently disconnected connection); never treat it
                        // as delivered. Retry within the bounded budget.
                        attempts = attempts.saturating_add(1);
                        if attempts > 20_000 {
                            return Err(IpcSendError::SendFailed(
                                "no IPC subscriber accepted the sample".into(),
                            ));
                        }
                        tokio::time::sleep(Duration::from_micros(100)).await;
                        if cancel() {
                            return Err(IpcSendError::Cancelled);
                        }
                    }
                    Ok(_) => return Ok(()),
                    Err(e) => return Err(IpcSendError::SendFailed(format!("{e:?}"))),
                }
            }
            Err(_) => {
                attempts = attempts.saturating_add(1);
                if attempts > 20_000 {
                    return Err(IpcSendError::LoanFailed);
                }
                tokio::time::sleep(Duration::from_micros(100)).await;
                if cancel() {
                    return Err(IpcSendError::Cancelled);
                }
            }
        }
    }
}

pub(crate) const CONTROL_QUEUE_CAPACITY: usize = 256;

pub(crate) enum ControlQueueOutcome {
    SentDirect,
    Queued,
    SpawnFlusher,
    Full,
}

/// Bounded FIFO queue for synchronous control frames. A single flusher task
/// drains it in order, eliminating per-frame spawned senders that could race
/// (e.g. FIN overtaking STOP_SENDING) or accumulate without bound.
pub(crate) struct OrderedControlQueue {
    queue: Mutex<VecDeque<Vec<u8>>>,
    draining: AtomicBool,
}

impl OrderedControlQueue {
    pub(crate) fn new() -> Self {
        OrderedControlQueue {
            queue: Mutex::new(VecDeque::new()),
            draining: AtomicBool::new(false),
        }
    }

    pub(crate) fn send_or_queue(
        &self,
        bytes: Vec<u8>,
        try_now: impl FnOnce(&[u8]) -> bool,
    ) -> ControlQueueOutcome {
        let mut queue = match self.queue.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if queue.is_empty() && !self.draining.load(Ordering::Acquire) && try_now(&bytes) {
            return ControlQueueOutcome::SentDirect;
        }
        if queue.len() >= CONTROL_QUEUE_CAPACITY {
            return ControlQueueOutcome::Full;
        }
        queue.push_back(bytes);
        if !self.draining.swap(true, Ordering::AcqRel) {
            ControlQueueOutcome::SpawnFlusher
        } else {
            ControlQueueOutcome::Queued
        }
    }

    pub(crate) fn pop_next(&self) -> Option<Vec<u8>> {
        let mut queue = match self.queue.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(bytes) = queue.pop_front() {
            Some(bytes)
        } else {
            self.draining.store(false, Ordering::Release);
            None
        }
    }

    pub(crate) fn clear(&self) {
        let mut queue = match self.queue.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        queue.clear();
        self.draining.store(false, Ordering::Release);
    }
}

/// Best-effort control retry bounded in time and cancelled promptly when the
/// owning slot closes.
pub(crate) async fn send_control_bytes_retry(
    publisher: &IpcPublisher,
    bytes: &[u8],
    closed: &AtomicBool,
) -> Result<(), String> {
    send_control_bytes_retry_with_cancel(publisher, bytes, &|| closed.load(Ordering::Acquire)).await
}

pub(crate) async fn send_control_bytes_retry_with_cancel(
    publisher: &IpcPublisher,
    bytes: &[u8],
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<(), String> {
    let deadline = tokio::time::Instant::now().checked_add(Duration::from_millis(500));
    loop {
        if cancel() {
            return Err("IPC control send cancelled".into());
        }
        if let Ok(sample) = publisher.loan_slice_uninit(bytes.len()) {
            let sample = sample.write_from_slice(bytes);
            match sample.send() {
                Ok(n) if n > 0 => return Ok(()),
                Ok(_) => {}
                Err(e) => {
                    if deadline.is_none_or(|d| tokio::time::Instant::now() >= d) {
                        return Err(format!("control send failed: {e:?}"));
                    }
                }
            }
        }
        if deadline.is_none_or(|d| tokio::time::Instant::now() >= d) {
            return Err("control send timed out".into());
        }
        tokio::time::sleep(Duration::from_micros(500)).await;
    }
}

/// Try to receive immediately one sample.
pub(crate) fn try_receive(subscriber: &IpcSubscriber) -> Result<Option<IpcRawSample>, RpcError> {
    match subscriber.receive() {
        Ok(Some(sample)) => Ok(Some(sample)),
        Ok(None) => Ok(None),
        Err(e) => Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
            .with_message(format!("IPC receive failed: {e:?}"))),
    }
}

/// Lightweight per-call credit limiter: uncontended take/add paths use only
/// atomics; the Notify waiter is initialized lazily only when credits are
/// actually exhausted.
pub(crate) struct CreditLimiter {
    available: std::sync::atomic::AtomicUsize,
    max: usize,
    waiting: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

pub(crate) struct CreditPermit<'a> {
    limiter: &'a CreditLimiter,
    committed: bool,
}

impl CreditLimiter {
    pub(crate) fn new(initial: usize) -> Self {
        CreditLimiter {
            available: std::sync::atomic::AtomicUsize::new(initial),
            max: initial,
            waiting: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }

    pub(crate) fn try_take(&self) -> Option<CreditPermit<'_>> {
        loop {
            let cur = self.available.load(std::sync::atomic::Ordering::Acquire);
            if cur == 0 {
                return None;
            }
            if self
                .available
                .compare_exchange(
                    cur,
                    cur - 1,
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Relaxed,
                )
                .is_ok()
            {
                return Some(CreditPermit {
                    limiter: self,
                    committed: false,
                });
            }
        }
    }

    pub(crate) fn add(&self, count: usize) {
        if count == 0 {
            return;
        }
        let mut cur = self.available.load(std::sync::atomic::Ordering::Acquire);
        loop {
            let next = cur.saturating_add(count).min(self.max);
            if next == cur {
                break;
            }
            match self.available.compare_exchange(
                cur,
                next,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        if self
            .waiting
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            self.notify.notify_waiters();
        }
    }

    pub(crate) fn refund_one(&self) {
        self.add(1);
    }

    pub(crate) async fn wait_for_credit(&self) {
        loop {
            if self.available.load(std::sync::atomic::Ordering::Acquire) > 0 {
                return;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.waiting
                .store(true, std::sync::atomic::Ordering::Release);
            if self.available.load(std::sync::atomic::Ordering::Acquire) > 0 {
                return;
            }
            notified.await;
        }
    }
}

impl CreditPermit<'_> {
    pub(crate) fn forget(mut self) {
        self.committed = true;
    }
}

impl Drop for CreditPermit<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.limiter.refund_one();
        }
    }
}

/// Bounded-spin poll helper used while a call or channel is active: yields
/// briefly so hand-offs stay sub-millisecond, then sleeps to avoid burning CPU.
pub(crate) struct PollWaiter {
    start: std::time::Instant,
}

impl PollWaiter {
    pub(crate) fn new() -> Self {
        PollWaiter {
            start: std::time::Instant::now(),
        }
    }

    pub(crate) fn activity(&mut self) {
        self.start = std::time::Instant::now();
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }

    pub(crate) async fn wait(&mut self) {
        if self.start.elapsed() < Duration::from_millis(1) {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(Duration::from_micros(50)).await;
        }
    }
}

pub(crate) async fn poll_idle() {
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_micros(50)).await;
}

fn ipc_control_notify() -> &'static Notify {
    static NOTIFY: std::sync::OnceLock<Notify> = std::sync::OnceLock::new();
    NOTIFY.get_or_init(Notify::new)
}

/// Shared control state for one IPC call direction.
pub(crate) struct IpcControlState {
    pub remote_fin: AtomicBool,
    /// Packed error state: `u64::MAX` means no error/cancel received; any
    /// other value stores `error_code as u64 + 1`, so the full `u32` code space
    /// (including `0xFFFF_FFFF`) is representable.
    error_state: AtomicU64,
    pub peer_gone: AtomicBool,
}

impl IpcControlState {
    pub(crate) fn new() -> Self {
        IpcControlState {
            remote_fin: AtomicBool::new(false),
            error_state: AtomicU64::new(u64::MAX),
            peer_gone: AtomicBool::new(false),
        }
    }

    pub(crate) fn notify_waiters(&self) {
        ipc_control_notify().notify_waiters();
    }

    pub(crate) async fn wait_change(&self) {
        loop {
            let notified = ipc_control_notify().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.error().is_some() || self.is_peer_gone() {
                return;
            }
            notified.await;
        }
    }

    /// Wait until a control-channel error/cancellation code is recorded,
    /// ignoring FIN/CREDIT state changes.
    pub(crate) async fn wait_error(&self) {
        loop {
            let notified = ipc_control_notify().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.error().is_some() {
                return;
            }
            notified.await;
        }
    }

    /// Wait for cancellation/close or the peer's request-direction FIN.
    /// Used by request writers blocked on credit: an early response/rejection
    /// sends FIN without returning further request credit.
    pub(crate) async fn wait_cancel_or_fin(&self) {
        loop {
            let notified = ipc_control_notify().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.error().is_some() || self.is_peer_gone() || self.is_remote_fin() {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn is_remote_fin(&self) -> bool {
        self.remote_fin.load(Ordering::Acquire)
    }

    pub(crate) fn set_error(&self, code: u32) {
        let _ = self.error_state.compare_exchange(
            u64::MAX,
            u64::from(code) + 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.notify_waiters();
    }

    pub(crate) fn set_peer_gone(&self) {
        self.peer_gone.store(true, Ordering::Release);
        self.notify_waiters();
    }

    pub(crate) fn is_peer_gone(&self) -> bool {
        self.peer_gone.load(Ordering::Acquire)
    }

    pub(crate) fn error(&self) -> Option<u32> {
        let v = self.error_state.load(Ordering::Acquire);
        if v == u64::MAX {
            None
        } else {
            Some((v - 1) as u32)
        }
    }
}

/// RAII slot counting active concurrent channels.
pub(crate) struct ChannelSlot {
    counter: Arc<AtomicUsize>,
}

impl ChannelSlot {
    pub(crate) fn try_acquire(counter: Arc<AtomicUsize>, max: usize) -> Option<Self> {
        loop {
            let current = counter.load(Ordering::Acquire);
            if current >= max {
                return None;
            }
            if counter
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(ChannelSlot { counter });
            }
        }
    }
}

impl Drop for ChannelSlot {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_control_queue_preserves_fifo_and_bounds() {
        let queue = OrderedControlQueue::new();
        assert!(matches!(
            queue.send_or_queue(vec![1], |_| true),
            ControlQueueOutcome::SentDirect
        ));
        assert!(matches!(
            queue.send_or_queue(vec![2], |_| false),
            ControlQueueOutcome::SpawnFlusher
        ));
        // While the flusher is active, later frames must enqueue even if a
        // direct send would currently succeed, preserving FIFO order.
        assert!(matches!(
            queue.send_or_queue(vec![3], |_| true),
            ControlQueueOutcome::Queued
        ));
        assert_eq!(queue.pop_next(), Some(vec![2]));
        assert_eq!(queue.pop_next(), Some(vec![3]));
        assert_eq!(queue.pop_next(), None);
        // Now fill the bounded queue without draining.
        for i in 0..CONTROL_QUEUE_CAPACITY {
            let outcome = queue.send_or_queue(vec![i as u8], |_| false);
            if i == 0 {
                assert!(matches!(outcome, ControlQueueOutcome::SpawnFlusher));
            } else {
                assert!(matches!(outcome, ControlQueueOutcome::Queued));
            }
        }
        assert!(matches!(
            queue.send_or_queue(vec![0xff], |_| false),
            ControlQueueOutcome::Full
        ));
        queue.clear();
        assert_eq!(queue.pop_next(), None);
    }
    #[test]
    fn randomized_slot_pool_and_credit_interleavings() {
        // Deterministic seeded model test for slot counters and credit permits.
        let mut seed = 0x1234_5678_9abc_def0_u64;
        let mut next = || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as u32
        };
        for _case in 0..32 {
            let max = 1 + (next() % 8) as usize;
            let counter = Arc::new(AtomicUsize::new(0));
            let mut held: Vec<Option<ChannelSlot>> = Vec::new();
            let mut active = 0usize;
            for _step in 0..128 {
                if next() % 2 == 0 {
                    match ChannelSlot::try_acquire(Arc::clone(&counter), max) {
                        Some(slot) => {
                            assert!(active < max);
                            active += 1;
                            held.push(Some(slot));
                        }
                        None => assert_eq!(active, max),
                    }
                } else if !held.is_empty() {
                    let idx = (next() as usize) % held.len();
                    if held[idx].take().is_some() {
                        active -= 1;
                    }
                }
                assert_eq!(counter.load(Ordering::Acquire), active);
                assert!(active <= max);
            }
            held.clear();
            assert_eq!(counter.load(Ordering::Acquire), 0);

            // CreditLimiter: available + outstanding permits never exceeds max;
            // dropped permits refund, committed permits stay consumed.
            let initial = 1 + (next() % 8) as usize;
            let limiter = CreditLimiter::new(initial);
            let mut permits: Vec<Option<CreditPermit<'_>>> = Vec::new();
            let mut outstanding = 0usize;
            let mut consumed = 0usize;
            for _step in 0..128 {
                match next() % 4 {
                    0 | 1 => {
                        if let Some(p) = limiter.try_take() {
                            outstanding += 1;
                            permits.push(Some(p));
                        } else {
                            assert_eq!(
                                limiter.available.load(Ordering::Acquire) + outstanding + consumed,
                                initial
                            );
                        }
                    }
                    2 => {
                        if !permits.is_empty() {
                            let idx = (next() as usize) % permits.len();
                            if let Some(p) = permits[idx].take() {
                                outstanding -= 1;
                                drop(p); // refund
                            }
                        }
                    }
                    _ => {
                        if !permits.is_empty() {
                            let idx = (next() as usize) % permits.len();
                            if let Some(p) = permits[idx].take() {
                                outstanding -= 1;
                                consumed += 1;
                                p.forget();
                            }
                        }
                    }
                }
                assert!(
                    limiter.available.load(Ordering::Acquire) + outstanding + consumed <= initial
                );
            }
            for p in permits.into_iter().flatten() {
                drop(p);
            }
            // All unconsumed permits refunded; committed credits remain consumed.
            assert_eq!(
                limiter.available.load(Ordering::Acquire) + consumed,
                initial
            );
        }
    }
    #[test]
    fn ipc_frame_header_rejects_compressed_payload_flags() {
        let message = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Message.as_u8(),
            flags: crate::proto::FRAME_FLAG_COMPRESSED,
            len: 10,
        };
        assert!(matches!(
            validate_ipc_frame_header(&message),
            Err(crate::proto::ProtoError::InvalidFlags(_))
        ));
        let status = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Status.as_u8(),
            flags: crate::proto::FRAME_FLAG_COMPRESSED,
            len: 10,
        };
        assert!(matches!(
            validate_ipc_frame_header(&status),
            Err(crate::proto::ProtoError::InvalidFlags(_))
        ));
        let preamble = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Preamble.as_u8(),
            flags: 0x03,
            len: 10,
        };
        assert!(matches!(
            validate_ipc_frame_header(&preamble),
            Err(crate::proto::ProtoError::InvalidFlags(_))
        ));
        let plain_preamble = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Preamble.as_u8(),
            flags: 0,
            len: 10,
        };
        assert!(validate_ipc_frame_header(&plain_preamble).is_ok());
        let plain_message = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Message.as_u8(),
            flags: 0,
            len: 10,
        };
        assert!(validate_ipc_frame_header(&plain_message).is_ok());
    }

    #[test]
    fn ipc_control_state_accepts_full_u32_code_space() {
        let state = IpcControlState::new();
        assert_eq!(state.error(), None);
        state.set_error(u32::MAX);
        assert_eq!(state.error(), Some(u32::MAX));
        let err = RpcError::from_reset_code(u32::MAX);
        assert_eq!(err.code(), crate::error::StatusCode::Unknown);
        assert_eq!(err.raw_code(), u32::MAX);
        // First error wins, including the full-width code.
        state.set_error(1);
        assert_eq!(state.error(), Some(u32::MAX));
    }
}
