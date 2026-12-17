//! Message encoding/decoding contracts and built-in FhBin v2 implementations.

mod builtins;
pub mod stream;

#[cfg(feature = "serde-adapter")]
mod serde_adapter;

pub use builtins::{encode_empty_doc, DocBuf, EMPTY_DOC};
pub use stream::{
    BidiCall, ClientStreamCall, RequestSink, RequestStream, ResponseSink, ResponseStream,
};

#[cfg(feature = "serde-adapter")]
pub use serde_adapter::Serde;

use std::fmt;

use bytes::Bytes;

/// Error produced while encoding a message.
#[derive(Debug, Clone)]
pub enum EncodeError {
    FhBin(fh_data::Error),
    MessageTooLarge(usize),
    Other(String),
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EncodeError::FhBin(e) => write!(f, "fh_data encoding failed: {e}"),
            EncodeError::MessageTooLarge(n) => write!(f, "encoded message too large: {n} bytes"),
            EncodeError::Other(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for EncodeError {}

impl From<fh_data::Error> for EncodeError {
    fn from(e: fh_data::Error) -> Self {
        EncodeError::FhBin(e)
    }
}

/// Error produced while decoding a message.
#[derive(Debug, Clone)]
pub enum DecodeError {
    FhBin(fh_data::Error),
    InvalidType(&'static str),
    Other(String),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::FhBin(e) => write!(f, "fh_data decoding failed: {e}"),
            DecodeError::InvalidType(t) => write!(f, "unexpected document type, expected {t}"),
            DecodeError::Other(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for DecodeError {}

impl From<fh_data::Error> for DecodeError {
    fn from(e: fh_data::Error) -> Self {
        DecodeError::FhBin(e)
    }
}

/// Owned payload buffer used by the call runtime.
///
/// For TCP this is a shared `Bytes` slice (zero-copy from the read buffer).
/// For IPC it may hold the received iceoryx2 shared-memory sample directly so
/// FhBin decoding borrows shared memory without copying.
#[doc(hidden)]
pub enum OwnedPayload {
    Bytes(Bytes),
    #[cfg(feature = "ipc")]
    Ipc(crate::transport::ipc::IpcSample),
}

impl fmt::Debug for OwnedPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedPayload")
            .field("len", &self.len())
            .finish()
    }
}

impl OwnedPayload {
    /// Construct from bytes.
    pub fn from_bytes(bytes: Bytes) -> Self {
        OwnedPayload::Bytes(bytes)
    }

    /// View the payload bytes.
    pub fn as_slice(&self) -> &[u8] {
        match self {
            OwnedPayload::Bytes(b) => b,
            #[cfg(feature = "ipc")]
            OwnedPayload::Ipc(sample) => sample.as_slice(),
        }
    }

    /// Length of the payload in bytes.
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    /// True when the payload is empty.
    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    /// Convert to owned `Bytes`, copying only when backed by an IPC sample.
    pub fn into_bytes(self) -> Bytes {
        match self {
            OwnedPayload::Bytes(b) => b,
            #[cfg(feature = "ipc")]
            OwnedPayload::Ipc(sample) => Bytes::copy_from_slice(sample.as_slice()),
        }
    }
}

/// Encode a message into a fresh buffer and enforce the frame size limit.
#[doc(hidden)]
pub fn encode_message<M: Encode + ?Sized>(
    msg: &M,
    max_message_size: usize,
) -> Result<Vec<u8>, crate::error::RpcError> {
    let mut out = Vec::new();
    if let Err(e) = msg.encode(&mut out) {
        return Err(crate::error::RpcError::local_message(
            crate::error::StatusCode::InvalidArgument,
            format!("message encoding failed: {e}"),
        ));
    }
    if out.len() > max_message_size {
        return Err(crate::error::RpcError::new(
            crate::error::StatusCode::ResourceExhausted,
            crate::error::Origin::Local,
        )
        .with_message(format!(
            "encoded message size {} exceeds max_message_size {}",
            out.len(),
            max_message_size
        )));
    }
    Ok(out)
}

/// Encode the 6-byte MESSAGE stream-frame header for a payload of `len` bytes.
#[doc(hidden)]
pub(crate) fn encode_message_header(len: usize) -> Result<Bytes, crate::error::RpcError> {
    let len = u32::try_from(len).map_err(|_| {
        crate::error::RpcError::local_message(
            crate::error::StatusCode::Internal,
            "encode error: overflow",
        )
    })?;
    let header = crate::proto::FrameHeader {
        ty: crate::proto::FrameType::Message.as_u8(),
        flags: 0,
        len,
    };
    Ok(Bytes::copy_from_slice(&header.encode()))
}

/// Encode a batch of messages directly into complete MESSAGE stream frames in
/// one contiguous buffer, returning `(bytes, message_count)`.
#[doc(hidden)]
pub fn encode_stream_frames_batch<M: Encode>(
    msgs: impl IntoIterator<Item = M>,
    max_message_size: usize,
) -> Result<(Vec<u8>, usize), crate::error::RpcError> {
    let iter = msgs.into_iter();
    let (lower, _) = iter.size_hint();
    let mut out = Vec::with_capacity(lower.saturating_mul(1024).min(256 * 1024));
    let mut scratch = Vec::new();
    let mut count = 0usize;
    for msg in iter {
        encode_message_payload(&msg, max_message_size, &mut scratch)?;
        let len = u32::try_from(scratch.len()).map_err(|_| {
            crate::error::RpcError::local_message(
                crate::error::StatusCode::Internal,
                "encode error: overflow",
            )
        })?;
        let header = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Message.as_u8(),
            flags: 0,
            len,
        };
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(&scratch);
        count += 1;
    }
    Ok((out, count))
}

/// Upper bound on the wire bytes buffered by a single streaming batch send.
/// Larger input batches are flushed in sequential chunks so memory stays
/// bounded while preserving per-message framing and credit accounting.
pub(crate) const MAX_BATCH_WIRE_BYTES: usize = 1 << 20;

fn encode_message_payload<M: Encode + ?Sized>(
    msg: &M,
    max_message_size: usize,
    scratch: &mut Vec<u8>,
) -> Result<(), crate::error::RpcError> {
    scratch.clear();
    if let Err(e) = msg.encode(scratch) {
        return Err(crate::error::RpcError::local_message(
            crate::error::StatusCode::InvalidArgument,
            format!("message encoding failed: {e}"),
        ));
    }
    if scratch.len() > max_message_size {
        return Err(crate::error::RpcError::new(
            crate::error::StatusCode::ResourceExhausted,
            crate::error::Origin::Local,
        )
        .with_message(format!(
            "encoded message size {} exceeds max_message_size {}",
            scratch.len(),
            max_message_size
        )));
    }
    if u32::try_from(scratch.len()).is_err() {
        return Err(crate::error::RpcError::local_message(
            crate::error::StatusCode::Internal,
            "encode error: overflow",
        ));
    }
    Ok(())
}

/// Incrementally encodes streaming messages into bounded wire batches.
pub(crate) struct StreamBatchEncoder {
    out: Vec<u8>,
    count: usize,
    scratch: Vec<u8>,
    max_message_size: usize,
    max_batch_bytes: usize,
}

impl StreamBatchEncoder {
    pub(crate) fn new(max_message_size: usize) -> Self {
        StreamBatchEncoder {
            out: Vec::new(),
            count: 0,
            scratch: Vec::new(),
            max_message_size,
            max_batch_bytes: MAX_BATCH_WIRE_BYTES,
        }
    }

    fn take(&mut self) -> Option<(Bytes, usize)> {
        if self.count == 0 {
            return None;
        }
        let out = std::mem::take(&mut self.out);
        let count = self.count;
        self.count = 0;
        Some((Bytes::from(out), count))
    }

    fn append_scratch(&mut self) -> Result<(), crate::error::RpcError> {
        let frame_len = 6usize.checked_add(self.scratch.len()).ok_or_else(|| {
            crate::error::RpcError::local_message(
                crate::error::StatusCode::Internal,
                "encode error: overflow",
            )
        })?;
        self.out.try_reserve(frame_len).map_err(|_| {
            crate::error::RpcError::new(
                crate::error::StatusCode::ResourceExhausted,
                crate::error::Origin::Local,
            )
            .with_message("batch buffer allocation failed")
        })?;
        let len = u32::try_from(self.scratch.len()).map_err(|_| {
            crate::error::RpcError::local_message(
                crate::error::StatusCode::Internal,
                "encode error: overflow",
            )
        })?;
        let header = crate::proto::FrameHeader {
            ty: crate::proto::FrameType::Message.as_u8(),
            flags: 0,
            len,
        };
        self.out.extend_from_slice(&header.encode());
        self.out.extend_from_slice(&self.scratch);
        self.count += 1;
        Ok(())
    }

    /// Encode one message. Returns a completed wire batch when a chunk is full.
    pub(crate) fn push<M: Encode + ?Sized>(
        &mut self,
        msg: &M,
    ) -> Result<Option<(Bytes, usize)>, crate::error::RpcError> {
        encode_message_payload(msg, self.max_message_size, &mut self.scratch)?;
        let frame_len = 6usize.saturating_add(self.scratch.len());
        if self.count > 0 && self.out.len().saturating_add(frame_len) > self.max_batch_bytes {
            let flushed = self.take();
            self.append_scratch()?;
            return Ok(flushed);
        }
        self.append_scratch()?;
        if self.out.len() >= self.max_batch_bytes {
            return Ok(self.take());
        }
        Ok(None)
    }

    pub(crate) fn finish(&mut self) -> Option<(Bytes, usize)> {
        self.take()
    }
}

/// Encode a message as a complete MESSAGE stream frame (6-byte header plus
/// FhBin payload), returning owned `Bytes` for use with `send_encoded_batch`.
#[doc(hidden)]
pub fn encode_message_frame<M: Encode + ?Sized>(
    msg: &M,
    max_message_size: usize,
) -> Result<Bytes, crate::error::RpcError> {
    let payload = encode_message(msg, max_message_size)?;
    let frame = crate::proto::Frame::message(Bytes::from(payload));
    let bytes = frame.encode().map_err(|e| {
        crate::error::RpcError::local_message(
            crate::error::StatusCode::Internal,
            format!("encode error: {e}"),
        )
    })?;
    Ok(Bytes::from(bytes))
}

/// Validate a pre-encoded MESSAGE stream frame before sending it through a
/// transport channel or TCP batch.
pub(crate) fn validate_encoded_message_frame(
    frame: &[u8],
    max_message_size: usize,
) -> Result<(), crate::error::RpcError> {
    let header = crate::proto::FrameHeader::decode(frame).map_err(|e| {
        crate::error::RpcError::local_message(
            crate::error::StatusCode::InvalidArgument,
            format!("invalid encoded stream frame header: {e}"),
        )
    })?;
    if header.ty != crate::proto::FrameType::Message.as_u8() || header.flags != 0 {
        return Err(crate::error::RpcError::local_message(
            crate::error::StatusCode::InvalidArgument,
            "encoded stream frame is not a MESSAGE frame",
        ));
    }
    let len = header.len as usize;
    if len > max_message_size {
        return Err(crate::error::RpcError::new(
            crate::error::StatusCode::ResourceExhausted,
            crate::error::Origin::Local,
        )
        .with_message(format!(
            "encoded message size {} exceeds max_message_size {}",
            len, max_message_size
        )));
    }
    let total = crate::proto::STREAM_FRAME_HEADER_LEN
        .checked_add(len)
        .ok_or_else(|| {
            crate::error::RpcError::local_message(
                crate::error::StatusCode::Internal,
                "encode error: overflow",
            )
        })?;
    if total != frame.len() {
        return Err(crate::error::RpcError::local_message(
            crate::error::StatusCode::InvalidArgument,
            "encoded stream frame length mismatch or trailing data",
        ));
    }
    Ok(())
}

/// Decode owned payload into a client-facing message type.
#[doc(hidden)]
#[inline]
pub fn decode_owned_message<T: DecodeOwned>(
    payload: OwnedPayload,
) -> Result<T, crate::error::RpcError> {
    T::decode_owned_payload(payload).map_err(|e| {
        crate::error::RpcError::local_message(
            crate::error::StatusCode::Internal,
            format!("response decoding failed: {e}"),
        )
    })
}

/// A received message payload, returned by the call runtime.
#[derive(Debug)]
pub struct Message {
    pub(crate) payload: OwnedPayload,
}

impl Message {
    pub(crate) fn new(payload: OwnedPayload) -> Self {
        Message { payload }
    }

    /// Borrow the raw message bytes.
    pub fn as_slice(&self) -> &[u8] {
        self.payload.as_slice()
    }

    /// Number of bytes in this message.
    pub fn len(&self) -> usize {
        self.payload.len()
    }

    /// True when the message is empty.
    pub fn is_empty(&self) -> bool {
        self.payload.is_empty()
    }

    /// Convert into an owned payload container.
    pub fn into_payload(self) -> OwnedPayload {
        self.payload
    }
}

/// Types that can be encoded as a message payload.
pub trait Encode {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError>;
}

/// Server-side decodable message type; may borrow from the input buffer.
pub trait Decode<'de>: Sized {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError>;
}

/// Client-side owned message type.
pub trait DecodeOwned: Sized {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError>;

    /// Runtime hook allowing zero-copy decoding of IPC-backed payloads.
    #[doc(hidden)]
    fn decode_owned_payload(src: OwnedPayload) -> Result<Self, DecodeError> {
        Self::decode_owned(src.into_bytes())
    }
}

/// Maps a server-side response type to its client-side owned representation.
pub trait ServerMessage: Encode {
    type Owned: DecodeOwned;
}

impl<T: Encode + DecodeOwned> ServerMessage for T {
    type Owned = T;
}

/// Internal decoding hook for server-side streaming request messages.
#[doc(hidden)]
pub trait StreamMessage: Sized {
    fn decode_stream_message(src: OwnedPayload) -> Result<Self, DecodeError>;
}

impl<T: DecodeOwned> StreamMessage for T {
    fn decode_stream_message(src: OwnedPayload) -> Result<Self, DecodeError> {
        T::decode_owned_payload(src)
    }
}

impl<'a> StreamMessage for fh_data::Doc<'a> {
    fn decode_stream_message(src: OwnedPayload) -> Result<Self, DecodeError> {
        // fh_data's owned decoder takes a `Vec<u8>`, so copy the payload once
        // from either backend instead of copying through an intermediate
        // `Bytes` first.
        let bytes = match src {
            OwnedPayload::Bytes(b) => b.to_vec(),
            #[cfg(feature = "ipc")]
            OwnedPayload::Ipc(sample) => sample.as_slice().to_vec(),
        };
        let owned = fh_data::decode_owned(bytes).map_err(DecodeError::FhBin)?;
        Ok(owned)
    }
}

#[cfg(test)]
mod tests;
