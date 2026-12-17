//! TCP multiplexing frame codec (DESIGN 6.2.2).

use bytes::Bytes;

use super::MuxError;

/// Fixed MuxFrame header length.
pub const MUX_FRAME_HEADER_LEN: usize = 14;

/// Receive-side protocol hard cap for MuxFrame payloads (64 KiB).
pub const MAX_MUX_FRAME_PAYLOAD: usize = 64 * 1024;

pub const FRAME_STREAM_OPEN: u8 = 0x00;
pub const FRAME_STREAM_DATA: u8 = 0x01;
pub const FRAME_STREAM_FIN: u8 = 0x02;
pub const FRAME_STREAM_RESET: u8 = 0x03;
pub const FRAME_STOP_SENDING: u8 = 0x04;
pub const FRAME_WINDOW_UPDATE: u8 = 0x05;
pub const FRAME_PING: u8 = 0x06;
pub const FRAME_PONG: u8 = 0x07;
pub const FRAME_GOAWAY: u8 = 0x08;

/// Logical stream kind carried by `STREAM_OPEN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum StreamKind {
    Bidi = 0,
    Uni = 1,
}

impl StreamKind {
    pub const fn from_u8(v: u8) -> Option<StreamKind> {
        match v {
            0 => Some(StreamKind::Bidi),
            1 => Some(StreamKind::Uni),
            _ => None,
        }
    }
}

/// Fourteen-byte MuxFrame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MuxFrameHeader {
    pub ty: u8,
    pub flags: u8,
    pub stream_id: u64,
    pub payload_len: u32,
}

impl MuxFrameHeader {
    pub const LEN: usize = MUX_FRAME_HEADER_LEN;

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0] = self.ty;
        out[1] = self.flags;
        out[2..10].copy_from_slice(&self.stream_id.to_le_bytes());
        out[10..14].copy_from_slice(&self.payload_len.to_le_bytes());
        out
    }

    pub fn decode(src: &[u8]) -> Result<MuxFrameHeader, MuxError> {
        if src.len() < Self::LEN {
            return Err(MuxError::Truncated);
        }
        let mut sid = [0u8; 8];
        sid.copy_from_slice(&src[2..10]);
        let mut len = [0u8; 4];
        len.copy_from_slice(&src[10..14]);
        Ok(MuxFrameHeader {
            ty: src[0],
            flags: src[1],
            stream_id: u64::from_le_bytes(sid),
            payload_len: u32::from_le_bytes(len),
        })
    }

    /// Validate flags, stream-id constraints and exact control-frame lengths
    /// before any payload is read or allocated.
    pub fn validate(&self) -> Result<(), MuxError> {
        if self.flags != 0 {
            return Err(MuxError::InvalidFlags(self.flags));
        }
        if self.payload_len as usize > MAX_MUX_FRAME_PAYLOAD {
            return Err(MuxError::PayloadTooLarge(self.payload_len as usize));
        }
        let plen = self.payload_len;
        match self.ty {
            FRAME_STREAM_OPEN => {
                if self.stream_id == 0 || plen != 1 {
                    return Err(MuxError::InvalidPayloadLength);
                }
            }
            FRAME_STREAM_DATA => {
                if self.stream_id == 0 {
                    return Err(MuxError::InvalidStreamId);
                }
            }
            FRAME_STREAM_FIN => {
                if self.stream_id == 0 || plen != 0 {
                    return Err(MuxError::InvalidPayloadLength);
                }
            }
            FRAME_STREAM_RESET | FRAME_STOP_SENDING => {
                if self.stream_id == 0 || plen != 4 {
                    return Err(MuxError::InvalidPayloadLength);
                }
            }
            FRAME_WINDOW_UPDATE => {
                if plen != 4 {
                    return Err(MuxError::InvalidPayloadLength);
                }
            }
            FRAME_PING | FRAME_PONG => {
                if self.stream_id != 0 || plen != 0 {
                    return Err(MuxError::InvalidPayloadLength);
                }
            }
            FRAME_GOAWAY => {
                if self.stream_id != 0 || plen != 8 {
                    return Err(MuxError::InvalidPayloadLength);
                }
            }
            other => return Err(MuxError::UnknownFrameType(other)),
        }
        Ok(())
    }
}

/// Decoded multiplexing frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MuxFrame {
    StreamOpen { stream_id: u64, kind: StreamKind },
    StreamData { stream_id: u64, data: Bytes },
    StreamFin { stream_id: u64 },
    StreamReset { stream_id: u64, error_code: u32 },
    StopSending { stream_id: u64, error_code: u32 },
    WindowUpdate { stream_id: u64, increment: u32 },
    Ping,
    Pong,
    GoAway { last_accepted_stream_id: u64 },
}

impl MuxFrame {
    /// Frame type byte for this frame.
    pub fn ty(&self) -> u8 {
        match self {
            MuxFrame::StreamOpen { .. } => FRAME_STREAM_OPEN,
            MuxFrame::StreamData { .. } => FRAME_STREAM_DATA,
            MuxFrame::StreamFin { .. } => FRAME_STREAM_FIN,
            MuxFrame::StreamReset { .. } => FRAME_STREAM_RESET,
            MuxFrame::StopSending { .. } => FRAME_STOP_SENDING,
            MuxFrame::WindowUpdate { .. } => FRAME_WINDOW_UPDATE,
            MuxFrame::Ping => FRAME_PING,
            MuxFrame::Pong => FRAME_PONG,
            MuxFrame::GoAway { .. } => FRAME_GOAWAY,
        }
    }

    /// Payload length for this frame.
    pub fn payload_len(&self) -> usize {
        match self {
            MuxFrame::StreamOpen { .. } => 1,
            MuxFrame::StreamData { data, .. } => data.len(),
            MuxFrame::StreamFin { .. } | MuxFrame::Ping | MuxFrame::Pong => 0,
            MuxFrame::StreamReset { .. }
            | MuxFrame::StopSending { .. }
            | MuxFrame::WindowUpdate { .. } => 4,
            MuxFrame::GoAway { .. } => 8,
        }
    }

    /// Stream identifier (0 for connection-level frames).
    pub fn stream_id(&self) -> u64 {
        match self {
            MuxFrame::StreamOpen { stream_id, .. }
            | MuxFrame::StreamData { stream_id, .. }
            | MuxFrame::StreamFin { stream_id }
            | MuxFrame::StreamReset { stream_id, .. }
            | MuxFrame::StopSending { stream_id, .. }
            | MuxFrame::WindowUpdate { stream_id, .. } => *stream_id,
            MuxFrame::Ping | MuxFrame::Pong | MuxFrame::GoAway { .. } => 0,
        }
    }

    /// Encode this frame into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), MuxError> {
        let plen = self.payload_len();
        if plen > MAX_MUX_FRAME_PAYLOAD {
            return Err(MuxError::PayloadTooLarge(plen));
        }
        if let MuxFrame::WindowUpdate { increment, .. } = self {
            if *increment == 0 {
                return Err(MuxError::ZeroWindowUpdate);
            }
        }
        let header = MuxFrameHeader {
            ty: self.ty(),
            flags: 0,
            stream_id: self.stream_id(),
            payload_len: u32::try_from(plen).map_err(|_| MuxError::PayloadTooLarge(plen))?,
        };
        header.validate()?;
        out.extend_from_slice(&header.encode());
        match self {
            MuxFrame::StreamOpen { kind, .. } => out.push(*kind as u8),
            MuxFrame::StreamData { data, .. } => out.extend_from_slice(data),
            MuxFrame::StreamFin { .. } | MuxFrame::Ping | MuxFrame::Pong => {}
            MuxFrame::StreamReset { error_code, .. } | MuxFrame::StopSending { error_code, .. } => {
                out.extend_from_slice(&error_code.to_le_bytes())
            }
            MuxFrame::WindowUpdate { increment, .. } => {
                out.extend_from_slice(&increment.to_le_bytes())
            }
            MuxFrame::GoAway {
                last_accepted_stream_id,
            } => out.extend_from_slice(&last_accepted_stream_id.to_le_bytes()),
        }
        Ok(())
    }

    /// Encode this frame into a caller-provided slice, returning the number
    /// of bytes written. Avoids heap allocation for small write batches.
    pub fn encode_into_slice(&self, out: &mut [u8]) -> Result<usize, MuxError> {
        let plen = self.payload_len();
        if plen > MAX_MUX_FRAME_PAYLOAD {
            return Err(MuxError::PayloadTooLarge(plen));
        }
        if let MuxFrame::WindowUpdate { increment, .. } = self {
            if *increment == 0 {
                return Err(MuxError::ZeroWindowUpdate);
            }
        }
        let header = MuxFrameHeader {
            ty: self.ty(),
            flags: 0,
            stream_id: self.stream_id(),
            payload_len: u32::try_from(plen).map_err(|_| MuxError::PayloadTooLarge(plen))?,
        };
        header.validate()?;
        let total = MUX_FRAME_HEADER_LEN + plen;
        if out.len() < total {
            return Err(MuxError::PayloadTooLarge(total));
        }
        out[..MUX_FRAME_HEADER_LEN].copy_from_slice(&header.encode());
        let payload = &mut out[MUX_FRAME_HEADER_LEN..total];
        match self {
            MuxFrame::StreamOpen { kind, .. } => payload[0] = *kind as u8,
            MuxFrame::StreamData { data, .. } => payload.copy_from_slice(data),
            MuxFrame::StreamFin { .. } | MuxFrame::Ping | MuxFrame::Pong => {}
            MuxFrame::StreamReset { error_code, .. } | MuxFrame::StopSending { error_code, .. } => {
                payload[..4].copy_from_slice(&error_code.to_le_bytes())
            }
            MuxFrame::WindowUpdate { increment, .. } => {
                payload[..4].copy_from_slice(&increment.to_le_bytes())
            }
            MuxFrame::GoAway {
                last_accepted_stream_id,
            } => payload[..8].copy_from_slice(&last_accepted_stream_id.to_le_bytes()),
        }
        Ok(total)
    }

    /// Encode into a newly allocated vector.
    pub fn encode(&self) -> Result<Vec<u8>, MuxError> {
        let mut out = Vec::with_capacity(MUX_FRAME_HEADER_LEN + self.payload_len());
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Decode one complete frame. Returns `Truncated` if insufficient bytes.
    pub fn decode(src: &[u8]) -> Result<(MuxFrame, usize), MuxError> {
        match Self::decode_prefix(src)? {
            Some(v) => Ok(v),
            None => Err(MuxError::Truncated),
        }
    }

    /// Decode one frame if sufficient bytes are available.
    pub fn decode_prefix(src: &[u8]) -> Result<Option<(MuxFrame, usize)>, MuxError> {
        if src.len() < MUX_FRAME_HEADER_LEN {
            return Ok(None);
        }
        let header = MuxFrameHeader::decode(src)?;
        header.validate()?;
        let end = MUX_FRAME_HEADER_LEN
            .checked_add(header.payload_len as usize)
            .ok_or(MuxError::PayloadTooLarge(usize::MAX))?;
        if src.len() < end {
            return Ok(None);
        }
        let payload = &src[MUX_FRAME_HEADER_LEN..end];
        let frame = Self::decode_body(&header, payload)?;
        Ok(Some((frame, end)))
    }

    /// Decode a frame body from an owned payload buffer, moving the buffer into
    /// `StreamData` frames without an extra copy.
    pub fn decode_owned(header: &MuxFrameHeader, payload: Bytes) -> Result<MuxFrame, MuxError> {
        header.validate()?;
        if payload.len() != header.payload_len as usize {
            return Err(MuxError::InvalidPayloadLength);
        }
        let frame = match header.ty {
            FRAME_STREAM_OPEN => {
                let kind =
                    StreamKind::from_u8(payload[0]).ok_or(MuxError::InvalidKind(payload[0]))?;
                MuxFrame::StreamOpen {
                    stream_id: header.stream_id,
                    kind,
                }
            }
            FRAME_STREAM_DATA => MuxFrame::StreamData {
                stream_id: header.stream_id,
                data: payload,
            },
            FRAME_STREAM_FIN => MuxFrame::StreamFin {
                stream_id: header.stream_id,
            },
            FRAME_STREAM_RESET => MuxFrame::StreamReset {
                stream_id: header.stream_id,
                error_code: u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]),
            },
            FRAME_STOP_SENDING => MuxFrame::StopSending {
                stream_id: header.stream_id,
                error_code: u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]),
            },
            FRAME_WINDOW_UPDATE => {
                let increment =
                    u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
                if increment == 0 {
                    return Err(MuxError::ZeroWindowUpdate);
                }
                MuxFrame::WindowUpdate {
                    stream_id: header.stream_id,
                    increment,
                }
            }
            FRAME_PING => MuxFrame::Ping,
            FRAME_PONG => MuxFrame::Pong,
            FRAME_GOAWAY => {
                let mut b = [0u8; 8];
                b.copy_from_slice(&payload);
                MuxFrame::GoAway {
                    last_accepted_stream_id: u64::from_le_bytes(b),
                }
            }
            _ => return Err(MuxError::UnknownFrameType(header.ty)),
        };
        Ok(frame)
    }

    /// Decode a frame body given an already validated header and payload.
    pub fn decode_body(header: &MuxFrameHeader, payload: &[u8]) -> Result<MuxFrame, MuxError> {
        header.validate()?;
        if payload.len() != header.payload_len as usize {
            return Err(MuxError::InvalidPayloadLength);
        }
        let frame = match header.ty {
            FRAME_STREAM_OPEN => {
                let kind =
                    StreamKind::from_u8(payload[0]).ok_or(MuxError::InvalidKind(payload[0]))?;
                MuxFrame::StreamOpen {
                    stream_id: header.stream_id,
                    kind,
                }
            }
            FRAME_STREAM_DATA => {
                if payload.is_empty() {
                    // zero-length data frames are allowed by the spec (0..=64K)
                }
                MuxFrame::StreamData {
                    stream_id: header.stream_id,
                    data: Bytes::copy_from_slice(payload),
                }
            }
            FRAME_STREAM_FIN => MuxFrame::StreamFin {
                stream_id: header.stream_id,
            },
            FRAME_STREAM_RESET => MuxFrame::StreamReset {
                stream_id: header.stream_id,
                error_code: u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]),
            },
            FRAME_STOP_SENDING => MuxFrame::StopSending {
                stream_id: header.stream_id,
                error_code: u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]),
            },
            FRAME_WINDOW_UPDATE => {
                let increment =
                    u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
                if increment == 0 {
                    return Err(MuxError::ZeroWindowUpdate);
                }
                MuxFrame::WindowUpdate {
                    stream_id: header.stream_id,
                    increment,
                }
            }
            FRAME_PING => MuxFrame::Ping,
            FRAME_PONG => MuxFrame::Pong,
            FRAME_GOAWAY => {
                let mut b = [0u8; 8];
                b.copy_from_slice(payload);
                MuxFrame::GoAway {
                    last_accepted_stream_id: u64::from_le_bytes(b),
                }
            }
            _ => return Err(MuxError::UnknownFrameType(header.ty)),
        };
        Ok(frame)
    }
}

/// 22-byte TCP connection preface (DESIGN 6.2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionPreface {
    pub proto_version: u16,
    pub flags: u16,
    pub reject_reason: u16,
    pub initial_stream_window: u32,
    pub initial_conn_window: u32,
    pub max_incoming_streams: u32,
}

pub const PREFACE_LEN: usize = 22;
pub const PREFACE_MAGIC: [u8; 4] = *b"FHRP";
pub const PREFACE_FLAG_REJECT: u16 = 0x0001;
/// Capability flags advertising optional payload compression algorithms.
pub const PREFACE_FLAG_COMPRESS_GZIP: u16 = 0x0002;
pub const PREFACE_FLAG_COMPRESS_ZSTD: u16 = 0x0004;
pub const PREFACE_FLAG_COMPRESSION_MASK: u16 =
    PREFACE_FLAG_COMPRESS_GZIP | PREFACE_FLAG_COMPRESS_ZSTD;

/// Local compression capability bits for this build/config.
pub fn compression_flags_for(config: &crate::config::CompressionConfig) -> u16 {
    if !config.enabled || !config.algorithm.feature_enabled() {
        return 0;
    }
    match config.algorithm {
        crate::config::CompressionAlgorithm::Gzip => PREFACE_FLAG_COMPRESS_GZIP,
        crate::config::CompressionAlgorithm::Zstd => PREFACE_FLAG_COMPRESS_ZSTD,
    }
}

/// Negotiate the compression algorithm from the peer's advertised flags and
/// the locally enabled algorithm. Returns None when compression is disabled
/// or unsupported by the peer (downgrade to uncompressed).
pub fn negotiated_compression(
    local: &crate::config::CompressionConfig,
    peer_flags: u16,
) -> Option<crate::config::CompressionAlgorithm> {
    if !local.enabled || !local.algorithm.feature_enabled() {
        return None;
    }
    let needed = compression_flags_for(local);
    if needed != 0 && peer_flags & needed != 0 {
        Some(local.algorithm)
    } else {
        None
    }
}

/// Reject reason values in the connection preface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum RejectReason {
    None = 0x0000,
    VersionUnsupported = 0x0001,
    InvalidParams = 0x0002,
    ProtocolError = 0x0003,
}

impl RejectReason {
    pub const fn from_u16(v: u16) -> Option<RejectReason> {
        match v {
            0 => Some(RejectReason::None),
            1 => Some(RejectReason::VersionUnsupported),
            2 => Some(RejectReason::InvalidParams),
            3 => Some(RejectReason::ProtocolError),
            _ => None,
        }
    }

    pub const fn as_u16(self) -> u16 {
        self as u16
    }
}

impl ConnectionPreface {
    pub const LEN: usize = PREFACE_LEN;

    pub fn new(
        proto_version: u16,
        initial_stream_window: u32,
        initial_conn_window: u32,
        max_incoming_streams: u32,
    ) -> Self {
        ConnectionPreface {
            proto_version,
            flags: 0,
            reject_reason: 0,
            initial_stream_window,
            initial_conn_window,
            max_incoming_streams,
        }
    }

    pub fn reject(proto_version: u16, reason: RejectReason) -> Self {
        ConnectionPreface {
            proto_version,
            flags: PREFACE_FLAG_REJECT,
            reject_reason: reason.as_u16(),
            initial_stream_window: 0,
            initial_conn_window: 0,
            max_incoming_streams: 0,
        }
    }

    pub fn is_reject(&self) -> bool {
        self.flags & PREFACE_FLAG_REJECT != 0
    }

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0..4].copy_from_slice(&PREFACE_MAGIC);
        out[4..6].copy_from_slice(&self.proto_version.to_le_bytes());
        out[6..8].copy_from_slice(&self.flags.to_le_bytes());
        out[8..10].copy_from_slice(&self.reject_reason.to_le_bytes());
        out[10..14].copy_from_slice(&self.initial_stream_window.to_le_bytes());
        out[14..18].copy_from_slice(&self.initial_conn_window.to_le_bytes());
        out[18..22].copy_from_slice(&self.max_incoming_streams.to_le_bytes());
        out
    }

    pub fn decode(src: &[u8]) -> Result<ConnectionPreface, MuxError> {
        if src.len() < Self::LEN {
            return Err(MuxError::Truncated);
        }
        if src[0..4] != PREFACE_MAGIC {
            return Err(MuxError::BadMagic);
        }
        let proto_version = u16::from_le_bytes([src[4], src[5]]);
        let flags = u16::from_le_bytes([src[6], src[7]]);
        if flags & !(PREFACE_FLAG_REJECT | PREFACE_FLAG_COMPRESSION_MASK) != 0
            || (flags & PREFACE_FLAG_REJECT != 0 && flags & PREFACE_FLAG_COMPRESSION_MASK != 0)
        {
            return Err(MuxError::InvalidFlagsValue(flags));
        }
        let reject_reason = u16::from_le_bytes([src[8], src[9]]);
        if flags & PREFACE_FLAG_REJECT == 0 && reject_reason != 0 {
            return Err(MuxError::InvalidRejectReason(reject_reason));
        }
        let initial_stream_window = u32::from_le_bytes([src[10], src[11], src[12], src[13]]);
        let initial_conn_window = u32::from_le_bytes([src[14], src[15], src[16], src[17]]);
        let max_incoming_streams = u32::from_le_bytes([src[18], src[19], src[20], src[21]]);
        Ok(ConnectionPreface {
            proto_version,
            flags,
            reject_reason,
            initial_stream_window,
            initial_conn_window,
            max_incoming_streams,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frames() -> Vec<MuxFrame> {
        vec![
            MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
            MuxFrame::StreamOpen {
                stream_id: 3,
                kind: StreamKind::Uni,
            },
            MuxFrame::StreamData {
                stream_id: 2,
                data: Bytes::from_static(b"abc"),
            },
            MuxFrame::StreamFin { stream_id: 2 },
            MuxFrame::StreamReset {
                stream_id: 2,
                error_code: 0x05,
            },
            MuxFrame::StopSending {
                stream_id: 3,
                error_code: 0x02,
            },
            MuxFrame::WindowUpdate {
                stream_id: 0,
                increment: 1024,
            },
            MuxFrame::WindowUpdate {
                stream_id: 4,
                increment: 1,
            },
            MuxFrame::Ping,
            MuxFrame::Pong,
            MuxFrame::GoAway {
                last_accepted_stream_id: 42,
            },
        ]
    }

    #[test]
    fn roundtrip_all_frames_bytewise() {
        for f in frames() {
            let bytes = f.encode().unwrap();
            assert_eq!(bytes.len(), MUX_FRAME_HEADER_LEN + f.payload_len());
            assert_eq!(bytes[1], 0);
            let (dec, used) = MuxFrame::decode(&bytes).unwrap();
            assert_eq!(used, bytes.len());
            assert_eq!(dec, f);
        }
    }

    #[test]
    fn header_layout() {
        let f = MuxFrame::StreamData {
            stream_id: 0x0102030405060708,
            data: Bytes::from_static(b"hi"),
        };
        let b = f.encode().unwrap();
        assert_eq!(&b[0..2], &[0x01, 0x00]);
        assert_eq!(&b[2..10], &0x0102030405060708u64.to_le_bytes());
        assert_eq!(&b[10..14], &2u32.to_le_bytes());
        assert_eq!(&b[14..], b"hi");
    }

    #[test]
    fn rejects_illegal_frames() {
        // zero stream id for data
        let mut h = [0u8; 14];
        h[0] = FRAME_STREAM_DATA;
        assert_eq!(MuxFrame::decode(&h), Err(MuxError::InvalidStreamId));
        // non-zero flags
        let mut h = [0u8; 14];
        h[0] = FRAME_PING;
        h[1] = 1;
        assert_eq!(MuxFrame::decode(&h), Err(MuxError::InvalidFlags(1)));
        // unknown type
        let mut h = [0u8; 14];
        h[0] = 0x99;
        assert_eq!(MuxFrame::decode(&h), Err(MuxError::UnknownFrameType(0x99)));
        // zero window update cannot be encoded
        assert_eq!(
            MuxFrame::WindowUpdate {
                stream_id: 0,
                increment: 0,
            }
            .encode(),
            Err(MuxError::ZeroWindowUpdate)
        );
        // bad control lengths
        let mut h = [0u8; 14];
        h[0] = FRAME_STREAM_FIN;
        h[2..10].copy_from_slice(&2u64.to_le_bytes());
        h[10..14].copy_from_slice(&1u32.to_le_bytes());
        assert_eq!(MuxFrame::decode(&h), Err(MuxError::InvalidPayloadLength));
        // payload > 64KiB rejected before allocation
        let mut h = [0u8; 14];
        h[0] = FRAME_STREAM_DATA;
        h[2..10].copy_from_slice(&2u64.to_le_bytes());
        h[10..14].copy_from_slice(&(MAX_MUX_FRAME_PAYLOAD as u32 + 1).to_le_bytes());
        assert!(matches!(
            MuxFrame::decode(&h),
            Err(MuxError::PayloadTooLarge(_))
        ));
        // invalid kind
        let mut b = MuxFrame::StreamOpen {
            stream_id: 2,
            kind: StreamKind::Bidi,
        }
        .encode()
        .unwrap();
        b[14] = 9;
        assert_eq!(MuxFrame::decode(&b), Err(MuxError::InvalidKind(9)));
        // zero window update increment
        let mut b = MuxFrame::WindowUpdate {
            stream_id: 0,
            increment: 1,
        }
        .encode()
        .unwrap();
        b[14..18].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(MuxFrame::decode(&b), Err(MuxError::ZeroWindowUpdate));
        // ping with nonzero stream id
        let mut h = [0u8; 14];
        h[0] = FRAME_PING;
        h[2..10].copy_from_slice(&1u64.to_le_bytes());
        assert_eq!(MuxFrame::decode(&h), Err(MuxError::InvalidPayloadLength));
    }

    #[test]
    fn prefix_incomplete_is_none() {
        assert!(matches!(MuxFrame::decode_prefix(&[]), Ok(None)));
        let bytes = MuxFrame::StreamData {
            stream_id: 2,
            data: Bytes::from_static(b"12345"),
        }
        .encode()
        .unwrap();
        for n in 0..MUX_FRAME_HEADER_LEN {
            assert!(matches!(MuxFrame::decode_prefix(&bytes[..n]), Ok(None)));
        }
        for n in MUX_FRAME_HEADER_LEN..bytes.len() {
            assert!(matches!(MuxFrame::decode_prefix(&bytes[..n]), Ok(None)));
        }
        assert!(MuxFrame::decode_prefix(&bytes).unwrap().is_some());
    }

    #[test]
    fn preface_roundtrip_and_reject() {
        let p = ConnectionPreface::new(1, 256 * 1024, 4 * 1024 * 1024, 256);
        let b = p.encode();
        assert_eq!(b.len(), 22);
        assert_eq!(&b[0..4], b"FHRP");
        assert_eq!(ConnectionPreface::decode(&b).unwrap(), p);
        for n in 0..22 {
            assert_eq!(ConnectionPreface::decode(&b[..n]), Err(MuxError::Truncated));
        }
        let mut bad_magic = b;
        bad_magic[0] = b'X';
        assert_eq!(
            ConnectionPreface::decode(&bad_magic),
            Err(MuxError::BadMagic)
        );
        let rej = ConnectionPreface::reject(1, RejectReason::VersionUnsupported);
        let rb = rej.encode();
        let dec = ConnectionPreface::decode(&rb).unwrap();
        assert!(dec.is_reject());
        assert_eq!(dec.reject_reason, 1);
        let mut bad_flags = rb;
        bad_flags[6] = 0x08;
        assert!(matches!(
            ConnectionPreface::decode(&bad_flags),
            Err(MuxError::InvalidFlagsValue(_))
        ));
        // decode allows other proto version (for reject reply inspection)
        let mut other_ver = p.encode();
        other_ver[4] = 9;
        assert_eq!(
            ConnectionPreface::decode(&other_ver).unwrap().proto_version,
            9
        );
    }

    #[test]
    fn bitflips_do_not_panic() {
        for f in frames() {
            let mut bytes = f.encode().unwrap();
            for i in 0..bytes.len() {
                for bit in 0..8 {
                    bytes[i] ^= 1 << bit;
                    let _ = MuxFrame::decode(&bytes);
                    bytes[i] ^= 1 << bit;
                }
            }
        }
        let mut p = ConnectionPreface::new(1, 1024, 65536, 16).encode();
        for i in 0..p.len() {
            for bit in 0..8 {
                p[i] ^= 1 << bit;
                let _ = ConnectionPreface::decode(&p);
                p[i] ^= 1 << bit;
            }
        }
    }
}
