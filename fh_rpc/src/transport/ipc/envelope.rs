//! Checked IPC call envelope codec (DESIGN 6.10.2).
//!
//! Every iceoryx2 sample carries one `IpcEnvelope` containing either a single
//! stream frame (`PREAMBLE`/`MESSAGE`/`STATUS`) or a fixed control message.

use bytes::Bytes;

/// Envelope magic `0x4652` ("FR").
pub const ENVELOPE_MAGIC: u16 = 0x4652;
/// Envelope version.
pub const ENVELOPE_VERSION: u8 = 1;
/// Fixed envelope header size: magic(2)+version(1)+kind(1)+channel_id(8)+payload_len(4).
pub const ENVELOPE_HEADER_LEN: usize = 16;

/// Hard upper bound for a single IPC payload checked by the decoder before
/// copying. Matches the maximum possible stream-frame payload (64 MiB message).
pub const MAX_ENVELOPE_PAYLOAD: usize = 64 * 1024 * 1024;

/// Envelope frame kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    StreamFrame = 0x01,
    Control = 0x02,
}

impl FrameKind {
    pub const fn from_u8(v: u8) -> Option<FrameKind> {
        match v {
            0x01 => Some(FrameKind::StreamFrame),
            0x02 => Some(FrameKind::Control),
            _ => None,
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Decoded call envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub kind: FrameKind,
    pub channel_id: u64,
    pub payload: Bytes,
}

impl Envelope {
    pub fn new(kind: FrameKind, channel_id: u64, payload: impl Into<Bytes>) -> Self {
        Envelope {
            kind,
            channel_id,
            payload: payload.into(),
        }
    }

    pub fn stream_frame(channel_id: u64, frame_bytes: impl Into<Bytes>) -> Self {
        Envelope::new(FrameKind::StreamFrame, channel_id, frame_bytes)
    }

    pub fn control(channel_id: u64, msg: &ControlMessage) -> Self {
        Envelope::new(
            FrameKind::Control,
            channel_id,
            Bytes::copy_from_slice(&msg.encode()),
        )
    }

    /// Encode into an output buffer.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), EnvelopeError> {
        let payload_len =
            u32::try_from(self.payload.len()).map_err(|_| EnvelopeError::PayloadTooLarge)?;
        out.reserve(ENVELOPE_HEADER_LEN + self.payload.len());
        out.extend_from_slice(&ENVELOPE_MAGIC.to_le_bytes());
        out.push(ENVELOPE_VERSION);
        out.push(self.kind.as_u8());
        out.extend_from_slice(&self.channel_id.to_le_bytes());
        out.extend_from_slice(&payload_len.to_le_bytes());
        out.extend_from_slice(&self.payload);
        Ok(())
    }

    /// Encode into a fresh vector.
    pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
        let mut out = Vec::with_capacity(ENVELOPE_HEADER_LEN + self.payload.len());
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Decode and validate an envelope from an iceoryx2 sample slice.
    ///
    /// The declared `payload_len` must match the actual remaining sample
    /// length exactly; magic, version and frame kind are validated.
    pub fn decode(src: &[u8]) -> Result<Envelope, EnvelopeError> {
        Self::decode_with_limits(src, None, MAX_ENVELOPE_PAYLOAD)
    }

    /// Decode with an optional expected channel ID and a payload limit.
    pub fn decode_with_limits(
        src: &[u8],
        expected_channel: Option<u64>,
        max_payload: usize,
    ) -> Result<Envelope, EnvelopeError> {
        if src.len() < ENVELOPE_HEADER_LEN {
            return Err(EnvelopeError::Truncated);
        }
        let magic = u16::from_le_bytes([src[0], src[1]]);
        if magic != ENVELOPE_MAGIC {
            return Err(EnvelopeError::BadMagic(magic));
        }
        let version = src[2];
        if version != ENVELOPE_VERSION {
            return Err(EnvelopeError::UnsupportedVersion(version));
        }
        let kind = FrameKind::from_u8(src[3]).ok_or(EnvelopeError::UnknownFrameKind(src[3]))?;
        let mut cid = [0u8; 8];
        cid.copy_from_slice(&src[4..12]);
        let channel_id = u64::from_le_bytes(cid);
        let payload_len = u32::from_le_bytes([src[12], src[13], src[14], src[15]]) as usize;
        if payload_len > max_payload {
            return Err(EnvelopeError::PayloadTooLarge);
        }
        let total = ENVELOPE_HEADER_LEN
            .checked_add(payload_len)
            .ok_or(EnvelopeError::PayloadTooLarge)?;
        if total != src.len() {
            return Err(EnvelopeError::LengthMismatch {
                expected: total,
                actual: src.len(),
            });
        }
        if let Some(expected) = expected_channel {
            if channel_id != expected {
                return Err(EnvelopeError::ChannelMismatch {
                    expected,
                    actual: channel_id,
                });
            }
        }
        let payload = Bytes::copy_from_slice(&src[ENVELOPE_HEADER_LEN..]);
        Ok(Envelope {
            kind,
            channel_id,
            payload,
        })
    }
}

/// Control message kinds (DESIGN 6.10.2 plus internal credit grant).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ControlKind {
    Open = 0,
    Accept = 1,
    Cancel = 2,
    StopSending = 3,
    Fin = 4,
    Close = 5,
    /// Internal credit grant; `reserved` carries the number of samples.
    Credit = 6,
}

impl ControlKind {
    pub const fn from_u8(v: u8) -> Option<ControlKind> {
        match v {
            0 => Some(ControlKind::Open),
            1 => Some(ControlKind::Accept),
            2 => Some(ControlKind::Cancel),
            3 => Some(ControlKind::StopSending),
            4 => Some(ControlKind::Fin),
            5 => Some(ControlKind::Close),
            6 => Some(ControlKind::Credit),
            _ => None,
        }
    }
}

/// Fixed 9-byte control message payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlMessage {
    pub kind: u8,
    pub error_code: u32,
    pub reserved: u32,
}

pub const CONTROL_PAYLOAD_LEN: usize = 9;

impl ControlMessage {
    pub fn new(kind: ControlKind, error_code: u32, reserved: u32) -> Self {
        ControlMessage {
            kind: kind as u8,
            error_code,
            reserved,
        }
    }

    pub fn credit(count: u32) -> Self {
        ControlMessage::new(ControlKind::Credit, 0, count)
    }

    pub fn cancel(error_code: u32) -> Self {
        ControlMessage::new(ControlKind::Cancel, error_code, 0)
    }

    pub fn stop_sending(error_code: u32) -> Self {
        ControlMessage::new(ControlKind::StopSending, error_code, 0)
    }

    pub fn fin() -> Self {
        ControlMessage::new(ControlKind::Fin, 0, 0)
    }

    pub fn encode(&self) -> [u8; CONTROL_PAYLOAD_LEN] {
        let mut out = [0u8; CONTROL_PAYLOAD_LEN];
        out[0] = self.kind;
        out[1..5].copy_from_slice(&self.error_code.to_le_bytes());
        out[5..9].copy_from_slice(&self.reserved.to_le_bytes());
        out
    }

    pub fn decode(src: &[u8]) -> Result<ControlMessage, EnvelopeError> {
        if src.len() < CONTROL_PAYLOAD_LEN {
            return Err(EnvelopeError::Truncated);
        }
        if src.len() != CONTROL_PAYLOAD_LEN {
            return Err(EnvelopeError::InvalidControlLength(src.len()));
        }
        let kind = src[0];
        if ControlKind::from_u8(kind).is_none() {
            return Err(EnvelopeError::UnknownControlKind(kind));
        }
        Ok(ControlMessage {
            kind,
            error_code: u32::from_le_bytes([src[1], src[2], src[3], src[4]]),
            reserved: u32::from_le_bytes([src[5], src[6], src[7], src[8]]),
        })
    }

    pub fn kind(&self) -> Option<ControlKind> {
        ControlKind::from_u8(self.kind)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvelopeError {
    Truncated,
    BadMagic(u16),
    UnsupportedVersion(u8),
    UnknownFrameKind(u8),
    PayloadTooLarge,
    LengthMismatch { expected: usize, actual: usize },
    ChannelMismatch { expected: u64, actual: u64 },
    InvalidControlLength(usize),
    UnknownControlKind(u8),
}

impl std::fmt::Display for EnvelopeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EnvelopeError::Truncated => f.write_str("truncated IPC envelope"),
            EnvelopeError::BadMagic(v) => write!(f, "bad IPC envelope magic 0x{v:04x}"),
            EnvelopeError::UnsupportedVersion(v) => {
                write!(f, "unsupported IPC envelope version {v}")
            }
            EnvelopeError::UnknownFrameKind(v) => write!(f, "unknown IPC frame kind 0x{v:02x}"),
            EnvelopeError::PayloadTooLarge => f.write_str("IPC envelope payload too large"),
            EnvelopeError::LengthMismatch { expected, actual } => {
                write!(
                    f,
                    "IPC envelope length mismatch: expected {expected}, got {actual}"
                )
            }
            EnvelopeError::ChannelMismatch { expected, actual } => {
                write!(
                    f,
                    "IPC channel id mismatch: expected {expected}, got {actual}"
                )
            }
            EnvelopeError::InvalidControlLength(n) => {
                write!(f, "invalid IPC control message length {n}")
            }
            EnvelopeError::UnknownControlKind(v) => {
                write!(f, "unknown IPC control kind 0x{v:02x}")
            }
        }
    }
}

impl std::error::Error for EnvelopeError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_stream_frame() {
        let env = Envelope::stream_frame(0x1122334455667788, Bytes::from_static(b"frame"));
        let bytes = env.encode().unwrap();
        assert_eq!(bytes.len(), 16 + 5);
        assert_eq!(&bytes[0..2], &0x4652u16.to_le_bytes());
        assert_eq!(bytes[2], 1);
        assert_eq!(bytes[3], 0x01);
        assert_eq!(Envelope::decode(&bytes).unwrap(), env);
        assert_eq!(
            Envelope::decode_with_limits(&bytes, Some(0x1122334455667788), 100).unwrap(),
            env
        );
    }

    #[test]
    fn control_roundtrip() {
        for (kind, code) in [
            (ControlKind::Open, 0),
            (ControlKind::Accept, 0),
            (ControlKind::Cancel, 0x02),
            (ControlKind::StopSending, 0x01),
            (ControlKind::Fin, 0),
            (ControlKind::Close, 0),
            (ControlKind::Credit, 0),
        ] {
            let msg = ControlMessage::new(kind, code, 7);
            let env = Envelope::control(42, &msg);
            let bytes = env.encode().unwrap();
            let dec = Envelope::decode(&bytes).unwrap();
            assert_eq!(dec.kind, FrameKind::Control);
            let ctrl = ControlMessage::decode(&dec.payload).unwrap();
            assert_eq!(ctrl, msg);
        }
    }

    #[test]
    fn malformed_envelopes_rejected() {
        let env = Envelope::stream_frame(7, Bytes::from_static(b"abc"));
        let bytes = env.encode().unwrap();
        for n in 0..bytes.len() {
            assert!(Envelope::decode(&bytes[..n]).is_err());
        }
        let mut bad = bytes.clone();
        bad[0] = 0;
        assert!(matches!(
            Envelope::decode(&bad),
            Err(EnvelopeError::BadMagic(_))
        ));
        let mut bad = bytes.clone();
        bad[2] = 2;
        assert!(matches!(
            Envelope::decode(&bad),
            Err(EnvelopeError::UnsupportedVersion(2))
        ));
        let mut bad = bytes.clone();
        bad[3] = 0x7f;
        assert!(matches!(
            Envelope::decode(&bad),
            Err(EnvelopeError::UnknownFrameKind(0x7f))
        ));
        let mut bad = bytes.clone();
        bad[12..16].copy_from_slice(&4u32.to_le_bytes());
        assert!(matches!(
            Envelope::decode(&bad),
            Err(EnvelopeError::LengthMismatch { .. })
        ));
        let mut bad = bytes.clone();
        bad[12..16].copy_from_slice(&(MAX_ENVELOPE_PAYLOAD as u32 + 1).to_le_bytes());
        assert!(matches!(
            Envelope::decode(&bad),
            Err(EnvelopeError::PayloadTooLarge)
        ));
        assert!(matches!(
            Envelope::decode_with_limits(&bytes, Some(8), 100),
            Err(EnvelopeError::ChannelMismatch { .. })
        ));
        // control decode rejects wrong sizes/kinds
        assert!(ControlMessage::decode(&[0u8; 8]).is_err());
        assert!(ControlMessage::decode(&[0u8; 10]).is_err());
        let mut ctrl = [0u8; 9];
        ctrl[0] = 0xfe;
        assert!(matches!(
            ControlMessage::decode(&ctrl),
            Err(EnvelopeError::UnknownControlKind(0xfe))
        ));
    }

    #[test]
    fn bitflips_do_not_panic() {
        let mut bytes = Envelope::stream_frame(9, Bytes::from_static(b"payload"))
            .encode()
            .unwrap();
        for i in 0..bytes.len() {
            for bit in 0..8 {
                bytes[i] ^= 1 << bit;
                let _ = Envelope::decode(&bytes);
                bytes[i] ^= 1 << bit;
            }
        }
        let mut ctrl = ControlMessage::cancel(1).encode();
        for i in 0..ctrl.len() {
            for bit in 0..8 {
                ctrl[i] ^= 1 << bit;
                let _ = ControlMessage::decode(&ctrl);
                ctrl[i] ^= 1 << bit;
            }
        }
    }
}
