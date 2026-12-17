//! StreamFrame header and payload codec (DESIGN 6.2.4).

use bytes::Bytes;

use super::{
    ProtoError, DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_MAX_STATUS_DETAIL_SIZE, MAX_PREAMBLE_LEN,
    STATUS_FIXED_OVERHEAD, STREAM_FRAME_HEADER_LEN,
};

/// Stream frame flag: MESSAGE/STATUS payload is compressed (negotiated codec).
pub const FRAME_FLAG_COMPRESSED: u8 = 0x01;

/// Stream frame type byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    Preamble = 0x00,
    Message = 0x01,
    Status = 0x02,
}

impl FrameType {
    pub const fn from_u8(v: u8) -> Option<FrameType> {
        match v {
            0x00 => Some(FrameType::Preamble),
            0x01 => Some(FrameType::Message),
            0x02 => Some(FrameType::Status),
            _ => None,
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Size limits used when validating incoming stream frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameLimits {
    pub max_message_size: usize,
    pub max_status_detail_size: usize,
}

impl Default for FrameLimits {
    fn default() -> Self {
        FrameLimits {
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            max_status_detail_size: DEFAULT_MAX_STATUS_DETAIL_SIZE,
        }
    }
}

impl FrameLimits {
    pub fn new(max_message_size: usize, max_status_detail_size: usize) -> Self {
        FrameLimits {
            max_message_size,
            max_status_detail_size,
        }
    }

    /// Maximum STATUS payload length (`522 + max_status_detail_size`), checked
    /// for overflow.
    pub fn max_status_len(&self) -> usize {
        STATUS_FIXED_OVERHEAD.saturating_add(self.max_status_detail_size)
    }
}

/// Six-byte fixed stream frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub ty: u8,
    pub flags: u8,
    pub len: u32,
}

impl FrameHeader {
    pub const LEN: usize = STREAM_FRAME_HEADER_LEN;

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0] = self.ty;
        out[1] = self.flags;
        out[2..6].copy_from_slice(&self.len.to_le_bytes());
        out
    }

    /// Decode a header from a slice of at least 6 bytes.
    pub fn decode(src: &[u8]) -> Result<FrameHeader, ProtoError> {
        if src.len() < Self::LEN {
            return Err(ProtoError::Truncated);
        }
        let ty = src[0];
        let flags = src[1];
        let len = u32::from_le_bytes([src[2], src[3], src[4], src[5]]);
        Ok(FrameHeader { ty, flags, len })
    }

    /// Validate type, flags and length against protocol limits.
    pub fn validate(&self, limits: &FrameLimits) -> Result<FrameType, ProtoError> {
        let ty = FrameType::from_u8(self.ty).ok_or(ProtoError::UnknownFrameType(self.ty))?;
        match ty {
            FrameType::Preamble => {
                // PREAMBLE feature bits live in the payload flags byte; the
                // stream-frame header flags for PREAMBLE are reserved (0).
                if self.flags != 0 {
                    return Err(ProtoError::InvalidFlags(self.flags));
                }
                if self.len as usize > MAX_PREAMBLE_LEN {
                    return Err(ProtoError::PreambleTooLarge {
                        len: self.len as usize,
                        max: MAX_PREAMBLE_LEN,
                    });
                }
            }
            FrameType::Message => {
                if self.flags & !FRAME_FLAG_COMPRESSED != 0 {
                    return Err(ProtoError::InvalidFlags(self.flags));
                }
                if self.len as usize > limits.max_message_size {
                    return Err(ProtoError::TooLarge {
                        len: self.len as usize,
                        max: limits.max_message_size,
                    });
                }
            }
            FrameType::Status => {
                if self.flags & !FRAME_FLAG_COMPRESSED != 0 {
                    return Err(ProtoError::InvalidFlags(self.flags));
                }
                let max = limits.max_status_len();
                if self.len as usize > max {
                    return Err(ProtoError::TooLarge {
                        len: self.len as usize,
                        max,
                    });
                }
            }
        }
        Ok(ty)
    }
}

/// A complete stream-internal frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub ty: u8,
    pub flags: u8,
    pub payload: Bytes,
}

impl Frame {
    pub fn new(ty: u8, flags: u8, payload: impl Into<Bytes>) -> Self {
        Frame {
            ty,
            flags,
            payload: payload.into(),
        }
    }

    pub fn preamble(flags: u8, payload: impl Into<Bytes>) -> Self {
        Frame::new(FrameType::Preamble.as_u8(), flags, payload)
    }

    pub fn message(payload: impl Into<Bytes>) -> Self {
        Frame::new(FrameType::Message.as_u8(), 0, payload)
    }

    pub fn status(payload: impl Into<Bytes>) -> Self {
        Frame::new(FrameType::Status.as_u8(), 0, payload)
    }

    /// Encode this frame into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), ProtoError> {
        let len = u32::try_from(self.payload.len()).map_err(|_| ProtoError::EncodeOverflow)?;
        let header = FrameHeader {
            ty: self.ty,
            flags: self.flags,
            len,
        };
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(&self.payload);
        Ok(())
    }

    /// Encode this frame into a fresh vector.
    pub fn encode(&self) -> Result<Vec<u8>, ProtoError> {
        let mut out = Vec::with_capacity(Self::header_len_plus(self.payload.len()));
        self.encode_into(&mut out)?;
        Ok(out)
    }

    fn header_len_plus(payload_len: usize) -> usize {
        STREAM_FRAME_HEADER_LEN.saturating_add(payload_len)
    }

    /// Decode one complete frame from `src`, returning the frame and the
    /// number of bytes consumed. Rejects truncated or oversized input.
    pub fn decode(src: &[u8], limits: &FrameLimits) -> Result<(Frame, usize), ProtoError> {
        match Self::decode_prefix(src, limits)? {
            Some(v) => Ok(v),
            None => Err(ProtoError::Truncated),
        }
    }

    /// Decode one frame if the whole frame is available.
    ///
    /// Returns `Ok(None)` when more bytes are needed. Header validity
    /// (type, flags, configured length cap) is checked as soon as the 6-byte
    /// header is available, before waiting for the payload or allocating.
    pub fn decode_prefix(
        src: &[u8],
        limits: &FrameLimits,
    ) -> Result<Option<(Frame, usize)>, ProtoError> {
        if src.len() < STREAM_FRAME_HEADER_LEN {
            return Ok(None);
        }
        let header = FrameHeader::decode(src)?;
        header.validate(limits)?;
        let end = STREAM_FRAME_HEADER_LEN
            .checked_add(header.len as usize)
            .ok_or(ProtoError::EncodeOverflow)?;
        if src.len() < end {
            return Ok(None);
        }
        let payload = Bytes::copy_from_slice(&src[STREAM_FRAME_HEADER_LEN..end]);
        Ok(Some((
            Frame {
                ty: header.ty,
                flags: header.flags,
                payload,
            },
            end,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_message() {
        let f = Frame::message(Bytes::from_static(b"hello"));
        let bytes = f.encode().unwrap();
        assert_eq!(bytes[0], 0x01);
        assert_eq!(bytes[1], 0x00);
        assert_eq!(&bytes[2..6], &[5, 0, 0, 0]);
        let (dec, used) = Frame::decode(&bytes, &FrameLimits::default()).unwrap();
        assert_eq!(used, bytes.len());
        assert_eq!(dec, f);
    }

    #[test]
    fn empty_message_ok() {
        let f = Frame::message(Bytes::new());
        let bytes = f.encode().unwrap();
        let (dec, used) = Frame::decode(&bytes, &FrameLimits::default()).unwrap();
        assert_eq!(used, 6);
        assert!(dec.payload.is_empty());
    }

    #[test]
    fn rejects_bad_type_flags_and_truncation() {
        let mut h = [0u8; 6];
        h[0] = 0x7f;
        assert_eq!(
            Frame::decode(&h, &FrameLimits::default()),
            Err(ProtoError::UnknownFrameType(0x7f))
        );
        let mut h = [0u8; 6];
        h[0] = 0x01;
        h[1] = 0x02;
        assert_eq!(
            Frame::decode(&h, &FrameLimits::default()),
            Err(ProtoError::InvalidFlags(2))
        );
        // Compressed flag is accepted on MESSAGE/STATUS payload frames.
        h[1] = FRAME_FLAG_COMPRESSED;
        assert!(Frame::decode(&h, &FrameLimits::default()).is_ok());
        h[0] = 0x02;
        assert!(Frame::decode(&h, &FrameLimits::default()).is_ok());
        // PREAMBLE stream-frame header flags are reserved and must be zero.
        h[0] = 0x00;
        h[1] = 0x04;
        assert_eq!(
            Frame::decode(&h, &FrameLimits::default()),
            Err(ProtoError::InvalidFlags(4))
        );
        // declared payload longer than input -> truncated
        let mut h = [0u8; 6];
        h[0] = 0x01;
        h[2..6].copy_from_slice(&10u32.to_le_bytes());
        assert_eq!(
            Frame::decode(&h, &FrameLimits::default()),
            Err(ProtoError::Truncated)
        );
        assert_eq!(
            Frame::decode(&h[..5], &FrameLimits::default()),
            Err(ProtoError::Truncated)
        );
    }

    #[test]
    fn message_limit_boundaries() {
        let limits = FrameLimits::new(4, 0);
        for (len, ok) in [(3, true), (4, true), (5, false)] {
            let mut h = [0u8; 6];
            h[0] = 0x01;
            h[2..6].copy_from_slice(&(len as u32).to_le_bytes());
            let res = Frame::decode_prefix(&h, &limits);
            if ok {
                assert!(matches!(res, Ok(None)));
            } else {
                assert!(matches!(res, Err(ProtoError::TooLarge { .. })));
            }
        }
    }

    #[test]
    fn status_limit_checked_add() {
        let limits = FrameLimits::new(10, u32::MAX as usize - STATUS_FIXED_OVERHEAD);
        let max = limits.max_status_len();
        assert_eq!(max, u32::MAX as usize);
        let mut h = [0u8; 6];
        h[0] = 0x02;
        h[2..6].copy_from_slice(&u32::MAX.to_le_bytes());
        // valid header length, just incomplete payload
        assert!(matches!(Frame::decode_prefix(&h, &limits), Ok(None)));
        let limits = FrameLimits::new(10, u32::MAX as usize - STATUS_FIXED_OVERHEAD - 1);
        assert!(matches!(
            Frame::decode_prefix(&h, &limits),
            Err(ProtoError::TooLarge { .. })
        ));
    }

    #[test]
    fn bitflips_do_not_panic() {
        let f = Frame::message(Bytes::from_static(b"abc"));
        let mut bytes = f.encode().unwrap();
        for i in 0..bytes.len() {
            for bit in 0..8 {
                bytes[i] ^= 1 << bit;
                let _ = Frame::decode(&bytes, &FrameLimits::default());
                bytes[i] ^= 1 << bit;
            }
        }
    }
}
