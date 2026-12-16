//! STATUS frame payload codec (DESIGN 6.5).

use bytes::Bytes;

use crate::error::{RpcError, StatusCode};

use super::{ProtoError, MAX_STATUS_MESSAGE_LEN, MIN_STATUS_LEN, STATUS_FIXED_OVERHEAD};

/// Decoded STATUS payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub code: StatusCode,
    /// Raw wire code value, preserved for forward compatibility.
    pub raw_code: u32,
    pub message: String,
    pub detail: Option<Bytes>,
}

impl Default for Status {
    fn default() -> Self {
        Status::ok()
    }
}

impl Status {
    pub fn ok() -> Self {
        Status {
            code: StatusCode::Ok,
            raw_code: StatusCode::Ok.as_u32(),
            message: String::new(),
            detail: None,
        }
    }

    pub fn new(code: StatusCode) -> Self {
        Status {
            code,
            raw_code: code.as_u32(),
            message: String::new(),
            detail: None,
        }
    }

    pub fn with_message(mut self, message: impl Into<String>) -> Self {
        self.message = message.into();
        self
    }

    pub fn with_detail(mut self, detail: impl Into<Bytes>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Build a status preserving a raw wire code.
    pub fn from_wire(raw_code: u32, message: String, detail: Option<Bytes>) -> Self {
        Status {
            code: StatusCode::from_u32(raw_code),
            raw_code,
            message,
            detail,
        }
    }

    /// Build a status from an [`RpcError`].
    pub fn from_error(err: &RpcError) -> Self {
        Status {
            code: err.code(),
            raw_code: err.raw_code(),
            message: err.message().unwrap_or("").to_owned(),
            detail: err.detail_bytes().cloned(),
        }
    }

    /// Approximate fixed payload length (capped at 522 + detail).
    pub fn payload_len(&self) -> usize {
        10usize
            .saturating_add(self.message.len())
            .saturating_add(self.detail.as_ref().map_or(0, |d| d.len()))
    }

    /// Encode the STATUS payload. `max_detail` limits the detail document.
    pub fn encode(&self, max_detail: usize) -> Result<Vec<u8>, ProtoError> {
        let message = self.message.as_bytes();
        if message.len() > MAX_STATUS_MESSAGE_LEN {
            return Err(ProtoError::InvalidStatusMessage);
        }
        let detail = self.detail.as_deref().unwrap_or(&[]);
        if detail.len() > max_detail {
            return Err(ProtoError::TooLarge {
                len: detail.len(),
                max: max_detail,
            });
        }
        if self.code == StatusCode::Ok && !detail.is_empty() {
            return Err(ProtoError::OkWithDetail);
        }
        let message_len = u16::try_from(message.len()).map_err(|_| ProtoError::EncodeOverflow)?;
        let detail_len = u32::try_from(detail.len()).map_err(|_| ProtoError::EncodeOverflow)?;
        let total = 4usize
            .checked_add(2)
            .and_then(|v| v.checked_add(message.len()))
            .and_then(|v| v.checked_add(4))
            .and_then(|v| v.checked_add(detail.len()))
            .ok_or(ProtoError::EncodeOverflow)?;
        if total > STATUS_FIXED_OVERHEAD.saturating_add(max_detail) {
            return Err(ProtoError::TooLarge {
                len: total,
                max: STATUS_FIXED_OVERHEAD.saturating_add(max_detail),
            });
        }
        let mut out = Vec::with_capacity(total);
        let raw = if self.raw_code != self.code.as_u32() {
            // Preserve raw code for forward compatibility.
            self.raw_code
        } else {
            self.code.as_u32()
        };
        out.extend_from_slice(&raw.to_le_bytes());
        out.extend_from_slice(&message_len.to_le_bytes());
        out.extend_from_slice(message);
        out.extend_from_slice(&detail_len.to_le_bytes());
        out.extend_from_slice(detail);
        Ok(out)
    }

    /// Encode the STATUS payload into a caller-provided buffer, returning
    /// the payload length. Avoids heap allocation for small/no-detail statuses.
    pub(crate) fn encode_into_slice(
        &self,
        max_detail: usize,
        out: &mut [u8],
    ) -> Result<usize, ProtoError> {
        let message = self.message.as_bytes();
        if message.len() > MAX_STATUS_MESSAGE_LEN {
            return Err(ProtoError::InvalidStatusMessage);
        }
        let detail = self.detail.as_deref().unwrap_or(&[]);
        if detail.len() > max_detail {
            return Err(ProtoError::TooLarge {
                len: detail.len(),
                max: max_detail,
            });
        }
        if self.code == StatusCode::Ok && !detail.is_empty() {
            return Err(ProtoError::OkWithDetail);
        }
        let message_len = u16::try_from(message.len()).map_err(|_| ProtoError::EncodeOverflow)?;
        let detail_len = u32::try_from(detail.len()).map_err(|_| ProtoError::EncodeOverflow)?;
        let total = 4usize
            .checked_add(2)
            .and_then(|v| v.checked_add(message.len()))
            .and_then(|v| v.checked_add(4))
            .and_then(|v| v.checked_add(detail.len()))
            .ok_or(ProtoError::EncodeOverflow)?;
        if total > STATUS_FIXED_OVERHEAD.saturating_add(max_detail) {
            return Err(ProtoError::TooLarge {
                len: total,
                max: STATUS_FIXED_OVERHEAD.saturating_add(max_detail),
            });
        }
        if out.len() < total {
            return Err(ProtoError::TooLarge {
                len: total,
                max: out.len(),
            });
        }
        let raw = if self.raw_code != self.code.as_u32() {
            self.raw_code
        } else {
            self.code.as_u32()
        };
        let mut pos = 0usize;
        out[pos..pos + 4].copy_from_slice(&raw.to_le_bytes());
        pos += 4;
        out[pos..pos + 2].copy_from_slice(&message_len.to_le_bytes());
        pos += 2;
        out[pos..pos + message.len()].copy_from_slice(message);
        pos += message.len();
        out[pos..pos + 4].copy_from_slice(&detail_len.to_le_bytes());
        pos += 4;
        out[pos..pos + detail.len()].copy_from_slice(detail);
        pos += detail.len();
        Ok(pos)
    }

    /// Encode this STATUS as a complete stream frame (6-byte header plus
    /// payload) in a single allocation.
    pub(crate) fn encode_frame(&self, max_detail: usize) -> Result<Vec<u8>, ProtoError> {
        let message = self.message.as_bytes();
        if message.len() > MAX_STATUS_MESSAGE_LEN {
            return Err(ProtoError::InvalidStatusMessage);
        }
        let detail = self.detail.as_deref().unwrap_or(&[]);
        if detail.len() > max_detail {
            return Err(ProtoError::TooLarge {
                len: detail.len(),
                max: max_detail,
            });
        }
        if self.code == StatusCode::Ok && !detail.is_empty() {
            return Err(ProtoError::OkWithDetail);
        }
        let message_len = u16::try_from(message.len()).map_err(|_| ProtoError::EncodeOverflow)?;
        let detail_len = u32::try_from(detail.len()).map_err(|_| ProtoError::EncodeOverflow)?;
        let total = 4usize
            .checked_add(2)
            .and_then(|v| v.checked_add(message.len()))
            .and_then(|v| v.checked_add(4))
            .and_then(|v| v.checked_add(detail.len()))
            .ok_or(ProtoError::EncodeOverflow)?;
        if total > STATUS_FIXED_OVERHEAD.saturating_add(max_detail) {
            return Err(ProtoError::TooLarge {
                len: total,
                max: STATUS_FIXED_OVERHEAD.saturating_add(max_detail),
            });
        }
        let raw = if self.raw_code != self.code.as_u32() {
            self.raw_code
        } else {
            self.code.as_u32()
        };
        let payload_len = u32::try_from(total).map_err(|_| ProtoError::EncodeOverflow)?;
        let header = super::FrameHeader {
            ty: super::FrameType::Status.as_u8(),
            flags: 0,
            len: payload_len,
        };
        let mut out = Vec::with_capacity(super::STREAM_FRAME_HEADER_LEN + total);
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(&raw.to_le_bytes());
        out.extend_from_slice(&message_len.to_le_bytes());
        out.extend_from_slice(message);
        out.extend_from_slice(&detail_len.to_le_bytes());
        out.extend_from_slice(detail);
        Ok(out)
    }

    /// Decode a STATUS payload, enforcing `max_detail`.
    pub fn decode(src: &[u8], max_detail: usize) -> Result<Status, ProtoError> {
        if src.len() < MIN_STATUS_LEN {
            return Err(ProtoError::Truncated);
        }
        let max_total = STATUS_FIXED_OVERHEAD.saturating_add(max_detail);
        if src.len() > max_total {
            return Err(ProtoError::TooLarge {
                len: src.len(),
                max: max_total,
            });
        }
        let raw_code = u32::from_le_bytes([src[0], src[1], src[2], src[3]]);
        let message_len = u16::from_le_bytes([src[4], src[5]]) as usize;
        if message_len > MAX_STATUS_MESSAGE_LEN {
            return Err(ProtoError::InvalidStatusMessage);
        }
        let message_end = 6usize
            .checked_add(message_len)
            .ok_or(ProtoError::EncodeOverflow)?;
        if message_end + 4 > src.len() {
            return Err(ProtoError::Truncated);
        }
        let message = std::str::from_utf8(&src[6..message_end])
            .map_err(|_| ProtoError::InvalidStatusMessage)?
            .to_owned();
        let detail_len = u32::from_le_bytes([
            src[message_end],
            src[message_end + 1],
            src[message_end + 2],
            src[message_end + 3],
        ]) as usize;
        if detail_len > max_detail {
            return Err(ProtoError::TooLarge {
                len: detail_len,
                max: max_detail,
            });
        }
        let detail_start = message_end + 4;
        let detail_end = detail_start
            .checked_add(detail_len)
            .ok_or(ProtoError::EncodeOverflow)?;
        if detail_end > src.len() {
            return Err(ProtoError::Truncated);
        }
        if detail_end != src.len() {
            return Err(ProtoError::TrailingData);
        }
        let code = StatusCode::from_u32(raw_code);
        if code == StatusCode::Ok && detail_len != 0 {
            return Err(ProtoError::OkWithDetail);
        }
        let detail = if detail_len == 0 {
            None
        } else {
            Some(Bytes::copy_from_slice(&src[detail_start..detail_end]))
        };
        Ok(Status {
            code,
            raw_code,
            message,
            detail,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_with_detail() {
        let s = Status::new(StatusCode::NotFound)
            .with_message("missing")
            .with_detail(Bytes::from_static(b"detail"));
        let bytes = s.encode(1024).unwrap();
        let dec = Status::decode(&bytes, 1024).unwrap();
        assert_eq!(dec, s);
        assert_eq!(dec.code, StatusCode::NotFound);
        assert_eq!(dec.message, "missing");
    }

    #[test]
    fn ok_status_has_no_detail() {
        let s = Status::ok().with_detail(Bytes::from_static(b"x"));
        assert_eq!(s.encode(10), Err(ProtoError::OkWithDetail));
        let mut raw = Status::ok().encode(10).unwrap();
        raw.push(0);
        // corrupting detail_len to nonzero is also rejected
        let mut bad = Status::new(StatusCode::Ok).encode(10).unwrap();
        let pos = bad.len() - 4;
        bad[pos..].copy_from_slice(&1u32.to_le_bytes());
        bad.push(0x41);
        assert_eq!(Status::decode(&bad, 10), Err(ProtoError::OkWithDetail));
    }

    #[test]
    fn unknown_code_preserved() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&99u32.to_le_bytes());
        raw.extend_from_slice(&0u16.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes());
        let dec = Status::decode(&raw, 0).unwrap();
        assert_eq!(dec.code, StatusCode::Unknown);
        assert_eq!(dec.raw_code, 99);
        let re = dec.encode(0).unwrap();
        assert_eq!(&re[0..4], &99u32.to_le_bytes());
    }

    #[test]
    fn message_len_limit_and_utf8() {
        let long = "x".repeat(513);
        let s = Status::new(StatusCode::Internal).with_message(long);
        assert_eq!(s.encode(0), Err(ProtoError::InvalidStatusMessage));

        let mut raw = Vec::new();
        raw.extend_from_slice(&13u32.to_le_bytes());
        raw.extend_from_slice(&1u16.to_le_bytes());
        raw.push(0xff);
        raw.extend_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            Status::decode(&raw, 0),
            Err(ProtoError::InvalidStatusMessage)
        );
    }

    #[test]
    fn detail_limit_and_trailing() {
        let s = Status::new(StatusCode::Internal).with_detail(Bytes::from_static(b"abcd"));
        let bytes = s.encode(4).unwrap();
        assert!(Status::decode(&bytes, 4).is_ok());
        assert!(matches!(
            Status::decode(&bytes, 3),
            Err(ProtoError::TooLarge { .. })
        ));
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(Status::decode(&trailing, 4), Err(ProtoError::TrailingData));
        for n in 0..MIN_STATUS_LEN {
            assert!(Status::decode(&vec![0u8; n], 0).is_err());
        }
    }

    #[test]
    fn bitflips_do_not_panic() {
        let s = Status::new(StatusCode::DeadlineExceeded)
            .with_message("timeout")
            .with_detail(Bytes::from_static(b"abc"));
        let mut bytes = s.encode(1024).unwrap();
        for i in 0..bytes.len() {
            for bit in 0..8 {
                bytes[i] ^= 1 << bit;
                let _ = Status::decode(&bytes, 1024);
                bytes[i] ^= 1 << bit;
            }
        }
    }
}
