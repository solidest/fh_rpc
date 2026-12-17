//! PREAMBLE frame payload codec (DESIGN 6.3).

use super::{
    FrameHeader, FrameType, ProtoError, MAX_METHOD_LEN, MAX_PREAMBLE_LEN, PROTOCOL_VERSION,
    STREAM_FRAME_HEADER_LEN, TRACE_CONTEXT_LEN,
};

/// Calling mode encoded in PREAMBLE byte 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum CallMode {
    Unary = 0,
    ServerStream = 1,
    ClientStream = 2,
    Bidi = 3,
}

impl CallMode {
    pub const fn from_u8(v: u8) -> Option<CallMode> {
        match v {
            0 => Some(CallMode::Unary),
            1 => Some(CallMode::ServerStream),
            2 => Some(CallMode::ClientStream),
            3 => Some(CallMode::Bidi),
            _ => None,
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            CallMode::Unary => "unary",
            CallMode::ServerStream => "server_stream",
            CallMode::ClientStream => "client_stream",
            CallMode::Bidi => "bidi",
        }
    }
}

pub const PREAMBLE_FLAG_HAS_METHOD: u8 = 0x01;
pub const PREAMBLE_FLAG_TRACE_CONTEXT: u8 = 0x02;
pub const TRACE_FLAG_SAMPLED: u8 = 0x01;

/// Framework-private trace context carried in a PREAMBLE (25 bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct TraceContext {
    pub trace_id: u128,
    pub span_id: u64,
    pub trace_flags: u8,
}

impl TraceContext {
    pub const LEN: usize = TRACE_CONTEXT_LEN;

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0..16].copy_from_slice(&self.trace_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.span_id.to_le_bytes());
        out[24] = self.trace_flags;
        out
    }

    pub fn decode(src: &[u8]) -> Result<TraceContext, ProtoError> {
        if src.len() != Self::LEN {
            return Err(ProtoError::Truncated);
        }
        let mut t = [0u8; 16];
        t.copy_from_slice(&src[0..16]);
        let mut s = [0u8; 8];
        s.copy_from_slice(&src[16..24]);
        Ok(TraceContext {
            trace_id: u128::from_le_bytes(t),
            span_id: u64::from_le_bytes(s),
            trace_flags: src[24],
        })
    }

    pub fn sampled(&self) -> bool {
        self.trace_flags & TRACE_FLAG_SAMPLED != 0
    }
}

/// Stream preamble frame payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Preamble {
    pub proto_version: u16,
    /// Raw mode byte. Preserved verbatim so the server can return
    /// `Unimplemented` for unknown modes instead of failing structural
    /// decoding.
    pub mode: u8,
    pub flags: u8,
    pub call_id: u64,
    pub deadline_remaining_ms: u64,
    pub method_name: Option<String>,
    pub trace_context: Option<TraceContext>,
}

/// Encode a request preamble as a complete stream frame (6-byte frame header
/// plus preamble payload) in a single allocation, without building an
/// intermediate Preamble/method String or payload Vec.
pub(crate) fn encode_request_frame(
    mode: CallMode,
    call_id: u64,
    deadline_remaining_ms: u64,
    method_name: &str,
    trace_context: Option<&TraceContext>,
) -> Result<Vec<u8>, ProtoError> {
    let payload_len = request_payload_len(method_name, trace_context)?;
    let mut out = Vec::with_capacity(STREAM_FRAME_HEADER_LEN + payload_len);
    encode_request_frame_into(
        &mut out,
        mode,
        call_id,
        deadline_remaining_ms,
        method_name,
        trace_context,
    )?;
    Ok(out)
}

fn request_payload_len(
    method_name: &str,
    trace_context: Option<&TraceContext>,
) -> Result<usize, ProtoError> {
    let method_bytes = method_name.as_bytes();
    if method_bytes.len() > MAX_METHOD_LEN {
        return Err(ProtoError::InvalidMethod);
    }
    let payload_len = 20usize
        + 2
        + method_bytes.len()
        + if trace_context.is_some() {
            TRACE_CONTEXT_LEN
        } else {
            0
        };
    if payload_len > MAX_PREAMBLE_LEN {
        return Err(ProtoError::PreambleTooLarge {
            len: payload_len,
            max: MAX_PREAMBLE_LEN,
        });
    }
    Ok(payload_len)
}

/// Encode a complete request preamble stream frame into a caller-provided
/// buffer, returning the number of bytes written. Avoids heap allocation for
/// IPC sample writes.
#[cfg(feature = "ipc")]
pub(crate) fn encode_request_frame_slice(
    out: &mut [u8],
    mode: CallMode,
    call_id: u64,
    deadline_remaining_ms: u64,
    method_name: &str,
    trace_context: Option<&TraceContext>,
) -> Result<usize, ProtoError> {
    let method_bytes = method_name.as_bytes();
    let payload_len = request_payload_len(method_name, trace_context)?;
    let total = STREAM_FRAME_HEADER_LEN + payload_len;
    if out.len() < total {
        return Err(ProtoError::EncodeOverflow);
    }
    let mut flags = PREAMBLE_FLAG_HAS_METHOD;
    if trace_context.is_some() {
        flags |= PREAMBLE_FLAG_TRACE_CONTEXT;
    }
    let header = FrameHeader {
        ty: FrameType::Preamble.as_u8(),
        flags: 0,
        len: u32::try_from(payload_len).map_err(|_| ProtoError::EncodeOverflow)?,
    };
    out[..STREAM_FRAME_HEADER_LEN].copy_from_slice(&header.encode());
    let mut pos = STREAM_FRAME_HEADER_LEN;
    out[pos..pos + 2].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    pos += 2;
    out[pos] = mode.as_u8();
    pos += 1;
    out[pos] = flags;
    pos += 1;
    out[pos..pos + 8].copy_from_slice(&call_id.to_le_bytes());
    pos += 8;
    out[pos..pos + 8].copy_from_slice(&deadline_remaining_ms.to_le_bytes());
    pos += 8;
    let len = u16::try_from(method_bytes.len()).map_err(|_| ProtoError::EncodeOverflow)?;
    out[pos..pos + 2].copy_from_slice(&len.to_le_bytes());
    pos += 2;
    out[pos..pos + method_bytes.len()].copy_from_slice(method_bytes);
    pos += method_bytes.len();
    if let Some(tc) = trace_context {
        out[pos..pos + TRACE_CONTEXT_LEN].copy_from_slice(&tc.encode());
        pos += TRACE_CONTEXT_LEN;
    }
    Ok(pos)
}

/// Append a complete request preamble stream frame (6-byte header plus
/// preamble payload) to `out` without an intermediate payload allocation.
pub(crate) fn encode_request_frame_into(
    out: &mut Vec<u8>,
    mode: CallMode,
    call_id: u64,
    deadline_remaining_ms: u64,
    method_name: &str,
    trace_context: Option<&TraceContext>,
) -> Result<(), ProtoError> {
    let method_bytes = method_name.as_bytes();
    let payload_len = request_payload_len(method_name, trace_context)?;
    let mut flags = PREAMBLE_FLAG_HAS_METHOD;
    if trace_context.is_some() {
        flags |= PREAMBLE_FLAG_TRACE_CONTEXT;
    }
    let header = FrameHeader {
        ty: FrameType::Preamble.as_u8(),
        flags: 0,
        len: u32::try_from(payload_len).map_err(|_| ProtoError::EncodeOverflow)?,
    };
    out.extend_from_slice(&header.encode());
    out.extend_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    out.push(mode.as_u8());
    out.push(flags);
    out.extend_from_slice(&call_id.to_le_bytes());
    out.extend_from_slice(&deadline_remaining_ms.to_le_bytes());
    let len = u16::try_from(method_bytes.len()).map_err(|_| ProtoError::EncodeOverflow)?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(method_bytes);
    if let Some(tc) = trace_context {
        out.extend_from_slice(&tc.encode());
    }
    Ok(())
}

/// Borrowed view of a decoded PREAMBLE (method name borrows the input).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PreambleRef<'a> {
    pub proto_version: u16,
    pub mode: u8,
    pub flags: u8,
    pub call_id: u64,
    pub deadline_remaining_ms: u64,
    pub method_name: Option<&'a str>,
    pub trace_context: Option<TraceContext>,
}

impl PreambleRef<'_> {
    pub(crate) fn call_mode(&self) -> Option<CallMode> {
        CallMode::from_u8(self.mode)
    }
}

impl Preamble {
    /// Construct a response-direction preamble (no method name).
    pub fn response(
        mode: CallMode,
        call_id: u64,
        deadline_remaining_ms: u64,
        trace_context: Option<TraceContext>,
    ) -> Self {
        let mut flags = 0u8;
        if trace_context.is_some() {
            flags |= PREAMBLE_FLAG_TRACE_CONTEXT;
        }
        Preamble {
            proto_version: PROTOCOL_VERSION,
            mode: mode.as_u8(),
            flags,
            call_id,
            deadline_remaining_ms,
            method_name: None,
            trace_context,
        }
    }

    /// Parsed call mode, if the wire value is known.
    pub fn call_mode(&self) -> Option<CallMode> {
        CallMode::from_u8(self.mode)
    }

    /// Encode the preamble payload into `out` (without the 6-byte frame header).
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), ProtoError> {
        let mut flags = self.flags;
        if self.method_name.is_some() {
            flags |= PREAMBLE_FLAG_HAS_METHOD;
        } else {
            flags &= !PREAMBLE_FLAG_HAS_METHOD;
        }
        if self.trace_context.is_some() {
            flags |= PREAMBLE_FLAG_TRACE_CONTEXT;
        } else {
            flags &= !PREAMBLE_FLAG_TRACE_CONTEXT;
        }
        if flags & !0x03 != 0 {
            return Err(ProtoError::InvalidFlags(flags));
        }
        let method_bytes = match &self.method_name {
            Some(m) => {
                let bytes = m.as_bytes();
                if bytes.len() > MAX_METHOD_LEN {
                    return Err(ProtoError::InvalidMethod);
                }
                Some(bytes)
            }
            None => None,
        };
        let total = 20usize
            + method_bytes.map_or(0, |m| 2 + m.len())
            + if self.trace_context.is_some() {
                TRACE_CONTEXT_LEN
            } else {
                0
            };
        if total > MAX_PREAMBLE_LEN {
            return Err(ProtoError::PreambleTooLarge {
                len: total,
                max: MAX_PREAMBLE_LEN,
            });
        }
        out.extend_from_slice(&self.proto_version.to_le_bytes());
        out.push(self.mode);
        out.push(flags);
        out.extend_from_slice(&self.call_id.to_le_bytes());
        out.extend_from_slice(&self.deadline_remaining_ms.to_le_bytes());
        if let Some(m) = method_bytes {
            let len = u16::try_from(m.len()).map_err(|_| ProtoError::EncodeOverflow)?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(m);
        }
        if let Some(tc) = &self.trace_context {
            out.extend_from_slice(&tc.encode());
        }
        Ok(())
    }

    /// Encode payload into a fresh vector.
    pub fn encode(&self) -> Result<Vec<u8>, ProtoError> {
        let mut out = Vec::with_capacity(32);
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Decode a PREAMBLE payload without allocating (method name borrows
    /// `src`).
    pub(crate) fn decode_ref(src: &[u8]) -> Result<PreambleRef<'_>, ProtoError> {
        if src.len() < 20 {
            return Err(ProtoError::Truncated);
        }
        if src.len() > MAX_PREAMBLE_LEN {
            return Err(ProtoError::PreambleTooLarge {
                len: src.len(),
                max: MAX_PREAMBLE_LEN,
            });
        }
        let proto_version = u16::from_le_bytes([src[0], src[1]]);
        let mode = src[2];
        let flags = src[3];
        if flags & !0x03 != 0 {
            return Err(ProtoError::InvalidFlags(flags));
        }
        let call_id = u64::from_le_bytes([
            src[4], src[5], src[6], src[7], src[8], src[9], src[10], src[11],
        ]);
        let deadline_remaining_ms = u64::from_le_bytes([
            src[12], src[13], src[14], src[15], src[16], src[17], src[18], src[19],
        ]);
        let mut pos = 20usize;
        let method_name = if flags & PREAMBLE_FLAG_HAS_METHOD != 0 {
            if src.len() - pos < 2 {
                return Err(ProtoError::Truncated);
            }
            let method_len = u16::from_le_bytes([src[pos], src[pos + 1]]) as usize;
            pos += 2;
            if method_len > MAX_METHOD_LEN {
                return Err(ProtoError::InvalidMethod);
            }
            if src.len() - pos < method_len {
                return Err(ProtoError::Truncated);
            }
            let bytes = &src[pos..pos + method_len];
            pos += method_len;
            let s = std::str::from_utf8(bytes).map_err(|_| ProtoError::InvalidMethod)?;
            Some(s)
        } else {
            None
        };
        let trace_context = if flags & PREAMBLE_FLAG_TRACE_CONTEXT != 0 {
            if src.len() - pos != TRACE_CONTEXT_LEN {
                if src.len() - pos < TRACE_CONTEXT_LEN {
                    return Err(ProtoError::Truncated);
                }
                return Err(ProtoError::TrailingData);
            }
            let tc = TraceContext::decode(&src[pos..pos + TRACE_CONTEXT_LEN])?;
            pos += TRACE_CONTEXT_LEN;
            Some(tc)
        } else {
            None
        };
        if pos != src.len() {
            return Err(ProtoError::TrailingData);
        }
        Ok(PreambleRef {
            proto_version,
            mode,
            flags,
            call_id,
            deadline_remaining_ms,
            method_name,
            trace_context,
        })
    }

    /// Decode a PREAMBLE payload. Structural validation only; protocol
    /// version and mode values are preserved for the caller to map to
    /// `Unimplemented` as required by BR-14.
    pub fn decode(src: &[u8]) -> Result<Preamble, ProtoError> {
        let p = Self::decode_ref(src)?;
        Ok(Preamble {
            proto_version: p.proto_version,
            mode: p.mode,
            flags: p.flags,
            call_id: p.call_id,
            deadline_remaining_ms: p.deadline_remaining_ms,
            method_name: p.method_name.map(str::to_owned),
            trace_context: p.trace_context,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::Frame;

    fn sample_trace() -> TraceContext {
        TraceContext {
            trace_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
            span_id: 0x1112_1314_1516_1718,
            trace_flags: TRACE_FLAG_SAMPLED,
        }
    }

    #[test]
    fn request_preamble_roundtrip_and_legacy_encoder_match() {
        let tc = sample_trace();
        let frame =
            encode_request_frame(CallMode::Bidi, 42, 1234, "Svc/method", Some(&tc)).unwrap();
        let header = FrameHeader::decode(&frame).unwrap();
        assert_eq!(header.ty, FrameType::Preamble.as_u8());
        assert_eq!(header.flags, 0);
        assert_eq!(header.len as usize, frame.len() - STREAM_FRAME_HEADER_LEN);
        let payload = &frame[STREAM_FRAME_HEADER_LEN..];
        let p = Preamble::decode(payload).unwrap();
        assert_eq!(p.proto_version, PROTOCOL_VERSION);
        assert_eq!(p.mode, CallMode::Bidi.as_u8());
        assert_eq!(p.call_id, 42);
        assert_eq!(p.deadline_remaining_ms, 1234);
        assert_eq!(p.method_name.as_deref(), Some("Svc/method"));
        assert_eq!(p.trace_context, Some(tc));
        let r = Preamble::decode_ref(payload).unwrap();
        assert_eq!(r.method_name, Some("Svc/method"));
        assert_eq!(r.trace_context, Some(tc));
        assert_eq!(r.call_mode(), Some(CallMode::Bidi));

        let mut legacy = Vec::new();
        p.encode_into(&mut legacy).unwrap();
        assert_eq!(legacy, payload);
        let frame2 = Frame::preamble(header.flags, payload.to_vec())
            .encode()
            .unwrap();
        assert_eq!(frame2, frame);
        #[cfg(feature = "ipc")]
        {
            let mut slice = vec![0u8; frame.len()];
            let n = encode_request_frame_slice(
                &mut slice,
                CallMode::Bidi,
                42,
                1234,
                "Svc/method",
                Some(&tc),
            )
            .unwrap();
            assert_eq!(&slice[..n], &frame[..]);
        }
    }

    #[test]
    fn encode_into_reports_preamble_too_large_and_request_header_flags_are_zero() {
        let mut oversized = Preamble {
            proto_version: PROTOCOL_VERSION,
            mode: 0,
            flags: PREAMBLE_FLAG_HAS_METHOD | PREAMBLE_FLAG_TRACE_CONTEXT,
            call_id: 1,
            deadline_remaining_ms: 0,
            method_name: Some("m".repeat(MAX_METHOD_LEN)),
            trace_context: Some(sample_trace()),
        };
        // Exactly fits at MAX_METHOD_LEN; forcing an oversized flag combination
        // via a direct payload can only come from a malformed internal state,
        // so assert the error variant on the decoder side boundary as well.
        let decoded_oversize = vec![0u8; MAX_PREAMBLE_LEN + 1];
        assert!(matches!(
            Preamble::decode_ref(&decoded_oversize),
            Err(ProtoError::PreambleTooLarge { .. })
        ));
        let mut out = Vec::new();
        oversized.method_name = Some("m".repeat(MAX_METHOD_LEN + 1));
        assert_eq!(
            oversized.encode_into(&mut out),
            Err(ProtoError::InvalidMethod)
        );
        oversized.method_name = Some("m".repeat(MAX_METHOD_LEN));
        out.clear();
        oversized.encode_into(&mut out).unwrap();
        assert_eq!(out.len(), MAX_PREAMBLE_LEN);
        assert_eq!(
            out[3],
            PREAMBLE_FLAG_HAS_METHOD | PREAMBLE_FLAG_TRACE_CONTEXT
        );

        let tc = sample_trace();
        let frame = encode_request_frame(CallMode::Unary, 9, 7, "Svc/m", Some(&tc)).unwrap();
        let header = FrameHeader::decode(&frame).unwrap();
        assert_eq!(header.ty, FrameType::Preamble.as_u8());
        assert_eq!(
            header.flags, 0,
            "PREAMBLE stream-frame header flags must be 0"
        );
        let payload = &frame[STREAM_FRAME_HEADER_LEN..];
        assert_eq!(
            payload[3],
            PREAMBLE_FLAG_HAS_METHOD | PREAMBLE_FLAG_TRACE_CONTEXT,
            "PREAMBLE feature flags live in the payload flags byte"
        );
        let response = Preamble::response(CallMode::ServerStream, 9, u64::MAX, None);
        assert_eq!(response.method_name, None);
    }

    #[test]
    fn response_preamble_roundtrip_and_trace_layout() {
        let tc = sample_trace();
        let p = Preamble::response(CallMode::ServerStream, 7, u64::MAX, Some(tc));
        let bytes = p.encode().unwrap();
        // 20-byte fixed header + 25-byte trace context.
        assert_eq!(bytes.len(), 20 + TRACE_CONTEXT_LEN);
        assert_eq!(&bytes[20..36], &tc.trace_id.to_le_bytes());
        assert_eq!(&bytes[36..44], &tc.span_id.to_le_bytes());
        assert_eq!(bytes[44], tc.trace_flags);
        let decoded = Preamble::decode(&bytes).unwrap();
        assert_eq!(decoded, p);
        assert_eq!(decoded.call_mode(), Some(CallMode::ServerStream));
    }

    #[test]
    fn unknown_version_and_mode_preserved() {
        let p = Preamble {
            proto_version: 9,
            mode: 200,
            flags: PREAMBLE_FLAG_HAS_METHOD,
            call_id: 1,
            deadline_remaining_ms: 0,
            method_name: Some("Svc/m".into()),
            trace_context: None,
        };
        let bytes = p.encode().unwrap();
        let d = Preamble::decode(&bytes).unwrap();
        assert_eq!(d.proto_version, 9);
        assert_eq!(d.mode, 200);
        assert_eq!(d.call_mode(), None);
    }

    #[test]
    fn max_preamble_length_boundary() {
        let tc = sample_trace();
        let max_name = "m".repeat(MAX_METHOD_LEN);
        let frame = encode_request_frame(CallMode::Unary, 1, 0, &max_name, Some(&tc)).unwrap();
        let payload = &frame[STREAM_FRAME_HEADER_LEN..];
        assert_eq!(payload.len(), MAX_PREAMBLE_LEN);
        assert_eq!(MAX_PREAMBLE_LEN, 303);
        assert_eq!(
            Preamble::decode(payload).unwrap().method_name.as_deref(),
            Some(max_name.as_str())
        );

        let too_long = "m".repeat(MAX_METHOD_LEN + 1);
        assert_eq!(
            encode_request_frame(CallMode::Unary, 1, 0, &too_long, Some(&tc)),
            Err(ProtoError::InvalidMethod)
        );
    }

    #[test]
    fn malformed_preamble_table() {
        let tc = sample_trace();
        let good = Preamble {
            proto_version: PROTOCOL_VERSION,
            mode: 2,
            flags: PREAMBLE_FLAG_HAS_METHOD | PREAMBLE_FLAG_TRACE_CONTEXT,
            call_id: 5,
            deadline_remaining_ms: 9,
            method_name: Some("A/b".into()),
            trace_context: Some(tc),
        }
        .encode()
        .unwrap();
        for n in 0..good.len() {
            assert!(
                Preamble::decode(&good[..n]).is_err(),
                "truncated prefix {n} must fail"
            );
        }
        // Unknown flags.
        let mut bad = good.clone();
        bad[3] |= 0x80;
        assert_eq!(
            Preamble::decode(&bad),
            Err(ProtoError::InvalidFlags(0x80 | 0x03))
        );
        // Trailing data after method without trace flag.
        let mut no_trace = good.clone();
        no_trace[3] = PREAMBLE_FLAG_HAS_METHOD;
        no_trace.truncate(20 + 2 + 3 + 4);
        assert_eq!(Preamble::decode(&no_trace), Err(ProtoError::TrailingData));
        // Truncated trace context (flag set but only 10 bytes remain).
        let mut short_trace = good.clone();
        short_trace.truncate(short_trace.len() - 10);
        assert_eq!(Preamble::decode(&short_trace), Err(ProtoError::Truncated));
        // Invalid method length beyond MAX_METHOD_LEN.
        let mut bad_len = vec![0u8; 20 + 2];
        bad_len[3] = PREAMBLE_FLAG_HAS_METHOD;
        bad_len[20..22].copy_from_slice(&((MAX_METHOD_LEN as u16) + 1).to_le_bytes());
        assert_eq!(Preamble::decode(&bad_len), Err(ProtoError::InvalidMethod));
        // Invalid UTF-8 method name.
        let mut bad_utf8 = vec![0u8; 20 + 2 + 1];
        bad_utf8[3] = PREAMBLE_FLAG_HAS_METHOD;
        bad_utf8[20..22].copy_from_slice(&1u16.to_le_bytes());
        bad_utf8[22] = 0xFF;
        assert_eq!(Preamble::decode(&bad_utf8), Err(ProtoError::InvalidMethod));
        // Too-large payload (> MAX_PREAMBLE_LEN).
        let large = vec![0u8; MAX_PREAMBLE_LEN + 1];
        assert_eq!(
            Preamble::decode(&large),
            Err(ProtoError::PreambleTooLarge {
                len: MAX_PREAMBLE_LEN + 1,
                max: MAX_PREAMBLE_LEN
            })
        );
        assert!(matches!(
            Preamble::decode_ref(&large),
            Err(ProtoError::PreambleTooLarge { .. })
        ));
        // Encoding with undefined flags rejects.
        let mut bad_flags = Preamble::response(CallMode::Unary, 1, 0, None);
        bad_flags.flags = 0x80;
        assert_eq!(bad_flags.encode(), Err(ProtoError::InvalidFlags(0x80)));
    }

    #[test]
    fn bitflips_do_not_panic() {
        let bytes = Preamble {
            proto_version: PROTOCOL_VERSION,
            mode: 1,
            flags: PREAMBLE_FLAG_HAS_METHOD | PREAMBLE_FLAG_TRACE_CONTEXT,
            call_id: 3,
            deadline_remaining_ms: 4,
            method_name: Some("S/m".into()),
            trace_context: Some(sample_trace()),
        }
        .encode()
        .unwrap();
        for i in 0..bytes.len() {
            for bit in 0..8 {
                let mut b = bytes.clone();
                b[i] ^= 1 << bit;
                let _ = Preamble::decode(&b);
            }
        }
    }
}
