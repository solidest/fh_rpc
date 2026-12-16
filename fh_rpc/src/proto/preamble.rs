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
pub struct TraceContext {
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
pub struct Preamble {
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
        return Err(ProtoError::TooLarge {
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
        flags,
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
        flags,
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
    /// Construct a request-direction preamble (HAS_METHOD set).
    pub fn request(
        mode: CallMode,
        call_id: u64,
        deadline_remaining_ms: u64,
        method_name: impl Into<String>,
        trace_context: Option<TraceContext>,
    ) -> Self {
        let mut flags = PREAMBLE_FLAG_HAS_METHOD;
        if trace_context.is_some() {
            flags |= PREAMBLE_FLAG_TRACE_CONTEXT;
        }
        Preamble {
            proto_version: PROTOCOL_VERSION,
            mode: mode.as_u8(),
            flags,
            call_id,
            deadline_remaining_ms,
            method_name: Some(method_name.into()),
            trace_context,
        }
    }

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
            return Err(ProtoError::TooLarge {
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
            return Err(ProtoError::TooLarge {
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
