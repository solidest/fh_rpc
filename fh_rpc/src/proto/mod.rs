//! Transport-independent call protocol frames (DESIGN 6.2.4–6.6).
//!
//! All multi-byte integers are little-endian. Every decode entry point is
//! bounds-checked and returns a `Result`; malformed input never panics and
//! never produces a partial result.

pub(crate) mod compression;
pub mod frame;
pub(crate) mod preamble;
pub mod status;

pub use frame::{Frame, FrameHeader, FrameLimits, FrameType, FRAME_FLAG_COMPRESSED};
pub use preamble::CallMode;
pub(crate) use preamble::{Preamble, TraceContext};
pub use status::Status;

/// Current wire protocol version.
///
/// Version 2 introduced connection-preface capability flags for optional
/// payload compression. Bumping the version keeps v1 peers from rejecting
/// unknown flag bits as protocol errors (they reject the version explicitly
/// instead, and compression is only negotiated between v2 endpoints).
pub const PROTOCOL_VERSION: u16 = 2;

/// Maximum length of the method name field in a PREAMBLE payload.
pub const MAX_METHOD_LEN: usize = 256;

/// Fixed size of the trace context field (16 + 8 + 1).
pub const TRACE_CONTEXT_LEN: usize = 25;

/// Maximum PREAMBLE payload length (20 + 258 + 25).
pub const MAX_PREAMBLE_LEN: usize = 303;

/// Maximum length of the STATUS message text in bytes.
pub const MAX_STATUS_MESSAGE_LEN: usize = 512;

/// Fixed STATUS overhead: code(4) + message_len(2) + max message(512) + detail_len(4).
pub const STATUS_FIXED_OVERHEAD: usize = 522;

/// Fixed stream frame header length.
pub const STREAM_FRAME_HEADER_LEN: usize = 6;

/// Minimum STATUS payload length (code + message_len + detail_len).
pub const MIN_STATUS_LEN: usize = 10;

/// Default maximum MESSAGE payload size (64 MiB).
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Default maximum STATUS detail document size (64 KiB).
pub const DEFAULT_MAX_STATUS_DETAIL_SIZE: usize = 64 * 1024;

/// Stream reset / stop-sending error codes (DESIGN 6.6).
pub mod reset_code {
    pub const NORMAL: u32 = 0x00;
    pub const CANCELLED: u32 = 0x01;
    pub const DEADLINE_EXCEEDED: u32 = 0x02;
    pub const PROTOCOL_ERROR: u32 = 0x03;
    pub const MESSAGE_TOO_LARGE: u32 = 0x04;
    pub const INTERNAL: u32 = 0x05;
    pub const REFUSED: u32 = 0x06;
    pub const UNIMPLEMENTED: u32 = 0x07;
}

/// Protocol decoding/encoding error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtoError {
    /// Input ended before a complete header or payload was available.
    Truncated,
    /// A frame type byte is not defined by this protocol version.
    UnknownFrameType(u8),
    /// Reserved or undefined flags were set.
    InvalidFlags(u8),
    /// A length field exceeds the configured/protocol limit.
    TooLarge { len: usize, max: usize },
    /// A PREAMBLE payload exceeds the fixed protocol maximum.
    PreambleTooLarge { len: usize, max: usize },
    /// Unknown or unsupported protocol version.
    UnsupportedVersion(u16),
    /// Unknown calling mode value.
    UnknownMode(u8),
    /// Method name exceeds 256 bytes or is invalid UTF-8.
    InvalidMethod,
    /// Status message is too long or invalid UTF-8.
    InvalidStatusMessage,
    /// STATUS with code OK must not carry a detail document.
    OkWithDetail,
    /// Trailing bytes remain after a complete frame payload.
    TrailingData,
    /// Encoding would overflow a length field.
    EncodeOverflow,
    /// Field values are mutually inconsistent.
    Inconsistent,
}

impl std::fmt::Display for ProtoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtoError::Truncated => f.write_str("truncated protocol frame"),
            ProtoError::UnknownFrameType(t) => write!(f, "unknown frame type 0x{t:02x}"),
            ProtoError::InvalidFlags(v) => write!(f, "invalid frame flags 0x{v:02x}"),
            ProtoError::TooLarge { len, max } => {
                write!(f, "frame length {len} exceeds maximum {max}")
            }
            ProtoError::PreambleTooLarge { len, max } => {
                write!(f, "preamble length {len} exceeds maximum {max}")
            }
            ProtoError::UnsupportedVersion(v) => write!(f, "unsupported protocol version {v}"),
            ProtoError::UnknownMode(m) => write!(f, "unknown call mode {m}"),
            ProtoError::InvalidMethod => f.write_str("invalid method name"),
            ProtoError::InvalidStatusMessage => f.write_str("invalid status message"),
            ProtoError::OkWithDetail => f.write_str("OK status must not carry detail"),
            ProtoError::TrailingData => f.write_str("trailing data after frame payload"),
            ProtoError::EncodeOverflow => f.write_str("length does not fit in field"),
            ProtoError::Inconsistent => f.write_str("inconsistent protocol fields"),
        }
    }
}

impl std::error::Error for ProtoError {}

impl ProtoError {
    /// Reset error code to use when this protocol error aborts a logical stream.
    pub fn reset_code(&self) -> u32 {
        match self {
            ProtoError::TooLarge { .. } => reset_code::MESSAGE_TOO_LARGE,
            // A structurally oversized PREAMBLE is a framing/protocol error,
            // not an oversized application message.
            ProtoError::PreambleTooLarge { .. } => reset_code::PROTOCOL_ERROR,
            ProtoError::UnsupportedVersion(_) | ProtoError::UnknownMode(_) => {
                reset_code::UNIMPLEMENTED
            }
            _ => reset_code::PROTOCOL_ERROR,
        }
    }
}

/// Map a status code to a stream reset code.
///
/// Deprecated compatibility helper retained for the 1.0 API surface; prefer
/// [`reset_code_for_error`] which classifies the actual failure reason.
#[deprecated(
    since = "1.0.0-rc.1",
    note = "use reset_code_for_error(&RpcError) to classify the actual failure"
)]
pub fn reset_code_for_status(code: crate::error::StatusCode) -> u32 {
    // Preserve the historical status-code mapping for compatibility; new
    // callers should classify the actual RpcError with reset_code_for_error.
    match code {
        crate::error::StatusCode::Cancelled => reset_code::CANCELLED,
        crate::error::StatusCode::DeadlineExceeded => reset_code::DEADLINE_EXCEEDED,
        crate::error::StatusCode::ResourceExhausted => reset_code::REFUSED,
        crate::error::StatusCode::Unimplemented => reset_code::UNIMPLEMENTED,
        crate::error::StatusCode::Internal | crate::error::StatusCode::Unavailable => {
            reset_code::INTERNAL
        }
        _ => reset_code::PROTOCOL_ERROR,
    }
}

/// Convert an [`crate::error::RpcError`] into the transport reset error code used to cancel
/// or abort a stream.
pub fn reset_code_for_error(err: &crate::error::RpcError) -> u32 {
    use crate::error::StatusCode;
    match err.code() {
        StatusCode::Cancelled => reset_code::CANCELLED,
        StatusCode::DeadlineExceeded => reset_code::DEADLINE_EXCEEDED,
        StatusCode::ResourceExhausted => reset_code::REFUSED,
        StatusCode::Unimplemented => reset_code::UNIMPLEMENTED,
        StatusCode::Internal | StatusCode::Unavailable => reset_code::INTERNAL,
        // Unknown/application statuses are not stream-framing errors; when
        // used as an abort reason treat them as an internal failure.
        _ => reset_code::INTERNAL,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Origin, RpcError, StatusCode};

    #[test]
    fn proto_error_reset_codes_are_distinct_and_stable() {
        assert_eq!(
            ProtoError::TooLarge { len: 2, max: 1 }.reset_code(),
            reset_code::MESSAGE_TOO_LARGE
        );
        assert_eq!(
            ProtoError::PreambleTooLarge { len: 2, max: 1 }.reset_code(),
            reset_code::PROTOCOL_ERROR,
            "oversized PREAMBLE is a protocol error, not an oversized message"
        );
        assert_eq!(
            ProtoError::UnsupportedVersion(9).reset_code(),
            reset_code::UNIMPLEMENTED
        );
        assert_eq!(
            ProtoError::UnknownMode(200).reset_code(),
            reset_code::UNIMPLEMENTED
        );
        assert_eq!(
            ProtoError::UnsupportedVersion(9).to_string(),
            "unsupported protocol version 9"
        );
        assert_eq!(
            ProtoError::UnknownMode(200).to_string(),
            "unknown call mode 200"
        );
        assert_eq!(
            ProtoError::Truncated.reset_code(),
            reset_code::PROTOCOL_ERROR
        );
        assert_eq!(
            ProtoError::InvalidFlags(0x80).reset_code(),
            reset_code::PROTOCOL_ERROR
        );
    }

    #[test]
    fn reset_code_maps_errors_and_deprecated_status_helper_remains_compatible() {
        assert_eq!(
            reset_code_for_error(&RpcError::new(StatusCode::Cancelled, Origin::Local)),
            reset_code::CANCELLED
        );
        assert_eq!(
            reset_code_for_error(&RpcError::new(StatusCode::DeadlineExceeded, Origin::Local)),
            reset_code::DEADLINE_EXCEEDED
        );
        assert_eq!(
            reset_code_for_error(&RpcError::new(
                StatusCode::ResourceExhausted,
                Origin::Remote
            )),
            reset_code::REFUSED,
            "ResourceExhausted maps to REFUSED, not MESSAGE_TOO_LARGE"
        );
        assert_eq!(
            reset_code_for_error(&RpcError::new(StatusCode::Unimplemented, Origin::Remote)),
            reset_code::UNIMPLEMENTED
        );
        assert_eq!(
            reset_code_for_error(&RpcError::new(StatusCode::Internal, Origin::Remote)),
            reset_code::INTERNAL
        );
        assert_eq!(
            reset_code_for_error(&RpcError::new(StatusCode::Unavailable, Origin::Transport)),
            reset_code::INTERNAL
        );
        assert_eq!(
            reset_code_for_error(&RpcError::new(StatusCode::NotFound, Origin::Remote)),
            reset_code::INTERNAL
        );
        #[allow(deprecated)]
        {
            assert_eq!(
                reset_code_for_status(StatusCode::ResourceExhausted),
                reset_code::REFUSED
            );
            assert_eq!(
                reset_code_for_status(StatusCode::Cancelled),
                reset_code::CANCELLED
            );
            assert_eq!(
                reset_code_for_status(StatusCode::NotFound),
                reset_code::PROTOCOL_ERROR,
                "deprecated helper retains historical status mapping"
            );
        }
    }
}
