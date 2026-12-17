//! Status codes and the lightweight `RpcError` error model.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;

/// Wire- and API-level status codes, aligned with gRPC numeric values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum StatusCode {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}

impl StatusCode {
    /// Maps a raw wire value to a known status code.
    ///
    /// Unknown values map to [`StatusCode::Unknown`]; the raw value is retained
    /// separately by [`RpcError`].
    pub const fn from_u32(raw: u32) -> StatusCode {
        match raw {
            0 => StatusCode::Ok,
            1 => StatusCode::Cancelled,
            2 => StatusCode::Unknown,
            3 => StatusCode::InvalidArgument,
            4 => StatusCode::DeadlineExceeded,
            5 => StatusCode::NotFound,
            6 => StatusCode::AlreadyExists,
            7 => StatusCode::PermissionDenied,
            8 => StatusCode::ResourceExhausted,
            9 => StatusCode::FailedPrecondition,
            10 => StatusCode::Aborted,
            11 => StatusCode::OutOfRange,
            12 => StatusCode::Unimplemented,
            13 => StatusCode::Internal,
            14 => StatusCode::Unavailable,
            15 => StatusCode::DataLoss,
            16 => StatusCode::Unauthenticated,
            _ => StatusCode::Unknown,
        }
    }

    /// Numeric wire value of this status code.
    pub const fn as_u32(self) -> u32 {
        self as u32
    }

    /// True for `StatusCode::Ok`.
    pub const fn is_ok(self) -> bool {
        matches!(self, StatusCode::Ok)
    }

    /// Human-readable name of the status code.
    pub const fn name(self) -> &'static str {
        match self {
            StatusCode::Ok => "OK",
            StatusCode::Cancelled => "CANCELLED",
            StatusCode::Unknown => "UNKNOWN",
            StatusCode::InvalidArgument => "INVALID_ARGUMENT",
            StatusCode::DeadlineExceeded => "DEADLINE_EXCEEDED",
            StatusCode::NotFound => "NOT_FOUND",
            StatusCode::AlreadyExists => "ALREADY_EXISTS",
            StatusCode::PermissionDenied => "PERMISSION_DENIED",
            StatusCode::ResourceExhausted => "RESOURCE_EXHAUSTED",
            StatusCode::FailedPrecondition => "FAILED_PRECONDITION",
            StatusCode::Aborted => "ABORTED",
            StatusCode::OutOfRange => "OUT_OF_RANGE",
            StatusCode::Unimplemented => "UNIMPLEMENTED",
            StatusCode::Internal => "INTERNAL",
            StatusCode::Unavailable => "UNAVAILABLE",
            StatusCode::DataLoss => "DATA_LOSS",
            StatusCode::Unauthenticated => "UNAUTHENTICATED",
        }
    }
}

impl fmt::Display for StatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Origin of an [`RpcError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Call-layer error produced by the transport or remote session (timeouts,
    /// cancellation, resets, unavailable connections).
    Transport,
    /// Call-layer error produced locally (decoding failures, argument checks).
    Local,
    /// Application-layer status returned by the remote peer.
    Remote,
}

/// Lightweight, cheaply clonable RPC error.
///
/// Common call-layer errors carry no heap allocation. Optional remote messages
/// are held in an `Arc<str>` and optional application details in `Bytes`, so
/// cloning only bumps reference counts.
#[derive(Clone)]
pub struct RpcError {
    code: StatusCode,
    raw_code: u32,
    message: Option<Arc<str>>,
    detail: Option<Bytes>,
    origin: Origin,
    pre_send: bool,
}

// Compile-time size guard: the error stays compact on the hot path.
const _: () = {
    assert!(std::mem::size_of::<RpcError>() <= 64);
};

impl RpcError {
    /// Construct a call-layer error with no message or detail (no allocation).
    pub fn new(code: StatusCode, origin: Origin) -> Self {
        RpcError {
            code,
            raw_code: code.as_u32(),
            message: None,
            detail: None,
            origin,
            pre_send: false,
        }
    }

    /// Construct an error preserving an unknown wire status code.
    pub fn with_raw_code(raw_code: u32, origin: Origin) -> Self {
        RpcError {
            code: StatusCode::from_u32(raw_code),
            raw_code,
            message: None,
            detail: None,
            origin,
            pre_send: false,
        }
    }

    /// Attach a short message, if the string conversion succeeds without error.
    pub fn with_message(mut self, message: impl Into<Arc<str>>) -> Self {
        self.message = Some(message.into());
        self
    }

    /// Attach an application detail document (FhBin v2 bytes).
    pub fn with_detail(mut self, detail: impl Into<Bytes>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Construct a local error with a message.
    pub fn local_message(code: StatusCode, message: impl Into<Arc<str>>) -> Self {
        RpcError::new(code, Origin::Local).with_message(message)
    }

    /// Construct a transport error with a message.
    pub fn transport_message(code: StatusCode, message: impl Into<Arc<str>>) -> Self {
        RpcError::new(code, Origin::Transport).with_message(message)
    }

    /// Construct a remote application error.
    pub fn remote(raw_code: u32, message: Option<Arc<str>>, detail: Option<Bytes>) -> Self {
        RpcError {
            code: StatusCode::from_u32(raw_code),
            raw_code,
            message,
            detail,
            origin: Origin::Remote,
            pre_send: false,
        }
    }

    /// Convenience constructor for an application error with a message.
    pub fn status_with_message(code: StatusCode, message: impl Into<Arc<str>>) -> Self {
        RpcError::new(code, Origin::Remote).with_message(message)
    }

    /// Convenience constructor for an application error with detail bytes.
    pub fn status_with_detail(code: StatusCode, detail: impl Into<Bytes>) -> Self {
        RpcError::new(code, Origin::Remote).with_detail(detail)
    }

    /// Convenience: `DeadlineExceeded` (transport origin, no allocation).
    pub fn deadline_exceeded() -> Self {
        RpcError::new(StatusCode::DeadlineExceeded, Origin::Transport)
    }

    /// Convenience: `Cancelled` (transport origin, no allocation).
    pub fn cancelled() -> Self {
        RpcError::new(StatusCode::Cancelled, Origin::Transport)
    }

    /// Convenience: `Unavailable` (transport origin, no allocation).
    pub fn unavailable() -> Self {
        RpcError::new(StatusCode::Unavailable, Origin::Transport)
    }

    /// Convenience: `Internal` (local origin, no allocation).
    pub fn internal() -> Self {
        RpcError::new(StatusCode::Internal, Origin::Local)
    }

    /// Convenience: `ResourceExhausted` (transport origin, no allocation).
    pub fn resource_exhausted() -> Self {
        RpcError::new(StatusCode::ResourceExhausted, Origin::Transport)
    }

    /// Convenience: `Unimplemented` (transport origin, no allocation).
    pub fn unimplemented() -> Self {
        RpcError::new(StatusCode::Unimplemented, Origin::Transport)
    }

    /// Convenience: `InvalidArgument` (local origin, no allocation).
    pub fn invalid_argument() -> Self {
        RpcError::new(StatusCode::InvalidArgument, Origin::Local)
    }

    /// Status code (unknown wire codes mapped to `Unknown`).
    pub fn code(&self) -> StatusCode {
        self.code
    }

    /// Raw wire status code value.
    pub fn raw_code(&self) -> u32 {
        self.raw_code
    }

    /// Short reason text, if present.
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    /// True when the error originated from the remote application.
    pub fn is_remote(&self) -> bool {
        matches!(self.origin, Origin::Remote)
    }

    /// Origin of this error.
    pub fn origin(&self) -> Origin {
        self.origin
    }

    /// True when this error was produced before any request bytes could have
    /// been delivered to a remote handler (safe for wait_for_ready retries).
    #[doc(hidden)]
    pub fn is_pre_send(&self) -> bool {
        self.pre_send
    }

    pub(crate) fn mark_pre_send(mut self) -> Self {
        self.pre_send = true;
        self
    }

    /// Application detail bytes (FhBin v2 document), if present.
    pub fn detail_bytes(&self) -> Option<&Bytes> {
        self.detail.as_ref()
    }

    /// Zero-copy decode of the application detail into an fh_data document.
    pub fn detail(&self) -> Option<fh_data::Doc<'_>> {
        let bytes = self.detail.as_ref()?;
        fh_data::decode(bytes).ok()
    }

    /// Change the origin (used internally when translating local failures).
    pub fn with_origin(mut self, origin: Origin) -> Self {
        self.origin = origin;
        self
    }

    /// Map a stream reset error code (DESIGN 6.6) to an `RpcError`.
    pub fn from_reset_code(code: u32) -> Self {
        match code {
            0x00 | 0x01 => RpcError::new(StatusCode::Cancelled, Origin::Transport),
            0x02 => RpcError::new(StatusCode::DeadlineExceeded, Origin::Transport),
            0x03 => RpcError::new(StatusCode::Internal, Origin::Transport),
            0x04 => RpcError::new(StatusCode::ResourceExhausted, Origin::Transport),
            0x05 => RpcError::new(StatusCode::Internal, Origin::Transport),
            0x06 => RpcError::new(StatusCode::ResourceExhausted, Origin::Transport),
            0x07 => RpcError::new(StatusCode::Unimplemented, Origin::Transport),
            other => RpcError {
                code: StatusCode::Unknown,
                raw_code: other,
                message: None,
                detail: None,
                origin: Origin::Transport,
                pre_send: false,
            },
        }
    }
}

impl fmt::Debug for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcError")
            .field("code", &self.code)
            .field("raw_code", &self.raw_code)
            .field("message", &self.message)
            .field("detail_len", &self.detail.as_ref().map(|d| d.len()))
            .field("origin", &self.origin)
            .finish()
    }
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (code {})", self.code.name(), self.raw_code)?;
        if let Some(msg) = self.message.as_deref() {
            write!(f, ": {msg}")?;
        }
        Ok(())
    }
}

impl std::error::Error for RpcError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn size_guard() {
        assert!(std::mem::size_of::<RpcError>() <= 64);
    }

    #[test]
    fn status_code_mapping_roundtrip() {
        for code in [
            StatusCode::Ok,
            StatusCode::Cancelled,
            StatusCode::Unknown,
            StatusCode::InvalidArgument,
            StatusCode::DeadlineExceeded,
            StatusCode::NotFound,
            StatusCode::ResourceExhausted,
            StatusCode::Unimplemented,
            StatusCode::Internal,
            StatusCode::Unavailable,
        ] {
            assert_eq!(StatusCode::from_u32(code.as_u32()), code);
        }
        assert_eq!(StatusCode::from_u32(999), StatusCode::Unknown);
    }

    #[test]
    fn unknown_wire_code_is_preserved() {
        let err = RpcError::with_raw_code(77, Origin::Remote);
        assert_eq!(err.code(), StatusCode::Unknown);
        assert_eq!(err.raw_code(), 77);
        assert!(err.is_remote());
    }

    #[test]
    fn reset_code_mapping() {
        assert_eq!(
            RpcError::from_reset_code(0x00).code(),
            StatusCode::Cancelled
        );
        assert_eq!(
            RpcError::from_reset_code(0x01).code(),
            StatusCode::Cancelled
        );
        assert_eq!(
            RpcError::from_reset_code(0x02).code(),
            StatusCode::DeadlineExceeded
        );
        assert_eq!(RpcError::from_reset_code(0x03).code(), StatusCode::Internal);
        assert_eq!(
            RpcError::from_reset_code(0x04).code(),
            StatusCode::ResourceExhausted
        );
        assert_eq!(RpcError::from_reset_code(0x05).code(), StatusCode::Internal);
        assert_eq!(
            RpcError::from_reset_code(0x06).code(),
            StatusCode::ResourceExhausted
        );
        assert_eq!(
            RpcError::from_reset_code(0x07).code(),
            StatusCode::Unimplemented
        );
        // Unknown reset codes must map to Unknown (not gRPC status value 12)
        // while preserving the raw wire code.
        let unknown = RpcError::from_reset_code(0x0C);
        assert_eq!(unknown.code(), StatusCode::Unknown);
        assert_eq!(unknown.raw_code(), 0x0C);
        let unknown2 = RpcError::from_reset_code(0xDEAD_BEEF);
        assert_eq!(unknown2.code(), StatusCode::Unknown);
        assert_eq!(unknown2.raw_code(), 0xDEAD_BEEF);
    }

    #[test]
    fn detail_roundtrip() {
        let mut builder = fh_data::DocBuilder::new();
        builder.begin_object().unwrap();
        builder.key(b"code").unwrap();
        builder.int(42).unwrap();
        builder.end_object().unwrap();
        let doc = builder.finish().unwrap();
        let bytes = doc.encode_fhbin().unwrap();
        let err = RpcError::new(StatusCode::NotFound, Origin::Remote).with_detail(bytes);
        let restored = err.detail().expect("detail decodes");
        assert_eq!(restored.get_path("code").and_then(|n| n.as_i64()), Some(42));
    }

    #[test]
    fn all_grpc_standard_codes_roundtrip() {
        let all = [
            (0, StatusCode::Ok, "OK"),
            (1, StatusCode::Cancelled, "CANCELLED"),
            (2, StatusCode::Unknown, "UNKNOWN"),
            (3, StatusCode::InvalidArgument, "INVALID_ARGUMENT"),
            (4, StatusCode::DeadlineExceeded, "DEADLINE_EXCEEDED"),
            (5, StatusCode::NotFound, "NOT_FOUND"),
            (6, StatusCode::AlreadyExists, "ALREADY_EXISTS"),
            (7, StatusCode::PermissionDenied, "PERMISSION_DENIED"),
            (8, StatusCode::ResourceExhausted, "RESOURCE_EXHAUSTED"),
            (9, StatusCode::FailedPrecondition, "FAILED_PRECONDITION"),
            (10, StatusCode::Aborted, "ABORTED"),
            (11, StatusCode::OutOfRange, "OUT_OF_RANGE"),
            (12, StatusCode::Unimplemented, "UNIMPLEMENTED"),
            (13, StatusCode::Internal, "INTERNAL"),
            (14, StatusCode::Unavailable, "UNAVAILABLE"),
            (15, StatusCode::DataLoss, "DATA_LOSS"),
            (16, StatusCode::Unauthenticated, "UNAUTHENTICATED"),
        ];
        for (raw, code, name) in all {
            assert_eq!(StatusCode::from_u32(raw), code);
            assert_eq!(code.as_u32(), raw);
            assert_eq!(code.name(), name);
            let err = RpcError::new(code, Origin::Remote);
            assert_eq!(err.code(), code);
            assert_eq!(err.raw_code(), raw);
        }
        for raw in [17u32, 99, u32::MAX] {
            let code = StatusCode::from_u32(raw);
            assert_eq!(code, StatusCode::Unknown);
            assert_eq!(RpcError::with_raw_code(raw, Origin::Remote).raw_code(), raw);
        }
    }
}
