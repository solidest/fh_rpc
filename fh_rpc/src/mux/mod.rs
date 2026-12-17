//! TCP multiplexing layer: connection preface, frames, flow control and streams.

pub mod conn;
pub mod flow;
pub mod frame;
pub mod stream;

pub use conn::{incoming_stream_channel, MuxConnection, MuxStream};
pub use flow::{FlowError, RecvWindow, SendCredit};
pub use frame::{
    compression_flags_for, negotiated_compression, ConnectionPreface, MuxFrame, MuxFrameHeader,
    RejectReason, StreamKind, MAX_MUX_FRAME_PAYLOAD, MUX_FRAME_HEADER_LEN,
    PREFACE_FLAG_COMPRESSION_MASK, PREFACE_FLAG_COMPRESS_GZIP, PREFACE_FLAG_COMPRESS_ZSTD,
    PREFACE_FLAG_REJECT, PREFACE_LEN, PREFACE_MAGIC,
};

/// Error produced by multiplexing codecs and protocol validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MuxError {
    Truncated,
    BadMagic,
    InvalidFlags(u8),
    InvalidFlagsValue(u16),
    InvalidRejectReason(u16),
    UnknownFrameType(u8),
    InvalidKind(u8),
    InvalidStreamId,
    InvalidPayloadLength,
    PayloadTooLarge(usize),
    ZeroWindowUpdate,
    Protocol(&'static str),
}

impl std::fmt::Display for MuxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MuxError::Truncated => f.write_str("truncated multiplexing frame"),
            MuxError::BadMagic => f.write_str("bad connection preface magic"),
            MuxError::InvalidFlags(v) => write!(f, "invalid mux frame flags 0x{v:02x}"),
            MuxError::InvalidFlagsValue(v) => write!(f, "invalid preface flags 0x{v:04x}"),
            MuxError::InvalidRejectReason(v) => write!(f, "invalid reject reason {v}"),
            MuxError::UnknownFrameType(v) => write!(f, "unknown mux frame type 0x{v:02x}"),
            MuxError::InvalidKind(v) => write!(f, "invalid stream kind {v}"),
            MuxError::InvalidStreamId => f.write_str("invalid stream id"),
            MuxError::InvalidPayloadLength => f.write_str("invalid control frame payload length"),
            MuxError::PayloadTooLarge(n) => write!(f, "mux frame payload too large: {n}"),
            MuxError::ZeroWindowUpdate => f.write_str("WINDOW_UPDATE increment must be non-zero"),
            MuxError::Protocol(msg) => write!(f, "mux protocol error: {msg}"),
        }
    }
}

impl std::error::Error for MuxError {}

/// Default per-stream receive window (256 KiB).
pub const DEFAULT_STREAM_RECV_WINDOW: u32 = 256 * 1024;
/// Default connection-level receive window (4 MiB).
pub const DEFAULT_CONN_RECV_WINDOW: u32 = 4 * 1024 * 1024;
/// Default maximum incoming streams per connection.
pub const DEFAULT_MAX_INCOMING_STREAMS: u32 = 256;
/// Default maximum outbound MuxFrame payload (16 KiB).
pub const DEFAULT_MAX_MUX_FRAME_PAYLOAD: u32 = 16 * 1024;

impl Default for crate::config::MuxConfig {
    fn default() -> Self {
        crate::config::MuxConfig {
            stream_recv_window: DEFAULT_STREAM_RECV_WINDOW,
            conn_recv_window: DEFAULT_CONN_RECV_WINDOW,
            max_incoming_streams: DEFAULT_MAX_INCOMING_STREAMS,
            max_mux_frame_payload: DEFAULT_MAX_MUX_FRAME_PAYLOAD,
            keepalive_interval: None,
            keepalive_timeout: std::time::Duration::from_secs(10),
            write_timeout: None,
            compression: crate::config::CompressionConfig::default(),
        }
    }
}
