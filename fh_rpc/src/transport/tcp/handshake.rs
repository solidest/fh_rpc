//! TCP connection preface handshake helpers (DESIGN 6.2.1).

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::config::{ClientConfig, ServerConfig};
use crate::error::{RpcError, StatusCode};
use crate::mux::{ConnectionPreface, RejectReason, PREFACE_LEN, PREFACE_MAGIC};
use crate::proto::PROTOCOL_VERSION;

use super::TcpConfig;

/// Handshake error.
#[derive(Debug, Clone)]
pub enum HandshakeError {
    /// Transport-level failure (EOF, timeout, bad magic/flags).
    Unavailable(String),
    /// Peer rejected the handshake; client-facing error mapping.
    Rejected(RpcError),
}

impl HandshakeError {
    pub fn to_rpc_error(&self) -> RpcError {
        match self {
            HandshakeError::Unavailable(msg) => {
                RpcError::new(StatusCode::Unavailable, crate::error::Origin::Transport)
                    .with_message(msg.clone())
            }
            HandshakeError::Rejected(e) => e.clone(),
        }
    }
}

/// Map a reject reason to the client-facing `RpcError` (DESIGN 6.2.1).
pub fn map_reject_reason(reason: u16) -> RpcError {
    match RejectReason::from_u16(reason) {
        Some(RejectReason::VersionUnsupported) => {
            RpcError::new(StatusCode::Unimplemented, crate::error::Origin::Transport)
                .with_message("peer rejected unsupported protocol version")
        }
        Some(RejectReason::InvalidParams) => {
            RpcError::new(StatusCode::Internal, crate::error::Origin::Remote)
                .with_message("peer rejected invalid connection parameters")
        }
        Some(RejectReason::ProtocolError) => {
            RpcError::new(StatusCode::Internal, crate::error::Origin::Remote)
                .with_message("peer reported a protocol error")
        }
        _ => RpcError::new(StatusCode::Unavailable, crate::error::Origin::Transport)
            .with_message("peer rejected connection with unknown reason"),
    }
}

/// Apply TCP socket options from configuration.
pub fn apply_tcp_config(stream: &TcpStream, cfg: &TcpConfig) -> std::io::Result<()> {
    stream.set_nodelay(cfg.no_delay)?;
    // Socket buffer sizes are configured on the socket before connect/accept
    // via TcpSocket when requested; best-effort setting is not exposed on
    // TcpStream, so callers apply them during socket creation.
    Ok(())
}

pub fn apply_socket_options(socket: &tokio::net::TcpSocket, cfg: &TcpConfig) {
    if let Some(size) = cfg.send_buffer_size {
        if let Ok(size) = u32::try_from(size) {
            let _ = socket.set_send_buffer_size(size);
        }
    }
    if let Some(size) = cfg.recv_buffer_size {
        if let Ok(size) = u32::try_from(size) {
            let _ = socket.set_recv_buffer_size(size);
        }
    }
    if cfg.no_delay {
        let _ = socket.set_nodelay(true);
    }
}

/// Build this side's client connection preface.
pub fn client_preface(cfg: &ClientConfig) -> ConnectionPreface {
    let mut preface = ConnectionPreface::new(
        PROTOCOL_VERSION,
        cfg.mux.stream_recv_window,
        cfg.mux.conn_recv_window,
        cfg.mux.max_incoming_streams,
    );
    preface.flags |= crate::mux::compression_flags_for(&cfg.mux.compression);
    preface
}

/// Build this side's server connection preface.
pub fn server_preface(cfg: &ServerConfig) -> ConnectionPreface {
    let mut preface = ConnectionPreface::new(
        PROTOCOL_VERSION,
        cfg.mux.stream_recv_window,
        cfg.mux.conn_recv_window,
        cfg.mux.max_incoming_streams,
    );
    preface.flags |= crate::mux::compression_flags_for(&cfg.mux.compression);
    preface
}

/// Validate an incoming peer preface against protocol rules and configured
/// bounds. Returns the reject reason to send on failure.
pub fn validate_peer_preface(preface: &ConnectionPreface) -> Result<(), RejectReason> {
    // REJECT is only legal in a server-to-client preface; a client must never
    // send it, and a non-reject preface must not claim a reject reason.
    if preface.is_reject() {
        return Err(RejectReason::ProtocolError);
    }
    if preface.proto_version != PROTOCOL_VERSION {
        return Err(RejectReason::VersionUnsupported);
    }
    if preface.initial_stream_window == 0
        || preface.initial_stream_window < crate::config::MIN_STREAM_WINDOW
        || preface.initial_stream_window > crate::config::MAX_STREAM_WINDOW
    {
        return Err(RejectReason::InvalidParams);
    }
    if preface.initial_conn_window < crate::config::MIN_CONN_WINDOW {
        return Err(RejectReason::InvalidParams);
    }
    if preface.max_incoming_streams == 0 || preface.max_incoming_streams > 65535 {
        return Err(RejectReason::InvalidParams);
    }
    Ok(())
}

/// Perform the client side of the TCP preface handshake.
pub async fn client_handshake(
    stream: &mut TcpStream,
    cfg: &ClientConfig,
    _peer_addr: SocketAddr,
) -> Result<ConnectionPreface, RpcError> {
    let preface = client_preface(cfg);
    let timeout = cfg.connect_timeout;
    let result = async {
        stream.write_all(&preface.encode()).await.map_err(|e| {
            HandshakeError::Unavailable(format!("failed to send preface: {e}")).to_rpc_error()
        })?;
        stream.flush().await.map_err(|e| {
            HandshakeError::Unavailable(format!("failed to flush preface: {e}")).to_rpc_error()
        })?;
        let mut buf = [0u8; PREFACE_LEN];
        stream.read_exact(&mut buf).await.map_err(|e| {
            HandshakeError::Unavailable(format!("failed to read server preface: {e}"))
                .to_rpc_error()
        })?;
        let peer = ConnectionPreface::decode(&buf).map_err(|e| {
            HandshakeError::Unavailable(format!("invalid server preface: {e}")).to_rpc_error()
        })?;
        if peer.is_reject() {
            return Err(map_reject_reason(peer.reject_reason));
        }
        if peer.proto_version != PROTOCOL_VERSION {
            return Err(
                RpcError::new(StatusCode::Unimplemented, crate::error::Origin::Transport)
                    .with_message(format!(
                        "server protocol version {} unsupported",
                        peer.proto_version
                    )),
            );
        }
        validate_peer_preface(&peer).map_err(|r| match r {
            RejectReason::VersionUnsupported => {
                RpcError::new(StatusCode::Unimplemented, crate::error::Origin::Transport)
            }
            _ => RpcError::new(StatusCode::Internal, crate::error::Origin::Transport),
        })?;
        Ok(peer)
    };
    let deadline = tokio::time::Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| {
            RpcError::unavailable().with_message("connection handshake timeout overflow")
        })?;
    match tokio::time::timeout_at(deadline, result).await {
        Ok(r) => r,
        Err(_) => Err(RpcError::timeout_unavailable()),
    }
}

/// Perform the server side preface handshake.
pub async fn server_handshake(
    stream: &mut TcpStream,
    cfg: &ServerConfig,
) -> Result<ConnectionPreface, RpcError> {
    let timeout = cfg.accept_timeout;
    let result = async {
        let mut buf = [0u8; PREFACE_LEN];
        stream.read_exact(&mut buf).await.map_err(|e| {
            RpcError::unavailable().with_message(format!("failed to read client preface: {e}"))
        })?;
        let peer = match ConnectionPreface::decode(&buf) {
            Ok(p) => p,
            Err(err) => {
                // Structural protocol errors are rejected with a protocol_error
                // preface before closing (DESIGN 6.2.1).
                let reply =
                    ConnectionPreface::reject(PROTOCOL_VERSION, RejectReason::ProtocolError);
                let _ = stream.write_all(&reply.encode()).await;
                let _ = stream.flush().await;
                return Err(
                    RpcError::unavailable().with_message(format!("invalid client preface: {err}"))
                );
            }
        };
        if let Err(reason) = validate_peer_preface(&peer) {
            let reply = ConnectionPreface::reject(PROTOCOL_VERSION, reason);
            let _ = stream.write_all(&reply.encode()).await;
            let _ = stream.flush().await;
            return Err(RpcError::unavailable()
                .with_message(format!("rejected client preface: {reason:?}")));
        }
        let own = server_preface(cfg);
        stream.write_all(&own.encode()).await.map_err(|e| {
            RpcError::unavailable().with_message(format!("failed to send server preface: {e}"))
        })?;
        stream.flush().await.map_err(|e| {
            RpcError::unavailable().with_message(format!("failed to flush server preface: {e}"))
        })?;
        Ok(peer)
    };
    let deadline = tokio::time::Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| {
            RpcError::unavailable().with_message("connection handshake timeout overflow")
        })?;
    match tokio::time::timeout_at(deadline, result).await {
        Ok(r) => r,
        Err(_) => Err(RpcError::unavailable().with_message("preface handshake timed out")),
    }
}

impl RpcError {
    fn timeout_unavailable() -> RpcError {
        RpcError::unavailable().with_message("connection handshake timed out")
    }
}

/// Read a raw 22-byte preface for tests.
pub async fn read_preface_raw(stream: &mut TcpStream) -> std::io::Result<[u8; PREFACE_LEN]> {
    let mut buf = [0u8; PREFACE_LEN];
    stream.read_exact(&mut buf).await?;
    Ok(buf)
}

pub fn magic_ok(buf: &[u8]) -> bool {
    buf.len() >= 4 && buf[0..4] == PREFACE_MAGIC
}

/// Validate configured windows against bounds (helpers for handshake tests).
pub fn window_config_valid(cfg: &crate::config::MuxConfig) -> bool {
    cfg.stream_recv_window >= crate::config::MIN_STREAM_WINDOW
        && cfg.stream_recv_window <= crate::config::MAX_STREAM_WINDOW
        && cfg.conn_recv_window >= crate::config::MIN_CONN_WINDOW
        && cfg.max_incoming_streams >= 1
        && cfg.max_incoming_streams <= 65535
        && cfg.max_mux_frame_payload >= 1
        && cfg.max_mux_frame_payload <= crate::config::MAX_MUX_PAYLOAD
        && !cfg.keepalive_timeout.is_zero()
}

/// Shared helper used by tests.
pub async fn async_sleep(_d: Duration) {}
