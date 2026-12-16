#![allow(clippy::field_reassign_with_default)]
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use fh_rpc::mux::frame::MAX_MUX_FRAME_PAYLOAD;
use fh_rpc::mux::{
    ConnectionPreface, MuxFrame, RejectReason, StreamKind, MUX_FRAME_HEADER_LEN, PREFACE_LEN,
};
use fh_rpc::proto::PROTOCOL_VERSION;
use fh_rpc::{Server, ServerConfig};

fn test_server_config() -> ServerConfig {
    let mut cfg = ServerConfig::default();
    cfg.ipc.enabled = false;
    cfg
}

async fn bind_server(cfg: ServerConfig) -> (Server, std::net::SocketAddr) {
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), cfg)
        .await
        .expect("bind");
    let addr = server.local_addr();
    (server, addr)
}

fn valid_client_preface() -> [u8; PREFACE_LEN] {
    ConnectionPreface::new(1, 256 * 1024, 4 * 1024 * 1024, 256).encode()
}

async fn raw_handshake(addr: std::net::SocketAddr) -> TcpStream {
    let mut stream = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
        .await
        .unwrap()
        .unwrap();
    stream.write_all(&valid_client_preface()).await.unwrap();
    let mut buf = [0u8; PREFACE_LEN];
    tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let sp = ConnectionPreface::decode(&buf).unwrap();
    assert_eq!(sp.proto_version, PROTOCOL_VERSION);
    assert!(!sp.is_reject());
    stream
}

async fn read_mux_frame(stream: &mut TcpStream) -> Option<MuxFrame> {
    let mut hdr = [0u8; MUX_FRAME_HEADER_LEN];
    if tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut hdr))
        .await
        .ok()?
        .is_err()
    {
        return None;
    }
    let header = fh_rpc::mux::MuxFrameHeader::decode(&hdr).ok()?;
    header.validate().ok()?;
    let mut payload = vec![0u8; header.payload_len as usize];
    if !payload.is_empty() {
        stream.read_exact(&mut payload).await.ok()?;
    }
    MuxFrame::decode_body(&header, &payload).ok()
}

async fn send_mux(stream: &mut TcpStream, frame: &MuxFrame) {
    let bytes = frame.encode().unwrap();
    stream.write_all(&bytes).await.unwrap();
}

async fn expect_closed(stream: &mut TcpStream) {
    let mut b = [0u8; 1];
    let res = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut b)).await;
    match res {
        Ok(Ok(0)) | Ok(Err(_)) => {}
        Ok(Ok(_)) => {
            // Drain until EOF (e.g. GOAWAY may precede close).
            let mut buf = [0u8; 64];
            loop {
                match tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await {
                    Ok(Ok(0)) | Ok(Err(_)) => break,
                    Ok(Ok(_)) => continue,
                    Err(_) => break,
                }
            }
        }
        Err(_) => panic!("connection was not closed"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preface_reject_reasons() {
    let (server, addr) = bind_server(test_server_config()).await;

    // Unsupported protocol version -> REJECT(version_unsupported)
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut pref = valid_client_preface();
        pref[4..6].copy_from_slice(&9u16.to_le_bytes());
        s.write_all(&pref).await.unwrap();
        let mut buf = [0u8; PREFACE_LEN];
        s.read_exact(&mut buf).await.unwrap();
        let reply = ConnectionPreface::decode(&buf).unwrap();
        assert!(reply.is_reject());
        assert_eq!(
            reply.reject_reason,
            RejectReason::VersionUnsupported.as_u16()
        );
    }
    // Invalid parameters (zero stream window) -> REJECT(invalid_params)
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut pref = valid_client_preface();
        pref[10..14].copy_from_slice(&0u32.to_le_bytes());
        s.write_all(&pref).await.unwrap();
        let mut buf = [0u8; PREFACE_LEN];
        s.read_exact(&mut buf).await.unwrap();
        let reply = ConnectionPreface::decode(&buf).unwrap();
        assert!(reply.is_reject());
        assert_eq!(reply.reject_reason, RejectReason::InvalidParams.as_u16());
    }
    // Bad magic -> REJECT(protocol_error)
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut pref = valid_client_preface();
        pref[0] = b'X';
        s.write_all(&pref).await.unwrap();
        let mut buf = [0u8; PREFACE_LEN];
        let res = tokio::time::timeout(Duration::from_secs(1), s.read_exact(&mut buf)).await;
        assert!(res.is_ok(), "expected reject reply");
        let reply = ConnectionPreface::decode(&buf).unwrap();
        assert!(reply.is_reject());
        assert_eq!(reply.reject_reason, RejectReason::ProtocolError.as_u16());
    }
    // Reason mapping to client errors
    assert_eq!(
        fh_rpc::transport::tcp::handshake::map_reject_reason(1).code(),
        fh_rpc::StatusCode::Unimplemented
    );
    assert_eq!(
        fh_rpc::transport::tcp::handshake::map_reject_reason(2).code(),
        fh_rpc::StatusCode::Internal
    );
    assert_eq!(
        fh_rpc::transport::tcp::handshake::map_reject_reason(3).code(),
        fh_rpc::StatusCode::Internal
    );
    assert_eq!(
        fh_rpc::transport::tcp::handshake::map_reject_reason(9).code(),
        fh_rpc::StatusCode::Unavailable
    );

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mux_protocol_violations() {
    let mut cfg = test_server_config();
    cfg.mux.stream_recv_window = 1024;
    cfg.mux.max_mux_frame_payload = 16 * 1024;
    let (server, addr) = bind_server(cfg).await;

    // Unknown frame type closes connection.
    {
        let mut s = raw_handshake(addr).await;
        let mut hdr = [0u8; 14];
        hdr[0] = 0x55;
        s.write_all(&hdr).await.unwrap();
        expect_closed(&mut s).await;
    }
    // Non-zero flags closes connection.
    {
        let mut s = raw_handshake(addr).await;
        let mut hdr = [0u8; 14];
        hdr[0] = 0x06; // PING
        hdr[1] = 0x01;
        s.write_all(&hdr).await.unwrap();
        expect_closed(&mut s).await;
    }
    // Oversized advertising payload closes connection without allocation.
    {
        let mut s = raw_handshake(addr).await;
        let mut hdr = [0u8; 14];
        hdr[0] = 0x01; // STREAM_DATA
        hdr[2..10].copy_from_slice(&2u64.to_le_bytes());
        hdr[10..14].copy_from_slice(&((MAX_MUX_FRAME_PAYLOAD as u32) + 1).to_le_bytes());
        s.write_all(&hdr).await.unwrap();
        expect_closed(&mut s).await;
    }
    // DATA on unopened stream closes connection.
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from_static(b"x"),
            },
        )
        .await;
        expect_closed(&mut s).await;
    }
    // Non-monotonic / duplicate stream id closes connection.
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        expect_closed(&mut s).await;
    }
    // Wrong parity stream id closes connection.
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 3,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        expect_closed(&mut s).await;
    }
    // Data exceeding the stream receive window closes the connection.
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from(vec![0u8; 1500]),
            },
        )
        .await;
        expect_closed(&mut s).await;
    }
    // PING gets PONG.
    {
        let mut s = raw_handshake(addr).await;
        send_mux(&mut s, &MuxFrame::Ping).await;
        let frame = read_mux_frame(&mut s).await.expect("pong");
        assert_eq!(frame, MuxFrame::Pong);
    }
    // DATA after FIN triggers stream protocol reset (0x03).
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        send_mux(&mut s, &MuxFrame::StreamFin { stream_id: 2 }).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from_static(b"late"),
            },
        )
        .await;
        let frame = read_mux_frame(&mut s).await.expect("reset frame");
        assert_eq!(
            frame,
            MuxFrame::StreamReset {
                stream_id: 2,
                error_code: 0x03
            }
        );
    }
    // Late DATA on a reset stream returns WINDOW_UPDATE(0) credit.
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        send_mux(
            &mut s,
            &MuxFrame::StreamReset {
                stream_id: 2,
                error_code: 0x01,
            },
        )
        .await;
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from(vec![0u8; 32]),
            },
        )
        .await;
        let frame = read_mux_frame(&mut s).await.expect("window update");
        assert_eq!(
            frame,
            MuxFrame::WindowUpdate {
                stream_id: 0,
                increment: 32
            }
        );
    }
    // Exceeding max_incoming_streams returns REFUSED (0x06).
    {
        let mut cfg2 = test_server_config();
        cfg2.mux.max_incoming_streams = 1;
        let (server2, addr2) = bind_server(cfg2).await;
        let mut s = raw_handshake(addr2).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 4,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        let frame = read_mux_frame(&mut s).await.expect("refused");
        assert_eq!(
            frame,
            MuxFrame::StreamReset {
                stream_id: 4,
                error_code: 0x06
            }
        );
        server2.shutdown().await;
    }
    // Invalid WINDOW_UPDATE increment 0 closes connection.
    {
        let mut s = raw_handshake(addr).await;
        let mut bytes = MuxFrame::WindowUpdate {
            stream_id: 0,
            increment: 1,
        }
        .encode()
        .unwrap();
        bytes[14..18].copy_from_slice(&0u32.to_le_bytes());
        s.write_all(&bytes).await.unwrap();
        expect_closed(&mut s).await;
    }

    server.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keepalive_timeout_closes_unresponsive_peer() {
    let mut cfg = test_server_config();
    cfg.mux.keepalive_interval = Some(Duration::from_millis(20));
    cfg.mux.keepalive_timeout = Duration::from_millis(60);
    let (server, addr) = bind_server(cfg).await;
    let mut s = raw_handshake(addr).await;
    let mut saw_ping = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            panic!("server did not close unresponsive keepalive peer");
        }
        match tokio::time::timeout(remaining, read_mux_frame(&mut s)).await {
            Ok(Some(MuxFrame::Ping)) => saw_ping = true,
            Ok(Some(_)) => continue,
            Ok(None) => break,
            Err(_) => panic!("keepalive close timed out"),
        }
    }
    assert!(saw_ping, "expected at least one PING before timeout close");
    server.shutdown().await;
}
