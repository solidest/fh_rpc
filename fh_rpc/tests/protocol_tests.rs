#![allow(clippy::field_reassign_with_default)]
macro_rules! timeout_test {
    ($(#[$meta:meta])* async fn $name:ident() $body:block) => {
        $(#[$meta])*
        async fn $name() {
            ::tokio::time::timeout(
                ::std::time::Duration::from_secs(30),
                async move $body,
            )
            .await
            .expect(concat!(stringify!($name), " timed out"));
        }
    };
}

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use fh_rpc::mux::frame::MAX_MUX_FRAME_PAYLOAD;
use fh_rpc::mux::{
    ConnectionPreface, MuxFrame, RejectReason, StreamKind, MUX_FRAME_HEADER_LEN, PREFACE_LEN,
};
#[allow(unused_imports)]
use fh_rpc::proto::{CallMode, FrameHeader, FrameType, FRAME_FLAG_COMPRESSED, PROTOCOL_VERSION};
use fh_rpc::{Server, ServerConfig, ServiceDescriptor, Status, StatusCode};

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
    ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256).encode()
}

async fn raw_handshake(addr: std::net::SocketAddr) -> TcpStream {
    raw_handshake_flags(addr, 0).await
}

async fn raw_handshake_flags(addr: std::net::SocketAddr, flags: u16) -> TcpStream {
    let mut stream = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
        .await
        .unwrap()
        .unwrap();
    let mut preface = valid_client_preface();
    preface[6..8].copy_from_slice(&flags.to_le_bytes());
    stream.write_all(&preface).await.unwrap();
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
        tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut payload))
            .await
            .ok()?
            .ok()?;
    }
    MuxFrame::decode_body(&header, &payload).ok()
}

async fn send_mux(stream: &mut TcpStream, frame: &MuxFrame) {
    let bytes = frame.encode().unwrap();
    stream.write_all(&bytes).await.unwrap();
}

async fn send_mux_batch(stream: &mut TcpStream, frames: &[MuxFrame]) {
    let mut bytes = Vec::new();
    for frame in frames {
        bytes.extend_from_slice(&frame.encode().unwrap());
    }
    stream.write_all(&bytes).await.unwrap();
}

async fn expect_closed(stream: &mut TcpStream) {
    let deadline = tokio::time::Instant::now()
        .checked_add(Duration::from_secs(2))
        .unwrap();
    let mut buf = [0u8; 64];
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            panic!("connection was not closed before deadline");
        }
        match tokio::time::timeout_at(deadline, stream.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => return,
            Ok(Ok(_)) => continue,
            Err(_) => panic!("connection was not closed before deadline"),
        }
    }
}

timeout_test! {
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
}

timeout_test! {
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
    // STREAM_DATA exceeding the advertised stream receive window closes the
    // connection as a protocol violation.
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
                data: bytes::Bytes::from(vec![0u8; 2048]),
            },
        )
        .await;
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
    // DATA after FIN triggers stream protocol reset (0x03). Send all three
    // frames in one write so they are processed in one reader batch, avoiding
    // scheduling-dependent stream retirement before the DATA frame.
    {
        let mut s = raw_handshake(addr).await;
        send_mux_batch(
            &mut s,
            &[
                MuxFrame::StreamOpen {
                    stream_id: 2,
                    kind: StreamKind::Bidi,
                },
                MuxFrame::StreamFin { stream_id: 2 },
                MuxFrame::StreamData {
                    stream_id: 2,
                    data: bytes::Bytes::from_static(b"late"),
                },
            ],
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
}

timeout_test! {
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
}

#[cfg_attr(
    not(any(feature = "compression-gzip", feature = "compression-zstd")),
    allow(dead_code)
)]
fn dispatch_len(
    _svc: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    call: fh_rpc::server::ServerCall,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), fh_rpc::RpcError> = async {
            let msg = call.recv_unary_message().await?;
            let len = msg.as_slice().len() as i64;
            call.send_message(&len).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn dispatch_add(
    _svc: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    call: fh_rpc::server::ServerCall,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), fh_rpc::RpcError> = async {
            let msg = call.recv_unary_message().await?;
            let req: i64 = fh_rpc::Decode::decode(msg.as_slice()).map_err(|e| {
                fh_rpc::RpcError::local_message(StatusCode::InvalidArgument, e.to_string())
            })?;
            call.send_message(&(req + 1)).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn encode_preamble(version: u16, mode: u8, call_id: u64, method: &str) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&version.to_le_bytes());
    payload.push(mode);
    payload.push(0x01); // HAS_METHOD
    payload.extend_from_slice(&call_id.to_le_bytes());
    payload.extend_from_slice(&u64::MAX.to_le_bytes());
    payload.extend_from_slice(&(method.len() as u16).to_le_bytes());
    payload.extend_from_slice(method.as_bytes());
    let header = FrameHeader {
        ty: FrameType::Preamble.as_u8(),
        flags: 0,
        len: payload.len() as u32,
    };
    let mut frame = header.encode().to_vec();
    frame.extend_from_slice(&payload);
    frame
}

async fn read_stream_status(stream: &mut TcpStream) -> Option<Status> {
    let mut buf: Vec<u8> = Vec::new();
    for _ in 0..16 {
        let frame = match tokio::time::timeout(Duration::from_secs(2), read_mux_frame(stream)).await
        {
            Ok(Some(f)) => f,
            _ => return None,
        };
        if let MuxFrame::StreamData { stream_id, data } = frame {
            if stream_id != 0 {
                buf.extend_from_slice(&data);
                while buf.len() >= 6 {
                    let header = FrameHeader::decode(&buf).ok()?;
                    let total = 6 + header.len as usize;
                    if buf.len() < total {
                        break;
                    }
                    let payload = buf[6..total].to_vec();
                    buf.drain(..total);
                    if header.ty == FrameType::Status.as_u8() {
                        return Status::decode(&payload, 64 * 1024).ok();
                    }
                }
            }
        }
    }
    None
}

async fn expect_stream_fin(stream: &mut TcpStream, stream_id: u64) {
    for _ in 0..32 {
        let frame = match tokio::time::timeout(Duration::from_secs(2), read_mux_frame(stream)).await
        {
            Ok(Some(f)) => f,
            _ => break,
        };
        match frame {
            MuxFrame::StreamFin { stream_id: id } if id == stream_id => return,
            MuxFrame::StreamData {
                stream_id: id,
                data,
            } if id == stream_id => {
                // Skip any remaining stream frames sharing the same delivery chunk.
                let mut buf: &[u8] = &data;
                while buf.len() >= 6 {
                    let Ok(h) = FrameHeader::decode(buf) else {
                        break;
                    };
                    let total = 6 + h.len as usize;
                    if buf.len() < total {
                        break;
                    }
                    buf = &buf[total..];
                }
            }
            _ => {}
        }
    }
    panic!("stream {stream_id} did not receive STREAM_FIN");
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preface_reject_flag_from_client_is_protocol_error() {
    let (server, addr) = bind_server(test_server_config()).await;
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut pref = valid_client_preface();
    pref[6..8].copy_from_slice(&1u16.to_le_bytes()); // REJECT flag
    pref[8..10].copy_from_slice(&1u16.to_le_bytes());
    pref[10..14].copy_from_slice(&(256u32 * 1024).to_le_bytes());
    pref[14..18].copy_from_slice(&(4u32 * 1024 * 1024).to_le_bytes());
    pref[18..22].copy_from_slice(&256u32.to_le_bytes());
    s.write_all(&pref).await.unwrap();
    let mut buf = [0u8; PREFACE_LEN];
    tokio::time::timeout(Duration::from_secs(2), s.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let reply = ConnectionPreface::decode(&buf).unwrap();
    assert!(reply.is_reject());
    assert_eq!(reply.reject_reason, RejectReason::ProtocolError.as_u16());
    server.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_preamble_version_mode_and_mode_mismatch() {
    let mut cfg = test_server_config();
    cfg.mux.stream_recv_window = 256 * 1024;
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), cfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    server
        .register_descriptor(
            ServiceDescriptor::new("TestSvc", std::sync::Arc::new(())).method(
                "add",
                fh_rpc::CallMode::Unary,
                dispatch_add,
            ),
        )
        .unwrap();

    // Unknown protocol version -> Unimplemented STATUS.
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
        let frame = encode_preamble(9, 0, 1, "TestSvc/add");
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from(frame),
            },
        )
        .await;
        let status = read_stream_status(&mut s).await.expect("status");
        assert_eq!(status.code, StatusCode::Unimplemented);
        expect_stream_fin(&mut s, 2).await;
    }
    // Unknown call mode -> Unimplemented STATUS.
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
        let frame = encode_preamble(PROTOCOL_VERSION, 9, 1, "TestSvc/add");
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from(frame),
            },
        )
        .await;
        let status = read_stream_status(&mut s).await.expect("status");
        assert_eq!(status.code, StatusCode::Unimplemented);
        expect_stream_fin(&mut s, 2).await;
    }
    // Declared mode does not match registered route -> InvalidArgument.
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Uni,
            },
        )
        .await;
        let frame = encode_preamble(PROTOCOL_VERSION, 1, 1, "TestSvc/add"); // ServerStream
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from(frame),
            },
        )
        .await;
        let status = read_stream_status(&mut s).await.expect("status");
        assert_eq!(status.code, StatusCode::InvalidArgument);
        // Mode mismatch is sent on the server-opened response stream (id 3).
        expect_stream_fin(&mut s, 3).await;
    }
    // Known mode on the wrong stream layout -> STREAM_RESET(PROTOCOL_ERROR).
    {
        let mut s = raw_handshake(addr).await;
        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Uni,
            },
        )
        .await;
        // Unary must use a Bidi stream, not Uni.
        let frame = encode_preamble(PROTOCOL_VERSION, 0, 1, "TestSvc/add");
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from(frame),
            },
        )
        .await;
        let reset = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match read_mux_frame(&mut s).await {
                    Some(MuxFrame::StreamReset {
                        stream_id: 2,
                        error_code,
                    }) => return Some(error_code),
                    Some(_) => {}
                    None => return None,
                }
            }
        })
        .await
        .expect("reset wait timed out");
        assert_eq!(reset, Some(fh_rpc::proto::reset_code::PROTOCOL_ERROR));
    }
    server.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn goaway_last_accepted_excludes_refused_streams() {
    let mut cfg = test_server_config();
    cfg.mux.max_incoming_streams = 1;
    let (server, addr) = bind_server(cfg).await;
    let mut s = raw_handshake(addr).await;
    send_mux_batch(
        &mut s,
        &[
            MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
            MuxFrame::StreamOpen {
                stream_id: 4,
                kind: StreamKind::Bidi,
            },
        ],
    )
    .await;
    // Stream 4 exceeds max_incoming_streams -> REFUSED (0x06).
    let frame = read_mux_frame(&mut s).await.expect("refused reset");
    assert_eq!(
        frame,
        MuxFrame::StreamReset {
            stream_id: 4,
            error_code: 0x06
        }
    );
    server.shutdown().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut goaway = None;
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(remaining, read_mux_frame(&mut s)).await {
            Ok(Some(MuxFrame::GoAway {
                last_accepted_stream_id,
            })) => {
                goaway = Some(last_accepted_stream_id);
                break;
            }
            Ok(Some(_)) => continue,
            Ok(None) | Err(_) => break,
        }
    }
    assert_eq!(goaway, Some(2), "GOAWAY must not include refused stream id");
}
}

#[cfg(feature = "compression-gzip")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_compressed_stream_is_rejected_without_panic() {
    use fh_rpc::mux::PREFACE_FLAG_COMPRESS_GZIP;
    use fh_rpc::{CompressionAlgorithm, CompressionConfig};

    async fn run(flags: u16, server_enabled: bool) -> Option<StatusCode> {
        let mut cfg = test_server_config();
        cfg.mux.compression = CompressionConfig {
            enabled: server_enabled,
            algorithm: CompressionAlgorithm::Gzip,
            threshold: 1,
        };
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), cfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        server
            .register_descriptor(
                fh_rpc::ServiceDescriptor::new(
                    "TestSvc",
                    std::sync::Arc::new(()),
                )
                .method("add", fh_rpc::CallMode::Unary, dispatch_add),
            )
            .unwrap();
        let mut s = raw_handshake_flags(addr, flags).await;
        let preamble = encode_preamble(PROTOCOL_VERSION, CallMode::Unary as u8, 1, "TestSvc/add");
        let corrupt = b"not a valid gzip payload".to_vec();
        let header = FrameHeader {
            ty: FrameType::Message.as_u8(),
            flags: FRAME_FLAG_COMPRESSED,
            len: corrupt.len() as u32,
        };
        let mut msg_frame = header.encode().to_vec();
        msg_frame.extend_from_slice(&corrupt);
        let mut stream_bytes = preamble;
        stream_bytes.extend_from_slice(&msg_frame);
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
                data: bytes::Bytes::from(stream_bytes),
            },
        )
        .await;
        send_mux(&mut s, &MuxFrame::StreamFin { stream_id: 2 }).await;
        let outcome = tokio::time::timeout(Duration::from_secs(2), async {
            let mut buf: Vec<u8> = Vec::new();
            loop {
                let frame = match read_mux_frame(&mut s).await {
                    Some(f) => f,
                    None => return StatusCode::Unavailable,
                };
                match frame {
                    MuxFrame::StreamData { stream_id: 2, data } => {
                        buf.extend_from_slice(&data);
                        while buf.len() >= 6 {
                            let header = match FrameHeader::decode(&buf) {
                                Ok(h) => h,
                                Err(_) => break,
                            };
                            let total = 6 + header.len as usize;
                            if buf.len() < total {
                                break;
                            }
                            let payload = buf[6..total].to_vec();
                            buf.drain(..total);
                            if header.ty == FrameType::Status.as_u8() {
                                if let Ok(status) = Status::decode(&payload, 64 * 1024) {
                                    return status.code;
                                }
                            }
                        }
                    }
                    MuxFrame::StreamReset { stream_id: 2, error_code } => {
                        return fh_rpc::RpcError::from_reset_code(error_code).code();
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap_or(StatusCode::DeadlineExceeded);
        server.shutdown().await;
        Some(outcome)
    }

    // Negotiated compression: malformed compressed payload -> Internal error.
    let negotiated = run(PREFACE_FLAG_COMPRESS_GZIP, true).await;
    assert_eq!(negotiated, Some(StatusCode::Internal));
    // Compressed flag without negotiation -> clear Internal error, no panic.
    let unnegotiated = run(0, true).await;
    assert_eq!(unnegotiated, Some(StatusCode::Internal));
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unopened_stream_id_below_initiator_base_is_protocol_error() {
    let (server, addr) = bind_server(test_server_config()).await;
    let mut s = raw_handshake(addr).await;
    // Server local stream IDs start at 3; ID 1 is illegal, not a retired ID.
    send_mux(
        &mut s,
        &MuxFrame::StreamData {
            stream_id: 1,
            data: bytes::Bytes::from_static(b"illegal"),
        },
    )
    .await;
    expect_closed(&mut s).await;
    server.shutdown().await;
}
}

#[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compressed_message_and_status_set_flag_and_shrink_wire() {
    use fh_rpc::mux::{PREFACE_FLAG_COMPRESS_GZIP, PREFACE_FLAG_COMPRESS_ZSTD};
    use fh_rpc::proto::FRAME_FLAG_COMPRESSED;
    use fh_rpc::{CompressionAlgorithm, CompressionConfig, RpcError};

    fn dispatch_big(
        _svc: std::sync::Arc<dyn std::any::Any + Send + Sync>,
        call: fh_rpc::server::ServerCall,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(async move {
            let big = "abcdefgh".repeat(3000);
            let res: Result<(), RpcError> = async {
                call.send_message(&big).await?;
                call.finish_ok().await
            }
            .await;
            if let Err(e) = res {
                let _ = call.finish_error(&e).await;
            }
        })
    }
    fn dispatch_err(
        _svc: std::sync::Arc<dyn std::any::Any + Send + Sync>,
        call: fh_rpc::server::ServerCall,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(async move {
            let err = RpcError::local_message(StatusCode::FailedPrecondition, "e".repeat(500));
            let _ = call.finish_error(&err).await;
        })
    }

    async fn run_case(
        alg: CompressionAlgorithm,
        flag: u16,
        route: &str,
        target_ty: u8,
        uncompressed_len: usize,
    ) {
        let mut cfg = test_server_config();
        cfg.mux.compression = CompressionConfig {
            enabled: true,
            algorithm: alg,
            threshold: 1,
        };
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), cfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        server
            .register_descriptor(
                fh_rpc::ServiceDescriptor::new("Comp", std::sync::Arc::new(()))
                    .method("big", fh_rpc::CallMode::Unary, dispatch_big)
                    .method("err", fh_rpc::CallMode::Unary, dispatch_err),
            )
            .unwrap();
        // Manual handshake so we can assert the server preface capability bit.
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut pref = ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256).encode();
        pref[6..8].copy_from_slice(&flag.to_le_bytes());
        s.write_all(&pref).await.unwrap();
        let mut buf = [0u8; PREFACE_LEN];
        s.read_exact(&mut buf).await.unwrap();
        let sp = ConnectionPreface::decode(&buf).unwrap();
        assert!(!sp.is_reject());
        assert_ne!(sp.flags & flag, 0, "server must advertise compression capability");

        send_mux(
            &mut s,
            &MuxFrame::StreamOpen {
                stream_id: 2,
                kind: StreamKind::Bidi,
            },
        )
        .await;
        let preamble = encode_preamble(PROTOCOL_VERSION, CallMode::Unary as u8, 1, route);
        let mut req_stream = preamble;
        // Empty MESSAGE frame; the dispatch does not read the request.
        req_stream.extend_from_slice(
            &FrameHeader {
                ty: FrameType::Message.as_u8(),
                flags: 0,
                len: 0,
            }
            .encode(),
        );
        send_mux(
            &mut s,
            &MuxFrame::StreamData {
                stream_id: 2,
                data: bytes::Bytes::from(req_stream),
            },
        )
        .await;
        send_mux(&mut s, &MuxFrame::StreamFin { stream_id: 2 }).await;

        let found = tokio::time::timeout(Duration::from_secs(3), async {
            let mut stream_bytes: Vec<u8> = Vec::new();
            loop {
                let frame = read_mux_frame(&mut s).await?;
                if let MuxFrame::StreamData { stream_id: 2, data } = frame {
                    stream_bytes.extend_from_slice(&data);
                }
                while stream_bytes.len() >= 6 {
                    let header = FrameHeader::decode(&stream_bytes).ok()?;
                    let total = 6 + header.len as usize;
                    if stream_bytes.len() < total {
                        break;
                    }
                    let payload = stream_bytes[6..total].to_vec();
                    stream_bytes.drain(..total);
                    if header.ty == target_ty {
                        return Some((header.flags, header.len as usize, payload.len()));
                    }
                }
            }
        })
        .await
        .expect("compressed response wait timed out");
        let (flags, len, payload_len) = found.expect("target stream frame not received");
        assert_ne!(flags & FRAME_FLAG_COMPRESSED, 0, "target frame must be compressed");
        assert_eq!(len, payload_len);
        assert!(
            len < uncompressed_len,
            "compressed payload {len} should be smaller than {uncompressed_len}"
        );
        server.shutdown().await;
    }

    #[cfg(feature = "compression-gzip")]
    {
        run_case(
            CompressionAlgorithm::Gzip,
            PREFACE_FLAG_COMPRESS_GZIP,
            "Comp/big",
            FrameType::Message.as_u8(),
            24_000,
        )
        .await;
        run_case(
            CompressionAlgorithm::Gzip,
            PREFACE_FLAG_COMPRESS_GZIP,
            "Comp/err",
            FrameType::Status.as_u8(),
            510,
        )
        .await;
    }
    #[cfg(feature = "compression-zstd")]
    {
        run_case(
            CompressionAlgorithm::Zstd,
            PREFACE_FLAG_COMPRESS_ZSTD,
            "Comp/big",
            FrameType::Message.as_u8(),
            24_000,
        )
        .await;
        run_case(
            CompressionAlgorithm::Zstd,
            PREFACE_FLAG_COMPRESS_ZSTD,
            "Comp/err",
            FrameType::Status.as_u8(),
            510,
        )
        .await;
    }
}
}

#[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_request_compression_and_server_decompression_end_to_end() {
    use fh_rpc::mux::{
        MuxFrameHeader, PREFACE_FLAG_COMPRESS_GZIP, PREFACE_FLAG_COMPRESS_ZSTD,
    };
    use fh_rpc::{
        Client, ClientConfig, CompressionAlgorithm, CompressionConfig, TransportMode,
    };

    #[cfg(feature = "compression-gzip")]
    let gzip_case = Some((CompressionAlgorithm::Gzip, PREFACE_FLAG_COMPRESS_GZIP));
    #[cfg(not(feature = "compression-gzip"))]
    let gzip_case = None;
    #[cfg(feature = "compression-zstd")]
    let zstd_case = Some((CompressionAlgorithm::Zstd, PREFACE_FLAG_COMPRESS_ZSTD));
    #[cfg(not(feature = "compression-zstd"))]
    let zstd_case = None;
    let cases: Vec<_> = [gzip_case, zstd_case].into_iter().flatten().collect();

    let big = "abcdefgh".repeat(4096);
    for (alg, flag) in cases {
        // 1. Wire assertion: a real client must set FRAME_FLAG_COMPRESSED on
        // the request MESSAGE frame once the raw peer advertises capability.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let big_len = big.len();
        let raw_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut cp = [0u8; PREFACE_LEN];
            sock.read_exact(&mut cp).await.unwrap();
            let cpre = ConnectionPreface::decode(&cp).unwrap();
            assert_ne!(cpre.flags & flag, 0, "client preface must advertise compression");
            let mut sp =
                ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256).encode();
            sp[6..8].copy_from_slice(&flag.to_le_bytes());
            sock.write_all(&sp).await.unwrap();
            let mut stream_bytes: Vec<u8> = Vec::new();
            let mut found = None;
            for _ in 0..64 {
                let mut hdr = [0u8; MUX_FRAME_HEADER_LEN];
                match tokio::time::timeout(Duration::from_secs(2), sock.read_exact(&mut hdr)).await {
                    Ok(Ok(_)) => {}
                    _ => break,
                }
                let header = MuxFrameHeader::decode(&hdr).unwrap();
                header.validate().unwrap();
                let mut payload = vec![0u8; header.payload_len as usize];
                if !payload.is_empty() {
                    sock.read_exact(&mut payload).await.unwrap();
                }
                if let Ok(MuxFrame::StreamData { data, .. }) =
                    MuxFrame::decode_body(&header, &payload)
                {
                    stream_bytes.extend_from_slice(&data);
                    while stream_bytes.len() >= 6 {
                        let h = FrameHeader::decode(&stream_bytes).unwrap();
                        let total = 6 + h.len as usize;
                        if stream_bytes.len() < total {
                            break;
                        }
                        if h.ty == FrameType::Message.as_u8() {
                            found = Some((h.flags, h.len as usize));
                            break;
                        }
                        stream_bytes.drain(..total);
                    }
                }
                if found.is_some() {
                    break;
                }
            }
            let _ = sock.shutdown().await;
            (found.expect("client did not send a request MESSAGE"), big_len)
        });

        let resolver = std::sync::Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("Comp", vec![addr]);
        let mut ccfg = ClientConfig::default();
        ccfg.transport_mode = TransportMode::Tcp;
        ccfg.mux.compression = CompressionConfig {
            enabled: true,
            algorithm: alg,
            threshold: 1,
        };
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await.unwrap();
        let handle = client.handle();
        let req_bytes = big.clone().into_bytes();
        let call = tokio::spawn(async move {
            handle
                .call_unary_bytes(
                    "Comp/len",
                    req_bytes,
                    fh_rpc::CallOptions::deadline(Duration::from_secs(3)),
                )
                .await
        });
        let ((flags, wire_len), orig_len) = tokio::time::timeout(Duration::from_secs(3), raw_task)
            .await
            .expect("raw peer timed out")
            .unwrap();
        assert_ne!(flags & FRAME_FLAG_COMPRESSED, 0, "request MESSAGE must be compressed");
        assert!(
            wire_len < orig_len,
            "compressed request payload {wire_len} should be smaller than {orig_len}"
        );
        let res = tokio::time::timeout(Duration::from_secs(3), call)
            .await
            .expect("client call hung after raw peer close")
            .unwrap();
        assert!(res.is_err());
        client.close().await;

        // 2. Real server/client roundtrip: server must decompress the real
        // client's compressed request and return its original length.
        let mut scfg = test_server_config();
        scfg.mux.compression = CompressionConfig {
            enabled: true,
            algorithm: alg,
            threshold: 1,
        };
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        server
            .register_descriptor(
                fh_rpc::ServiceDescriptor::new("Comp", std::sync::Arc::new(()))
                    .method("len", fh_rpc::CallMode::Unary, dispatch_len),
            )
            .unwrap();
        let resolver = std::sync::Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("Comp", vec![addr]);
        let mut ccfg = ClientConfig::default();
        ccfg.transport_mode = TransportMode::Tcp;
        ccfg.mux.compression = CompressionConfig {
            enabled: true,
            algorithm: alg,
            threshold: 1,
        };
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await.unwrap();
        let handle = client.handle();
        let resp = handle
            .call_unary_bytes(
                "Comp/len",
                big.clone().into_bytes(),
                fh_rpc::CallOptions::deadline(Duration::from_secs(3)),
            )
            .await
            .unwrap();
        let got: i64 = fh_rpc::Decode::decode(resp.as_slice()).unwrap();
        assert_eq!(got, big.len() as i64);
        client.close().await;
        server.shutdown().await;
    }
}
}
