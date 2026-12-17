use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use fh_rpc::message::{encode_message, Decode};
use fh_rpc::proto::CallMode;
use fh_rpc::server::ServerCall;
use fh_rpc::{
    CallOptions, Client, ClientConfig, Frame, RequestStream, ResponseSink, RpcError, Server,
    ServerConfig, TransportMode,
};

static NS_COUNTER: AtomicU64 = AtomicU64::new(1);

fn decode_string(msg: fh_rpc::message::Message) -> Result<String, RpcError> {
    let bytes = msg.as_slice().to_vec();
    <String as Decode>::decode(&bytes)
        .map_err(|e| RpcError::invalid_argument().with_message(format!("{e}")))
}

fn dispatch_echo(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let msg = call.recv_unary_message().await?;
            let req = decode_string(msg)?;
            call.send_message(&req).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

struct BenchService {
    preencoded_1k: Vec<Bytes>,
    preencoded_4k: Vec<Bytes>,
}

fn make_frame_1k(payload: &[u8], max: usize) -> Bytes {
    let encoded = encode_message(payload, max).unwrap();
    Bytes::from(Frame::message(Bytes::from(encoded)).encode().unwrap())
}

fn dispatch_stream(
    svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let msg = call
                .recv_message()
                .await?
                .ok_or_else(|| RpcError::invalid_argument().with_message("missing request"))?;
            let spec = decode_string(msg)?;
            let mut parts = spec.split(',');
            let count: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
            let size: usize = parts.next().unwrap_or("1024").parse().unwrap_or(1024);
            let mode = parts.next().unwrap_or("");
            let tx = ResponseSink::<Vec<u8>>::new(call.clone());
            let payload = vec![0u8; size];
            if mode == "batch" {
                let msgs: Vec<Vec<u8>> = (0..count).map(|_| payload.clone()).collect();
                tx.send_batch(msgs).await?;
            } else if mode == "encoded" {
                let state = svc.downcast_ref::<BenchService>().unwrap();
                let frames = if size == 4096 {
                    &state.preencoded_4k
                } else {
                    &state.preencoded_1k
                };
                tx.send_encoded_batch(&frames[..count.min(frames.len())])
                    .await?;
            } else {
                for _ in 0..count {
                    tx.send(payload.clone()).await?;
                }
            }
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn dispatch_upload(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let mut stream = RequestStream::<Vec<u8>>::new(call.clone());
            let mut total = 0usize;
            while let Some(msg) = stream.next().await {
                total += msg?.len();
            }
            call.send_message(&(total as i64)).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

async fn start_pair(ipc: bool) -> (Server, Client, fh_rpc::ClientHandle, String) {
    let ns = format!(
        "bench_{}_{}",
        std::process::id(),
        NS_COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let mut scfg = ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    scfg.ipc.enabled = ipc;
    let max = scfg.max_message_size;
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    let svc: Arc<dyn Any + Send + Sync> = Arc::new(BenchService {
        preencoded_1k: (0..32)
            .map(|_| make_frame_1k(&vec![0u8; 1024], max))
            .collect(),
        preencoded_4k: (0..8)
            .map(|_| make_frame_1k(&vec![0u8; 4096], max))
            .collect(),
    });
    server
        .register_descriptor(
            fh_rpc::ServiceDescriptor::new("Bench", Arc::clone(&svc))
                .method("echo", CallMode::Unary, dispatch_echo)
                .method("stream", CallMode::ServerStream, dispatch_stream)
                .method("upload", CallMode::ClientStream, dispatch_upload),
        )
        .unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Bench", vec![addr]);
    let mut ccfg = ClientConfig::default();
    ccfg.ipc.namespace = ns.clone();
    ccfg.transport_mode = if ipc {
        TransportMode::Ipc
    } else {
        TransportMode::Tcp
    };
    ccfg.resolver = resolver;
    ccfg.connect_timeout = Duration::from_secs(5);
    let client = Client::new(ccfg).await.unwrap();
    let handle = client.handle();
    (server, client, handle, ns)
}

fn bench_unary(c: &mut Criterion) {
    for &ipc in &[false, true] {
        #[cfg(not(feature = "ipc"))]
        if ipc {
            continue;
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let (server, client, handle, _ns) = rt.block_on(async { start_pair(ipc).await });
        let req = handle.encode_request(&"hello".to_string()).unwrap();
        let label = if ipc { "ipc" } else { "tcp" };
        let mut group = c.benchmark_group(format!("unary_{label}"));
        group.throughput(Throughput::Elements(1));
        group.bench_function("echo_small_message", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    handle
                        .call_unary_bytes("Bench/echo", req.clone(), opts)
                        .await
                        .unwrap()
                })
            });
        });
        // Concurrent in-flight calls on the same connection/channel.
        group.throughput(Throughput::Elements(32));
        group.bench_function("echo_small_message_32_concurrent", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let mut set = tokio::task::JoinSet::new();
                    for _ in 0..32 {
                        let h = handle.clone();
                        let req = req.clone();
                        set.spawn(async move {
                            let opts = CallOptions::deadline(Duration::from_secs(5));
                            h.call_unary_bytes("Bench/echo", req, opts).await
                        });
                    }
                    while let Some(res) = set.join_next().await {
                        res.unwrap().unwrap();
                    }
                })
            });
        });
        group.finish();
        rt.block_on(async {
            client.close().await;
            server.shutdown().await;
        });
    }
}

fn bench_streaming(c: &mut Criterion) {
    for &ipc in &[false, true] {
        #[cfg(not(feature = "ipc"))]
        if ipc {
            continue;
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let (server, client, handle, _ns) = rt.block_on(async { start_pair(ipc).await });
        let req = handle.encode_request(&"32".to_string()).unwrap();
        let label = if ipc { "ipc" } else { "tcp" };
        let mut group = c.benchmark_group(format!("stream_{label}"));
        group.throughput(Throughput::Bytes(32 * 1024));
        group.bench_function("server_stream_32x1k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut stream = handle
                        .start_server_stream::<Vec<u8>>("Bench/stream", req.clone(), opts)
                        .await
                        .unwrap();
                    let mut count = 0usize;
                    while let Some(m) = stream.message().await {
                        let m = m.unwrap();
                        count += m.len();
                    }
                    assert_eq!(count, 32 * 1024);
                })
            });
        });

        let req_batch = handle.encode_request(&"32,1024,batch".to_string()).unwrap();
        group.throughput(Throughput::Bytes(32 * 1024));
        group.bench_function("server_stream_batch_32x1k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut stream = handle
                        .start_server_stream::<Vec<u8>>("Bench/stream", req_batch.clone(), opts)
                        .await
                        .unwrap();
                    let mut count = 0usize;
                    while let Some(m) = stream.message().await {
                        let m = m.unwrap();
                        count += m.len();
                    }
                    assert_eq!(count, 32 * 1024);
                })
            });
        });

        let req_encoded = handle
            .encode_request(&"32,1024,encoded".to_string())
            .unwrap();
        group.throughput(Throughput::Bytes(32 * 1024));
        group.bench_function("server_stream_encoded_batch_32x1k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut stream = handle
                        .start_server_stream::<Vec<u8>>("Bench/stream", req_encoded.clone(), opts)
                        .await
                        .unwrap();
                    let mut count = 0usize;
                    while let Some(m) = stream.message().await {
                        let m = m.unwrap();
                        count += m.len();
                    }
                    assert_eq!(count, 32 * 1024);
                })
            });
        });

        let req_large = handle.encode_request(&"8,16384".to_string()).unwrap();
        group.throughput(Throughput::Bytes(8 * 16 * 1024));
        group.bench_function("server_stream_8x16k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut stream = handle
                        .start_server_stream::<Vec<u8>>("Bench/stream", req_large.clone(), opts)
                        .await
                        .unwrap();
                    let mut count = 0usize;
                    while let Some(m) = stream.message().await {
                        let m = m.unwrap();
                        count += m.len();
                    }
                    assert_eq!(count, 8 * 16 * 1024);
                })
            });
        });

        let req_clients = handle.encode_request(&"4".to_string()).unwrap();
        group.throughput(Throughput::Bytes(32 * 1024));
        group.bench_function("client_stream_8x4k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut call = handle
                        .start_client_stream::<i64>("Bench/upload", opts)
                        .await
                        .unwrap();
                    let payload = vec![7u8; 4096];
                    for _ in 0..8 {
                        call.send(payload.clone()).await.unwrap();
                    }
                    let total = call.finish().await.unwrap();
                    assert_eq!(total, 8 * 4096);
                })
            });
        });

        group.throughput(Throughput::Bytes(8 * 4096));
        group.bench_function("client_stream_batch_8x4k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut call = handle
                        .start_client_stream::<i64>("Bench/upload", opts)
                        .await
                        .unwrap();
                    let payload = vec![7u8; 4096];
                    let msgs: Vec<Vec<u8>> = (0..8).map(|_| payload.clone()).collect();
                    call.send_batch(msgs).await.unwrap();
                    let total = call.finish().await.unwrap();
                    assert_eq!(total, 8 * 4096);
                })
            });
        });

        let max = ClientConfig::default().max_message_size;
        let encoded_frames: Vec<Bytes> = (0..8)
            .map(|_| make_frame_1k(&vec![7u8; 4096], max))
            .collect();
        group.throughput(Throughput::Bytes(8 * 4096));
        group.bench_function("client_stream_encoded_batch_8x4k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut call = handle
                        .start_client_stream::<i64>("Bench/upload", opts)
                        .await
                        .unwrap();
                    call.send_encoded_batch(&encoded_frames).await.unwrap();
                    let total = call.finish().await.unwrap();
                    assert_eq!(total, 8 * 4096);
                })
            });
        });

        group.throughput(Throughput::Bytes(8 * 64 * 1024));
        group.bench_function("client_stream_8x64k", |b| {
            b.iter(|| {
                rt.block_on(async {
                    let opts = CallOptions::deadline(Duration::from_secs(5));
                    let mut call = handle
                        .start_client_stream::<i64>("Bench/upload", opts)
                        .await
                        .unwrap();
                    let payload = vec![7u8; 64 * 1024];
                    for _ in 0..8 {
                        call.send(payload.clone()).await.unwrap();
                    }
                    let total = call.finish().await.unwrap();
                    assert_eq!(total, 8 * 64 * 1024);
                })
            });
        });
        let _ = req_clients;
        group.finish();
        rt.block_on(async {
            client.close().await;
            server.shutdown().await;
        });
    }
}

fn bench_codec(c: &mut Criterion) {
    let mut b = fh_data::DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"sensor").unwrap();
    b.str("sensor-1").unwrap();
    b.key(b"values").unwrap();
    b.begin_array().unwrap();
    for i in 0..8 {
        b.int(i).unwrap();
    }
    b.end_array().unwrap();
    b.end_object().unwrap();
    let doc = b.finish().unwrap();
    let encoded = doc.encode_fhbin().unwrap();

    let mut group = c.benchmark_group("codec");
    group.bench_function("fhbin_encode", |bencher| {
        bencher.iter(|| {
            let mut out = Vec::with_capacity(encoded.len());
            doc.encode_fhbin_into(&mut out).unwrap();
            out
        });
    });
    group.bench_function("fhbin_decode", |bencher| {
        bencher.iter(|| {
            let d = fh_data::decode(&encoded).unwrap();
            std::hint::black_box(d.node_count())
        });
    });
    // Actual RPC message encode/decode paths (PRD 6.1 overhead vs fh_data).
    let encoded_bytes = Bytes::from(encoded.clone());
    group.bench_function("rpc_encode", |bencher| {
        bencher.iter(|| {
            let out = encode_message(&doc, 64 * 1024 * 1024).unwrap();
            std::hint::black_box(out)
        });
    });
    group.bench_function("rpc_decode", |bencher| {
        bencher.iter(|| {
            let payload = fh_rpc::message::OwnedPayload::from_bytes(encoded_bytes.clone());
            let d: fh_rpc::DocBuf = fh_rpc::message::decode_owned_message(payload).unwrap();
            std::hint::black_box(d.as_bytes().len())
        });
    });
    group.finish();
}

criterion_group!(benches, bench_unary, bench_streaming, bench_codec);
criterion_main!(benches);
