#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fh_rpc::mux::{ConnectionPreface, PREFACE_LEN};
use fh_rpc::proto::PROTOCOL_VERSION;
use fh_rpc::{
    CallOptions, CancelToken, Client, ClientConfig, RequestStream, ResponseSink, RpcError, Server,
    ServerConfig, StatusCode, TransportMode,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;

fn unique_ns() -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!(
        "se_{}_{}_{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(1)
    )
}

async fn wait_until(mut cond: impl FnMut() -> bool, limit: Duration, what: &str) {
    let fut = async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(limit, fut)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[derive(Default)]
struct FlowState {
    started_second: AtomicBool,
    second_done: AtomicBool,
    started_notify: Notify,
    done_notify: Notify,
    shipped: AtomicU32,
    drops: AtomicU32,
    gate_live: AtomicBool,
    gate_release: Notify,
    gate_dropped: Notify,
}

struct FlowGuard(Arc<FlowState>);
impl Drop for FlowGuard {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[fh_rpc::service]
pub trait StageE {
    async fn add(&self, n: i64) -> Result<i64, RpcError>;
    async fn work(&self, n: i64) -> Result<i64, RpcError>;
    async fn flow_stream(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError>;
    async fn upload_forever(&self, req: RequestStream<String>) -> Result<String, RpcError>;
    async fn gate(&self, n: i64) -> Result<i64, RpcError>;
}

struct StageESvc {
    flow: Arc<FlowState>,
    upload_started: Arc<Notify>,
    upload_dropped: Arc<Notify>,
    upload_live: Arc<AtomicBool>,
    work_started: Arc<Notify>,
    work_dropped: Arc<Notify>,
}

struct WorkGuard {
    dropped: Arc<Notify>,
}
impl Drop for WorkGuard {
    fn drop(&mut self) {
        self.dropped.notify_waiters();
    }
}

impl StageE for StageESvc {
    async fn add(&self, n: i64) -> Result<i64, RpcError> {
        Ok(n + 1)
    }

    async fn work(&self, n: i64) -> Result<i64, RpcError> {
        let _guard = WorkGuard {
            dropped: Arc::clone(&self.work_dropped),
        };
        self.work_started.notify_waiters();
        // Bounded yield loop: cancellation must drop this future and fire the
        // guard promptly; no wall-clock sleeps needed.
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        Ok(n * 2)
    }

    async fn flow_stream(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        let _guard = FlowGuard(Arc::clone(&self.flow));
        tx.send(format!("first:{req}")).await?;
        self.flow.started_second.store(true, Ordering::SeqCst);
        self.flow.started_notify.notify_waiters();
        // Each frame fits the 1 KiB stream window, but the sequence exceeds it:
        // sends block once credits are exhausted until the consumer resumes.
        let pad = "y".repeat(400);
        for i in 0..20 {
            tx.send(format!("m{i}:{pad}")).await?;
            self.flow.shipped.fetch_add(1, Ordering::SeqCst);
        }
        self.flow.second_done.store(true, Ordering::SeqCst);
        self.flow.done_notify.notify_waiters();
        Ok(())
    }

    async fn upload_forever(&self, mut req: RequestStream<String>) -> Result<String, RpcError> {
        self.upload_live.store(true, Ordering::SeqCst);
        self.upload_started.notify_waiters();
        let mut total = 0usize;
        while let Some(item) = req.next().await {
            total += item?.len();
        }
        self.upload_live.store(false, Ordering::SeqCst);
        self.upload_dropped.notify_waiters();
        Ok(format!("total={total}"))
    }

    async fn gate(&self, n: i64) -> Result<i64, RpcError> {
        struct GateGuard(Arc<FlowState>);
        impl Drop for GateGuard {
            fn drop(&mut self) {
                self.0.gate_live.store(false, Ordering::SeqCst);
                self.0.gate_dropped.notify_waiters();
            }
        }
        let _guard = GateGuard(Arc::clone(&self.flow));
        self.flow.gate_live.store(true, Ordering::SeqCst);
        self.flow.gate_release.notified().await;
        Ok(n * 2)
    }
}

fn flow_state() -> Arc<FlowState> {
    Arc::new(FlowState::default())
}

async fn start_tcp(
    configure: impl FnOnce(&mut ServerConfig, &mut ClientConfig),
) -> (
    Server,
    Client,
    std::net::SocketAddr,
    Arc<FlowState>,
    Arc<AtomicBool>,
    Arc<Notify>,
    Arc<Notify>,
) {
    let flow = flow_state();
    let upload_started = Arc::new(Notify::new());
    let upload_dropped = Arc::new(Notify::new());
    let upload_live = Arc::new(AtomicBool::new(false));
    let mut scfg = ServerConfig::default();
    scfg.ipc.enabled = false;
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    configure(&mut scfg, &mut ccfg);
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    register_stage_e(
        &mut server,
        StageESvc {
            flow: Arc::clone(&flow),
            upload_started: Arc::clone(&upload_started),
            upload_dropped: Arc::clone(&upload_dropped),
            upload_live: Arc::clone(&upload_live),
            work_started: Arc::new(Notify::new()),
            work_dropped: Arc::new(Notify::new()),
        },
    )
    .unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("StageE", vec![addr]);
    ccfg.resolver = resolver;
    let client = Client::new(ccfg).await.unwrap();
    (
        server,
        client,
        addr,
        flow,
        upload_live,
        upload_started,
        upload_dropped,
    )
}

#[tokio::test]
async fn tcp_soak_repeated_connections_release_resources() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let flow = flow_state();
        let mut scfg = ServerConfig::default();
        scfg.ipc.enabled = false;
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_stage_e(
            &mut server,
            StageESvc {
                flow,
                upload_started: Arc::new(Notify::new()),
                upload_dropped: Arc::new(Notify::new()),
                upload_live: Arc::new(AtomicBool::new(false)),
                work_started: Arc::new(Notify::new()),
                work_dropped: Arc::new(Notify::new()),
            },
        )
        .unwrap();
        for i in 0..32i64 {
            let resolver = Arc::new(fh_rpc::StaticResolver::new());
            resolver.insert("StageE", vec![addr]);
            let mut ccfg = ClientConfig::default();
            ccfg.transport_mode = TransportMode::Tcp;
            ccfg.resolver = resolver;
            let client = Client::new(ccfg).await.unwrap();
            let stub = StageEClient::new(client.handle());
            assert_eq!(
                stub.add_with(CallOptions::deadline(Duration::from_secs(2)), i)
                    .await
                    .unwrap(),
                i + 1
            );
            client.close().await;
        }
        wait_until(
            || {
                server.diagnostics().active_connections == 0
                    && server.diagnostics().active_calls == 0
            },
            Duration::from_secs(5),
            "TCP soak connection cleanup",
        )
        .await;
        server.shutdown().await;
    })
    .await
    .expect("tcp soak timed out");
}

#[tokio::test]
async fn slow_consumer_applies_backpressure_and_resumes_without_loss() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, _addr, flow, _, _, _) = start_tcp(|scfg, ccfg| {
            scfg.mux.stream_recv_window = 1024;
            ccfg.mux.stream_recv_window = 1024;
        })
        .await;
        let stub = StageEClient::new(client.handle());
        let mut stream = stub
            .flow_stream_with(
                CallOptions::deadline(Duration::from_secs(5)),
                String::from("go"),
            )
            .await
            .unwrap();
        let first = stream.message().await.unwrap().unwrap();
        assert_eq!(first, "first:go");
        // Wait until the server has entered the oversized second send.
        wait_until(
            || flow.started_second.load(Ordering::SeqCst),
            Duration::from_secs(2),
            "server second send start",
        )
        .await;
        wait_until(
            || flow.shipped.load(Ordering::SeqCst) > 0,
            Duration::from_secs(2),
            "server progress before backpressure",
        )
        .await;
        // Let the server make as much progress as the window allows.
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert!(
            flow.shipped.load(Ordering::SeqCst) < 20,
            "server must not ship the whole sequence while consumer is stalled"
        );
        assert!(
            !flow.second_done.load(Ordering::SeqCst),
            "stream must not finish while consumer is stalled"
        );
        // Resume consuming: credits are returned and every message arrives intact.
        for i in 0..20 {
            let msg = stream.message().await.unwrap().unwrap();
            assert!(msg.starts_with(&format!("m{i}:")));
            assert_eq!(msg.len(), format!("m{i}:").len() + 400);
        }
        assert!(stream.message().await.is_none());
        assert_eq!(flow.shipped.load(Ordering::SeqCst), 20);
        wait_until(
            || flow.second_done.load(Ordering::SeqCst),
            Duration::from_secs(2),
            "second send completion",
        )
        .await;
        assert_eq!(flow.drops.load(Ordering::SeqCst), 1);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("slow consumer test timed out");
}

#[tokio::test]
async fn half_open_connection_times_out_and_releases_connection_slot() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut scfg = ServerConfig::default();
        scfg.ipc.enabled = false;
        scfg.mux.keepalive_interval = Some(Duration::from_millis(20));
        scfg.mux.keepalive_timeout = Duration::from_millis(80);
        scfg.accept_timeout = Duration::from_millis(80);
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_stage_e(
            &mut server,
            StageESvc {
                flow: flow_state(),
                upload_started: Arc::new(Notify::new()),
                upload_dropped: Arc::new(Notify::new()),
                upload_live: Arc::new(AtomicBool::new(false)),
                work_started: Arc::new(Notify::new()),
                work_dropped: Arc::new(Notify::new()),
            },
        )
        .unwrap();

        // Valid handshake, then never answer PING: keepalive must close it.
        let mut raw = TcpStream::connect(addr).await.unwrap();
        let preface =
            ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256).encode();
        raw.write_all(&preface).await.unwrap();
        let mut peer_preface = [0u8; PREFACE_LEN];
        raw.read_exact(&mut peer_preface).await.unwrap();
        assert!(!ConnectionPreface::decode(&peer_preface)
            .unwrap()
            .is_reject());
        wait_until(
            || server.diagnostics().active_connections == 1,
            Duration::from_secs(2),
            "handshake registration",
        )
        .await;
        let mut buf = [0u8; 256];
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match raw.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        })
        .await;
        assert!(closed.is_ok(), "half-open connection was not closed");
        wait_until(
            || server.diagnostics().active_connections == 0,
            Duration::from_secs(2),
            "half-open connection cleanup",
        )
        .await;

        // Partial preface: accept timeout closes and no connection is leaked.
        let mut partial = TcpStream::connect(addr).await.unwrap();
        partial.write_all(&[0x46, 0x48]).await.unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            let mut b = [0u8; 16];
            loop {
                match partial.read(&mut b).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        })
        .await;
        assert!(closed.is_ok(), "partial preface connection was not closed");
        assert_eq!(server.diagnostics().active_connections, 0);
        server.shutdown().await;
    })
    .await
    .expect("half-open test timed out");
}

#[tokio::test]
async fn seeded_concurrent_cancel_interleaving_keeps_tcp_clean() {
    tokio::time::timeout(Duration::from_secs(20), async {
        // Deterministic seeded interleaving plus a strict cancellation
        // assertion: the server handler must have started before cancel, the
        // client must observe Cancelled, and the server handler future must be
        // dropped promptly.
        let mut seed = 0x5eed_1234_u64;
        let mut next_order = || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as usize
        };
        let (server, client, _addr, flow, _, _, _) = start_tcp(|_, _| {}).await;
        let stub = StageEClient::new(client.handle());

        // Seeded shuffle of work, zero-deadline and gate-cancel operations so
        // cancellation interleaves with in-flight work deterministically while
        // still covering every outcome.
        #[derive(Clone, Copy)]
        enum Op {
            Work(i64),
            ZeroDeadline(i64),
            CancelGate(i64),
        }
        let mut ops = vec![
            Op::Work(1),
            Op::Work(2),
            Op::Work(3),
            Op::Work(4),
            Op::Work(5),
            Op::ZeroDeadline(6),
            Op::ZeroDeadline(7),
            Op::CancelGate(8),
            Op::CancelGate(9),
        ];
        for i in (1..ops.len()).rev() {
            let j = next_order() % (i + 1);
            ops.swap(i, j);
        }
        let mut work_tasks = Vec::new();
        let mut deadline_tasks = Vec::new();
        for op in ops {
            match op {
                Op::Work(n) => {
                    let stub = stub.clone();
                    work_tasks.push((
                        n,
                        tokio::spawn(async move {
                            stub.work_with(CallOptions::deadline(Duration::from_secs(3)), n)
                                .await
                        }),
                    ));
                }
                Op::ZeroDeadline(n) => {
                    let stub = stub.clone();
                    deadline_tasks.push((
                        n,
                        tokio::spawn(async move {
                            stub.work_with(CallOptions::deadline(Duration::ZERO), n)
                                .await
                        }),
                    ));
                }
                Op::CancelGate(n) => {
                    let (cancel_handle, token) = CancelToken::new();
                    let stub_gate = stub.clone();
                    let gate_task = tokio::spawn(async move {
                        stub_gate
                            .gate_with(
                                CallOptions::deadline(Duration::from_secs(5))
                                    .with_cancel_token(token),
                                n,
                            )
                            .await
                    });
                    wait_until(
                        || flow.gate_live.load(Ordering::SeqCst),
                        Duration::from_secs(2),
                        "server gate handler start",
                    )
                    .await;
                    cancel_handle.cancel();
                    let res = tokio::time::timeout(Duration::from_secs(2), gate_task)
                        .await
                        .expect("cancelled call hung")
                        .unwrap();
                    let err = res.expect_err("cancelled gate call must fail");
                    assert_eq!(err.code(), StatusCode::Cancelled);
                    wait_until(
                        || !flow.gate_live.load(Ordering::SeqCst),
                        Duration::from_secs(2),
                        "server gate handler drop",
                    )
                    .await;
                }
            }
            // Allow spawned work to race with the next seeded operation.
            tokio::task::yield_now().await;
        }
        for (n, task) in work_tasks {
            assert_eq!(
                task.await.unwrap().unwrap(),
                n * 2,
                "seeded work call {n} returned wrong result"
            );
        }
        for (n, task) in deadline_tasks {
            let err = task
                .await
                .unwrap()
                .expect_err("zero-deadline call must fail");
            assert_eq!(
                err.code(),
                StatusCode::DeadlineExceeded,
                "seeded zero-deadline call {n}"
            );
        }

        assert_eq!(
            stub.add_with(CallOptions::deadline(Duration::from_secs(2)), 1)
                .await
                .unwrap(),
            2
        );
        wait_until(
            || server.diagnostics().active_calls == 0,
            Duration::from_secs(2),
            "active calls after cancel interleaving",
        )
        .await;
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("tcp interleaving timed out");
}

#[cfg(feature = "ipc")]
#[tokio::test]
async fn ipc_slot_pool_under_cancel_timeout_interleaving() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let ns = unique_ns();
        let flow = flow_state();
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_stage_e(
            &mut server,
            StageESvc {
                flow: Arc::clone(&flow),
                upload_started: Arc::new(Notify::new()),
                upload_dropped: Arc::new(Notify::new()),
                upload_live: Arc::new(AtomicBool::new(false)),
                work_started: Arc::new(Notify::new()),
                work_dropped: Arc::new(Notify::new()),
            },
        )
        .unwrap();
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("StageE", vec![addr]);
        let mut ccfg = ClientConfig::default();
        ccfg.ipc.namespace = ns;
        ccfg.transport_mode = TransportMode::Ipc;
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await.unwrap();
        let stub = StageEClient::new(client.handle());

        // Deterministic in-flight cancellation on the shared IPC slot pool.
        let (cancel_handle, token) = CancelToken::new();
        let gate_stub = stub.clone();
        let gate_task = tokio::spawn(async move {
            gate_stub
                .gate_with(
                    CallOptions::deadline(Duration::from_secs(5)).with_cancel_token(token),
                    7,
                )
                .await
        });
        // Interleave normal, zero-deadline and gate calls.
        let mut handles = Vec::new();
        for i in 0..16i64 {
            let stub = stub.clone();
            match i % 3 {
                0 => handles.push((
                    i,
                    tokio::spawn(async move {
                        stub.work_with(CallOptions::deadline(Duration::from_secs(3)), i)
                            .await
                    }),
                    0u8,
                )),
                _ => handles.push((
                    i,
                    tokio::spawn(async move {
                        stub.work_with(CallOptions::deadline(Duration::ZERO), i)
                            .await
                    }),
                    1u8,
                )),
            }
        }
        wait_until(
            || flow.gate_live.load(Ordering::SeqCst),
            Duration::from_secs(2),
            "IPC server gate handler start",
        )
        .await;
        cancel_handle.cancel();
        let gate_res = tokio::time::timeout(Duration::from_secs(2), gate_task)
            .await
            .expect("IPC cancelled gate call hung")
            .unwrap();
        assert_eq!(
            gate_res
                .expect_err("cancelled IPC gate call must fail")
                .code(),
            StatusCode::Cancelled
        );
        wait_until(
            || !flow.gate_live.load(Ordering::SeqCst),
            Duration::from_secs(2),
            "IPC server gate handler drop",
        )
        .await;
        for (i, t, kind) in handles {
            let res = t.await.unwrap();
            if kind == 0 {
                assert_eq!(res.unwrap(), i * 2);
            } else {
                assert_eq!(res.unwrap_err().code(), StatusCode::DeadlineExceeded);
            }
        }
        assert_eq!(
            stub.add_with(CallOptions::deadline(Duration::from_secs(3)), 41)
                .await
                .unwrap(),
            42
        );
        wait_until(
            || server.diagnostics().active_calls == 0,
            Duration::from_secs(2),
            "IPC active calls after interleaving",
        )
        .await;
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("ipc slot interleaving timed out");
}

#[cfg(feature = "ipc")]
#[tokio::test]
async fn ipc_max_inbox_publishers_boundary_is_bounded() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let ns = unique_ns();
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        scfg.ipc.max_inbox_publishers = 1;
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_stage_e(
            &mut server,
            StageESvc {
                flow: flow_state(),
                upload_started: Arc::new(Notify::new()),
                upload_dropped: Arc::new(Notify::new()),
                upload_live: Arc::new(AtomicBool::new(false)),
                work_started: Arc::new(Notify::new()),
                work_dropped: Arc::new(Notify::new()),
            },
        )
        .unwrap();
        let static_resolver = Arc::new(fh_rpc::StaticResolver::new());
        static_resolver.insert("StageE", vec![addr]);
        let resolver: Arc<dyn fh_rpc::Resolver> = static_resolver;
        let make = || {
            let mut ccfg = ClientConfig::default();
            ccfg.ipc.namespace = ns.clone();
            ccfg.transport_mode = TransportMode::Ipc;
            ccfg.resolver = Arc::clone(&resolver);
            async move { Client::new(ccfg).await.unwrap() }
        };
        let c1 = make().await;
        let s1 = StageEClient::new(c1.handle());
        assert_eq!(
            s1.add_with(CallOptions::deadline(Duration::from_secs(2)), 1)
                .await
                .unwrap(),
            2
        );
        // Second inbox publisher exceeds the server's configured bound.
        let c2 = make().await;
        let s2 = StageEClient::new(c2.handle());
        let r2 = s2
            .add_with(CallOptions::deadline(Duration::from_secs(2)), 2)
            .await;
        let err = r2.expect_err("second inbox publisher must exceed max_inbox_publishers=1");
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert!(
            err.message()
                .is_some_and(|m| m.contains("ExceedsMaxSupportedPublishers")),
            "unexpected max_inbox_publishers error: {err:?}"
        );
        c2.close().await;
        c1.close().await;
        // After releasing the first publisher, a new client can connect again.
        let c3 = loop {
            let c = make().await;
            let s = StageEClient::new(c.handle());
            match s
                .add_with(CallOptions::deadline(Duration::from_secs(2)), 4)
                .await
            {
                Ok(v) => {
                    assert_eq!(v, 5);
                    break c;
                }
                Err(e) if e.code() == StatusCode::Unavailable => {
                    c.close().await;
                    tokio::task::yield_now().await;
                }
                Err(e) => panic!("unexpected error after publisher release: {e:?}"),
            }
        };
        c3.close().await;
        server.shutdown().await;
    })
    .await
    .expect("max_inbox_publishers boundary timed out");
}
