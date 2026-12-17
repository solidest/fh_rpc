#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_data::{Doc, DocBuilder};
use fh_rpc::{
    CallOptions, Client, ClientConfig, OutlierEjection, OutlierEjectionConfig, PickFirst,
    ResponseSink, RpcError, Server, ServerConfig, StatusCode, TransportMode,
};
use tokio::sync::Notify;

#[fh_rpc::service]
pub trait ReviewSvc {
    async fn echo(&self, req: String) -> Result<String, RpcError>;
    async fn maybe_unavailable(&self, req: i64) -> Result<i64, RpcError>;
    async fn stream_fail(&self, req: i64, tx: ResponseSink<i64>) -> Result<(), RpcError>;
    async fn stream_ok(&self, req: i64, tx: ResponseSink<i64>) -> Result<(), RpcError>;
    async fn stream_docs(&self, req: Doc<'_>, tx: ResponseSink<Doc<'_>>) -> Result<(), RpcError>;
    async fn hold(&self, req: String) -> Result<String, RpcError>;
}

struct ReviewImpl {
    attempts: AtomicUsize,
    hold_started: Notify,
    hold_release: Notify,
    hold_live: std::sync::atomic::AtomicBool,
    hold_dropped: Notify,
}

fn value_doc(v: i64) -> Doc<'static> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"value").unwrap();
    b.int(v).unwrap();
    b.end_object().unwrap();
    b.finish().unwrap()
}

impl ReviewSvc for ReviewImpl {
    async fn echo(&self, req: String) -> Result<String, RpcError> {
        Ok(req)
    }

    async fn maybe_unavailable(&self, _req: i64) -> Result<i64, RpcError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err(RpcError::unavailable().with_message("server busy"))
    }

    async fn stream_fail(&self, _req: i64, _tx: ResponseSink<i64>) -> Result<(), RpcError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err(RpcError::unavailable().with_message("stream busy"))
    }

    async fn stream_ok(&self, req: i64, tx: ResponseSink<i64>) -> Result<(), RpcError> {
        tx.send(req * 2).await
    }

    async fn stream_docs<'a, 'b>(
        &self,
        req: Doc<'a>,
        tx: ResponseSink<Doc<'b>>,
    ) -> Result<(), RpcError> {
        let count = req.get_path("value").and_then(|n| n.as_i64()).unwrap_or(0);
        for i in 0..count {
            tx.send(value_doc(i)).await?;
        }
        Ok(())
    }

    async fn hold(&self, req: String) -> Result<String, RpcError> {
        struct LiveGuard<'a>(&'a ReviewImpl);
        impl Drop for LiveGuard<'_> {
            fn drop(&mut self) {
                self.0.hold_live.store(false, Ordering::SeqCst);
                self.0.hold_dropped.notify_one();
            }
        }
        self.hold_live.store(true, Ordering::SeqCst);
        let _guard = LiveGuard(self);
        self.hold_started.notify_one();
        self.hold_release.notified().await;
        Ok(req)
    }
}

struct ArcImpl(Arc<ReviewImpl>);
impl ReviewSvc for ArcImpl {
    async fn echo(&self, req: String) -> Result<String, RpcError> {
        self.0.echo(req).await
    }
    async fn maybe_unavailable(&self, req: i64) -> Result<i64, RpcError> {
        self.0.maybe_unavailable(req).await
    }
    async fn stream_fail(&self, req: i64, tx: ResponseSink<i64>) -> Result<(), RpcError> {
        self.0.stream_fail(req, tx).await
    }
    async fn stream_ok(&self, req: i64, tx: ResponseSink<i64>) -> Result<(), RpcError> {
        self.0.stream_ok(req, tx).await
    }
    async fn stream_docs<'a, 'b>(
        &self,
        req: Doc<'a>,
        tx: ResponseSink<Doc<'b>>,
    ) -> Result<(), RpcError> {
        self.0.stream_docs(req, tx).await
    }
    async fn hold(&self, req: String) -> Result<String, RpcError> {
        self.0.hold(req).await
    }
}

fn dispatch_early(
    _svc: Arc<dyn std::any::Any + Send + Sync>,
    call: fh_rpc::ServerCall,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        // Respond without reading the request body (early rejection path).
        let err = RpcError::local_message(StatusCode::FailedPrecondition, "rejected early");
        let _ = call.finish_error(&err).await;
    })
}

struct TestTcpProxy {
    addr: std::net::SocketAddr,
    ready: Arc<std::sync::atomic::AtomicBool>,
    target: Arc<std::sync::Mutex<Option<std::net::SocketAddr>>>,
    attempts: Arc<AtomicUsize>,
    attempts_notify: Arc<Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl TestTcpProxy {
    async fn bind() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let target = Arc::new(std::sync::Mutex::new(None));
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_notify = Arc::new(Notify::new());
        let (ready_task, target_task, attempts_task, notify_task) = (
            Arc::clone(&ready),
            Arc::clone(&target),
            Arc::clone(&attempts),
            Arc::clone(&attempts_notify),
        );
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    break;
                };
                let ready = Arc::clone(&ready_task);
                let target = Arc::clone(&target_task);
                let attempts = Arc::clone(&attempts_task);
                let notify = Arc::clone(&notify_task);
                tokio::spawn(async move {
                    if !ready.load(Ordering::Acquire) {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        notify.notify_waiters();
                        drop(inbound);
                        return;
                    }
                    let Some(dst) = *target.lock().unwrap() else {
                        return;
                    };
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(dst).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                });
            }
        });
        TestTcpProxy {
            addr,
            ready,
            target,
            attempts,
            attempts_notify,
            task,
        }
    }

    async fn wait_first_attempt(&self) {
        loop {
            let notified = self.attempts_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.attempts.load(Ordering::SeqCst) > 0 {
                return;
            }
            notified.await;
        }
    }

    fn route_to(&self, target: std::net::SocketAddr) {
        *self.target.lock().unwrap() = Some(target);
        self.ready.store(true, Ordering::Release);
    }

    fn abort(&self) {
        self.task.abort();
    }
}

impl Drop for TestTcpProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn setup(
    configure: impl FnOnce(&mut ServerConfig, &mut ClientConfig),
) -> (Server, Client, Arc<ReviewImpl>, std::net::SocketAddr) {
    let svc = Arc::new(ReviewImpl {
        attempts: AtomicUsize::new(0),
        hold_started: Notify::new(),
        hold_release: Notify::new(),
        hold_live: std::sync::atomic::AtomicBool::new(false),
        hold_dropped: Notify::new(),
    });
    let mut scfg = ServerConfig::default();
    scfg.ipc.enabled = false;
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    configure(&mut scfg, &mut ccfg);
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    register_review_svc(&mut server, ArcImpl(Arc::clone(&svc))).unwrap();
    server
        .register_descriptor(
            fh_rpc::ServiceDescriptor::new("Early", Arc::new(()))
                .method("fail", fh_rpc::CallMode::Unary, dispatch_early)
                .method(
                    "server_stream_fail",
                    fh_rpc::CallMode::ServerStream,
                    dispatch_early,
                )
                .method(
                    "client_stream_fail",
                    fh_rpc::CallMode::ClientStream,
                    dispatch_early,
                )
                .method("bidi_fail", fh_rpc::CallMode::Bidi, dispatch_early),
        )
        .unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("ReviewSvc", vec![addr]);
    resolver.insert("Early", vec![addr]);
    resolver.insert("Missing", vec![addr]);
    ccfg.resolver = resolver;
    let client = Client::new(ccfg).await.unwrap();
    (server, client, svc, addr)
}

#[tokio::test]
async fn unary_large_request_early_response_does_not_deadlock() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client, _svc, _addr) = setup(|_, _| {}).await;
        let handle = client.handle();
        let big = vec![0xABu8; 300 * 1024];
        // Unknown method: server replies Unimplemented right after PREAMBLE,
        // while the client request exceeds the 256 KiB stream window.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            handle.call_unary_bytes("Missing/route", big.clone(), CallOptions::default()),
        )
        .await
        .expect("unknown-method early response hung")
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);

        // Manual early handler rejection without reading the request body.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            handle.call_unary_bytes("Early/fail", big, CallOptions::default()),
        )
        .await
        .expect("early handler response hung")
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::FailedPrecondition);

        client.close().await;
        server.shutdown().await;

        // Normal large unary request/response works when the configured
        // stream windows can hold the message frame.
        let (server, client, _svc, _addr) = setup(|scfg, ccfg| {
            scfg.mux.stream_recv_window = 1024 * 1024;
            ccfg.mux.stream_recv_window = 1024 * 1024;
        })
        .await;
        let payload = "z".repeat(300 * 1024);
        let stub: ReviewSvcClient = client.stub();
        let resp = tokio::time::timeout(
            Duration::from_secs(10),
            stub.echo_with(
                CallOptions::deadline(Duration::from_secs(8)),
                payload.clone(),
            ),
        )
        .await
        .expect("large normal unary hung")
        .unwrap();
        assert_eq!(resp.len(), payload.len());
        assert!(resp.bytes().all(|b| b == b'z'));
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("large early response test timed out");
}

#[tokio::test]
async fn remote_unavailable_is_not_retried_by_wait_for_ready() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client, svc, _addr) = setup(|_, _| {}).await;
        let handle = client.handle();
        let req = handle.encode_request(&1i64).unwrap();
        let err = handle
            .call_unary_decoded::<i64>(
                "ReviewSvc/maybe_unavailable",
                req,
                CallOptions::deadline(Duration::from_secs(1)).with_wait_for_ready(true),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert_eq!(err.origin(), fh_rpc::Origin::Remote);
        assert_eq!(
            svc.attempts.load(Ordering::SeqCst),
            1,
            "remote Unavailable must not be retried for wait_for_ready"
        );
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("remote unavailable test timed out");
}

#[tokio::test]
async fn wait_for_ready_respects_default_deadline_and_max_attempts() {
    tokio::time::timeout(Duration::from_secs(15), async {
        // Server that is down: a held proxy listener refuses every connection
        // (without bind/drop port races), so connect fails with transport
        // Unavailable and wait_for_ready loops.
        let proxy = TestTcpProxy::bind().await;
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![proxy.addr]);
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.resolver = resolver;
        cfg.default_deadline = Some(Duration::from_millis(150));
        cfg.backoff.base = Duration::from_millis(5);
        cfg.backoff.max = Duration::from_millis(20);
        cfg.backoff.jitter = 0.0;
        let client = Client::new(cfg.clone()).await.unwrap();
        let handle = client.handle();
        let req = handle.encode_request(&1i64).unwrap();
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            handle.call_unary_decoded::<i64>(
                "ReviewSvc/echo",
                req.clone(),
                CallOptions::default().with_wait_for_ready(true),
            ),
        )
        .await
        .expect("wait_for_ready ignored default deadline");
        assert_eq!(res.unwrap_err().code(), StatusCode::DeadlineExceeded);

        // max_attempts bounds wait_for_ready when a RetryPolicy is present.
        let cfg2 = ClientConfig {
            default_deadline: Some(Duration::from_secs(5)),
            retry: Some(fh_rpc::RetryPolicy::new(2).with_initial_backoff(Duration::from_millis(5))),
            ..cfg
        };
        let client2 = Client::new(cfg2).await.unwrap();
        let handle2 = client2.handle();
        let err = handle2
            .call_unary_decoded::<i64>(
                "ReviewSvc/echo",
                req,
                CallOptions::default().with_wait_for_ready(true),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        client.close().await;
        client2.close().await;
        proxy.abort();
    })
    .await
    .expect("default deadline test timed out");
}

#[tokio::test]
async fn local_oversized_request_is_not_retried_or_ejected() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client, svc, addr) = setup(|scfg, ccfg| {
            scfg.max_message_size = 1024;
            ccfg.max_message_size = 1024;
            ccfg.retry =
                Some(fh_rpc::RetryPolicy::new(3).with_initial_backoff(Duration::from_millis(1)));
            ccfg.load_balancer = Arc::new(OutlierEjection::new(
                Arc::new(PickFirst::new()),
                OutlierEjectionConfig {
                    consecutive_failures: 1,
                    base_ejection: Duration::from_secs(5),
                    max_ejection: Duration::from_secs(5),
                },
            ));
        })
        .await;
        let handle = client.handle();
        let good = handle.encode_request(&"ok".to_string()).unwrap();
        let decoded = handle
            .call_unary_decoded::<String>(
                "ReviewSvc/echo",
                good.clone(),
                CallOptions::default().with_idempotent(true),
            )
            .await
            .unwrap();
        assert_eq!(decoded, "ok");
        let oversized = vec![b'x'; 2048];
        let err = handle
            .call_unary_bytes(
                "ReviewSvc/echo",
                oversized.clone(),
                CallOptions::default().with_idempotent(true),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::ResourceExhausted);
        assert_eq!(err.origin(), fh_rpc::Origin::Local);
        // Endpoint must remain healthy and subsequent calls still succeed.
        let decoded2 = handle
            .call_unary_decoded::<String>(
                "ReviewSvc/echo",
                good,
                CallOptions::default().with_idempotent(true),
            )
            .await
            .unwrap();
        assert_eq!(decoded2, "ok");
        let _ = addr;
        let _ = svc;
        assert!(client.diagnostics().iter().all(|ep| ep.healthy));
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("oversized local request test timed out");
}

#[tokio::test]
async fn streaming_failure_records_endpoint_failure() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let lb = Arc::new(OutlierEjection::new(
            Arc::new(PickFirst::new()),
            OutlierEjectionConfig {
                consecutive_failures: 1,
                base_ejection: Duration::from_secs(5),
                max_ejection: Duration::from_secs(5),
            },
        ));
        let (server, client, svc, addr) = setup(|_, ccfg| {
            ccfg.load_balancer = lb.clone();
        })
        .await;
        let stub: ReviewSvcClient = client.stub();
        let mut stream = stub
            .stream_fail_with(CallOptions::deadline(Duration::from_secs(2)), 1)
            .await
            .unwrap();
        let err = stream.message().await.unwrap().unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert!(
            lb.is_ejected(addr),
            "streaming failure must feed outlier ejection"
        );
        assert_eq!(svc.attempts.load(Ordering::SeqCst), 1);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("streaming failure test timed out");
}

#[cfg(feature = "ipc")]
#[tokio::test]
async fn ipc_unary_works_with_low_borrow_limits() {
    for limit in [1usize, 2] {
        tokio::time::timeout(Duration::from_secs(20), async {
            let ns = format!("review_low_borrow_{}_{}", std::process::id(), limit);
            let svc = Arc::new(ReviewImpl {
                attempts: AtomicUsize::new(0),
                hold_started: Notify::new(),
                hold_release: Notify::new(),
                hold_live: std::sync::atomic::AtomicBool::new(false),
                hold_dropped: Notify::new(),
            });
            let mut scfg = ServerConfig::default();
            scfg.ipc.namespace = ns.clone();
            scfg.ipc.max_borrowed_samples = limit;
            let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
                .await
                .unwrap();
            let addr = server.local_addr();
            register_review_svc(&mut server, ArcImpl(svc)).unwrap();
            let resolver = Arc::new(fh_rpc::StaticResolver::new());
            resolver.insert("ReviewSvc", vec![addr]);
            let mut ccfg = ClientConfig::default();
            ccfg.transport_mode = TransportMode::Ipc;
            ccfg.ipc.namespace = ns;
            ccfg.ipc.max_borrowed_samples = limit;
            ccfg.resolver = resolver;
            let client = Client::new(ccfg).await.unwrap();
            let stub: ReviewSvcClient = client.stub();
            let payload = "borrow-limit-".repeat(64);
            let resp = stub
                .echo_with(
                    CallOptions::deadline(Duration::from_secs(3)),
                    payload.clone(),
                )
                .await
                .unwrap();
            assert_eq!(resp, payload, "max_borrowed_samples={limit}");
            client.close().await;
            server.shutdown().await;
        })
        .await
        .unwrap_or_else(|_| panic!("IPC low borrow test limit={limit} timed out"));
    }
}

#[cfg(feature = "ipc")]
#[tokio::test]
async fn ipc_streaming_handles_borrow_limit_and_mismatched_configs() {
    for (server_limit, client_limit, tag) in [
        (1usize, 16usize, "s1c16"),
        (16, 1, "s16c1"),
        (16, 16, "s16c16"),
    ] {
        tokio::time::timeout(Duration::from_secs(30), async {
            let ns = format!(
                "review_stream_borrow_{}_{}_{}",
                std::process::id(),
                tag,
                server_limit
            );
            let svc = Arc::new(ReviewImpl {
                attempts: AtomicUsize::new(0),
                hold_started: Notify::new(),
                hold_release: Notify::new(),
                hold_live: std::sync::atomic::AtomicBool::new(false),
                hold_dropped: Notify::new(),
            });
            let mut scfg = ServerConfig::default();
            scfg.ipc.namespace = ns.clone();
            scfg.ipc.max_borrowed_samples = server_limit;
            let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
                .await
                .unwrap();
            let addr = server.local_addr();
            register_review_svc(&mut server, ArcImpl(svc)).unwrap();
            let resolver = Arc::new(fh_rpc::StaticResolver::new());
            resolver.insert("ReviewSvc", vec![addr]);
            let mut ccfg = ClientConfig::default();
            ccfg.transport_mode = TransportMode::Ipc;
            ccfg.ipc.namespace = ns;
            ccfg.ipc.max_borrowed_samples = client_limit;
            ccfg.resolver = resolver;
            let client = Client::new(ccfg).await.unwrap();
            let stub: ReviewSvcClient = client.stub();
            let mut stream = stub
                .stream_docs_with(CallOptions::deadline(Duration::from_secs(5)), value_doc(40))
                .await
                .unwrap();
            // Hold every decoded document simultaneously so the sample borrow
            // budget is exhausted before the stream ends.
            let mut held = Vec::new();
            while let Some(msg) = stream.message().await {
                held.push(msg.unwrap());
            }
            assert_eq!(
                held.len(),
                40,
                "server={server_limit} client={client_limit}"
            );
            for (i, doc) in held.iter().enumerate() {
                assert_eq!(
                    doc.as_doc().get_path("value").and_then(|n| n.as_i64()),
                    Some(i as i64)
                );
            }
            drop(stream);
            drop(held);
            let mut again = stub
                .stream_docs_with(CallOptions::deadline(Duration::from_secs(5)), value_doc(20))
                .await
                .unwrap();
            let mut count = 0;
            while let Some(msg) = again.message().await {
                msg.unwrap();
                count += 1;
            }
            assert_eq!(count, 20);
            client.close().await;
            server.shutdown().await;
        })
        .await
        .unwrap_or_else(|_| panic!("IPC streaming borrow test {tag} timed out"));
    }
}

#[cfg(feature = "ipc")]
#[tokio::test]
async fn ipc_queue_capacity_one_early_reject_and_concurrency_limit_do_not_deadlock() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let ns = format!("review_q1_reject_{}", std::process::id());
        let svc = Arc::new(ReviewImpl {
            attempts: AtomicUsize::new(0),
            hold_started: Notify::new(),
            hold_release: Notify::new(),
            hold_live: std::sync::atomic::AtomicBool::new(false),
            hold_dropped: Notify::new(),
        });
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        scfg.ipc.channel_queue_capacity = 1;
        scfg.ipc.max_concurrent_channels = 1;
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_review_svc(&mut server, ArcImpl(Arc::clone(&svc))).unwrap();
        server
            .register_descriptor(
                fh_rpc::ServiceDescriptor::new("Early", Arc::new(()))
                    .method("fail", fh_rpc::CallMode::Unary, dispatch_early)
                    .method(
                        "server_stream_fail",
                        fh_rpc::CallMode::ServerStream,
                        dispatch_early,
                    )
                    .method(
                        "client_stream_fail",
                        fh_rpc::CallMode::ClientStream,
                        dispatch_early,
                    )
                    .method("bidi_fail", fh_rpc::CallMode::Bidi, dispatch_early),
            )
            .unwrap();
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![addr]);
        resolver.insert("Missing", vec![addr]);
        resolver.insert("Early", vec![addr]);
        let mut ccfg = ClientConfig::default();
        ccfg.transport_mode = TransportMode::Ipc;
        ccfg.ipc.namespace = ns;
        ccfg.ipc.channel_queue_capacity = 1;
        ccfg.ipc.max_concurrent_channels = 64;
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await.unwrap();
        let handle = client.handle();
        let big = vec![0xCDu8; 300 * 1024];

        // Unknown route: server rejects right after PREAMBLE while the request
        // body cannot fit in the single-entry queue. The client must observe
        // remote FIN and return the STATUS instead of deadlocking on credit.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            handle.call_unary_bytes("Missing/route", big.clone(), CallOptions::default()),
        )
        .await
        .expect("queue=1 unknown route hung")
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);

        // Concurrency-limited rejection while another call occupies the only
        // channel slot.
        let stub: ReviewSvcClient = client.stub();
        let first_stub = stub.clone();
        let first = tokio::spawn(async move {
            first_stub
                .hold_with(
                    CallOptions::deadline(Duration::from_secs(5)),
                    "held".to_string(),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), svc.hold_started.notified())
            .await
            .expect("first hold call did not reach server");
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            stub.echo_with(
                CallOptions::deadline(Duration::from_secs(2)),
                "second".to_string(),
            ),
        )
        .await
        .expect("rejected second call hung with queue=1")
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::ResourceExhausted);

        // Rejected streaming calls on a queue=1 channel must not deadlock on
        // request credit or lose the queued ResourceExhausted STATUS.
        let req = handle.encode_request(&7i64).unwrap();
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            handle.start_server_stream::<i64>(
                "ReviewSvc/stream_ok",
                req.clone(),
                CallOptions::deadline(Duration::from_secs(2)),
            ),
        )
        .await
        .expect("rejected server-stream hung with queue=1");
        match res {
            Err(e) => assert_eq!(e.code(), StatusCode::ResourceExhausted),
            Ok(_) => panic!("rejected server-stream unexpectedly succeeded"),
        }
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            handle.start_client_stream::<i64>(
                "ReviewSvc/stream_ok",
                CallOptions::deadline(Duration::from_secs(2)),
            ),
        )
        .await
        .expect("rejected client-stream hung with queue=1");
        match res {
            Err(e) => assert_eq!(e.code(), StatusCode::ResourceExhausted),
            Ok(_) => panic!("rejected client-stream unexpectedly succeeded"),
        }
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            handle.start_bidi::<i64, i64>(
                "ReviewSvc/stream_ok",
                CallOptions::deadline(Duration::from_secs(2)),
            ),
        )
        .await
        .expect("rejected bidi hung with queue=1");
        match res {
            Err(e) => assert_eq!(e.code(), StatusCode::ResourceExhausted),
            Ok(_) => panic!("rejected bidi unexpectedly succeeded"),
        }
        svc.hold_release.notify_one();
        let first = tokio::time::timeout(Duration::from_secs(5), first)
            .await
            .expect("first call hung after release")
            .unwrap()
            .unwrap();
        assert_eq!(first, "held");

        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("IPC queue=1 rejection test timed out");
}

#[cfg(feature = "ipc")]
#[tokio::test]
async fn ipc_queue_capacity_one_manual_dispatch_early_error_does_not_deadlock() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let ns = format!("review_q1_manual_early_{}", std::process::id());
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        scfg.ipc.channel_queue_capacity = 1;
        scfg.ipc.max_concurrent_channels = 64;
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        server
            .register_descriptor(
                fh_rpc::ServiceDescriptor::new("Early", Arc::new(()))
                    .method("fail", fh_rpc::CallMode::Unary, dispatch_early)
                    .method(
                        "server_stream_fail",
                        fh_rpc::CallMode::ServerStream,
                        dispatch_early,
                    )
                    .method(
                        "client_stream_fail",
                        fh_rpc::CallMode::ClientStream,
                        dispatch_early,
                    )
                    .method("bidi_fail", fh_rpc::CallMode::Bidi, dispatch_early),
            )
            .unwrap();
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("Early", vec![addr]);
        let mut ccfg = ClientConfig::default();
        ccfg.transport_mode = TransportMode::Ipc;
        ccfg.ipc.namespace = ns;
        ccfg.ipc.channel_queue_capacity = 1;
        ccfg.ipc.max_concurrent_channels = 64;
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await.unwrap();
        let handle = client.handle();

        // Manual-dispatch handlers that return an error without reading the
        // request must still surface FailedPrecondition for every streaming
        // mode on a queue=1 channel.
        let mut server_stream = tokio::time::timeout(
            Duration::from_secs(5),
            handle.start_server_stream::<String>(
                "Early/server_stream_fail",
                handle.encode_request(&"x".to_string()).unwrap(),
                CallOptions::deadline(Duration::from_secs(2)),
            ),
        )
        .await
        .expect("manual server-stream early error hung")
        .expect("manual server-stream handle");
        let err = tokio::time::timeout(Duration::from_secs(5), server_stream.message())
            .await
            .expect("manual server-stream status read hung")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::FailedPrecondition);

        let mut client_stream = tokio::time::timeout(
            Duration::from_secs(5),
            handle.start_client_stream::<String>(
                "Early/client_stream_fail",
                CallOptions::deadline(Duration::from_secs(2)),
            ),
        )
        .await
        .expect("manual client-stream early error hung")
        .expect("manual client-stream handle");
        let _ = client_stream.send("a".to_string()).await;
        let err = tokio::time::timeout(Duration::from_secs(5), client_stream.finish())
            .await
            .expect("manual client-stream finish hung")
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::FailedPrecondition);

        let mut bidi = tokio::time::timeout(
            Duration::from_secs(5),
            handle.start_bidi::<String, String>(
                "Early/bidi_fail",
                CallOptions::deadline(Duration::from_secs(2)),
            ),
        )
        .await
        .expect("manual bidi early error hung")
        .expect("manual bidi handle");
        let _ = bidi.send("a".to_string()).await;
        let err = tokio::time::timeout(Duration::from_secs(5), bidi.message())
            .await
            .expect("manual bidi status read hung")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::FailedPrecondition);

        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("IPC manual early dispatch test timed out");
}

#[cfg(feature = "ipc")]
#[tokio::test]
async fn ipc_client_close_cancels_inflight_call_and_handler() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let ns = format!("review_close_inflight_{}", std::process::id());
        let svc = Arc::new(ReviewImpl {
            attempts: AtomicUsize::new(0),
            hold_started: Notify::new(),
            hold_release: Notify::new(),
            hold_live: std::sync::atomic::AtomicBool::new(false),
            hold_dropped: Notify::new(),
        });
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_review_svc(&mut server, ArcImpl(Arc::clone(&svc))).unwrap();
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![addr]);
        let mut ccfg = ClientConfig::default();
        ccfg.transport_mode = TransportMode::Ipc;
        ccfg.ipc.namespace = ns;
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await.unwrap();
        let stub: ReviewSvcClient = client.stub();
        let call = tokio::spawn(async move {
            stub.hold_with(
                CallOptions::deadline(Duration::from_secs(30)),
                "held".to_string(),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), svc.hold_started.notified())
            .await
            .expect("hold handler did not start");
        assert!(svc.hold_live.load(Ordering::SeqCst));
        client.close().await;
        let res = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("in-flight call did not fail after client close")
            .unwrap();
        let err = res.expect_err("closed client call must fail");
        assert!(
            matches!(err.code(), StatusCode::Unavailable | StatusCode::Cancelled),
            "unexpected close error: {err:?}"
        );
        tokio::time::timeout(Duration::from_secs(5), svc.hold_dropped.notified())
            .await
            .expect("server handler was not cancelled after client close");
        assert!(!svc.hold_live.load(Ordering::SeqCst));
        server.shutdown().await;
    })
    .await
    .expect("IPC close in-flight test timed out");
}

#[tokio::test]
async fn malformed_response_preamble_wakes_pending_streaming_call() {
    use bytes::Bytes;
    use fh_rpc::mux::{
        ConnectionPreface, MuxFrame, MuxFrameHeader, StreamKind, MUX_FRAME_HEADER_LEN, PREFACE_LEN,
    };
    use fh_rpc::proto::{FrameHeader, FrameType, PROTOCOL_VERSION};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut client_preface = [0u8; PREFACE_LEN];
            sock.read_exact(&mut client_preface).await.unwrap();
            let server_preface =
                ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256).encode();
            sock.write_all(&server_preface).await.unwrap();
            // Wait for the client's StreamOPEN and its PREAMBLE-bearing
            // StreamDATA frame so the client has registered the pending call.
            let mut data_frames = 0usize;
            for _ in 0..8 {
                let mut hdr = [0u8; MUX_FRAME_HEADER_LEN];
                sock.read_exact(&mut hdr).await.unwrap();
                let header = MuxFrameHeader::decode(&hdr).unwrap();
                header.validate().unwrap();
                let mut payload = vec![0u8; header.payload_len as usize];
                if !payload.is_empty() {
                    sock.read_exact(&mut payload).await.unwrap();
                }
                if let Ok(MuxFrame::StreamData { .. }) = MuxFrame::decode_body(&header, &payload) {
                    data_frames += 1;
                    if data_frames >= 1 {
                        break;
                    }
                }
            }
            // Open a valid Uni response stream, but send a MESSAGE frame where
            // the response PREAMBLE is required.
            let open = MuxFrame::StreamOpen {
                stream_id: 3,
                kind: StreamKind::Uni,
            };
            sock.write_all(&open.encode().unwrap()).await.unwrap();
            let bad = FrameHeader {
                ty: FrameType::Message.as_u8(),
                flags: 0,
                len: 4,
            }
            .encode()
            .into_iter()
            .chain(b"oops".iter().copied())
            .collect::<Vec<u8>>();
            let data = MuxFrame::StreamData {
                stream_id: 3,
                data: Bytes::from(bad),
            };
            sock.write_all(&data.encode().unwrap()).await.unwrap();
            let fin = MuxFrame::StreamFin { stream_id: 3 };
            sock.write_all(&fin.encode().unwrap()).await.unwrap();
            // Keep the socket open until the client finishes.
            let mut buf = [0u8; 64];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![addr]);
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.resolver = resolver;
        let client = Client::new(cfg).await.unwrap();
        let stub: ReviewSvcClient = client.stub();
        // No deadline: the malformed response preamble must wake the pending
        // call explicitly instead of leaving it waiting forever.
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            stub.stream_ok_with(CallOptions::default(), 1),
        )
        .await
        .expect("malformed response preamble left pending call hanging");
        let err = result.err().expect("malformed preamble must fail the call");
        assert_eq!(err.code(), StatusCode::Internal);
        client.close().await;
        server_task.abort();
    })
    .await
    .expect("malformed response preamble test timed out");
}

#[tokio::test]
async fn response_stream_reset_before_preamble_consumption_isolates_and_wakes_caller() {
    use bytes::Bytes;
    use fh_rpc::mux::{
        ConnectionPreface, MuxFrame, MuxFrameHeader, StreamKind, MUX_FRAME_HEADER_LEN, PREFACE_LEN,
    };
    use fh_rpc::proto::{FrameHeader, FrameType, PROTOCOL_VERSION};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut client_preface = [0u8; PREFACE_LEN];
            sock.read_exact(&mut client_preface).await.unwrap();
            let server_preface =
                ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256).encode();
            sock.write_all(&server_preface).await.unwrap();
            // Read the client's request stream open + request PREAMBLE and
            // extract call_id from the preamble payload.
            let mut call_id = 0u64;
            for _ in 0..8 {
                let mut hdr = [0u8; MUX_FRAME_HEADER_LEN];
                sock.read_exact(&mut hdr).await.unwrap();
                let header = MuxFrameHeader::decode(&hdr).unwrap();
                header.validate().unwrap();
                let mut payload = vec![0u8; header.payload_len as usize];
                if !payload.is_empty() {
                    sock.read_exact(&mut payload).await.unwrap();
                }
                if let Ok(MuxFrame::StreamData { data, .. }) =
                    MuxFrame::decode_body(&header, &payload)
                {
                    if data.len() >= 6 + 12 {
                        let h = FrameHeader::decode(&data).unwrap();
                        if h.ty == FrameType::Preamble.as_u8() && data.len() >= 6 + 20 {
                            call_id = u64::from_le_bytes([
                                data[6 + 4],
                                data[6 + 5],
                                data[6 + 6],
                                data[6 + 7],
                                data[6 + 8],
                                data[6 + 9],
                                data[6 + 10],
                                data[6 + 11],
                            ]);
                            break;
                        }
                    }
                }
            }
            assert_ne!(call_id, 0, "client request preamble call_id missing");
            // Response PREAMBLE: version, mode=ServerStream, flags=0, call_id,
            // deadline u64::MAX (no method/trace).
            let mut pre_payload = Vec::new();
            pre_payload.extend_from_slice(&PROTOCOL_VERSION.to_le_bytes());
            pre_payload.push(1u8);
            pre_payload.push(0u8);
            pre_payload.extend_from_slice(&call_id.to_le_bytes());
            pre_payload.extend_from_slice(&u64::MAX.to_le_bytes());
            let pre_frame = FrameHeader {
                ty: FrameType::Preamble.as_u8(),
                flags: 0,
                len: pre_payload.len() as u32,
            }
            .encode()
            .into_iter()
            .chain(pre_payload.iter().copied())
            .collect::<Vec<u8>>();
            let mut wire = Vec::new();
            wire.extend_from_slice(
                &MuxFrame::StreamOpen {
                    stream_id: 3,
                    kind: StreamKind::Uni,
                }
                .encode()
                .unwrap(),
            );
            wire.extend_from_slice(
                &MuxFrame::StreamData {
                    stream_id: 3,
                    data: Bytes::from(pre_frame),
                }
                .encode()
                .unwrap(),
            );
            wire.extend_from_slice(
                &MuxFrame::StreamReset {
                    stream_id: 3,
                    error_code: 0x01, // CANCELLED
                }
                .encode()
                .unwrap(),
            );
            sock.write_all(&wire).await.unwrap();
            // Keep the socket open until the client finishes so the reset must
            // be handled by isolation of stream 3, not by connection closure.
            let mut buf = [0u8; 64];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![addr]);
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.resolver = resolver;
        let client = Client::new(cfg).await.unwrap();
        let stub: ReviewSvcClient = client.stub();
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            stub.stream_ok_with(CallOptions::deadline(Duration::from_secs(2)), 1),
        )
        .await
        .expect("response reset before preamble left pending call hanging");
        let err = result.err().expect("reset stream must fail the call");
        assert_eq!(
            err.code(),
            StatusCode::Cancelled,
            "expected reset-mapped Cancelled, got {err:?}"
        );
        // The shared connection remains usable (not closed by stream reset):
        // a follow-up call reaches the still-open raw server and times out at
        // its own deadline rather than failing immediately with connection
        // closed.
        let follow = tokio::time::timeout(
            Duration::from_secs(3),
            stub.stream_ok_with(CallOptions::deadline(Duration::from_millis(150)), 2),
        )
        .await
        .expect("follow-up call hung");
        let follow_err = match follow {
            Ok(_) => panic!("follow-up stream unexpectedly succeeded"),
            Err(e) => e,
        };
        assert_eq!(follow_err.code(), StatusCode::DeadlineExceeded);
        client.close().await;
        server_task.abort();
    })
    .await
    .expect("reset preamble isolation test timed out");
}

#[tokio::test]
async fn response_stream_reset_without_preamble_wakes_pending_caller_isolated() {
    use fh_rpc::mux::{
        ConnectionPreface, MuxFrame, MuxFrameHeader, StreamKind, MUX_FRAME_HEADER_LEN, PREFACE_LEN,
    };
    use fh_rpc::proto::PROTOCOL_VERSION;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut client_preface = [0u8; PREFACE_LEN];
            sock.read_exact(&mut client_preface).await.unwrap();
            let server_preface =
                ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256).encode();
            sock.write_all(&server_preface).await.unwrap();
            for _ in 0..8 {
                let mut hdr = [0u8; MUX_FRAME_HEADER_LEN];
                sock.read_exact(&mut hdr).await.unwrap();
                let header = MuxFrameHeader::decode(&hdr).unwrap();
                header.validate().unwrap();
                let mut payload = vec![0u8; header.payload_len as usize];
                if !payload.is_empty() {
                    sock.read_exact(&mut payload).await.unwrap();
                }
                if matches!(
                    MuxFrame::decode_body(&header, &payload),
                    Ok(MuxFrame::StreamData { .. })
                ) {
                    break;
                }
            }
            // Open a Uni response stream and reset it immediately without any
            // PREAMBLE; the shared connection must stay open and the pending
            // caller must not hang without a deadline.
            let mut wire = Vec::new();
            wire.extend_from_slice(
                &MuxFrame::StreamOpen {
                    stream_id: 3,
                    kind: StreamKind::Uni,
                }
                .encode()
                .unwrap(),
            );
            wire.extend_from_slice(
                &MuxFrame::StreamReset {
                    stream_id: 3,
                    error_code: 0x01,
                }
                .encode()
                .unwrap(),
            );
            sock.write_all(&wire).await.unwrap();
            let mut buf = [0u8; 64];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![addr]);
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.resolver = resolver;
        let client = Client::new(cfg).await.unwrap();
        let stub: ReviewSvcClient = client.stub();
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            stub.stream_ok_with(CallOptions::default(), 1),
        )
        .await
        .expect("reset without preamble left pending call hanging");
        let err = result.err().expect("stream reset must fail the call");
        assert_eq!(err.code(), StatusCode::Cancelled);
        // Follow-up call still reaches the open raw server connection.
        let follow = tokio::time::timeout(
            Duration::from_secs(3),
            stub.stream_ok_with(CallOptions::deadline(Duration::from_millis(150)), 2),
        )
        .await
        .expect("follow-up call hung");
        let follow_err = match follow {
            Ok(_) => panic!("follow-up stream unexpectedly succeeded"),
            Err(e) => e,
        };
        assert_eq!(follow_err.code(), StatusCode::DeadlineExceeded);
        client.close().await;
        server_task.abort();
    })
    .await
    .expect("reset without preamble test timed out");
}

#[tokio::test]
async fn trailing_frame_after_status_is_detected_across_tcp_segments_and_reset() {
    use bytes::Bytes;
    use fh_rpc::mux::{
        ConnectionPreface, MuxFrame, MuxFrameHeader, StreamKind, MUX_FRAME_HEADER_LEN, PREFACE_LEN,
    };
    use fh_rpc::proto::{FrameHeader, FrameType, Status, PROTOCOL_VERSION};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(15), async {
        for separate_segment in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_task = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                sock.set_nodelay(true).unwrap();
                let mut cp = [0u8; PREFACE_LEN];
                sock.read_exact(&mut cp).await.unwrap();
                let sp = ConnectionPreface::new(PROTOCOL_VERSION, 256 * 1024, 4 * 1024 * 1024, 256)
                    .encode();
                sock.write_all(&sp).await.unwrap();
                // Wait until the client finished sending its unary request.
                for _ in 0..16 {
                    let mut hdr = [0u8; MUX_FRAME_HEADER_LEN];
                    sock.read_exact(&mut hdr).await.unwrap();
                    let header = MuxFrameHeader::decode(&hdr).unwrap();
                    header.validate().unwrap();
                    let mut payload = vec![0u8; header.payload_len as usize];
                    if !payload.is_empty() {
                        sock.read_exact(&mut payload).await.unwrap();
                    }
                    if let Ok(MuxFrame::StreamFin { stream_id: 2 }) =
                        MuxFrame::decode_body(&header, &payload)
                    {
                        break;
                    }
                }
                let msg = FrameHeader {
                    ty: FrameType::Message.as_u8(),
                    flags: 0,
                    len: 1,
                }
                .encode()
                .into_iter()
                .chain(std::iter::once(b'x'))
                .collect::<Vec<u8>>();
                let status_payload = Status::ok().encode(64 * 1024).unwrap();
                let status = FrameHeader {
                    ty: FrameType::Status.as_u8(),
                    flags: 0,
                    len: status_payload.len() as u32,
                }
                .encode()
                .into_iter()
                .chain(status_payload)
                .collect::<Vec<u8>>();
                let trailing = msg.clone();
                let mut first = msg;
                first.extend_from_slice(&status);
                if !separate_segment {
                    first.extend_from_slice(&trailing);
                    let frame = MuxFrame::StreamData {
                        stream_id: 2,
                        data: Bytes::from(first),
                    };
                    sock.write_all(&frame.encode().unwrap()).await.unwrap();
                } else {
                    let frame = MuxFrame::StreamData {
                        stream_id: 2,
                        data: Bytes::from(first),
                    };
                    sock.write_all(&frame.encode().unwrap()).await.unwrap();
                    sock.flush().await.unwrap();
                    tokio::task::yield_now().await;
                    let frame = MuxFrame::StreamData {
                        stream_id: 2,
                        data: Bytes::from(trailing),
                    };
                    sock.write_all(&frame.encode().unwrap()).await.unwrap();
                }
                let fin = MuxFrame::StreamFin { stream_id: 2 };
                sock.write_all(&fin.encode().unwrap()).await.unwrap();
                // Keep socket open until client resets/releases.
                let mut buf = [0u8; 128];
                let _ = tokio::time::timeout(Duration::from_secs(2), sock.read(&mut buf)).await;
                let _ = StreamKind::Bidi;
            });

            let resolver = Arc::new(fh_rpc::StaticResolver::new());
            resolver.insert("ReviewSvc", vec![addr]);
            let mut cfg = ClientConfig::default();
            cfg.transport_mode = TransportMode::Tcp;
            cfg.resolver = resolver;
            let client = Client::new(cfg).await.unwrap();
            let handle = client.handle();
            let req = handle.encode_request(&"x".to_string()).unwrap();
            let err = tokio::time::timeout(
                Duration::from_secs(5),
                handle.call_unary_bytes(
                    "ReviewSvc/echo",
                    req,
                    CallOptions::deadline(Duration::from_secs(2)),
                ),
            )
            .await
            .expect("trailing frame client hung");
            let err = match err {
                Ok(_) => panic!("trailing frame after STATUS was accepted"),
                Err(e) => e,
            };
            assert_eq!(err.code(), StatusCode::Internal);
            assert!(
                err.message()
                    .is_some_and(|m| m.contains("trailing response frame")),
                "unexpected trailing error: {err:?}"
            );
            client.close().await;
            server_task.abort();
        }
    })
    .await
    .expect("TCP trailing frame test timed out");
}

struct PendingResolver;
impl fh_rpc::Resolver for PendingResolver {
    fn resolve<'a>(
        &'a self,
        _name: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Vec<std::net::SocketAddr>, RpcError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn resolver_respects_call_deadline_and_cancel() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.resolver = Arc::new(PendingResolver);
        let client = Client::new(cfg).await.unwrap();
        let handle = client.handle();
        let req = handle.encode_request(&1i64).unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(2),
            handle.call_unary_decoded::<i64>(
                "ReviewSvc/echo",
                req.clone(),
                CallOptions::deadline(Duration::from_millis(60)),
            ),
        )
        .await
        .expect("resolver ignored deadline")
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::DeadlineExceeded);

        let (cancel_handle, token) = fh_rpc::CancelToken::new();
        let handle2 = handle.clone();
        let task = tokio::spawn(async move {
            handle2
                .call_unary_decoded::<i64>(
                    "ReviewSvc/echo",
                    req,
                    CallOptions::default()
                        .with_deadline(Duration::from_secs(5))
                        .with_cancel_token(token),
                )
                .await
        });
        tokio::task::yield_now().await;
        cancel_handle.cancel();
        let err = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("resolver ignored cancellation")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Cancelled);
        client.close().await;
    })
    .await
    .expect("resolver interrupt test timed out");
}

#[tokio::test]
async fn streaming_start_wait_for_ready_waits_until_server_starts() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let proxy = TestTcpProxy::bind().await;
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![proxy.addr]);
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.resolver = resolver;
        cfg.backoff.base = Duration::from_millis(5);
        cfg.backoff.max = Duration::from_millis(20);
        cfg.backoff.jitter = 0.0;
        let client = Client::new(cfg).await.unwrap();
        let stub: ReviewSvcClient = client.stub();
        let waiter = tokio::spawn(async move {
            stub.stream_ok_with(
                CallOptions::deadline(Duration::from_secs(5)).with_wait_for_ready(true),
                7,
            )
            .await
        });
        // Wait deterministically until at least one connection attempt has
        // observed the unavailable server, then route the proxy to a freshly
        // bound server without any ephemeral port bind/drop race.
        tokio::time::timeout(Duration::from_secs(2), proxy.wait_first_attempt())
            .await
            .expect("streaming wait_for_ready made no initial attempt");
        let svc = Arc::new(ReviewImpl {
            attempts: AtomicUsize::new(0),
            hold_started: Notify::new(),
            hold_release: Notify::new(),
            hold_live: std::sync::atomic::AtomicBool::new(false),
            hold_dropped: Notify::new(),
        });
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
            .await
            .unwrap();
        register_review_svc(&mut server, ArcImpl(svc)).unwrap();
        proxy.route_to(server.local_addr());
        let mut stream = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("streaming wait_for_ready hung")
            .unwrap()
            .unwrap();
        let msg = stream.message().await.unwrap().unwrap();
        assert_eq!(msg, 14);
        client.close().await;
        server.shutdown().await;
        proxy.abort();
    })
    .await
    .expect("streaming wait_for_ready test timed out");
}
