#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, OutlierEjection, OutlierEjectionConfig, PickFirst, RpcError,
    Server, ServerConfig, StatusCode, TransportMode,
};

#[fh_rpc::service]
pub trait ReviewSvc {
    async fn echo(&self, req: String) -> Result<String, RpcError>;
    async fn maybe_unavailable(&self, req: i64) -> Result<i64, RpcError>;
    async fn stream_fail(&self, req: i64, tx: ResponseSink<i64>) -> Result<(), RpcError>;
    async fn stream_ok(&self, req: i64, tx: ResponseSink<i64>) -> Result<(), RpcError>;
}

use fh_rpc::ResponseSink;

struct ReviewImpl {
    attempts: AtomicUsize,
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

async fn setup(
    configure: impl FnOnce(&mut ServerConfig, &mut ClientConfig),
) -> (Server, Client, Arc<ReviewImpl>, std::net::SocketAddr) {
    let svc = Arc::new(ReviewImpl {
        attempts: AtomicUsize::new(0),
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
            fh_rpc::ServiceDescriptor::new("Early", Arc::new(())).method(
                "fail",
                fh_rpc::CallMode::Unary,
                dispatch_early,
            ),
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
async fn wait_for_ready_does_not_replay_remote_unavailable() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (server, client, svc, _addr) = setup(|_, _| {}).await;
        let handle = client.handle();
        let req = handle.encode_request(&1i64).unwrap();
        let started = std::time::Instant::now();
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
        assert_eq!(svc.attempts.load(Ordering::SeqCst), 1);
        assert!(
            started.elapsed() < Duration::from_millis(500),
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
        // Server that is down: resolver points at an unused port, so connect
        // fails with transport Unavailable and wait_for_ready loops.
        let unused = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap()
            // listener dropped at end of block
        };
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![unused]);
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
async fn streaming_failure_records_endpoint_failure_and_wait_for_ready() {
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
        let addr = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap()
        };
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("ReviewSvc", vec![addr]);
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
        // Advance time so at least one attempt sees the unavailable server.
        let _ = tokio::time::timeout(Duration::from_millis(40), std::future::pending::<()>()).await;
        let svc = Arc::new(ReviewImpl {
            attempts: AtomicUsize::new(0),
        });
        let mut server = Server::bind(addr, ServerConfig::default()).await.unwrap();
        register_review_svc(&mut server, ArcImpl(svc)).unwrap();
        let mut stream = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("streaming wait_for_ready hung")
            .unwrap()
            .unwrap();
        let msg = stream.message().await.unwrap().unwrap();
        assert_eq!(msg, 14);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("streaming wait_for_ready test timed out");
}
