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

mod common;
use common::TestTcpProxy;

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::server::ServerCall;
use fh_rpc::{
    CallOptions, Client, ClientConfig, Decode, OutlierEjection, OutlierEjectionConfig, PickFirst,
    RetryPolicy, RpcError, Server, ServerConfig, ServingStatus, StaticResolver, StatusCode,
    TransportMode,
};

struct StageSvc {
    attempts: AtomicUsize,
    fail_remaining: AtomicUsize,
    hold_started: tokio::sync::Notify,
    hold_release: tokio::sync::Notify,
    hold_active: AtomicBool,
}

impl Default for StageSvc {
    fn default() -> Self {
        StageSvc {
            attempts: AtomicUsize::new(0),
            fail_remaining: AtomicUsize::new(0),
            hold_started: tokio::sync::Notify::new(),
            hold_release: tokio::sync::Notify::new(),
            hold_active: AtomicBool::new(false),
        }
    }
}

fn dispatch_flaky(
    svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let msg = call.recv_unary_message().await?;
            let req = <i64 as Decode>::decode(msg.as_slice())
                .map_err(|e| RpcError::invalid_argument().with_message(format!("{e}")))?;
            let state = svc.downcast_ref::<StageSvc>().unwrap();
            let attempts = state.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if state.fail_remaining.load(Ordering::SeqCst) > 0 {
                state.fail_remaining.fetch_sub(1, Ordering::SeqCst);
                return Err(
                    RpcError::new(StatusCode::Unavailable, fh_rpc::Origin::Remote)
                        .with_message("flaky unavailable"),
                );
            }
            call.send_message(&(req + attempts as i64)).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn dispatch_echo_raw(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let msg = call.recv_unary_message().await?;
            let text = <String as Decode>::decode(msg.as_slice())
                .map_err(|e| RpcError::invalid_argument().with_message(format!("{e}")))?;
            call.send_message(&text).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn dispatch_hold(
    svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let _ = call.recv_unary_message().await?;
            let state = svc.downcast_ref::<StageSvc>().unwrap();
            state.hold_active.store(true, Ordering::SeqCst);
            state.hold_started.notify_waiters();
            state.hold_release.notified().await;
            call.send_message(&7i64).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn register_stage(server: &mut Server, svc: Arc<StageSvc>) {
    let any: Arc<dyn Any + Send + Sync> = svc;
    server
        .register_descriptor(
            fh_rpc::ServiceDescriptor::new("Stage", any)
                .method("flaky", fh_rpc::CallMode::Unary, dispatch_flaky)
                .method("echo_raw", fh_rpc::CallMode::Unary, dispatch_echo_raw)
                .method("hold", fh_rpc::CallMode::Unary, dispatch_hold),
        )
        .unwrap();
}

async fn start_server(svc: Arc<StageSvc>) -> (Server, std::net::SocketAddr) {
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
        .await
        .unwrap();
    let addr = server.local_addr();
    register_stage(&mut server, svc);
    (server, addr)
}

async fn start_client(addr: std::net::SocketAddr, cfg: ClientConfig) -> Client {
    let resolver = Arc::new(StaticResolver::new());
    resolver.insert("Stage", vec![addr]);
    resolver.insert("__fh_rpc", vec![addr]);
    resolver.insert("Missing", vec![addr]);
    let mut cfg = cfg;
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    Client::new(cfg).await.unwrap()
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retry_success_exhaustion_non_idempotent_and_budget() {
    let svc = Arc::new(StageSvc::default());
    let (server, addr) = start_server(Arc::clone(&svc)).await;
    let policy = RetryPolicy::new(3)
        .with_initial_backoff(Duration::from_millis(1))
        .with_max_backoff(Duration::from_millis(5))
        .with_jitter(0.0)
        .with_retryable_codes(vec![StatusCode::Unavailable]);
    let mut ccfg = ClientConfig::default();
    ccfg.retry = Some(policy.clone());
    let client = start_client(addr, ccfg).await;
    let handle = client.handle();
    let req = handle.encode_request(&10i64).unwrap();

    // Two failures then success: attempt 3 returns 10 + 3.
    svc.fail_remaining.store(2, Ordering::SeqCst);
    svc.attempts.store(0, Ordering::SeqCst);
    let out = tokio::time::timeout(
        Duration::from_secs(2),
        handle.call_unary_decoded::<i64>(
            "Stage/flaky",
            req.clone(),
            CallOptions::deadline(Duration::from_secs(2)).idempotent(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(out, 13);
    assert_eq!(svc.attempts.load(Ordering::SeqCst), 3);

    // Exhaust max_attempts -> last Unavailable returned.
    svc.fail_remaining.store(10, Ordering::SeqCst);
    svc.attempts.store(0, Ordering::SeqCst);
    let err = handle
        .call_unary_decoded::<i64>(
            "Stage/flaky",
            req.clone(),
            CallOptions::deadline(Duration::from_secs(2)).idempotent(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    assert_eq!(svc.attempts.load(Ordering::SeqCst), 3);

    // Non-idempotent calls never retry.
    svc.fail_remaining.store(10, Ordering::SeqCst);
    svc.attempts.store(0, Ordering::SeqCst);
    let err = handle
        .call_unary_decoded::<i64>(
            "Stage/flaky",
            req.clone(),
            CallOptions::deadline(Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    assert_eq!(svc.attempts.load(Ordering::SeqCst), 1);

    // Total retry budget expires while waiting to retry -> DeadlineExceeded.
    let budget_policy = RetryPolicy::new(5)
        .with_initial_backoff(Duration::from_millis(100))
        .with_max_backoff(Duration::from_millis(100))
        .with_jitter(0.0)
        .with_total_budget(Duration::from_millis(30))
        .with_retryable_codes(vec![StatusCode::Unavailable]);
    svc.fail_remaining.store(10, Ordering::SeqCst);
    svc.attempts.store(0, Ordering::SeqCst);
    let err = handle
        .call_unary_decoded::<i64>(
            "Stage/flaky",
            req,
            CallOptions::deadline(Duration::from_secs(2))
                .idempotent()
                .with_retry_policy(budget_policy),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::DeadlineExceeded);
    assert_eq!(svc.attempts.load(Ordering::SeqCst), 1);

    client.close().await;
    server.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_for_ready_survives_unavailable_until_server_starts() {
    // A stable proxy keeps the endpoint address fixed while the backend is
    // absent, avoiding ephemeral bind/drop port races.
    let proxy = TestTcpProxy::bind().await;
    let mut ccfg = ClientConfig::default();
    ccfg.backoff.base = Duration::from_millis(5);
    ccfg.backoff.max = Duration::from_millis(20);
    ccfg.backoff.jitter = 0.0;
    let client = start_client(proxy.addr, ccfg).await;
    let handle = client.handle();
    let req = handle.encode_request(&20i64).unwrap();
    let call = tokio::spawn(async move {
        handle
            .call_unary_decoded::<i64>(
                "Stage/flaky",
                req,
                CallOptions::deadline(Duration::from_secs(3)).with_wait_for_ready(true),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), proxy.wait_attempts(1))
        .await
        .expect("wait_for_ready made no initial connection attempt");
    let svc2 = Arc::new(StageSvc::default());
    let mut server2 = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
        .await
        .unwrap();
    register_stage(&mut server2, Arc::clone(&svc2));
    proxy.route_to(server2.local_addr());
    let out = tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .expect("wait_for_ready call hung")
        .unwrap()
        .unwrap();
    assert_eq!(out, 21);
    assert_eq!(svc2.attempts.load(Ordering::SeqCst), 1);
    assert!(proxy.attempts() >= 2, "expected a retry after backoff");
    client.close().await;
    server2.shutdown().await;
    proxy.abort();
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_route_reports_per_service_serving_status_and_drain() {
    let svc = Arc::new(StageSvc::default());
    let mut scfg = ServerConfig::default();
    scfg.graceful_timeout = Duration::from_secs(2);
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    register_stage(&mut server, Arc::clone(&svc));
    let client = start_client(addr, ClientConfig::default()).await;
    let handle = client.handle();
    let empty = handle.encode_request(&()).unwrap();
    let opts = || CallOptions::deadline(Duration::from_secs(2));

    let status = handle
        .call_unary_decoded::<ServingStatus>("__fh_rpc/health/Stage", empty.clone(), opts())
        .await
        .unwrap();
    assert_eq!(status, ServingStatus::Serving);
    let unknown = handle
        .call_unary_decoded::<ServingStatus>("__fh_rpc/health/Missing", empty.clone(), opts())
        .await
        .unwrap();
    assert_eq!(unknown, ServingStatus::Unknown);
    // Generic reserved health route remains available and returns empty doc.
    assert!(handle
        .call_unary_bytes("__fh_rpc/health", empty.clone(), opts())
        .await
        .is_ok());

    server.set_service_status("Stage", ServingStatus::NotServing);
    let status = handle
        .call_unary_decoded::<ServingStatus>("__fh_rpc/health/Stage", empty.clone(), opts())
        .await
        .unwrap();
    assert_eq!(status, ServingStatus::NotServing);
    server.set_service_status("Stage", ServingStatus::Serving);

    // Graceful drain keeps answering health as NotServing while an in-flight
    // call is still active, and rejects new normal calls.
    let hold_handle = handle.clone();
    let hold_req = hold_handle.encode_request(&1i64).unwrap();
    let hold = tokio::spawn(async move {
        hold_handle
            .call_unary_decoded::<i64>("Stage/hold", hold_req, opts())
            .await
    });
    let started = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notified = svc.hold_started.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if svc.hold_active.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
    })
    .await;
    assert!(started.is_ok(), "hold handler did not start");
    let shutdown = tokio::spawn(async move { server.shutdown().await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut saw_not_serving = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(ServingStatus::NotServing) = handle
            .call_unary_decoded::<ServingStatus>(
                "__fh_rpc/health/Stage",
                empty.clone(),
                CallOptions::deadline(Duration::from_millis(500)),
            )
            .await
        {
            saw_not_serving = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(saw_not_serving, "draining server did not report NotServing");
    svc.hold_release.notify_waiters();
    let hold_res = tokio::time::timeout(Duration::from_secs(2), hold)
        .await
        .expect("in-flight call did not finish during drain")
        .unwrap();
    assert_eq!(hold_res.unwrap(), 7);
    tokio::time::timeout(Duration::from_secs(3), shutdown)
        .await
        .expect("shutdown hung")
        .unwrap();
    let req = handle.encode_request(&3i64).unwrap();
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        handle.call_unary_decoded::<i64>("Stage/flaky", req, opts()),
    )
    .await
    .expect("call after shutdown hung")
    .unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    client.close().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outlier_ejection_skips_failed_endpoint() {
    let svc1 = Arc::new(StageSvc::default());
    let svc2 = Arc::new(StageSvc::default());
    let (mut server1, addr1) = start_server(Arc::clone(&svc1)).await;
    let (mut server2, addr2) = start_server(Arc::clone(&svc2)).await;
    // Re-register server1's service is already registered; keep alive initially.
    let _ = &mut server1;
    let _ = &mut server2;
    let resolver = Arc::new(StaticResolver::new());
    resolver.insert("Stage", vec![addr1, addr2]);
    let lb = Arc::new(OutlierEjection::new(
        Arc::new(PickFirst::new()),
        OutlierEjectionConfig {
            consecutive_failures: 1,
            base_ejection: Duration::from_secs(5),
            max_ejection: Duration::from_secs(5),
        },
    ));
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    ccfg.resolver = resolver;
    ccfg.load_balancer = lb;
    ccfg.backoff.base = Duration::from_millis(5);
    ccfg.backoff.max = Duration::from_millis(10);
    ccfg.backoff.jitter = 0.0;
    let client = Client::new(ccfg).await.unwrap();
    let handle = client.handle();
    let req = handle.encode_request(&5i64).unwrap();
    let first = handle
        .call_unary_decoded::<i64>(
            "Stage/flaky",
            req.clone(),
            CallOptions::deadline(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(first, 6);
    assert_eq!(svc1.attempts.load(Ordering::SeqCst), 1);
    // Shut down the first backend; the failed call ejects it, so subsequent
    // calls route to the second backend.
    server1.shutdown().await;
    let _ = handle
        .call_unary_decoded::<i64>(
            "Stage/flaky",
            req.clone(),
            CallOptions::deadline(Duration::from_secs(2)),
        )
        .await;
    let second = handle
        .call_unary_decoded::<i64>(
            "Stage/flaky",
            req.clone(),
            CallOptions::deadline(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(second, 6);
    let third = handle
        .call_unary_decoded::<i64>(
            "Stage/flaky",
            req,
            CallOptions::deadline(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(third, 7);
    assert_eq!(svc2.attempts.load(Ordering::SeqCst), 2);
    client.close().await;
    server2.shutdown().await;
}
}

#[cfg(any(feature = "compression-gzip", feature = "compression-zstd"))]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compression_roundtrip_and_negotiation_downgrade() {
    use fh_rpc::{CompressionAlgorithm, CompressionConfig};
    let alg = {
        #[cfg(feature = "compression-gzip")]
        {
            CompressionAlgorithm::Gzip
        }
        #[cfg(all(not(feature = "compression-gzip"), feature = "compression-zstd"))]
        {
            CompressionAlgorithm::Zstd
        }
    };
    async fn run_case(
        payload: &str,
        server_cfg: Option<CompressionConfig>,
        client_cfg: Option<CompressionConfig>,
    ) {
        let svc = Arc::new(StageSvc::default());
        let mut scfg = ServerConfig::default();
        if let Some(c) = server_cfg {
            scfg.mux.compression = c;
        }
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_stage(&mut server, Arc::clone(&svc));
        let mut ccfg = ClientConfig::default();
        if let Some(c) = client_cfg {
            ccfg.mux.compression = c;
        }
        let client = start_client(addr, ccfg).await;
        let handle = client.handle();
        let req = handle.encode_request(&payload.to_string()).unwrap();
        let msg = handle
            .call_unary_bytes(
                "Stage/echo_raw",
                req,
                CallOptions::deadline(Duration::from_secs(3)),
            )
            .await
            .unwrap();
        let text = <String as Decode>::decode(msg.as_slice()).unwrap();
        assert_eq!(text, payload);
        client.close().await;
        server.shutdown().await;
    }
    let enabled = CompressionConfig {
        enabled: true,
        algorithm: alg,
        threshold: 1,
    };
    let payload = "compressible-payload-".repeat(2000);
    run_case(&payload, Some(enabled), Some(enabled)).await;
    run_case(&payload, Some(enabled), None).await;
    run_case(&payload, None, Some(enabled)).await;
    #[cfg(all(feature = "compression-gzip", feature = "compression-zstd"))]
    {
        let other = CompressionConfig {
            enabled: true,
            algorithm: if alg == CompressionAlgorithm::Gzip {
                CompressionAlgorithm::Zstd
            } else {
                CompressionAlgorithm::Gzip
            },
            threshold: 1,
        };
        run_case(&payload, Some(enabled), Some(other)).await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_shutdown_advertises_not_serving_and_routes_new_calls_away() {
    let svc1 = Arc::new(StageSvc::default());
    let svc2 = Arc::new(StageSvc::default());
    let mut scfg1 = ServerConfig::default();
    scfg1.graceful_timeout = Duration::from_secs(2);
    let mut scfg2 = ServerConfig::default();
    scfg2.graceful_timeout = Duration::from_secs(2);
    let mut server1 = Server::bind("127.0.0.1:0".parse().unwrap(), scfg1)
        .await
        .unwrap();
    let mut server2 = Server::bind("127.0.0.1:0".parse().unwrap(), scfg2)
        .await
        .unwrap();
    let addr1 = server1.local_addr();
    let addr2 = server2.local_addr();
    register_stage(&mut server1, Arc::clone(&svc1));
    register_stage(&mut server2, Arc::clone(&svc2));

    let resolver = Arc::new(StaticResolver::new());
    resolver.insert("Stage", vec![addr1, addr2]);
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    ccfg.resolver = resolver;
    ccfg.backoff.base = Duration::from_millis(5);
    ccfg.backoff.max = Duration::from_millis(10);
    ccfg.backoff.jitter = 0.0;
    ccfg.health_check = Some(fh_rpc::HealthCheckConfig {
        interval: Duration::from_millis(20),
        timeout: Duration::from_millis(500),
        unhealthy_threshold: 1,
        healthy_threshold: 1,
    });
    let client = Client::new(ccfg).await.unwrap();
    let handle = client.handle();
    let req = handle.encode_request(&2i64).unwrap();
    // Warm both endpoints and let active health probes mark both Serving.
    for _ in 0..2 {
        handle
            .call_unary_decoded::<i64>(
                "Stage/flaky",
                req.clone(),
                CallOptions::deadline(Duration::from_secs(2)),
            )
            .await
            .unwrap();
    }
    assert!(svc1.attempts.load(Ordering::SeqCst) > 0);
    assert!(svc2.attempts.load(Ordering::SeqCst) > 0);
    // Wait deterministically until active health probes report both
    // endpoints as Serving for the Stage service.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let serving = client
                .diagnostics()
                .iter()
                .filter(|d| {
                    d.service_status
                        .iter()
                        .any(|(svc, st)| svc == "Stage" && *st == fh_rpc::ServingStatus::Serving)
                })
                .count();
            if serving >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("active health probes did not report Serving");

    // Hold an in-flight call open on server2 via a direct client so shutdown
    // enters the draining phase without closing connections yet.
    let direct = start_client(addr2, ClientConfig::default()).await;
    let direct_handle = direct.handle();
    let hold_req = direct_handle.encode_request(&1i64).unwrap();
    let hold = tokio::spawn(async move {
        direct_handle
            .call_unary_decoded::<i64>(
                "Stage/hold",
                hold_req,
                CallOptions::deadline(Duration::from_secs(3)),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notified = svc2.hold_started.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if svc2.hold_active.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("hold handler did not start");
    let shutdown = tokio::spawn(async move { server2.shutdown().await });

    // Wait for the health probe to classify server2 as NotServing, then issue
    // new calls: they must all land on server1.
    let before_calls = svc2.attempts.load(Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut successful = 0usize;
    let mut last_svc1 = svc1.attempts.load(Ordering::SeqCst);
    while successful < 4 && tokio::time::Instant::now() < deadline {
        match handle
            .call_unary_decoded::<i64>(
                "Stage/flaky",
                req.clone(),
                CallOptions::deadline(Duration::from_millis(500)),
            )
            .await
        {
            Ok(_) => {
                let now_svc1 = svc1.attempts.load(Ordering::SeqCst);
                if now_svc1 > last_svc1 {
                    successful += 1;
                    last_svc1 = now_svc1;
                }
            }
            Err(e) if e.code() == StatusCode::Unavailable => {
                tokio::task::yield_now().await;
            }
            Err(e) => panic!("unexpected draining call error: {e:?}"),
        }
    }
    assert_eq!(
        successful, 4,
        "new calls did not route to the serving backend"
    );
    assert_eq!(
        svc2.attempts.load(Ordering::SeqCst),
        before_calls,
        "new calls reached the draining backend"
    );
    svc2.hold_release.notify_waiters();
    let hold_res = tokio::time::timeout(Duration::from_secs(2), hold)
        .await
        .expect("in-flight call did not finish during drain")
        .unwrap()
        .unwrap();
    assert_eq!(hold_res, 7);
    tokio::time::timeout(Duration::from_secs(3), shutdown)
        .await
        .expect("shutdown hung")
        .unwrap();
    direct.close().await;
    client.close().await;
    server1.shutdown().await;
}
}
