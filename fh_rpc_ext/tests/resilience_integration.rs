#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, RetryPolicy, RpcError, Server, ServerConfig, StatusCode,
    TransportMode,
};
use fh_rpc_ext::{CircuitBreakerConfig, ResilienceConfig, ResilientClient, RetryBudgetConfig};

#[fh_rpc::service]
pub trait Flaky {
    async fn ping(&self, req: String) -> Result<String, RpcError>;
    async fn hang(&self, req: String) -> Result<String, RpcError>;
}

struct FlakyImpl {
    healthy: AtomicBool,
    attempts: AtomicU32,
    hang_entered: AtomicBool,
    hang_notify: tokio::sync::Notify,
}

impl Flaky for FlakyImpl {
    async fn ping(&self, req: String) -> Result<String, RpcError> {
        let n = self.attempts.fetch_add(1, Ordering::SeqCst);
        if req == "remote-busy" {
            return Err(RpcError::unavailable().with_message("remote busy"));
        }
        if !self.healthy.load(Ordering::SeqCst) || (req == "once" && n == 0) {
            return Err(RpcError::unavailable().with_message("down"));
        }
        Ok(format!("pong:{req}"))
    }

    async fn hang(&self, _req: String) -> Result<String, RpcError> {
        self.hang_entered.store(true, Ordering::SeqCst);
        self.hang_notify.notify_waiters();
        std::future::pending::<()>().await;
        Ok(String::new())
    }
}

async fn setup() -> (Server, Client, Arc<FlakyImpl>) {
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
        .await
        .unwrap();
    let addr = server.local_addr();
    let svc = Arc::new(FlakyImpl {
        healthy: AtomicBool::new(false),
        attempts: AtomicU32::new(0),
        hang_entered: AtomicBool::new(false),
        hang_notify: tokio::sync::Notify::new(),
    });
    register_flaky(&mut server, ArcImpl(Arc::clone(&svc))).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Flaky", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = Client::new(cfg).await.unwrap();
    (server, client, svc)
}

struct ArcImpl(Arc<FlakyImpl>);
impl Flaky for ArcImpl {
    async fn ping(&self, req: String) -> Result<String, RpcError> {
        self.0.ping(req).await
    }

    async fn hang(&self, req: String) -> Result<String, RpcError> {
        self.0.hang(req).await
    }
}

fn encode(client: &Client, s: &str) -> Vec<u8> {
    client.handle().encode_request(s).unwrap()
}

#[tokio::test]
async fn breaker_isolates_faults_and_recovers_after_force_close() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, svc) = setup().await;
        let resilient = ResilientClient::new(
            client.handle(),
            ResilienceConfig {
                breaker: CircuitBreakerConfig {
                    consecutive_failure_threshold: 2,
                    minimum_calls: 10,
                    open_duration: Duration::from_secs(30),
                    half_open_success_threshold: 1,
                    ..Default::default()
                },
                max_concurrent: Some(2),
                rate_limit: Some((1000, 10)),
                retry: None,
                retry_budget: None,
            },
        )
        .unwrap();

        let opts = || CallOptions::default().with_deadline(Duration::from_secs(2));
        let e1 = resilient
            .call_unary("Flaky/ping", encode(&client, "a"), opts())
            .await
            .unwrap_err();
        assert_eq!(e1.code(), StatusCode::Unavailable);
        let e2 = resilient
            .call_unary("Flaky/ping", encode(&client, "b"), opts())
            .await
            .unwrap_err();
        assert_eq!(e2.code(), StatusCode::Unavailable);
        assert_eq!(resilient.breaker().state(), fh_rpc_ext::BreakerState::Open);
        let attempts_before = svc.attempts.load(Ordering::SeqCst);

        // Fast local rejection, no server attempt.
        let rejected = resilient
            .call_unary("Flaky/ping", encode(&client, "c"), opts())
            .await
            .unwrap_err();
        assert_eq!(rejected.code(), StatusCode::Unavailable);
        assert!(rejected
            .message()
            .is_some_and(|m| m.contains("circuit breaker")));
        assert_eq!(svc.attempts.load(Ordering::SeqCst), attempts_before);

        // Recover: server healthy, operator/test force-closes breaker.
        svc.healthy.store(true, Ordering::SeqCst);
        resilient.breaker().force_close();
        let resp = resilient
            .call_unary("Flaky/ping", encode(&client, "ok"), opts())
            .await
            .unwrap();
        assert!(!resp.is_empty());
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}

#[tokio::test]
async fn retry_and_retry_budget_integrate_with_idempotent_calls() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, svc) = setup().await;
        svc.healthy.store(true, Ordering::SeqCst);
        let resilient = ResilientClient::new(
            client.handle(),
            ResilienceConfig {
                breaker: CircuitBreakerConfig {
                    consecutive_failure_threshold: 10,
                    ..Default::default()
                },
                max_concurrent: Some(4),
                rate_limit: None,
                retry: Some(RetryPolicy::new(2).with_initial_backoff(Duration::from_millis(1))),
                retry_budget: Some(RetryBudgetConfig {
                    max_tokens: 1.0,
                    refill_per_success: 0.0,
                    initial_tokens: 1.0,
                }),
            },
        )
        .unwrap();
        // Non-idempotent call fails without retry.
        let before = svc.attempts.load(Ordering::SeqCst);
        let err = resilient
            .call_unary(
                "Flaky/ping",
                encode(&client, "once"),
                CallOptions::default().with_deadline(Duration::from_secs(2)),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert_eq!(svc.attempts.load(Ordering::SeqCst), before + 1);

        // Idempotent call retries using the single budget token and succeeds
        // on the second attempt.
        svc.attempts.store(0, Ordering::SeqCst);
        let attempts_before = svc.attempts.load(Ordering::SeqCst);
        let budget = resilient.retry_budget().unwrap();
        assert!((budget.tokens() - 1.0).abs() < 1e-9);
        resilient
            .call_unary(
                "Flaky/ping",
                encode(&client, "once"),
                CallOptions::default()
                    .with_idempotent(true)
                    .with_deadline(Duration::from_secs(2)),
            )
            .await
            .unwrap();
        assert_eq!(svc.attempts.load(Ordering::SeqCst), attempts_before + 2);
        assert!(budget.tokens() < 1e-9);
        // Budget exhausted: another retryable call does not retry again.
        svc.healthy.store(false, Ordering::SeqCst);
        let attempts_before = svc.attempts.load(Ordering::SeqCst);
        let err = resilient
            .call_unary(
                "Flaky/ping",
                encode(&client, "x"),
                CallOptions::default()
                    .with_idempotent(true)
                    .with_deadline(Duration::from_secs(2)),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert_eq!(svc.attempts.load(Ordering::SeqCst), attempts_before + 1);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}

#[tokio::test]
async fn wait_for_ready_respects_retry_budget_and_remote_origin() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, svc) = setup().await;
        svc.healthy.store(true, Ordering::SeqCst);
        // Remote Unavailable must not be replayed by wait_for_ready.
        let resilient = ResilientClient::new(
            client.handle(),
            ResilienceConfig {
                breaker: CircuitBreakerConfig {
                    consecutive_failure_threshold: 100,
                    ..Default::default()
                },
                max_concurrent: Some(2),
                rate_limit: None,
                retry: None,
                retry_budget: Some(RetryBudgetConfig {
                    max_tokens: 1.0,
                    refill_per_success: 0.0,
                    initial_tokens: 1.0,
                }),
            },
        )
        .unwrap();
        svc.attempts.store(0, Ordering::SeqCst);
        let err = resilient
            .call_unary(
                "Flaky/ping",
                encode(&client, "remote-busy"),
                CallOptions::default()
                    .with_deadline(Duration::from_secs(2))
                    .with_wait_for_ready(true),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert_eq!(svc.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(resilient.retry_budget().unwrap().tokens(), 1.0);

        // Transport-level wait_for_ready consumes the shared retry budget and
        // stops once it is exhausted instead of waiting/spinning forever.
        // Keep the listener bound but never accept: connect succeeds while the
        // preface handshake times out as a pre-send transport failure.
        let _blackhole = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unused = _blackhole.local_addr().unwrap();
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("Flaky", vec![unused]);
        let mut ccfg = ClientConfig::default();
        ccfg.transport_mode = TransportMode::Tcp;
        ccfg.connect_timeout = Duration::from_millis(50);
        ccfg.resolver = resolver;
        let client2 = Client::new(ccfg).await.unwrap();
        let resilient2 = ResilientClient::new(
            client2.handle(),
            ResilienceConfig {
                breaker: CircuitBreakerConfig {
                    consecutive_failure_threshold: 100,
                    ..Default::default()
                },
                max_concurrent: Some(2),
                rate_limit: None,
                retry: None,
                retry_budget: Some(RetryBudgetConfig {
                    max_tokens: 1.0,
                    refill_per_success: 0.0,
                    initial_tokens: 1.0,
                }),
            },
        )
        .unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            resilient2.call_unary(
                "Flaky/ping",
                encode(&client2, "down"),
                CallOptions::default()
                    .with_deadline(Duration::from_secs(5))
                    .with_wait_for_ready(true),
            ),
        )
        .await
        .expect("wait_for_ready must respect retry budget")
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert_eq!(resilient2.retry_budget().unwrap().tokens(), 0.0);
        client2.close().await;
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}

#[tokio::test]
async fn dropped_inflight_call_does_not_refund_rate_token() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, svc) = setup().await;
        svc.healthy.store(true, Ordering::SeqCst);
        let resilient = Arc::new(
            ResilientClient::new(
                client.handle(),
                ResilienceConfig {
                    breaker: CircuitBreakerConfig {
                        consecutive_failure_threshold: 100,
                        ..Default::default()
                    },
                    max_concurrent: Some(1),
                    rate_limit: Some((1, 1)),
                    retry: None,
                    retry_budget: None,
                },
            )
            .unwrap(),
        );
        let req = encode(&client, "hang");
        let call = {
            let resilient = Arc::clone(&resilient);
            tokio::spawn(async move {
                resilient
                    .call_unary(
                        "Flaky/hang",
                        req,
                        CallOptions::default().with_deadline(Duration::from_secs(5)),
                    )
                    .await
            })
        };
        // Wait until the server handler is actually running (request sent).
        let wait = async {
            loop {
                let notified = svc.hang_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if svc.hang_entered.load(Ordering::SeqCst) {
                    return;
                }
                notified.await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("server never entered handler");
        // Dropping the caller future after the request reached the server must
        // not refund the rate token.
        call.abort();
        let _ = call.await;
        let err = resilient
            .call_unary(
                "Flaky/ping",
                encode(&client, "after-drop"),
                CallOptions::default().with_deadline(Duration::from_millis(100)),
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            StatusCode::DeadlineExceeded,
            "rate token was refunded for an in-flight dropped call: {err:?}"
        );
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}
