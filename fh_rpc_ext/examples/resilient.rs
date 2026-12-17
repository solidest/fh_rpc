//! Example: circuit breaker + concurrency/rate limits + retry budget around a
//! generated fh_rpc service stub.
//!
//! Run with: `cargo run --manifest-path fh_rpc_ext/Cargo.toml --example resilient`
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, RetryPolicy, RpcError, Server, ServerConfig, StatusCode,
    TransportMode,
};
use fh_rpc_ext::{CircuitBreakerConfig, ResilienceConfig, ResilientClient, RetryBudgetConfig};

#[fh_rpc::service]
pub trait Echo {
    async fn echo(&self, req: String) -> Result<String, RpcError>;
}

struct FlakyEcho {
    attempts: AtomicU32,
}

impl Echo for FlakyEcho {
    async fn echo(&self, req: String) -> Result<String, RpcError> {
        let n = self.attempts.fetch_add(1, Ordering::Relaxed);
        if req == "always-fail" || n == 0 {
            return Err(RpcError::unavailable().with_message("simulated outage"));
        }
        Ok(format!("echo:{req}"))
    }
}

fn encode(client: &Client, s: &str) -> Vec<u8> {
    client.handle().encode_request(s).expect("encode request")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut server = Server::bind("127.0.0.1:0".parse()?, ServerConfig::default()).await?;
    let addr = server.local_addr();
    register_echo(
        &mut server,
        FlakyEcho {
            attempts: AtomicU32::new(0),
        },
    )?;
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Echo", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = Client::new(cfg).await?;

    let resilient = ResilientClient::new(
        client.handle(),
        ResilienceConfig {
            breaker: CircuitBreakerConfig {
                consecutive_failure_threshold: 2,
                minimum_calls: 10,
                open_duration: Duration::from_secs(30),
                ..Default::default()
            },
            max_concurrent: Some(4),
            rate_limit: Some((100, 10)),
            retry: Some(RetryPolicy::new(2).with_initial_backoff(Duration::from_millis(5))),
            retry_budget: Some(RetryBudgetConfig {
                max_tokens: 5.0,
                refill_per_success: 0.5,
                initial_tokens: 2.0,
            }),
        },
    )?;

    // idempotent=true enables the wrapper's retry loop; first attempt fails
    // Unavailable, second succeeds, consuming one retry-budget token.
    let opts = CallOptions::default()
        .with_idempotent(true)
        .with_deadline(Duration::from_secs(3));
    let _resp = resilient
        .call_unary("Echo/echo", encode(&client, "ok"), opts.clone())
        .await?;
    println!("resilient call succeeded");
    println!(
        "retry budget tokens left: {}",
        resilient.retry_budget().unwrap().tokens()
    );

    // Two consecutive failures trip the breaker: the next call is rejected
    // locally as Unavailable without touching the transport.
    let fail_opts = CallOptions::default()
        .with_idempotent(false)
        .with_deadline(Duration::from_secs(3));
    let _ = resilient
        .call_unary(
            "Echo/echo",
            encode(&client, "always-fail"),
            fail_opts.clone(),
        )
        .await;
    let _ = resilient
        .call_unary(
            "Echo/echo",
            encode(&client, "always-fail"),
            fail_opts.clone(),
        )
        .await;
    println!("breaker state: {:?}", resilient.breaker().state());
    let rejected = resilient
        .call_unary("Echo/echo", encode(&client, "ok"), fail_opts)
        .await
        .unwrap_err();
    assert_eq!(rejected.code(), StatusCode::Unavailable);
    println!("breaker rejection: {:?}", rejected.code());

    // Operators/diagnostics can inspect the budget; admin hooks can force-close
    // the breaker in tests/tools.
    resilient.breaker().force_close();
    println!(
        "breaker state after force_close: {:?}",
        resilient.breaker().state()
    );

    client.close().await;
    server.shutdown().await;
    Ok(())
}
