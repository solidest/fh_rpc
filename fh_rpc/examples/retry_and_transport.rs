//! Adaptive transport selection (Auto -> IPC when available, TCP otherwise)
//! with call-level retry on an idempotent unary method.
//!
//! Run with: `cargo run -p fh_rpc --example retry_and_transport --features macros`
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, RetryPolicy, RpcError, Server, ServerConfig, TransportMode,
};

#[fh_rpc::service]
pub trait FlakyEcho {
    #[fh_rpc(idempotent)]
    async fn echo(&self, req: String) -> Result<String, RpcError>;
}

struct FlakyImpl {
    attempts: AtomicU32,
}

impl FlakyEcho for FlakyImpl {
    async fn echo(&self, req: String) -> Result<String, RpcError> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(RpcError::unavailable().with_message("transient failure"));
        }
        Ok(format!("echo:{req}"))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut server = Server::bind("127.0.0.1:0".parse()?, ServerConfig::default()).await?;
    let addr = server.local_addr();
    let svc = Arc::new(FlakyImpl {
        attempts: AtomicU32::new(0),
    });
    register_flaky_echo(&mut server, ArcImpl(Arc::clone(&svc)))?;

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("FlakyEcho", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Auto;
    cfg.resolver = resolver;
    cfg.retry = Some(
        RetryPolicy::new(2)
            .with_initial_backoff(Duration::from_millis(5))
            .with_total_budget(Duration::from_secs(2)),
    );
    let client = Client::new(cfg).await?;
    let stub: FlakyEchoClient = client.stub();
    let opts = CallOptions::deadline(Duration::from_secs(3));
    let resp = stub.echo_with(opts, String::from("hello")).await?;
    println!(
        "retry succeeded after {} attempts: {resp}",
        svc.attempts.load(Ordering::SeqCst)
    );
    for ep in client.diagnostics() {
        println!(
            "auto transport selection: transport={:?} scope={:?} healthy={}",
            ep.transport, ep.scope, ep.healthy
        );
    }
    client.close().await;
    server.shutdown().await;
    Ok(())
}

struct ArcImpl(Arc<FlakyImpl>);
impl FlakyEcho for ArcImpl {
    async fn echo(&self, req: String) -> Result<String, RpcError> {
        self.0.echo(req).await
    }
}
