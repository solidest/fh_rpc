//! Load balancing across two backends with native tracing output and an
//! active health check.
//!
//! Run with: `cargo run -p fh_rpc --example tracing_lb`
#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, HealthCheckConfig, RpcError, Server, ServerConfig,
    TransportMode,
};

#[fh_rpc::service]
pub trait Echo {
    async fn echo(&self, req: String) -> Result<String, RpcError>;
}

struct EchoImpl(&'static str);

impl Echo for EchoImpl {
    async fn echo(&self, req: String) -> Result<String, RpcError> {
        Ok(format!("{}:{req}", self.0))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_target(false)
        .init();

    let mut s1 = Server::bind("127.0.0.1:0".parse()?, {
        let mut c = ServerConfig::default();
        c.ipc.enabled = false;
        c
    })
    .await?;
    register_echo(&mut s1, EchoImpl("backend-1"))?;
    let mut s2 = Server::bind("127.0.0.1:0".parse()?, {
        let mut c = ServerConfig::default();
        c.ipc.enabled = false;
        c
    })
    .await?;
    register_echo(&mut s2, EchoImpl("backend-2"))?;

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Echo", vec![s1.local_addr(), s2.local_addr()]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    cfg.load_balancer = Arc::new(fh_rpc::RoundRobin::new());
    cfg.health_check = Some(HealthCheckConfig {
        interval: Duration::from_millis(500),
        timeout: Duration::from_millis(200),
        unhealthy_threshold: 2,
        healthy_threshold: 1,
    });
    let client = Client::new(cfg).await?;
    let stub: EchoClient = client.stub();
    let opts = || CallOptions::deadline(Duration::from_secs(2));
    for i in 0..4 {
        let out = stub.echo_with(opts(), format!("req-{i}")).await?;
        println!("call {i} -> {out}");
    }
    client.close().await;
    s1.shutdown().await;
    s2.shutdown().await;
    Ok(())
}
