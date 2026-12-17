//! Read-only server service/method listing and endpoint diagnostics dump.
//!
//! Run with: `cargo run -p fh_rpc --example inspect --features macros`
#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{CallOptions, Client, ClientConfig, RpcError, Server, ServerConfig, TransportMode};

#[fh_rpc::service]
pub trait Inventory {
    async fn get(&self, id: i64) -> Result<i64, RpcError>;
    async fn list(&self, req: fh_data::Doc<'_>) -> Result<fh_data::Doc<'_>, RpcError>;
    async fn watch(
        &self,
        req: fh_data::Doc<'_>,
        tx: fh_rpc::ResponseSink<fh_data::Doc<'_>>,
    ) -> Result<(), RpcError>;
}

struct InventoryImpl;

impl Inventory for InventoryImpl {
    async fn get(&self, id: i64) -> Result<i64, RpcError> {
        Ok(id)
    }
    async fn list<'a>(&self, req: fh_data::Doc<'a>) -> Result<fh_data::Doc<'a>, RpcError> {
        Ok(req)
    }
    async fn watch<'a, 'b>(
        &self,
        _req: fh_data::Doc<'a>,
        _tx: fh_rpc::ResponseSink<fh_data::Doc<'b>>,
    ) -> Result<(), RpcError> {
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut server = Server::bind("127.0.0.1:0".parse()?, ServerConfig::default()).await?;
    let addr = server.local_addr();
    register_inventory(&mut server, InventoryImpl)?;

    // Server-side read-only registration snapshot.
    let diag = server.diagnostics();
    println!("server {} (shutdown={})", addr, diag.shutdown);
    println!(
        "active connections: {}, active calls: {}",
        diag.active_connections, diag.active_calls
    );
    for svc in server.services() {
        println!("service {} [{}]", svc.name, svc.status.as_str());
        for m in svc.methods {
            println!("  {} ({:?})", m.route, m.mode);
        }
    }

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Inventory", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = Client::new(cfg).await?;
    let stub: InventoryClient = client.stub();
    let _ = stub
        .get_with(CallOptions::deadline(Duration::from_secs(3)), 1)
        .await?;

    // Client-side endpoint/transport diagnostics snapshot.
    for ep in client.diagnostics() {
        println!(
            "endpoint {} transport={:?} scope={:?} healthy={} services={:?}",
            ep.address, ep.transport, ep.scope, ep.healthy, ep.service_status
        );
    }
    client.close().await;
    server.shutdown().await;
    Ok(())
}
