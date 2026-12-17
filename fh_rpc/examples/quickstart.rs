//! Complete runnable version of the README quick start (compiled and executed
//! in CI). Covers service definition, implementation, server registration,
//! client resolution and unary + server-streaming calls.
//!
//! Run with: `cargo run -p fh_rpc --example quickstart --features macros`
#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use fh_data::{Doc, DocBuilder};
use fh_rpc::{
    CallOptions, Client, ClientConfig, DocBuf, ResponseSink, RpcError, Server, ServerConfig,
    StaticResolver, TransportMode,
};

#[fh_rpc::service]
pub trait DeviceControl {
    async fn ping(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
    async fn status_stream(&self, req: Doc<'_>, tx: ResponseSink<Doc<'_>>) -> Result<(), RpcError>;
}

struct MyDevice;

impl DeviceControl for MyDevice {
    async fn ping<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        Ok(req)
    }

    async fn status_stream<'a, 'b>(
        &self,
        req: Doc<'a>,
        tx: ResponseSink<Doc<'b>>,
    ) -> Result<(), RpcError> {
        tx.send(&req).await?;
        tx.send(&req).await
    }
}

fn make_doc(value: i64) -> Doc<'static> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"value").unwrap();
    b.int(value).unwrap();
    b.end_object().unwrap();
    b.finish().unwrap()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "127.0.0.1:0".parse()?;
    let mut server = Server::bind(addr, ServerConfig::default()).await?;
    let addr = server.local_addr();
    register_device_control(&mut server, MyDevice)?;

    let resolver = Arc::new(StaticResolver::new());
    resolver.insert("DeviceControl", vec![addr]);
    let mut config = ClientConfig::default();
    config.resolver = resolver;
    config.transport_mode = TransportMode::Tcp; // Auto would prefer IPC when available
    let client = Client::new(config).await?;

    let stub = DeviceControlClient::new(client.handle());
    let resp: DocBuf = stub
        .ping_with(CallOptions::deadline(Duration::from_secs(2)), make_doc(1))
        .await?;
    println!(
        "ping value={:?}",
        resp.as_doc().get_path("value").and_then(|n| n.as_i64())
    );

    let resp: DocBuf = stub
        .ping_with(
            CallOptions::deadline(Duration::from_millis(500)),
            make_doc(2),
        )
        .await?;
    println!(
        "ping value={:?}",
        resp.as_doc().get_path("value").and_then(|n| n.as_i64())
    );

    let mut stream = stub
        .status_stream_with(CallOptions::deadline(Duration::from_secs(2)), make_doc(3))
        .await?;
    while let Some(msg) = stream.message().await {
        let doc = msg?;
        println!(
            "stream value={:?}",
            doc.as_doc().get_path("value").and_then(|n| n.as_i64())
        );
    }

    client.close().await;
    server.shutdown().await;
    Ok(())
}
