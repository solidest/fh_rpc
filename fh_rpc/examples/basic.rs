//! Basic end-to-end example covering all four call modes and cancellation.
//!
//! Run with: `cargo run -p fh_rpc --example basic`
#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use fh_data::{Doc, DocBuilder};
use fh_rpc::{
    CallOptions, CancelToken, Client, ClientConfig, RequestStream, ResponseSink, RpcError, Server,
    ServerConfig, TransportMode,
};

#[fh_rpc::service]
pub trait DeviceControl {
    async fn ping(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
    async fn status_stream(&self, req: Doc<'_>, tx: ResponseSink<Doc<'_>>) -> Result<(), RpcError>;
    async fn upload(&self, req: RequestStream<String>) -> Result<String, RpcError>;
    async fn bidi(
        &self,
        req: RequestStream<String>,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError>;
    async fn slow(&self, req: i64) -> Result<i64, RpcError>;
}

struct Device;

impl DeviceControl for Device {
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

    async fn upload(&self, mut req: RequestStream<String>) -> Result<String, RpcError> {
        let mut out = String::new();
        while let Some(msg) = req.next().await {
            out.push_str(&msg?);
        }
        Ok(out)
    }

    async fn bidi(
        &self,
        mut req: RequestStream<String>,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError> {
        while let Some(msg) = req.next().await {
            tx.send(msg?).await?;
        }
        Ok(())
    }

    async fn slow(&self, req: i64) -> Result<i64, RpcError> {
        tokio::time::sleep(Duration::from_millis(req.max(0) as u64)).await;
        Ok(req)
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
    // Server exposes both TCP and iceoryx2 IPC entries by default.
    let mut server = Server::bind("127.0.0.1:0".parse()?, ServerConfig::default()).await?;
    let addr = server.local_addr();
    register_device_control(&mut server, Device)?;
    println!("server listening on {addr} (TCP + IPC when available)");

    // Client resolves the service name to the bound endpoint. The default
    // TransportMode::Auto selects IPC for local targets when available and
    // falls back to loopback TCP otherwise.
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("DeviceControl", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.resolver = resolver;
    // Force TCP for deterministic output on every platform:
    cfg.transport_mode = TransportMode::Tcp;
    let client = Client::new(cfg).await?;
    let stub: DeviceControlClient = client.stub();
    let opts = || CallOptions::deadline(Duration::from_secs(3));

    // 1. Unary
    let resp = stub.ping_with(opts(), make_doc(42)).await?;
    println!(
        "unary ping -> {:?}",
        resp.as_doc().get_path("value").and_then(|n| n.as_i64())
    );

    // 2. Server streaming
    let mut stream = stub.status_stream_with(opts(), make_doc(7)).await?;
    while let Some(msg) = stream.message().await {
        let msg = msg?;
        println!(
            "server-stream message -> {:?}",
            msg.as_doc().get_path("value").and_then(|n| n.as_i64())
        );
    }

    // 3. Client streaming
    let mut upload = stub.upload_with(opts()).await?;
    upload.send("hello ".to_string()).await?;
    upload.send("fh_rpc".to_string()).await?;
    println!("client-stream result -> {}", upload.finish().await?);

    // 4. Bidirectional streaming
    let mut bidi = stub.bidi_with(opts()).await?;
    bidi.send("one".to_string()).await?;
    bidi.send("two".to_string()).await?;
    bidi.finish_send().await?;
    while let Some(msg) = bidi.message().await {
        println!("bidi message -> {}", msg?);
    }

    // 5. Cancellation
    let (cancel_handle, cancel_token) = CancelToken::new();
    let stub2 = stub.clone();
    let task = tokio::spawn(async move {
        stub2
            .slow_with(CallOptions::default().with_cancel_token(cancel_token), 5000)
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancel_handle.cancel();
    println!("cancelled call -> {:?}", task.await?);

    client.close().await;
    server.shutdown().await;
    Ok(())
}
