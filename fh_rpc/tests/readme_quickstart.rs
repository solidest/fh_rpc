#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default)]
//! Compile+run check mirroring the README quick start (WP-E2).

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
        tx.send(&req).await
    }
}

fn make_doc(v: i64) -> Doc<'static> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"value").unwrap();
    b.int(v).unwrap();
    b.end_object().unwrap();
    b.finish().unwrap()
}

#[tokio::test]
async fn readme_quickstart_compiles_and_runs() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
            .await
            .unwrap();
        let addr = server.local_addr();
        register_device_control(&mut server, MyDevice).unwrap();

        let resolver = Arc::new(StaticResolver::new());
        resolver.insert("DeviceControl", vec![addr]);
        let mut config = ClientConfig::default();
        config.resolver = resolver;
        config.transport_mode = TransportMode::Tcp;
        let client = Client::new(config).await.unwrap();
        let stub = DeviceControlClient::new(client.handle());

        let resp: DocBuf = stub
            .ping_with(CallOptions::deadline(Duration::from_secs(2)), make_doc(1))
            .await
            .unwrap();
        assert_eq!(
            resp.as_doc().get_path("value").and_then(|n| n.as_i64()),
            Some(1)
        );
        let mut stream = stub
            .status_stream_with(CallOptions::deadline(Duration::from_secs(2)), make_doc(3))
            .await
            .unwrap();
        let msg = stream.message().await.unwrap().unwrap();
        assert_eq!(
            msg.as_doc().get_path("value").and_then(|n| n.as_i64()),
            Some(3)
        );
        assert!(stream.message().await.is_none());
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("readme quickstart timed out");
}
