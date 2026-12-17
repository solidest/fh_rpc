#![cfg(feature = "macros")]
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

use std::sync::Arc;
use std::time::Duration;

use fh_data::{Doc, DocBuilder};
use fh_rpc::{RequestStream, ResponseSink, RpcError};

#[fh_rpc::service]
pub trait DeviceControl {
    async fn ping(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
    async fn add(&self, a: i64) -> Result<i64, RpcError>;
    async fn status_stream(&self, req: Doc<'_>, tx: ResponseSink<Doc<'_>>) -> Result<(), RpcError>;
    async fn upload(&self, req: RequestStream<String>) -> Result<String, RpcError>;
    async fn bidi(
        &self,
        req: RequestStream<Doc<'_>>,
        tx: ResponseSink<Doc<'_>>,
    ) -> Result<(), RpcError>;
}

struct Device;

impl DeviceControl for Device {
    async fn ping<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        Ok(req)
    }

    async fn add(&self, a: i64) -> Result<i64, RpcError> {
        Ok(a + 1)
    }

    async fn status_stream<'a, 'b>(
        &self,
        req: Doc<'a>,
        tx: ResponseSink<Doc<'b>>,
    ) -> Result<(), RpcError> {
        tx.send(&req).await?;
        tx.send(&req).await?;
        Ok(())
    }

    async fn upload(&self, mut req: RequestStream<String>) -> Result<String, RpcError> {
        let mut out = String::new();
        while let Some(msg) = req.next().await {
            out.push_str(&msg?);
        }
        Ok(out)
    }

    async fn bidi<'a, 'b>(
        &self,
        mut req: RequestStream<Doc<'a>>,
        tx: ResponseSink<Doc<'b>>,
    ) -> Result<(), RpcError> {
        while let Some(msg) = req.next().await {
            let doc = msg?;
            tx.send(doc).await?;
        }
        Ok(())
    }
}

fn build_doc(v: i64) -> Doc<'static> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"value").unwrap();
    b.int(v).unwrap();
    b.end_object().unwrap();
    b.finish().unwrap()
}

fn get_value(doc: &Doc<'_>) -> i64 {
    doc.get_path("value").and_then(|n| n.as_i64()).unwrap()
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn macro_all_four_modes_tcp() {
    let mut server = fh_rpc::Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        fh_rpc::ServerConfig::default(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    register_device_control(&mut server, Device).unwrap();

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("DeviceControl", vec![addr]);
    let mut cfg = fh_rpc::ClientConfig::default();
    cfg.transport_mode = fh_rpc::TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = fh_rpc::Client::new(cfg).await.unwrap();
    let stub = DeviceControlClient::new(client.handle());
    let opts = || fh_rpc::CallOptions::deadline(Duration::from_secs(3));

    // Unary Doc roundtrip
    let resp = stub.ping_with(opts(), build_doc(42)).await.unwrap();
    assert_eq!(get_value(&resp.as_doc()), 42);

    // Unary primitive
    assert_eq!(stub.add(3).await.unwrap(), 4);

    // Server stream
    let mut stream = stub.status_stream(build_doc(7)).await.unwrap();
    let mut count = 0;
    while let Some(msg) = stream.message().await {
        let msg = msg.unwrap();
        assert_eq!(get_value(&msg.as_doc()), 7);
        count += 1;
    }
    assert_eq!(count, 2);

    // Client stream
    let mut call = stub.upload().await.unwrap();
    call.send("hello ".to_string()).await.unwrap();
    call.send("world".to_string()).await.unwrap();
    assert_eq!(call.finish().await.unwrap(), "hello world");

    // Bidi
    let mut bidi = stub.bidi().await.unwrap();
    bidi.send(build_doc(1)).await.unwrap();
    bidi.send(build_doc(2)).await.unwrap();
    bidi.finish_send().await.unwrap();
    let mut got = Vec::new();
    while let Some(msg) = bidi.message().await {
        let msg = msg.unwrap();
        got.push(get_value(&msg.as_doc()));
    }
    assert_eq!(got, vec![1, 2]);

    client.close().await;
    server.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn macro_ipc_all_four_modes() {
    let ns = format!(
        "fh_rpc_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(1)
    );
    let mut scfg = fh_rpc::ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    let mut server = fh_rpc::Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    register_device_control(&mut server, Device).unwrap();

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("DeviceControl", vec![addr]);
    let mut cfg = fh_rpc::ClientConfig::default();
    cfg.transport_mode = fh_rpc::TransportMode::Ipc;
    cfg.ipc.namespace = ns;
    cfg.resolver = resolver;
    cfg.connect_timeout = Duration::from_secs(5);
    let client = fh_rpc::Client::new(cfg).await.unwrap();
    let stub = DeviceControlClient::new(client.handle());
    let opts = || fh_rpc::CallOptions::deadline(Duration::from_secs(5));

    let resp = tokio::time::timeout(
        Duration::from_secs(8),
        stub.ping_with(opts(), build_doc(42)),
    )
    .await
    .expect("timeout")
    .expect("ipc ping");
    assert_eq!(get_value(&resp.as_doc()), 42);

    assert_eq!(stub.add(3).await.unwrap(), 4);

    let mut stream = stub.status_stream(build_doc(7)).await.unwrap();
    let mut count = 0;
    while let Some(msg) = stream.message().await {
        let msg = msg.unwrap();
        assert_eq!(get_value(&msg.as_doc()), 7);
        count += 1;
    }
    assert_eq!(count, 2);

    let mut call = stub.upload().await.unwrap();
    call.send("hello ".to_string()).await.unwrap();
    call.send("world".to_string()).await.unwrap();
    assert_eq!(call.finish().await.unwrap(), "hello world");

    let mut bidi = stub.bidi().await.unwrap();
    bidi.send(build_doc(1)).await.unwrap();
    bidi.send(build_doc(2)).await.unwrap();
    bidi.finish_send().await.unwrap();
    let mut got = Vec::new();
    while let Some(msg) = bidi.message().await {
        let msg = msg.unwrap();
        got.push(get_value(&msg.as_doc()));
    }
    assert_eq!(got, vec![1, 2]);

    client.close().await;
    server.shutdown().await;
}
}

#[fh_rpc::service]
#[fh_rpc(name = "RenamedService", register_fn = "register_renamed_svc")]
pub trait Renamed {
    async fn ping(&self, req: i64) -> Result<i64, RpcError>;
}

struct RenamedImpl;
impl Renamed for RenamedImpl {
    async fn ping(&self, req: i64) -> Result<i64, RpcError> {
        Ok(req * 2)
    }
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn macro_name_and_register_fn_override() {
    let mut server = fh_rpc::Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        fh_rpc::ServerConfig::default(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    register_renamed_svc(&mut server, RenamedImpl).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("RenamedService", vec![addr]);
    let mut cfg = fh_rpc::ClientConfig::default();
    cfg.transport_mode = fh_rpc::TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = fh_rpc::Client::new(cfg).await.unwrap();
    let stub = RenamedClient::new(client.handle());
    assert_eq!(stub.ping(21).await.unwrap(), 42);
    client.close().await;
    server.shutdown().await;
}
}

#[fh_rpc::service]
pub trait ExplicitLifetime {
    async fn echo<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError>;
}

struct ExplicitLifetimeImpl;
impl ExplicitLifetime for ExplicitLifetimeImpl {
    async fn echo<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        Ok(req)
    }
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn macro_explicit_method_lifetime_declaration() {
    let mut server = fh_rpc::Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        fh_rpc::ServerConfig::default(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    register_explicit_lifetime(&mut server, ExplicitLifetimeImpl).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("ExplicitLifetime", vec![addr]);
    let mut cfg = fh_rpc::ClientConfig::default();
    cfg.transport_mode = fh_rpc::TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = fh_rpc::Client::new(cfg).await.unwrap();
    let stub = ExplicitLifetimeClient::new(client.handle());
    let resp = tokio::time::timeout(Duration::from_secs(2), stub.echo(build_doc(9)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(get_value(&resp.as_doc()), 9);
    client.close().await;
    server.shutdown().await;
}
}

#[fh_rpc::service]
pub trait RawMethodName {
    async fn r#type(&self, req: i64) -> Result<i64, RpcError>;
}

struct RawMethodImpl;
impl RawMethodName for RawMethodImpl {
    async fn r#type(&self, req: i64) -> Result<i64, RpcError> {
        Ok(req + 10)
    }
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn macro_raw_method_identifier_uses_plain_route() {
    let mut server = fh_rpc::Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        fh_rpc::ServerConfig::default(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    register_raw_method_name(&mut server, RawMethodImpl).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("RawMethodName", vec![addr]);
    let mut cfg = fh_rpc::ClientConfig::default();
    cfg.transport_mode = fh_rpc::TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = fh_rpc::Client::new(cfg).await.unwrap();
    let stub = RawMethodNameClient::new(client.handle());
    let resp = tokio::time::timeout(Duration::from_secs(2), stub.r#type(5))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resp, 15);
    let bytes = client.handle().encode_request(&1i64).unwrap();
    let out = tokio::time::timeout(
        Duration::from_secs(2),
        client.handle().call_unary_bytes(
            "RawMethodName/type",
            bytes,
            fh_rpc::CallOptions::deadline(Duration::from_secs(2)),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(<i64 as fh_rpc::Decode>::decode(out.as_slice()).unwrap(), 11);
    client.close().await;
    server.shutdown().await;
}
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BorrowedView<'a>(&'a str);

impl<'a> fh_rpc::Encode for BorrowedView<'a> {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), fh_rpc::EncodeError> {
        let owned = self.0.to_string();
        fh_rpc::Encode::encode(&owned, out)
    }
}

impl<'a> fh_rpc::ServerMessage for BorrowedView<'a> {
    type Owned = OwnedView;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedView(String);

impl fh_rpc::DecodeOwned for OwnedView {
    fn decode_owned(src: bytes::Bytes) -> Result<Self, fh_rpc::DecodeError> {
        let s = <String as fh_rpc::DecodeOwned>::decode_owned(src)?;
        Ok(OwnedView(s))
    }
}

#[fh_rpc::service]
pub trait LifetimeOwnedService {
    async fn fetch<'a>(&self, req: Doc<'a>) -> Result<BorrowedView<'a>, RpcError>;
}

struct LifetimeOwnedImpl;

impl LifetimeOwnedService for LifetimeOwnedImpl {
    async fn fetch<'a>(&self, _req: Doc<'a>) -> Result<BorrowedView<'a>, RpcError> {
        Ok(BorrowedView("fetched"))
    }
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn macro_custom_lifetime_server_message_owned_compiles_and_roundtrips() {
    let mut server = fh_rpc::Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        fh_rpc::ServerConfig::default(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    register_lifetime_owned_service(&mut server, LifetimeOwnedImpl).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("LifetimeOwnedService", vec![addr]);
    let mut cfg = fh_rpc::ClientConfig::default();
    cfg.transport_mode = fh_rpc::TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = fh_rpc::Client::new(cfg).await.unwrap();
    let stub = LifetimeOwnedServiceClient::new(client.handle());
    let out: OwnedView = tokio::time::timeout(Duration::from_secs(2), stub.fetch(build_doc(3)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out, OwnedView("fetched".to_string()));
    client.close().await;
    server.shutdown().await;
}
}

#[fh_rpc::service]
pub trait DelegatedLifetime {
    async fn fetch<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError>;
}

#[allow(dead_code)]
struct InnerLifetime;
impl DelegatedLifetime for InnerLifetime {
    async fn fetch<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        Ok(req)
    }
}

/// Wrapper/delegating implementation must compile: the normalized trait
/// method must not bind `&self` to the request lifetime.
#[allow(dead_code)]
struct WrappedLifetime {
    inner: InnerLifetime,
}
impl DelegatedLifetime for WrappedLifetime {
    async fn fetch<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        self.inner.fetch(req).await
    }
}
