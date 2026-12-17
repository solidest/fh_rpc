#![cfg(all(feature = "serde-adapter", feature = "macros"))]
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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::message::{DecodeOwned, Encode};
use fh_rpc::{Client, ClientConfig, RpcError, Serde, Server, ServerConfig, TransportMode};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Inner {
    nums: Vec<i64>,
    label: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Payload {
    id: i64,
    ratio: f64,
    flag: bool,
    opt: Option<String>,
    inner: Inner,
    map: HashMap<String, i64>,
}

#[fh_rpc::service]
pub trait SerdeService {
    async fn roundtrip(&self, req: Serde<Payload>) -> Result<Serde<Payload>, RpcError>;
}

struct Svc;

impl SerdeService for Svc {
    async fn roundtrip(&self, req: Serde<Payload>) -> Result<Serde<Payload>, RpcError> {
        Ok(req)
    }
}

#[test]
fn serde_wrapper_roundtrip_deterministic() {
    let mut map = HashMap::new();
    map.insert("a".to_string(), 1);
    map.insert("b".to_string(), 2);
    let p = Payload {
        id: 7,
        ratio: 1.5,
        flag: true,
        opt: Some("hello".into()),
        inner: Inner {
            nums: vec![1, 2, 3],
            label: "L".into(),
        },
        map,
    };
    let mut a = Vec::new();
    let mut b = Vec::new();
    Serde(p.clone()).encode(&mut a).unwrap();
    Serde(p.clone()).encode(&mut b).unwrap();
    assert_eq!(a, b);
    let decoded = Serde::<Payload>::decode_owned(bytes::Bytes::from(a)).unwrap();
    assert_eq!(decoded.0, p);
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serde_service_over_rpc() {
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
        .await
        .unwrap();
    let addr = server.local_addr();
    register_serde_service(&mut server, Svc).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("SerdeService", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = Client::new(cfg).await.unwrap();
    let stub = SerdeServiceClient::new(client.handle());
    let mut map = HashMap::new();
    map.insert("k".to_string(), 42);
    let p = Payload {
        id: 9,
        ratio: 2.25,
        flag: false,
        opt: None,
        inner: Inner {
            nums: vec![-1, 0, 1],
            label: "inner".into(),
        },
        map,
    };
    let out = stub
        .roundtrip_with(
            fh_rpc::CallOptions::deadline(Duration::from_secs(3)),
            Serde(p.clone()),
        )
        .await
        .unwrap();
    assert_eq!(out.0, p);
    client.close().await;
    server.shutdown().await;
}
}
