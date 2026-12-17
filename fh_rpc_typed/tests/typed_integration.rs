#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{Client, ClientConfig, RpcError, Server, ServerConfig, TransportMode};
use fh_rpc_typed::{Deserialize, Serialize, Typed};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Address {
    city: String,
    zip: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Kind {
    Basic,
    Ranked(u32),
    Named { label: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Request {
    id: u64,
    addr: Address,
    kinds: Vec<Kind>,
    note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Response {
    echo: Request,
    accepted: bool,
}

#[fh_rpc::service]
pub trait TypedEcho {
    async fn echo(&self, req: Typed<Request>) -> Result<Typed<Response>, RpcError>;
}

struct TypedEchoImpl;

impl TypedEcho for TypedEchoImpl {
    async fn echo(&self, req: Typed<Request>) -> Result<Typed<Response>, RpcError> {
        Ok(Typed(Response {
            echo: req.0,
            accepted: true,
        }))
    }
}

#[tokio::test]
async fn typed_messages_roundtrip_over_rpc() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
            .await
            .unwrap();
        let addr = server.local_addr();
        register_typed_echo(&mut server, TypedEchoImpl).unwrap();
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("TypedEcho", vec![addr]);
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.resolver = resolver;
        let client = Client::new(cfg).await.unwrap();
        let stub: TypedEchoClient = client.stub();

        let request = Request {
            id: 9,
            addr: Address {
                city: "Lyon".into(),
                zip: None,
            },
            kinds: vec![
                Kind::Basic,
                Kind::Ranked(3),
                Kind::Named { label: "x".into() },
            ],
            note: Some("hi".into()),
        };
        let resp = stub
            .echo_with(
                fh_rpc::CallOptions::deadline(Duration::from_secs(3)),
                Typed(request.clone()),
            )
            .await
            .unwrap();
        assert!(resp.0.accepted);
        assert_eq!(resp.0.echo, request);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}
