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

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::message::Decode;
use fh_rpc::proto::CallMode;
use fh_rpc::server::{Server, ServerCall};
use fh_rpc::{CallOptions, Client, ClientConfig, RpcError, ServerConfig, TransportMode};

fn echo_dispatch(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let msg = call.recv_unary_message().await?;
            let req = <String as Decode>::decode(msg.as_slice())
                .map_err(|e| RpcError::invalid_argument().with_message(format!("decode: {e}")))?;
            call.send_message(&req).await?;
            call.finish_ok().await?;
            Ok(())
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_unary_manual_dispatch() {
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
        .await
        .expect("bind");
    let addr = server.local_addr();
    server
        .register_method("Test", "echo", CallMode::Unary, Arc::new(()), echo_dispatch)
        .expect("register");

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Test", vec![addr]);
    let config = ClientConfig {
        transport_mode: TransportMode::Tcp,
        resolver,
        ..ClientConfig::default()
    };
    let client = Client::new(config).await.expect("client");
    let handle = client.handle();
    let req_bytes = handle.encode_request(&"ping".to_string()).unwrap();
    let msg = tokio::time::timeout(
        Duration::from_secs(5),
        handle.call_unary_bytes(
            "Test/echo",
            req_bytes,
            CallOptions::deadline(Duration::from_secs(3)),
        ),
    )
    .await
    .expect("timeout")
    .expect("call");
    let s = <String as fh_rpc::DecodeOwned>::decode_owned(msg.into_payload().into_bytes()).unwrap();
    assert_eq!(s, "ping");
    client.close().await;
    server.shutdown().await;
}
}
