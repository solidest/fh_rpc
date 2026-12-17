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
use fh_rpc::server::{ServerCall, ServiceDescriptor, ServiceSet};
use fh_rpc::{
    CallOptions, Client, ClientConfig, RequestStream, ResponseSink, RpcError, Server, ServerConfig,
    TransportMode,
};

fn decode_string(msg: fh_rpc::message::Message) -> Result<String, RpcError> {
    let bytes = msg.as_slice().to_vec();
    <String as Decode>::decode(&bytes)
        .map_err(|e| RpcError::invalid_argument().with_message(format!("{e}")))
}

fn dispatch_unary(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let msg = call.recv_unary_message().await?;
            let req = decode_string(msg)?;
            call.send_message(&format!("echo:{req}")).await?;
            call.finish_ok().await?;
            Ok(())
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn dispatch_server_stream(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let msg = call
                .recv_message()
                .await?
                .ok_or_else(|| RpcError::invalid_argument().with_message("missing request"))?;
            let req = decode_string(msg)?;
            let tx = ResponseSink::<String>::new(call.clone());
            for i in 0..3 {
                tx.send(format!("{req}-{i}")).await?;
            }
            call.finish_ok().await?;
            Ok(())
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn dispatch_client_stream(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let mut stream = RequestStream::<String>::new(call.clone());
            let mut out = String::new();
            while let Some(msg) = stream.next().await {
                out.push_str(&msg?);
            }
            call.send_message(&format!("sum:{out}")).await?;
            call.finish_ok().await?;
            Ok(())
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

fn dispatch_bidi(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let mut stream = RequestStream::<String>::new(call.clone());
            let tx = ResponseSink::<String>::new(call.clone());
            while let Some(msg) = stream.next().await {
                tx.send(format!("bidi:{}", msg?)).await?;
            }
            call.finish_ok().await?;
            Ok(())
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

struct ManualSet;

impl ServiceSet for ManualSet {
    fn register_into(self, server: &mut Server) -> Result<(), fh_rpc::RegisterError> {
        let svc: Arc<dyn Any + Send + Sync> = Arc::new(());
        let desc = ServiceDescriptor::new("Manual", Arc::clone(&svc))
            .method("unary", CallMode::Unary, dispatch_unary)
            .method(
                "server_stream",
                CallMode::ServerStream,
                dispatch_server_stream,
            )
            .method(
                "client_stream",
                CallMode::ClientStream,
                dispatch_client_stream,
            )
            .method("bidi", CallMode::Bidi, dispatch_bidi);
        server.register_descriptor(desc)
    }
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manual_dispatch_all_modes() {
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), ServerConfig::default())
        .await
        .unwrap();
    let addr = server.local_addr();
    server.register(ManualSet).unwrap();

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Manual", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = Client::new(cfg).await.unwrap();
    let handle = client.handle();
    let opts = || CallOptions::deadline(Duration::from_secs(3));

    // Unary
    let bytes = handle.encode_request(&"hello".to_string()).unwrap();
    let msg = handle
        .call_unary_bytes("Manual/unary", bytes, opts())
        .await
        .unwrap();
    assert_eq!(decode_string(msg).unwrap(), "echo:hello");

    // Server stream
    let bytes = handle.encode_request(&"s".to_string()).unwrap();
    let mut stream = handle
        .start_server_stream::<String>("Manual/server_stream", bytes, opts())
        .await
        .unwrap();
    let mut got = Vec::new();
    while let Some(m) = stream.message().await {
        got.push(m.unwrap());
    }
    assert_eq!(got, vec!["s-0", "s-1", "s-2"]);

    // Client stream
    let mut call = handle
        .start_client_stream::<String>("Manual/client_stream", opts())
        .await
        .unwrap();
    call.send("a".to_string()).await.unwrap();
    call.send("b".to_string()).await.unwrap();
    assert_eq!(call.finish().await.unwrap(), "sum:ab");

    // Bidi
    let mut bidi = handle
        .start_bidi::<String, String>("Manual/bidi", opts())
        .await
        .unwrap();
    bidi.send("x".to_string()).await.unwrap();
    bidi.send("y".to_string()).await.unwrap();
    bidi.finish_send().await.unwrap();
    let mut got = Vec::new();
    while let Some(m) = bidi.message().await {
        got.push(m.unwrap());
    }
    assert_eq!(got, vec!["bidi:x", "bidi:y"]);

    // Duplicate route registration rejected
    let err = server
        .register_method(
            "Manual",
            "unary",
            CallMode::Unary,
            Arc::new(()),
            dispatch_unary,
        )
        .unwrap_err();
    assert!(matches!(err, fh_rpc::RegisterError::AlreadyRegistered(_)));
    // Reserved name rejected
    let err = server
        .register_method(
            "__fh_rpc",
            "health",
            CallMode::Unary,
            Arc::new(()),
            dispatch_unary,
        )
        .unwrap_err();
    assert!(matches!(err, fh_rpc::RegisterError::ReservedName));

    client.close().await;
    server.shutdown().await;
}
}
