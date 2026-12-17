//! Cross-cutting logic without interceptor APIs: wrap the generated client
//! stub and the service implementation, or use a `ResilientClient` wrapper for
//! circuit breaking/retries.
//!
//! Run with: `cargo run -p fh_rpc --example cookbook_wrappers --features macros`
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, RpcError, Server, ServerConfig, StatusCode, TransportMode,
};

#[fh_rpc::service]
pub trait Greeter {
    async fn greet(&self, name: String) -> Result<String, RpcError>;
}

struct GreeterImpl {
    calls: AtomicUsize,
}

impl Greeter for GreeterImpl {
    async fn greet(&self, name: String) -> Result<String, RpcError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let name = name.split_once(':').map(|(_, n)| n).unwrap_or(&name);
        if name.is_empty() {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "name must not be empty",
            ));
        }
        Ok(format!("hello, {name}"))
    }
}

/// Server wrapper applying a unified application-error mapping. No framework
/// interceptor is involved: the trait impl itself is wrapped.
struct MappedGreeter(Arc<GreeterImpl>);

impl Greeter for MappedGreeter {
    async fn greet(&self, name: String) -> Result<String, RpcError> {
        self.0.greet(name).await.map_err(|e| match e.code() {
            // Application errors are preserved; unknown/internal errors are
            // normalized to a single public shape.
            StatusCode::InvalidArgument
            | StatusCode::NotFound
            | StatusCode::PermissionDenied
            | StatusCode::Unauthenticated => e,
            _ => RpcError::local_message(StatusCode::Internal, "internal service error"),
        })
    }
}

/// Client wrapper: before-call auth assertion/injection, idempotency/deadline
/// defaults, and after-call logging. Retry only applies to unary methods that
/// are marked idempotent; cancellation propagates through `CallOptions`.
#[derive(Clone)]
struct AuthedGreeter {
    inner: GreeterClient,
    token: String,
}

impl AuthedGreeter {
    async fn greet(&self, name: String, mut opts: CallOptions) -> Result<String, RpcError> {
        // Before-call auth assertion (no metadata channel exists; auth material
        // is either part of the application payload or checked by this layer).
        if self.token.is_empty() {
            return Err(RpcError::local_message(
                StatusCode::Unauthenticated,
                "missing token",
            ));
        }
        // Before-call injection: attach default deadline/idempotency markers.
        if opts.deadline.is_none() {
            opts = opts.with_deadline(Duration::from_secs(2));
        }
        opts = opts.with_idempotent(true);
        let started = std::time::Instant::now();
        let res = self
            .inner
            .greet_with(opts, format!("{}:{name}", self.token))
            .await;
        match &res {
            Ok(v) => println!("[client wrapper] ok in {:?}: {v}", started.elapsed()),
            Err(e) => println!(
                "[client wrapper] error in {:?}: {:?} {}",
                started.elapsed(),
                e.code(),
                e.code().name()
            ),
        }
        res
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut server = Server::bind("127.0.0.1:0".parse()?, ServerConfig::default()).await?;
    let addr = server.local_addr();
    let svc = Arc::new(GreeterImpl {
        calls: AtomicUsize::new(0),
    });
    register_greeter(&mut server, MappedGreeter(Arc::clone(&svc)))?;

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Greeter", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = Client::new(cfg).await?;
    let authed = AuthedGreeter {
        inner: client.stub(),
        token: "demo".into(),
    };

    // Wrapper combines auth assertion, defaults, and retry eligibility.
    println!(
        "{}",
        authed.greet("world".into(), CallOptions::default()).await?
    );
    // Application error mapping passes through InvalidArgument unchanged.
    let err = authed
        .greet(String::new(), CallOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::InvalidArgument);
    // Cancellation is supplied per call and propagates to the server.
    let (handle, token) = fh_rpc::CancelToken::new();
    let fut = authed.greet(
        "slow".into(),
        CallOptions::default().with_cancel_token(token),
    );
    handle.cancel();
    let cancelled = fut.await.unwrap_err();
    println!("cancelled -> {:?}", cancelled.code());

    println!(
        "server calls observed: {}",
        svc.calls.load(Ordering::Relaxed)
    );
    client.close().await;
    server.shutdown().await;
    Ok(())
}
