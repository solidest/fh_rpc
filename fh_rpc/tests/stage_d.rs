#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallMode, CallOptions, Client, ClientConfig, CompressionAlgorithm, CompressionConfig,
    RequestStream, ResponseSink, RetryPolicy, RpcError, Server, ServerConfig, StatusCode,
    TransportMode,
};

#[fh_rpc::service]
pub trait AttrService {
    #[fh_rpc(idempotent, default_deadline_ms = 2000)]
    async fn counted(&self, req: i64) -> Result<i64, RpcError>;

    #[fh_rpc(default_deadline_ms = 50)]
    async fn slow(&self, req: i64) -> Result<i64, RpcError>;

    #[fh_rpc(compression = "gzip", default_deadline_ms = 2000)]
    async fn gzip_echo(&self, req: String) -> Result<String, RpcError>;

    #[fh_rpc(compression = "none")]
    async fn plain(&self, req: String) -> Result<String, RpcError>;

    async fn stream(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError>;
    async fn upload(&self, req: RequestStream<String>) -> Result<String, RpcError>;
    async fn bidi(
        &self,
        req: RequestStream<String>,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError>;
}

struct AttrImpl {
    attempts: AtomicU32,
}

impl AttrService for AttrImpl {
    async fn counted(&self, req: i64) -> Result<i64, RpcError> {
        let n = self.attempts.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            return Err(RpcError::unavailable().with_message("first attempt fails"));
        }
        Ok(req + 1)
    }

    async fn slow(&self, req: i64) -> Result<i64, RpcError> {
        if req == 1 {
            // First call relies on the attribute's default deadline (50 ms);
            // never completes so the call must time out deterministically.
            std::future::pending::<()>().await;
        }
        Ok(req)
    }

    async fn gzip_echo(&self, req: String) -> Result<String, RpcError> {
        Ok(format!("gz:{req}"))
    }

    async fn plain(&self, req: String) -> Result<String, RpcError> {
        Ok(format!("plain:{req}"))
    }

    async fn stream(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        tx.send(format!("s:{req}")).await
    }

    async fn upload(&self, mut req: RequestStream<String>) -> Result<String, RpcError> {
        let mut out = String::new();
        while let Some(m) = req.next().await {
            out.push_str(&m?);
        }
        Ok(out)
    }

    async fn bidi(
        &self,
        mut req: RequestStream<String>,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError> {
        while let Some(m) = req.next().await {
            tx.send(m?).await?;
        }
        Ok(())
    }
}

async fn setup(
    server_cfg: fn(&mut ServerConfig),
    client_cfg: fn(&mut ClientConfig),
) -> (Server, Client, Arc<AttrImpl>) {
    let mut sc = ServerConfig::default();
    server_cfg(&mut sc);
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), sc)
        .await
        .unwrap();
    let addr = server.local_addr();
    let svc = Arc::new(AttrImpl {
        attempts: AtomicU32::new(0),
    });
    register_attr_service(&mut server, ArcImpl(Arc::clone(&svc))).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("AttrService", vec![addr]);
    let mut cc = ClientConfig::default();
    cc.transport_mode = TransportMode::Tcp;
    cc.resolver = resolver;
    client_cfg(&mut cc);
    let client = Client::new(cc).await.unwrap();
    (server, client, svc)
}

struct ArcImpl(Arc<AttrImpl>);
impl AttrService for ArcImpl {
    async fn counted(&self, req: i64) -> Result<i64, RpcError> {
        self.0.counted(req).await
    }
    async fn slow(&self, req: i64) -> Result<i64, RpcError> {
        self.0.slow(req).await
    }
    async fn gzip_echo(&self, req: String) -> Result<String, RpcError> {
        self.0.gzip_echo(req).await
    }
    async fn plain(&self, req: String) -> Result<String, RpcError> {
        self.0.plain(req).await
    }
    async fn stream(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        self.0.stream(req, tx).await
    }
    async fn upload(&self, req: RequestStream<String>) -> Result<String, RpcError> {
        self.0.upload(req).await
    }
    async fn bidi(
        &self,
        req: RequestStream<String>,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError> {
        self.0.bidi(req, tx).await
    }
}

#[tokio::test]
async fn idempotent_attribute_enables_retry_without_call_marker() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, svc) = setup(
            |_| {},
            |cfg| {
                cfg.retry = Some(
                    RetryPolicy::new(2)
                        .with_initial_backoff(Duration::from_millis(1))
                        .with_jitter(0.0),
                );
            },
        )
        .await;
        let stub: AttrServiceClient = client.stub();
        let resp = stub.counted(41).await.unwrap();
        assert_eq!(resp, 42);
        assert_eq!(svc.attempts.load(Ordering::SeqCst), 2);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}

#[tokio::test]
async fn default_deadline_attribute_applies_only_when_caller_omits_deadline() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, _svc) = setup(|_| {}, |_| {}).await;
        let stub: AttrServiceClient = client.stub();
        let err = stub.slow(1).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::DeadlineExceeded);
        // Explicit deadline overrides the attribute default.
        let resp = stub
            .slow_with(CallOptions::deadline(Duration::from_secs(2)), 5)
            .await
            .unwrap();
        assert_eq!(resp, 5);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}

#[tokio::test]
async fn compression_attribute_requires_matching_connection_policy() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, _svc) = setup(|_| {}, |_| {}).await;
        let stub: AttrServiceClient = client.stub();
        // gzip is not negotiated on the connection -> clear Unimplemented error.
        let err = stub.gzip_echo(String::from("hi")).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
        // "none" imposes no preference and succeeds without compression config.
        assert_eq!(stub.plain(String::from("hi")).await.unwrap(), "plain:hi");
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}

#[cfg(feature = "compression-gzip")]
#[tokio::test]
async fn compression_attribute_works_when_gzip_negotiated() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let enable_gzip = |cfg: &mut CompressionConfig| {
            cfg.enabled = true;
            cfg.algorithm = CompressionAlgorithm::Gzip;
            cfg.threshold = 1;
        };
        let mut sc = ServerConfig::default();
        enable_gzip(&mut sc.mux.compression);
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), sc)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_attr_service(
            &mut server,
            ArcImpl(Arc::new(AttrImpl {
                attempts: AtomicU32::new(0),
            })),
        )
        .unwrap();
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("AttrService", vec![addr]);
        let mut cc = ClientConfig::default();
        cc.transport_mode = TransportMode::Tcp;
        cc.resolver = resolver;
        enable_gzip(&mut cc.mux.compression);
        let client = Client::new(cc).await.unwrap();
        let stub: AttrServiceClient = client.stub();
        let resp = stub.gzip_echo(String::from("payload")).await.unwrap();
        assert_eq!(resp, "gz:payload");
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}

#[tokio::test]
async fn read_only_introspection_lists_registration_and_endpoints() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (server, client, _svc) = setup(|_| {}, |_| {}).await;
        let services = server.services();
        assert_eq!(services.len(), 1);
        let svc = &services[0];
        assert_eq!(svc.name, "AttrService");
        assert_eq!(svc.status, fh_rpc::ServingStatus::Serving);
        let modes: Vec<(String, CallMode)> = svc
            .methods
            .iter()
            .map(|m| (m.name.clone(), m.mode))
            .collect();
        assert!(modes.contains(&("counted".into(), CallMode::Unary)));
        assert!(modes.contains(&("stream".into(), CallMode::ServerStream)));
        assert!(modes.contains(&("upload".into(), CallMode::ClientStream)));
        assert!(modes.contains(&("bidi".into(), CallMode::Bidi)));
        assert!(svc.methods.iter().all(|m| m.service == "AttrService"));
        let diag = server.diagnostics();
        assert!(!diag.shutdown);
        assert_eq!(diag.services, services);

        let stub: AttrServiceClient = client.stub();
        let _ = stub
            .plain_with(
                CallOptions::deadline(Duration::from_secs(2)),
                String::from("x"),
            )
            .await
            .unwrap();
        let endpoints = client.diagnostics();
        assert_eq!(endpoints.len(), 1);
        let ep = &endpoints[0];
        assert_eq!(ep.address, server.local_addr());
        assert_eq!(ep.transport, Some(fh_rpc::TransportKind::Tcp));
        assert_eq!(ep.scope, fh_rpc::EndpointScope::Local);
        assert!(ep.healthy);

        // Snapshots expose no private/preable/trace fields.
        for rendered in [
            format!("{:?}", server.diagnostics()),
            format!("{:?}", ep),
            format!("{:?}", services),
        ] {
            let lower = rendered.to_ascii_lowercase();
            assert!(!lower.contains("trace"));
            assert!(!lower.contains("preamble"));
            assert!(!lower.contains("trace_context"));
        }
        // Read-only: repeated snapshots are equal and registration unchanged.
        assert_eq!(server.services(), services);
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("timed out");
}
