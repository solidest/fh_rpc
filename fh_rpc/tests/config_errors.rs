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

use fh_rpc::{Client, ClientConfig, ConfigError, Server, ServerConfig, TransportMode};

timeout_test! {
#[tokio::test]
async fn invalid_server_and_client_configs_error() {
    assert_eq!(ServerConfig::default().ipc.max_borrowed_samples, 16);
    assert_eq!(ClientConfig::default().ipc.max_borrowed_samples, 16);
    let mut scfg = ServerConfig::default();
    scfg.mux.stream_recv_window = 10;
    let err = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .err()
        .expect("bind should fail");
    assert!(matches!(err, fh_rpc::BindError::Config(_)));
    assert!(matches!(err, fh_rpc::BindError::Config(ConfigError(_))));

    let mut ccfg = ClientConfig::default();
    ccfg.mux.max_incoming_streams = 0;
    let err = Client::new(ccfg).await.err().expect("client should fail");
    assert!(matches!(err, fh_rpc::ClientError::Config(_)));

    let mut scfg = ServerConfig::default();
    scfg.max_message_size = 0;
    assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .is_err());

    let mut ccfg = ClientConfig::default();
    ccfg.max_status_detail_size = usize::MAX;
    assert!(Client::new(ccfg).await.is_err());

    let mut scfg = ServerConfig::default();
    scfg.ipc.max_inbox_publishers = 0;
    assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .is_err());
    let mut scfg = ServerConfig::default();
    scfg.ipc.max_inbox_publishers = 257;
    assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .is_err());
    let mut scfg = ServerConfig::default();
    scfg.ipc.max_borrowed_samples = 0;
    assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .is_err());
    let mut scfg = ServerConfig::default();
    scfg.ipc.max_borrowed_samples = 4097;
    assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .is_err());

    // Lowering max_message_size while leaving IPC defaults valid must pass.
    let mut scfg = ServerConfig::default();
    scfg.max_message_size = 1024;
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    server.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test]
async fn ipc_mode_config_checks() {
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Ipc;
    // Valid when the ipc feature is enabled.
    let client = Client::new(ccfg.clone()).await.unwrap();
    client.close().await;

    ccfg.ipc.enabled = false;
    assert!(Client::new(ccfg).await.is_err());

    let mut scfg = ServerConfig::default();
    scfg.ipc.enabled = false;
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    server.shutdown().await;
}
}

#[cfg(not(feature = "ipc"))]
timeout_test! {
#[tokio::test]
async fn ipc_mode_unavailable_without_feature() {
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Ipc;
    let err = Client::new(ccfg).await.err().expect("Ipc mode must fail");
    assert!(matches!(err, fh_rpc::ClientError::Config(_)));

    let mut scfg = ServerConfig::default();
    scfg.ipc.require_ipc = true;
    let err = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .err()
        .expect("require_ipc must fail without ipc feature");
    assert!(matches!(err, fh_rpc::BindError::Ipc(_)));
}
}

timeout_test! {
#[tokio::test]
async fn timeout_configs_reject_overflowing_or_unbounded_values() {
    let mut scfg = ServerConfig::default();
    scfg.accept_timeout = std::time::Duration::MAX;
    assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .is_err());

    let mut scfg = ServerConfig::default();
    scfg.graceful_timeout = std::time::Duration::from_secs(25 * 60 * 60);
    assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .is_err());

    let mut ccfg = ClientConfig::default();
    ccfg.connect_timeout = std::time::Duration::MAX;
    assert!(Client::new(ccfg).await.is_err());

    let mut ccfg = ClientConfig::default();
    ccfg.backoff.base = std::time::Duration::MAX;
    assert!(Client::new(ccfg).await.is_err());
    let mut ccfg = ClientConfig::default();
    ccfg.backoff.max = std::time::Duration::MAX;
    assert!(Client::new(ccfg).await.is_err());
    let mut ccfg = ClientConfig::default();
    ccfg.backoff.max = std::time::Duration::from_secs(25 * 60 * 60);
    ccfg.backoff.base = std::time::Duration::from_millis(10);
    assert!(Client::new(ccfg).await.is_err());

    let mut ccfg = ClientConfig::default();
    ccfg.mux.write_timeout = Some(std::time::Duration::MAX);
    assert!(Client::new(ccfg).await.is_err());
}
}

timeout_test! {
#[tokio::test]
async fn retry_and_compression_configs_are_validated() {
    let mut ccfg = ClientConfig::default();
    ccfg.retry = Some(fh_rpc::RetryPolicy::new(0));
    assert!(Client::new(ccfg).await.is_err());

    let mut ccfg = ClientConfig::default();
    ccfg.retry = Some(fh_rpc::RetryPolicy::new(3).with_jitter(f64::NAN));
    assert!(Client::new(ccfg).await.is_err());

    let mut ccfg = ClientConfig::default();
    ccfg.retry = Some(
        fh_rpc::RetryPolicy::new(3)
            .with_initial_backoff(std::time::Duration::from_secs(2))
            .with_max_backoff(std::time::Duration::from_secs(1)),
    );
    assert!(Client::new(ccfg).await.is_err());

    let mut scfg = ServerConfig::default();
    if let Some(bad) = (u32::MAX as usize).checked_add(1) {
        scfg.mux.compression.threshold = bad;
        assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .is_err());
    }
    let gzip_enabled = fh_rpc::CompressionAlgorithm::Gzip.feature_enabled();
    let zstd_enabled = fh_rpc::CompressionAlgorithm::Zstd.feature_enabled();
    if !gzip_enabled && !zstd_enabled {
        for alg in [
            fh_rpc::CompressionAlgorithm::Gzip,
            fh_rpc::CompressionAlgorithm::Zstd,
        ] {
            let mut scfg = ServerConfig::default();
            scfg.mux.compression.enabled = true;
            scfg.mux.compression.algorithm = alg;
            assert!(Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
                .await
                .is_err());
        }
    } else {
        // Compression requires room for decoder workspace + a full frame;
        // the 64 KiB wire minimum is rejected cleanly at config validation.
        for alg in [
            fh_rpc::CompressionAlgorithm::Gzip,
            fh_rpc::CompressionAlgorithm::Zstd,
        ] {
            if !alg.feature_enabled() {
                let mut ccfg = ClientConfig::default();
                ccfg.mux.compression.enabled = true;
                ccfg.mux.compression.algorithm = alg;
                assert!(
                    Client::new(ccfg).await.is_err(),
                    "enabled algorithm must require its compile-time feature"
                );
                continue;
            }
            let mut scfg = ServerConfig::default();
            scfg.mux.conn_recv_window = 64 * 1024;
            scfg.mux.compression.enabled = true;
            scfg.mux.compression.algorithm = alg;
            assert!(
                Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
                    .await
                    .is_err(),
                "64 KiB conn window with compression must be rejected"
            );
            let mut ccfg = ClientConfig::default();
            ccfg.mux.conn_recv_window = 64 * 1024;
            ccfg.mux.compression.enabled = true;
            ccfg.mux.compression.algorithm = alg;
            assert!(Client::new(ccfg).await.is_err());

            // A window large enough for the algorithm's worst-case decoder
            // workspace (including zstd unknown-content-size streaming) plus
            // two full stream windows is accepted.
            let stream = 64 * 1024;
            let mut good = ClientConfig::default();
            good.mux.stream_recv_window = stream;
            good.mux.conn_recv_window = stream * 2 + 512 * 1024;
            good.mux.compression.enabled = true;
            good.mux.compression.algorithm = alg;
            let client = Client::new(good)
                .await
                .expect("sufficient compression window must be accepted");
            client.close().await;
        }
    }
}
}
