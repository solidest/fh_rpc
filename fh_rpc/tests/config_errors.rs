#![allow(clippy::field_reassign_with_default)]
use fh_rpc::{Client, ClientConfig, ConfigError, Server, ServerConfig, TransportMode};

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

#[cfg(feature = "ipc")]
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

#[cfg(not(feature = "ipc"))]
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
