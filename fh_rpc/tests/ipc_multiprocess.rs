#![cfg(feature = "ipc")]
#![allow(clippy::field_reassign_with_default)]

use std::any::Any;
use std::future::Future;
use std::io::{BufRead, BufReader};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::proto::CallMode;
use fh_rpc::server::ServerCall;
use fh_rpc::{
    CallOptions, Client, ClientConfig, RpcError, Server, ServerConfig, ServiceDescriptor,
    StaticResolver, StatusCode, TransportMode,
};

fn dispatch_ping(
    _svc: Arc<dyn Any + Send + Sync>,
    call: ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let res: Result<(), RpcError> = async {
            let _ = call.recv_unary_message().await?;
            call.send_message(&()).await?;
            call.finish_ok().await
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

/// Helper test executed only in a spawned child process. It binds an IPC-enabled
/// server, prints its TCP port for namespace derivation, and waits until the
/// parent closes stdin or kills the process.
#[test]
fn ipc_child_server_process() {
    if std::env::var_os("FH_IPC_CHILD_SERVER").is_none() {
        return;
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("child runtime");
    rt.block_on(async {
        let mut server = Server::bind(
            "127.0.0.1:0".parse().expect("addr"),
            ServerConfig::default(),
        )
        .await
        .expect("child bind");
        let svc: Arc<dyn Any + Send + Sync> = Arc::new(());
        server
            .register_descriptor(ServiceDescriptor::new("ChildProbe", svc).method(
                "ping",
                CallMode::Unary,
                dispatch_ping,
            ))
            .expect("child register");
        eprintln!("PORT={}", server.local_addr().port());
        let _ = tokio::task::spawn_blocking(|| {
            let mut line = String::new();
            let _ = std::io::stdin().read_line(&mut line);
        })
        .await;
        server.shutdown().await;
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ipc_client_survives_server_process_crash() {
    let exe = std::env::current_exe().expect("test binary path");
    let mut child = Command::new(exe)
        .args(["--exact", "ipc_child_server_process", "--nocapture"])
        .env("FH_IPC_CHILD_SERVER", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn child server");
    let stderr = child.stderr.take().expect("child stderr");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            if let Some(port) = line.strip_prefix("PORT=") {
                let _ = tx.send(port.trim().to_string());
                break;
            }
        }
    });
    let port: u16 = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("child server did not report a port")
        .parse()
        .expect("invalid child port");

    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let resolver = Arc::new(StaticResolver::new());
    resolver.insert("ChildProbe", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Ipc;
    cfg.resolver = resolver;
    cfg.connect_timeout = Duration::from_millis(800);
    let client = Client::new(cfg).await.expect("client");
    let handle = client.handle();
    let req: Vec<u8> = Vec::new();
    let res = tokio::time::timeout(
        Duration::from_secs(3),
        handle.call_unary_bytes(
            "ChildProbe/ping",
            req.clone(),
            CallOptions::deadline(Duration::from_secs(2)),
        ),
    )
    .await
    .expect("cross-process IPC call hung")
    .expect("cross-process IPC call failed");
    drop(res);

    // Kill the server process abruptly; the next call must fail promptly with
    // an unavailable transport error rather than reusing a dead slot silently.
    let _ = child.kill();
    let _ = child.wait();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        handle.call_unary_bytes(
            "ChildProbe/ping",
            req,
            CallOptions::deadline(Duration::from_secs(2)),
        ),
    )
    .await
    .expect("call after peer crash hung")
    .expect_err("call must fail after server process exit");
    assert!(matches!(
        err.code(),
        StatusCode::Unavailable | StatusCode::DeadlineExceeded
    ));
    client.close().await;
}
