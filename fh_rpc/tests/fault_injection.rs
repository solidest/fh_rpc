#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default)]

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, RequestStream, ResponseSink, RpcError, Server, ServerConfig,
    StatusCode, TransportMode,
};
use tokio::sync::Notify;

#[fh_rpc::service]
pub trait FaultSvc {
    async fn stream_slow(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError>;
    async fn upload_forever(&self, req: RequestStream<String>) -> Result<String, RpcError>;
    async fn add(&self, n: i64) -> Result<i64, RpcError>;
}

struct FaultImpl {
    upload_live: Arc<AtomicBool>,
    upload_started: Arc<Notify>,
    upload_dropped: Arc<Notify>,
}

impl FaultSvc for FaultImpl {
    async fn stream_slow(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        for i in 0..10_000u32 {
            tx.send(format!("{req}:{i}")).await?;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    }

    async fn upload_forever(&self, mut req: RequestStream<String>) -> Result<String, RpcError> {
        struct UploadGuard {
            live: Arc<AtomicBool>,
            dropped: Arc<Notify>,
        }
        impl Drop for UploadGuard {
            fn drop(&mut self) {
                self.live.store(false, Ordering::SeqCst);
                self.dropped.notify_waiters();
            }
        }
        let _guard = UploadGuard {
            live: Arc::clone(&self.upload_live),
            dropped: Arc::clone(&self.upload_dropped),
        };
        self.upload_started.notify_waiters();
        self.upload_live.store(true, Ordering::SeqCst);
        let mut messages = 0usize;
        while let Some(item) = req.next().await {
            let _ = item?;
            messages += 1;
        }
        Ok(format!("messages={messages}"))
    }

    async fn add(&self, n: i64) -> Result<i64, RpcError> {
        Ok(n + 1)
    }
}

fn tcp_client_config(addr: std::net::SocketAddr) -> ClientConfig {
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("FaultSvc", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.ipc.enabled = false;
    cfg.resolver = resolver;
    cfg
}

struct ChildGuard {
    child: Option<std::process::Child>,
}

impl ChildGuard {
    fn spawn(test_name: &str, envs: &[(&str, String)]) -> Self {
        let exe = std::env::current_exe().expect("current test executable");
        let mut cmd = Command::new(exe);
        cmd.arg("--exact")
            .arg(test_name)
            .arg("--nocapture")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        ChildGuard {
            child: Some(cmd.spawn().expect("spawn child test process")),
        }
    }

    fn child_mut(&mut self) -> &mut std::process::Child {
        self.child.as_mut().expect("child already reaped")
    }

    fn kill_and_reap(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill_and_reap();
    }
}

async fn read_until_marker(child: &mut ChildGuard, marker: &str) -> Result<String, String> {
    let stdout = child
        .child_mut()
        .stdout
        .take()
        .ok_or_else(|| "no stdout".to_string())?;
    let marker = marker.to_owned();
    let task = tokio::task::spawn_blocking(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).map_err(|e| e.to_string())?;
            if n == 0 {
                return Err(format!("child exited before marker {marker}"));
            }
            if line.contains(&marker) {
                return Ok(line.trim().to_string());
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .map_err(|_| "timed out waiting for child marker".to_string())?
        .map_err(|e| format!("child reader task failed: {e}"))?
}

/// Child entry: runs the TCP server whose process is SIGKILLed mid-stream.
/// Invoked only when `FH_E1_CHILD_SERVER` is set; otherwise a no-op test.
#[test]
fn child_fault_server() {
    if std::env::var_os("FH_E1_CHILD_SERVER").is_none() {
        return;
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let mut scfg = ServerConfig::default();
        scfg.ipc.enabled = false;
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .expect("bind");
        let addr = server.local_addr();
        register_fault_svc(
            &mut server,
            FaultImpl {
                upload_live: Arc::new(AtomicBool::new(false)),
                upload_started: Arc::new(Notify::new()),
                upload_dropped: Arc::new(Notify::new()),
            },
        )
        .expect("register");
        println!("CHILD_SERVER_ADDR={addr}");
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
        // Serve until SIGKILLed by the parent.
        std::future::pending::<()>().await;
    });
}

/// Child entry: opens a client-streaming call and keeps sending until killed.
/// Invoked only when `FH_E1_CHILD_CLIENT_ADDR` is set.
#[test]
fn child_fault_client() {
    let Some(addr) = std::env::var_os("FH_E1_CHILD_CLIENT_ADDR") else {
        return;
    };
    let addr: std::net::SocketAddr = addr.to_string_lossy().parse().expect("addr");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async move {
        let client = Client::new(tcp_client_config(addr)).await.expect("client");
        let stub = FaultSvcClient::new(client.handle());
        let mut call = stub
            .upload_forever_with(CallOptions::deadline(Duration::from_secs(60)))
            .await
            .expect("start upload");
        println!("CHILD_CLIENT_STARTED");
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
        loop {
            if call.send(String::from("payload")).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });
}

async fn wait_until(mut cond: impl FnMut() -> bool, limit: Duration, what: &str) {
    let fut = async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(limit, fut)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_sigkill_mid_stream_terminates_stream_and_recovers_client() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut child =
            ChildGuard::spawn("child_fault_server", &[("FH_E1_CHILD_SERVER", "1".into())]);
        let line = match read_until_marker(&mut child, "CHILD_SERVER_ADDR=").await {
            Ok(l) => l,
            Err(e) => {
                child.kill_and_reap();
                panic!("{e}");
            }
        };
        let addr: std::net::SocketAddr = line
            .split_once('=')
            .unwrap()
            .1
            .trim()
            .parse()
            .expect("child addr");
        let client = Client::new(tcp_client_config(addr)).await.unwrap();
        let stub = FaultSvcClient::new(client.handle());
        let mut stream = stub
            .stream_slow_with(
                CallOptions::deadline(Duration::from_secs(10)),
                String::from("s"),
            )
            .await
            .unwrap();
        let first = stream.message().await.unwrap().unwrap();
        assert!(first.starts_with("s:"));
        // SIGKILL the server while the response stream is active.
        child.kill_and_reap();
        let err = tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .expect("stream should not hang after server SIGKILL")
            .expect("stream should end with an error")
            .unwrap_err();
        assert_eq!(
            err.code(),
            StatusCode::Unavailable,
            "unexpected stream error after server kill: {err:?}"
        );
        // Client transport is still usable and reports the peer as closed.
        let next = tokio::time::timeout(
            Duration::from_secs(5),
            stub.add_with(CallOptions::deadline(Duration::from_secs(2)), 1),
        )
        .await
        .expect("follow-up call must not hang");
        assert_eq!(next.unwrap_err().code(), StatusCode::Unavailable);
        client.close().await;
    })
    .await
    .expect("server kill test timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_process_kill_releases_server_call_and_connection() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let upload_live = Arc::new(AtomicBool::new(false));
        let upload_started = Arc::new(Notify::new());
        let upload_dropped = Arc::new(Notify::new());
        let mut scfg = ServerConfig::default();
        scfg.ipc.enabled = false;
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        register_fault_svc(
            &mut server,
            FaultImpl {
                upload_live: Arc::clone(&upload_live),
                upload_started: Arc::clone(&upload_started),
                upload_dropped: Arc::clone(&upload_dropped),
            },
        )
        .unwrap();

        let mut child = ChildGuard::spawn(
            "child_fault_client",
            &[("FH_E1_CHILD_CLIENT_ADDR", addr.to_string())],
        );
        let marker = match read_until_marker(&mut child, "CHILD_CLIENT_STARTED").await {
            Ok(l) => l,
            Err(e) => {
                child.kill_and_reap();
                panic!("{e}");
            }
        };
        assert!(marker.contains("CHILD_CLIENT_STARTED"));
        wait_until(
            || upload_live.load(Ordering::SeqCst),
            Duration::from_secs(5),
            "server to observe upload call",
        )
        .await;
        assert!(server.diagnostics().active_calls >= 1);
        // Simulate client process crash (SIGKILL).
        child.kill_and_reap();
        wait_until(
            || !upload_live.load(Ordering::SeqCst),
            Duration::from_secs(5),
            "server call cleanup after client kill",
        )
        .await;
        wait_until(
            || {
                let d = server.diagnostics();
                d.active_calls == 0 && d.active_connections == 0
            },
            Duration::from_secs(5),
            "server connection cleanup after client kill",
        )
        .await;
        // Server remains healthy for fresh clients after the crash.
        let client = Client::new(tcp_client_config(addr)).await.unwrap();
        let stub = FaultSvcClient::new(client.handle());
        assert_eq!(
            stub.add_with(CallOptions::deadline(Duration::from_secs(2)), 9)
                .await
                .unwrap(),
            10
        );
        client.close().await;
        server.shutdown().await;
    })
    .await
    .expect("client kill test timed out");
}
