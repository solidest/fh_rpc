//! Repeatable connection/channel soak probe for Stage E (WP-E1).
//!
//! Repeatedly creates clients, performs a unary call, closes the client and
//! reports RSS growth. Not part of the normal test suite; run manually or in a
//! scheduled job with a large `--iterations` value.
//!
//! Run with: `cargo run -p fh_rpc --example soak --features macros -- --iterations 200`
#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fh_rpc::{CallOptions, Client, ClientConfig, RpcError, Server, ServerConfig, TransportMode};

#[fh_rpc::service]
pub trait SoakService {
    async fn echo(&self, n: i64) -> Result<i64, RpcError>;
}

struct SoakImpl;

impl SoakService for SoakImpl {
    async fn echo(&self, n: i64) -> Result<i64, RpcError> {
        Ok(n)
    }
}

fn rss_kb() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .ok()
}

fn unique_ns() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(1);
    format!("soak_{}_{nanos}", std::process::id())
}

async fn run_transport(
    label: &str,
    mode: TransportMode,
    iterations: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let ns = unique_ns();
    let mut scfg = ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    if mode == TransportMode::Tcp {
        scfg.ipc.enabled = false;
    }
    let mut server = Server::bind("127.0.0.1:0".parse()?, scfg).await?;
    let addr = server.local_addr();
    register_soak_service(&mut server, SoakImpl)?;
    let before = rss_kb();
    for i in 0..iterations {
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("SoakService", vec![addr]);
        let mut ccfg = ClientConfig::default();
        ccfg.transport_mode = mode;
        ccfg.ipc.namespace = ns.clone();
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await?;
        let stub = SoakServiceClient::new(client.handle());
        let result = stub
            .echo_with(CallOptions::deadline(Duration::from_secs(5)), i as i64)
            .await?;
        if result != i as i64 {
            return Err(format!("soak echo mismatch at iteration {i}").into());
        }
        client.close().await;
    }
    let after = rss_kb();
    client_cleanup_check(&server, iterations).await?;
    server.shutdown().await;
    let delta = match (before, after) {
        (Some(b), Some(a)) => format!("{} KiB", a as i64 - b as i64),
        _ => "unavailable".to_string(),
    };
    println!("soak transport={label} iterations={iterations} rss_delta={delta}");
    Ok(())
}

async fn client_cleanup_check(
    server: &Server,
    iterations: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let wait = async {
        loop {
            let diag = server.diagnostics();
            if diag.active_connections == 0 && diag.active_calls == 0 {
                return Ok::<(), String>(());
            }
            tokio::task::yield_now().await;
        }
    };
    match tokio::time::timeout(Duration::from_secs(5), wait).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.into()),
        Err(_) => Err(format!(
            "resource cleanup check timed out after {iterations} iterations: {:?}",
            server.diagnostics()
        )
        .into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut iterations = 100u64;
    let mut which = String::from("both");
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--iterations" => {
                iterations = args
                    .next()
                    .ok_or("--iterations requires a value")?
                    .parse()?;
            }
            "--transport" => {
                which = args.next().ok_or("--transport requires tcp|ipc|both")?;
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    if !matches!(which.as_str(), "tcp" | "ipc" | "both") {
        return Err(format!("unsupported --transport value: {which}").into());
    }
    if which == "tcp" || which == "both" {
        run_transport("tcp", TransportMode::Tcp, iterations).await?;
    }
    #[cfg(feature = "ipc")]
    if which == "ipc" || which == "both" {
        run_transport("ipc", TransportMode::Ipc, iterations).await?;
    }
    #[cfg(not(feature = "ipc"))]
    if which == "ipc" || which == "both" {
        return Err(format!("--transport {which} requires the `ipc` feature").into());
    }
    Ok(())
}
