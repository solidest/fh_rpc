//! Allocation / idle-footprint probe for PRD 6.1 / DESIGN 12.1.
//!
//! Review note: this benchmark-only auxiliary uses a counting `GlobalAlloc`
//! wrapper around `std::alloc::System`. It is confined to this example and is
//! not linked into `fh_rpc`, `fh_rpc_macros`, tests or production code; the
//! unsafe surface is limited to delegating allocator calls and updating
//! atomic counters (see docs/BENCHMARKS.md §6).

use std::alloc::{GlobalAlloc, Layout, System};
use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicIsize, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fh_rpc::proto::CallMode;
use fh_rpc::server::ServerCall;
use fh_rpc::{
    CallOptions, Client, ClientConfig, RpcError, Server, ServerConfig, StaticResolver,
    TransportMode,
};

struct CountingAlloc;

const BUCKETS: usize = 10;
const BUCKET_LIMITS: [usize; BUCKETS] = [
    32,
    64,
    128,
    256,
    512,
    1024,
    4096,
    16 * 1024,
    64 * 1024,
    usize::MAX,
];
static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static LIVE_BYTES: AtomicIsize = AtomicIsize::new(0);
static ALLOC_BUCKETS: [AtomicU64; BUCKETS] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

fn bucket_for(size: usize) -> usize {
    BUCKET_LIMITS
        .iter()
        .position(|limit| size <= *limit)
        .unwrap_or(BUCKETS - 1)
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
            ALLOC_BUCKETS[bucket_for(layout.size())].fetch_add(1, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
            ALLOC_BUCKETS[bucket_for(layout.size())].fetch_add(1, Ordering::Relaxed);
        }
        p
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            LIVE_BYTES.fetch_add(
                new_size as isize - layout.size() as isize,
                Ordering::Relaxed,
            );
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

fn snapshot() -> (u64, isize) {
    (
        ALLOC_COUNT.load(Ordering::Relaxed),
        LIVE_BYTES.load(Ordering::Relaxed),
    )
}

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

struct Report {
    transport: &'static str,
    server_idle_bytes: isize,
    client_idle_bytes: isize,
    allocs_per_call_x100: u64,
    net_bytes_per_call_x100: isize,
    buckets_x100: [u64; BUCKETS],
}

fn run_probe(transport_mode: TransportMode, label: &'static str) -> Report {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async move {
        // Warm the runtime's own lazily allocated structures.
        tokio::task::yield_now().await;
        let ns = format!(
            "alloc_probe_{}_{}",
            std::process::id(),
            label.replace(' ', "_")
        );

        let s0 = snapshot();
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        scfg.ipc.enabled = transport_mode != TransportMode::Tcp;
        let mut server = Server::bind("127.0.0.1:0".parse().expect("addr"), scfg)
            .await
            .expect("bind");
        let addr = server.local_addr();
        let s1 = snapshot();
        let svc: Arc<dyn Any + Send + Sync> = Arc::new(());
        server
            .register_descriptor(
                fh_rpc::ServiceDescriptor::new("Probe", Arc::clone(&svc)).method(
                    "ping",
                    CallMode::Unary,
                    dispatch_ping,
                ),
            )
            .expect("register");

        let resolver = Arc::new(StaticResolver::new());
        resolver.insert("Probe", vec![addr]);
        let c0 = snapshot();
        let mut ccfg = ClientConfig::default();
        ccfg.ipc.namespace = ns;
        ccfg.transport_mode = transport_mode;
        ccfg.resolver = resolver;
        ccfg.connect_timeout = Duration::from_secs(5);
        let client = Client::new(ccfg).await.expect("client");
        let c1 = snapshot();
        let handle = client.handle();

        // Warm one call so connections/IPC channel slots and route caches are
        // established before counting the steady-state hot path.
        let warm = CallOptions::deadline(Duration::from_secs(5));
        handle
            .call_unary_bytes("Probe/ping", Vec::new(), warm)
            .await
            .expect("warmup");

        let count = 100u64;
        let m0 = snapshot();
        let b0: [u64; BUCKETS] = std::array::from_fn(|i| ALLOC_BUCKETS[i].load(Ordering::Relaxed));
        for _ in 0..count {
            let opts = CallOptions::deadline(Duration::from_secs(5));
            let msg = handle
                .call_unary_bytes("Probe/ping", Vec::new(), opts)
                .await
                .expect("call");
            drop(msg);
        }
        let m1 = snapshot();
        let b1: [u64; BUCKETS] = std::array::from_fn(|i| ALLOC_BUCKETS[i].load(Ordering::Relaxed));
        let buckets_x100: [u64; BUCKETS] = std::array::from_fn(|i| b1[i] - b0[i]);

        client.close().await;
        server.shutdown().await;

        Report {
            transport: label,
            server_idle_bytes: s1.1 - s0.1,
            client_idle_bytes: c1.1 - c0.1,
            allocs_per_call_x100: m1.0 - m0.0,
            net_bytes_per_call_x100: m1.1 - m0.1,
            buckets_x100,
        }
    })
}

fn main() {
    #[allow(unused_mut)]
    let mut reports = vec![run_probe(TransportMode::Tcp, "tcp")];
    #[cfg(feature = "ipc")]
    reports.push(run_probe(TransportMode::Ipc, "ipc"));

    println!("transport | server_idle_bytes | client_idle_bytes | allocs/call | net_bytes/call");
    for r in &reports {
        println!(
            "{} | {} | {} | {:.2} | {:.1}",
            r.transport,
            r.server_idle_bytes,
            r.client_idle_bytes,
            r.allocs_per_call_x100 as f64 / 100.0,
            r.net_bytes_per_call_x100 as f64 / 100.0
        );
    }
    println!("size buckets (<= bytes): 32, 64, 128, 256, 512, 1024, 4096, 16384, 65536, >65536");
    for r in &reports {
        let values: Vec<String> = r
            .buckets_x100
            .iter()
            .map(|v| format!("{:.2}", *v as f64 / 100.0))
            .collect();
        println!("{} buckets/call: {}", r.transport, values.join(" | "));
    }
}
