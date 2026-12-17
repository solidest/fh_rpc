//! Server endpoint, registration and connection acceptance (DESIGN 7.1).

pub mod call;
pub mod conn;
pub(crate) mod exec;
pub mod registry;

pub use call::ServerCall;
pub use registry::{
    DispatchFn, MethodDef, MethodEntry, RegisterError, ServiceDescriptor, ServiceSet,
};

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use crate::config::{validate_server_config, ConfigError, IpcConfig, ServerConfig};
use crate::error::{Origin, RpcError, StatusCode};
use crate::mux::MuxConnection;
use crate::proto::CallMode;
use crate::transport::tcp::handshake::apply_socket_options;

/// Per-service health/serving state returned by the reserved health route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum ServingStatus {
    Serving = 0,
    NotServing = 1,
    #[default]
    Unknown = 2,
}

impl ServingStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            ServingStatus::Serving => "SERVING",
            ServingStatus::NotServing => "NOT_SERVING",
            ServingStatus::Unknown => "UNKNOWN",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "SERVING" => Some(ServingStatus::Serving),
            "NOT_SERVING" => Some(ServingStatus::NotServing),
            "UNKNOWN" => Some(ServingStatus::Unknown),
            _ => None,
        }
    }
}

impl std::fmt::Display for ServingStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl crate::message::Encode for ServingStatus {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), crate::message::EncodeError> {
        let text = self.as_str().to_string();
        crate::message::Encode::encode(&text, out)
    }
}

impl crate::message::Decode<'_> for ServingStatus {
    fn decode(src: &[u8]) -> Result<Self, crate::message::DecodeError> {
        let text = <String as crate::message::Decode>::decode(src)?;
        ServingStatus::parse(&text)
            .ok_or_else(|| crate::message::DecodeError::Other("invalid ServingStatus".into()))
    }
}

impl crate::message::DecodeOwned for ServingStatus {
    fn decode_owned(src: bytes::Bytes) -> Result<Self, crate::message::DecodeError> {
        let text = <String as crate::message::DecodeOwned>::decode_owned(src)?;
        ServingStatus::parse(&text)
            .ok_or_else(|| crate::message::DecodeError::Other("invalid ServingStatus".into()))
    }
}

/// Parse a reserved health route: `__fh_rpc/health` (generic) or
/// `__fh_rpc/health/<service>` (per-service status).
pub(crate) fn health_route_service(route: &str) -> Option<Option<&str>> {
    if route == "__fh_rpc/health" {
        Some(None)
    } else {
        route
            .strip_prefix("__fh_rpc/health/")
            .filter(|service| !service.is_empty() && !service.contains('/'))
            .map(Some)
    }
}

/// Error returned by `Server::bind`.
#[derive(Debug)]
pub enum BindError {
    Config(ConfigError),
    Io(std::io::Error),
    Ipc(String),
}

impl std::fmt::Display for BindError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BindError::Config(e) => write!(f, "config error: {e}"),
            BindError::Io(e) => write!(f, "bind failed: {e}"),
            BindError::Ipc(msg) => write!(f, "IPC bind failed: {msg}"),
        }
    }
}

impl std::error::Error for BindError {}

impl From<std::io::Error> for BindError {
    fn from(e: std::io::Error) -> Self {
        BindError::Io(e)
    }
}

impl From<ConfigError> for BindError {
    fn from(e: ConfigError) -> Self {
        BindError::Config(e)
    }
}

/// Simple token bucket rate limiter.
pub(crate) struct TokenBucket {
    rate_per_sec: f64,
    burst: f64,
    state: Mutex<BucketState>,
}

struct BucketState {
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    pub fn new(rate_per_second: u32, burst: u32) -> Self {
        TokenBucket {
            rate_per_sec: rate_per_second as f64,
            burst: burst as f64,
            state: Mutex::new(BucketState {
                tokens: burst as f64,
                last: Instant::now(),
            }),
        }
    }

    pub fn try_acquire(&self) -> bool {
        self.try_acquire_at(Instant::now())
    }

    fn try_acquire_at(&self, now: Instant) -> bool {
        let mut st = match self.state.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let elapsed = now.saturating_duration_since(st.last).as_secs_f64();
        st.last = now;
        st.tokens = (st.tokens + elapsed * self.rate_per_sec).min(self.burst);
        if st.tokens >= 1.0 {
            st.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

pub(crate) struct ServerShared {
    pub registry: RwLock<HashMap<String, Arc<MethodEntry>>>,
    pub config: ServerConfig,
    pub call_semaphore: Arc<Semaphore>,
    pub rate_limiter: Option<TokenBucket>,
    pub active_calls: AtomicUsize,
    pub calls_done: Notify,
    pub shutdown: AtomicBool,
    pub shutdown_notify: Notify,
    pub call_gate: Mutex<()>,
    pub connections: Mutex<Vec<(u64, MuxConnection)>>,
    pub next_conn_id: AtomicU64,
    pub service_status: RwLock<HashMap<String, ServingStatus>>,
    #[cfg(feature = "ipc")]
    pub ipc: Mutex<Option<Arc<crate::transport::ipc::IpcServerRuntime>>>,
}

impl ServerShared {
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// Atomically enter a call relative to graceful shutdown. Returns `None`
    /// for new non-health calls once shutdown has started. Health calls may
    /// still be admitted during drain but are not counted against active_calls.
    pub fn try_enter_call(
        self: &Arc<Self>,
        allow_during_shutdown: bool,
    ) -> Option<ActiveCallGuard> {
        let gate = match self.call_gate.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if self.shutdown.load(Ordering::Acquire) {
            if allow_during_shutdown {
                return Some(ActiveCallGuard { shared: None });
            }
            return None;
        }
        self.active_calls.fetch_add(1, Ordering::AcqRel);
        drop(gate);
        Some(ActiveCallGuard {
            shared: Some(Arc::clone(self)),
        })
    }

    pub fn begin_shutdown(&self) {
        let _gate = match self.call_gate.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        self.shutdown.store(true, Ordering::Release);
    }

    pub fn register_connection(&self, conn: MuxConnection) -> u64 {
        let id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = match self.connections.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.push((id, conn));
        id
    }

    pub fn remove_connection(&self, id: u64) {
        let mut guard = match self.connections.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.retain(|(cid, _)| *cid != id);
    }

    pub fn lookup_method(&self, route: &str) -> Option<Arc<MethodEntry>> {
        let guard = match self.registry.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.get(route).cloned()
    }

    pub fn set_service_status(&self, service: &str, status: ServingStatus) {
        let mut guard = match self.service_status.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.insert(service.to_owned(), status);
    }

    pub fn serving_status(&self, service: &str) -> ServingStatus {
        if let Ok(guard) = self.service_status.read() {
            if let Some(status) = guard.get(service) {
                return *status;
            }
        }
        let registered = {
            let prefix = format!("{service}/");
            match self.registry.read() {
                Ok(guard) => guard.keys().any(|route| route.starts_with(&prefix)),
                Err(p) => p
                    .into_inner()
                    .keys()
                    .any(|route| route.starts_with(&prefix)),
            }
        };
        if registered {
            if self.is_shutdown() {
                ServingStatus::NotServing
            } else {
                ServingStatus::Serving
            }
        } else {
            ServingStatus::Unknown
        }
    }

    pub fn mark_all_not_serving(&self) {
        let mut guard = match self.service_status.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        for status in guard.values_mut() {
            *status = ServingStatus::NotServing;
        }
    }
}

pub(crate) struct ActiveCallGuard {
    shared: Option<Arc<ServerShared>>,
}

impl Drop for ActiveCallGuard {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.take() {
            shared.active_calls.fetch_sub(1, Ordering::AcqRel);
            shared.calls_done.notify_waiters();
        }
    }
}

pub(crate) struct CallGuard {
    _active: ActiveCallGuard,
    _endpoint: OwnedSemaphorePermit,
    _conn: Option<OwnedSemaphorePermit>,
}

impl CallGuard {
    pub fn new(
        active: ActiveCallGuard,
        endpoint: OwnedSemaphorePermit,
        conn: OwnedSemaphorePermit,
    ) -> Self {
        CallGuard {
            _active: active,
            _endpoint: endpoint,
            _conn: Some(conn),
        }
    }

    #[cfg(feature = "ipc")]
    pub fn new_ipc(active: ActiveCallGuard, endpoint: OwnedSemaphorePermit) -> Self {
        CallGuard {
            _active: active,
            _endpoint: endpoint,
            _conn: None,
        }
    }
}

/// Server endpoint exposing TCP and (when enabled) iceoryx2 IPC entries.
pub struct Server {
    pub(crate) shared: Arc<ServerShared>,
    local_addr: SocketAddr,
    accept_task: Option<JoinHandle<()>>,
    #[cfg(feature = "ipc")]
    ipc_runtime: Option<Arc<crate::transport::ipc::IpcServerRuntime>>,
    shutdown_done: bool,
}

impl Server {
    /// Bind a server to `addr` and start accepting connections.
    pub async fn bind(addr: SocketAddr, config: ServerConfig) -> Result<Server, BindError> {
        validate_server_config(&config)?;
        let socket = if addr.is_ipv4() {
            tokio::net::TcpSocket::new_v4()?
        } else {
            tokio::net::TcpSocket::new_v6()?
        };
        let _ = socket.set_reuseaddr(true);
        apply_socket_options(&socket, &config.tcp);
        socket.bind(addr)?;
        let listener: TcpListener = socket.listen(config.tcp.backlog)?;
        let local_addr = listener.local_addr()?;

        let rate_limiter = config
            .rate_limit
            .map(|rl| TokenBucket::new(rl.rate_per_second, rl.burst));
        let shared = Arc::new(ServerShared {
            registry: RwLock::new(HashMap::new()),
            call_semaphore: Arc::new(Semaphore::new(config.max_concurrent_calls)),
            rate_limiter,
            active_calls: AtomicUsize::new(0),
            calls_done: Notify::new(),
            shutdown: AtomicBool::new(false),
            shutdown_notify: Notify::new(),
            call_gate: Mutex::new(()),
            connections: Mutex::new(Vec::new()),
            next_conn_id: AtomicU64::new(1),
            service_status: RwLock::new(HashMap::new()),
            config,
            #[cfg(feature = "ipc")]
            ipc: Mutex::new(None),
        });

        #[cfg(feature = "ipc")]
        let ipc_runtime = if shared.config.ipc.enabled && crate::transport::ipc::ipc_supported() {
            match crate::transport::ipc::IpcServerRuntime::bind(
                &shared.config.ipc,
                local_addr.ip(),
                local_addr.port(),
                Arc::clone(&shared),
            ) {
                Ok(rt) => {
                    let rt = Arc::new(rt);
                    if let Ok(mut guard) = shared.ipc.lock() {
                        *guard = Some(Arc::clone(&rt));
                    }
                    Some(rt)
                }
                Err(e) => {
                    if shared.config.ipc.require_ipc {
                        return Err(BindError::Ipc(e));
                    }
                    if shared.config.event_level >= crate::config::EventLevel::Error {
                        tracing::error!(target: "fh_rpc", error = %e, "IPC initialization failed; serving TCP only");
                    }
                    None
                }
            }
        } else {
            if shared.config.ipc.enabled
                && shared.config.ipc.require_ipc
                && !crate::transport::ipc::ipc_supported()
            {
                return Err(BindError::Ipc(
                    "ipc feature/platform unavailable and require_ipc is set".into(),
                ));
            }
            None
        };

        #[cfg(not(feature = "ipc"))]
        if shared.config.ipc.enabled && shared.config.ipc.require_ipc {
            return Err(BindError::Ipc(
                "ipc feature/platform unavailable and require_ipc is set".into(),
            ));
        }

        let accept_shared = Arc::clone(&shared);
        let accept_task = tokio::spawn(async move {
            accept_loop(listener, accept_shared).await;
        });

        Ok(Server {
            shared,
            local_addr,
            accept_task: Some(accept_task),
            #[cfg(feature = "ipc")]
            ipc_runtime,
            shutdown_done: false,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn config(&self) -> &ServerConfig {
        &self.shared.config
    }

    /// Set the serving status for one registered service.
    pub fn set_service_status(&self, service: impl Into<String>, status: ServingStatus) {
        self.shared.set_service_status(&service.into(), status);
    }

    /// Current serving status for one service.
    pub fn service_status(&self, service: &str) -> ServingStatus {
        self.shared.serving_status(service)
    }

    /// Read-only snapshot of registered services/methods and server activity.
    pub fn diagnostics(&self) -> crate::introspect::ServerDiagnostics {
        let mut by_service: std::collections::BTreeMap<String, Vec<crate::introspect::MethodInfo>> =
            std::collections::BTreeMap::new();
        {
            let guard = match self.shared.registry.read() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            for (route, entry) in guard.iter() {
                let (service, name) = match route.split_once('/') {
                    Some((s, n)) => (s.to_owned(), n.to_owned()),
                    None => (route.clone(), String::new()),
                };
                by_service.entry(service.clone()).or_default().push(
                    crate::introspect::MethodInfo {
                        service,
                        name,
                        route: route.clone(),
                        mode: entry.mode,
                    },
                );
            }
        }
        let services = by_service
            .into_iter()
            .map(|(name, mut methods)| {
                methods.sort_by(|a, b| a.route.cmp(&b.route));
                let status = self.shared.serving_status(&name);
                crate::introspect::ServiceInfo {
                    name,
                    status,
                    methods,
                }
            })
            .collect();
        let active_connections = match self.shared.connections.lock() {
            Ok(g) => g.len(),
            Err(p) => p.into_inner().len(),
        };
        crate::introspect::ServerDiagnostics {
            services,
            active_connections,
            active_calls: self.shared.active_calls.load(Ordering::Acquire),
            shutdown: self.shared.is_shutdown(),
        }
    }

    /// Read-only list of registered services and methods.
    pub fn services(&self) -> Vec<crate::introspect::ServiceInfo> {
        self.diagnostics().services
    }

    /// Register a service set (macro-generated or manual).
    pub fn register<S: ServiceSet>(&mut self, svc: S) -> Result<(), RegisterError> {
        svc.register_into(self)
    }

    /// Register a service descriptor atomically.
    pub fn register_descriptor(
        &mut self,
        descriptor: ServiceDescriptor,
    ) -> Result<(), RegisterError> {
        if descriptor.service_name.is_empty() {
            return Err(RegisterError::InvalidService("empty service name".into()));
        }
        let mut entries = Vec::with_capacity(descriptor.methods.len());
        for method in &descriptor.methods {
            if method.name.is_empty() {
                return Err(RegisterError::EmptyRoute);
            }
            let route = format!("{}/{}", descriptor.service_name, method.name);
            if registry::route_is_reserved(&route) || method.name.starts_with("__fh_rpc/") {
                return Err(RegisterError::ReservedName);
            }
            entries.push(MethodEntry {
                route,
                mode: method.mode,
                dispatch: method.dispatch,
                service: Arc::clone(&descriptor.service),
            });
        }
        let mut guard = match self.shared.registry.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        // Detect duplicates both against the registry and inside the
        // descriptor before mutating.
        let mut seen = std::collections::HashSet::new();
        for entry in &entries {
            if guard.contains_key(&entry.route) || !seen.insert(entry.route.clone()) {
                return Err(RegisterError::AlreadyRegistered(entry.route.clone()));
            }
        }
        for entry in entries {
            guard.insert(entry.route.clone(), Arc::new(entry));
        }
        drop(guard);
        self.shared
            .set_service_status(&descriptor.service_name, ServingStatus::Serving);
        Ok(())
    }

    /// Convenience for manual registration.
    pub fn register_method(
        &mut self,
        service_name: impl Into<String>,
        method_name: impl Into<String>,
        mode: CallMode,
        service: Arc<dyn std::any::Any + Send + Sync>,
        dispatch: DispatchFn,
    ) -> Result<(), RegisterError> {
        let name = method_name.into();
        self.register_descriptor(
            ServiceDescriptor::new(service_name, service).method(name, mode, dispatch),
        )
    }

    /// Stop accepting, send GOAWAY, wait up to `graceful_timeout` for active
    /// calls, then close connections and IPC resources.
    pub async fn shutdown(mut self) {
        self.shutdown_inner().await;
    }

    async fn shutdown_inner(&mut self) {
        if self.shutdown_done {
            return;
        }
        self.shutdown_done = true;
        // Graceful drain: advertise NotServing first so health probes and load
        // balancers move new calls away before connections are closed.
        self.shared.mark_all_not_serving();
        self.shared.begin_shutdown();
        self.shared.shutdown_notify.notify_waiters();

        let conns: Vec<(u64, MuxConnection)> = {
            let guard = match self.shared.connections.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            guard.clone()
        };

        // Drain active calls first while connections remain open and answer
        // per-service health probes with NotServing; non-health new calls are
        // rejected with Unavailable by the pipeline.
        let grace = self.shared.config.graceful_timeout;
        let wait = async {
            loop {
                let notified = self.shared.calls_done.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.shared.active_calls.load(Ordering::Acquire) == 0 {
                    return;
                }
                notified.await;
            }
        };
        let _ = tokio::time::timeout(grace, wait).await;

        // Tell every connection we will not accept new streams, then close.
        for (_, conn) in &conns {
            conn.send_goaway_current().await;
        }
        for (_, conn) in conns {
            conn.close(
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("server shutting down"),
            );
        }
        if let Some(handle) = self.accept_task.take() {
            handle.abort();
            let _ = handle.await;
        }
        #[cfg(feature = "ipc")]
        if let Some(rt) = self.ipc_runtime.take() {
            rt.close_now();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(handle) = self.accept_task.take() {
            handle.abort();
        }
        self.shared.shutdown.store(true, Ordering::Release);
        self.shared.shutdown_notify.notify_waiters();
        let guard = match self.shared.connections.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        for (_, conn) in guard.iter() {
            conn.close(
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("server dropped"),
            );
        }
        #[cfg(feature = "ipc")]
        if let Some(rt) = self.ipc_runtime.take() {
            rt.close_now();
        }
        #[cfg(feature = "ipc")]
        if let Ok(mut guard) = self.shared.ipc.lock() {
            *guard = None;
        }
    }
}

async fn accept_loop(listener: TcpListener, shared: Arc<ServerShared>) {
    let mut accept_failures = 0u32;
    loop {
        let notified = shared.shutdown_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if shared.is_shutdown() {
            break;
        }
        tokio::select! {
            biased;
            _ = &mut notified => break,
            res = listener.accept() => {
                match res {
                    Ok((stream, _peer)) => {
                        accept_failures = 0;
                        let shared = Arc::clone(&shared);
                        tokio::spawn(async move {
                            conn::handle_connection(stream, shared).await;
                        });
                    }
                    Err(_) => {
                        if shared.is_shutdown() {
                            break;
                        }
                        accept_failures = accept_failures.saturating_add(1);
                        let backoff = Duration::from_millis(
                            (1u64 << accept_failures.min(9)).min(500),
                        );
                        tokio::select! {
                            _ = shared.shutdown_notify.notified() => break,
                            _ = tokio::time::sleep(backoff) => {}
                        }
                    }
                }
            }
        }
    }
}

// Keep IpcConfig referenced for configuration docs.
#[allow(dead_code)]
fn _ipc_config_ref(_: &IpcConfig) -> Duration {
    Duration::from_millis(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_bucket_refills() {
        let base = Instant::now();
        let bucket = TokenBucket::new(10, 2);
        assert!(bucket.try_acquire_at(base));
        assert!(bucket.try_acquire_at(base));
        assert!(!bucket.try_acquire_at(base));
        // 0.1 s at 10 tokens/s refills exactly one token; no wall-clock sleep.
        assert!(bucket.try_acquire_at(base + Duration::from_millis(100)));
        assert!(!bucket.try_acquire_at(base + Duration::from_millis(100)));
        assert!(bucket.try_acquire_at(base + Duration::from_millis(200)));
    }
}
