//! Client endpoint, handles and call drivers.

pub mod call;
pub mod endpoint;
pub mod health;
pub mod lb;
pub mod resolver;

pub use endpoint::{EndpointEntry, HealthStatus};
pub use lb::{
    CallOutcome, ConsistentHash, LoadBalancer, LocalityAware, OutlierEjection,
    OutlierEjectionConfig, PickFirst, Random, RoundRobin,
};
#[cfg(feature = "dns-resolver")]
pub use resolver::DnsResolver;
pub use resolver::{Resolver, StaticResolver};

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use crate::config::{
    validate_client_config, validate_retry_policy, ClientConfig, ConfigError, RetryPolicy,
    TransportMode,
};
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::stream::{BidiCall, ClientStreamCall, ResponseStream};
use crate::message::{encode_message, DecodeOwned, Encode, Message};
use crate::transport::selector::{FixedLocalAddresses, IpcAvailabilityProbe, TransportSelector};
use crate::transport::{SystemLocalAddressProvider, TransportKind};
use health::spawn_health_task;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// Error returned by `Client::new`.
#[derive(Debug)]
pub enum ClientError {
    Config(ConfigError),
    Ipc(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Config(e) => write!(f, "config error: {e}"),
            ClientError::Ipc(msg) => write!(f, "IPC initialization failed: {msg}"),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<ConfigError> for ClientError {
    fn from(e: ConfigError) -> Self {
        ClientError::Config(e)
    }
}

/// Per-call options.
#[derive(Clone)]
pub struct CallOptions {
    pub deadline: Option<Duration>,
    pub cancel_token: Option<crate::cancel::CancelToken>,
    /// Explicitly marks this unary call as idempotent, enabling configured
    /// `RetryPolicy` retries. Non-idempotent calls are never retried by the
    /// policy, but may still be retried by `wait_for_ready` when the failure
    /// is marked pre-send (the request never left the client).
    pub idempotent: bool,
    /// Wait for transport readiness on `Unavailable` until the deadline/budget
    /// instead of failing fast.
    pub wait_for_ready: bool,
    /// Optional per-call retry policy overriding `ClientConfig::retry`.
    pub retry: Option<RetryPolicy>,
    /// Optional compression policy preference (from method attributes); the
    /// connection must have negotiated the same enabled algorithm.
    pub compression: Option<crate::config::CompressionAlgorithm>,
    /// Internal 1-based attempt number recorded on the call Span.
    #[doc(hidden)]
    pub attempt: u32,
}

impl CallOptions {
    pub fn new() -> Self {
        CallOptions::default()
    }

    /// Create options with a deadline.
    pub fn deadline(duration: Duration) -> Self {
        CallOptions {
            deadline: Some(duration),
            ..CallOptions::default()
        }
    }

    /// Set the deadline on existing options.
    pub fn with_deadline(mut self, duration: Duration) -> Self {
        self.deadline = Some(duration);
        self
    }

    /// Set a cancellation token on existing options.
    pub fn with_cancel_token(mut self, token: crate::cancel::CancelToken) -> Self {
        self.cancel_token = Some(token);
        self
    }

    /// Mark the call as idempotent (eligible for configured retry).
    pub fn with_idempotent(mut self, idempotent: bool) -> Self {
        self.idempotent = idempotent;
        self
    }

    /// Convenience idempotent marker.
    pub fn idempotent(mut self) -> Self {
        self.idempotent = true;
        self
    }

    /// Enable/disable wait-for-ready semantics.
    pub fn with_wait_for_ready(mut self, wait_for_ready: bool) -> Self {
        self.wait_for_ready = wait_for_ready;
        self
    }

    /// Override the retry policy for this call.
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry = Some(policy);
        self
    }

    /// Set a compression policy preference for this call.
    pub fn with_compression_preference(
        mut self,
        algorithm: crate::config::CompressionAlgorithm,
    ) -> Self {
        self.compression = Some(algorithm);
        self
    }

    /// Create options with a cancellation token.
    pub fn cancel_token(token: crate::cancel::CancelToken) -> Self {
        CallOptions {
            deadline: None,
            cancel_token: Some(token),
            ..CallOptions::default()
        }
    }
}

impl Default for CallOptions {
    fn default() -> Self {
        CallOptions {
            deadline: None,
            cancel_token: None,
            idempotent: false,
            wait_for_ready: false,
            retry: None,
            compression: None,
            attempt: 1,
        }
    }
}

impl std::fmt::Debug for CallOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallOptions")
            .field("deadline", &self.deadline)
            .field("cancel_token", &self.cancel_token.is_some())
            .finish()
    }
}

pub(crate) struct CachedEndpoints {
    entries: Arc<Vec<Arc<EndpointEntry>>>,
    fetched_at: Instant,
}

const RESOLVER_CACHE_TTL: Duration = Duration::from_secs(30);

struct ProbeAdapter {
    #[cfg(feature = "ipc")]
    runtime: Option<Arc<crate::transport::ipc::IpcClientRuntime>>,
}

impl IpcAvailabilityProbe for ProbeAdapter {
    fn is_available(&self, addr: SocketAddr, namespace_prefix: &str) -> bool {
        #[cfg(feature = "ipc")]
        {
            match &self.runtime {
                Some(rt) => rt.probe_service(addr, namespace_prefix),
                None => false,
            }
        }
        #[cfg(not(feature = "ipc"))]
        {
            let _ = (addr, namespace_prefix);
            false
        }
    }
}

pub(crate) struct ClientInner {
    pub(crate) config: ClientConfig,
    pub(crate) selector: TransportSelector,
    pub(crate) cache: Mutex<HashMap<String, CachedEndpoints>>,
    pub(crate) closed: AtomicBool,
    pub(crate) closed_notify: tokio::sync::Notify,
    pub(crate) next_call_id: AtomicU64,
    #[cfg(feature = "ipc")]
    pub(crate) ipc: Option<Arc<crate::transport::ipc::IpcClientRuntime>>,
}

impl ClientInner {
    pub(crate) fn select_transport(
        &self,
        entry: &EndpointEntry,
    ) -> Result<TransportKind, RpcError> {
        if entry.is_retired() {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("endpoint retired"));
        }
        if let Some(kind) = entry.transport() {
            return Ok(kind);
        }
        let kind = self
            .selector
            .select(
                self.config.transport_mode,
                entry.addr(),
                self.config.allow_ipc_fallback_to_tcp,
                &self.config.ipc.namespace,
            )
            .map_err(|e| e.to_rpc_error())?;
        entry.set_transport(Some(kind));
        if self.config.event_level >= crate::config::EventLevel::Debug {
            tracing::debug!(
                target: "fh_rpc",
                transport = kind.as_str(),
                addr = %entry.addr(),
                "transport.selected"
            );
        }
        Ok(kind)
    }

    pub(crate) fn next_call_id(&self) -> u64 {
        loop {
            let id = self.next_call_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
            // Skip 0 on wraparound.
        }
    }

    pub(crate) async fn resolve_entries(
        &self,
        name: &str,
    ) -> Result<Arc<Vec<Arc<EndpointEntry>>>, RpcError> {
        self.resolve_entries_with(name, None, None).await
    }

    pub(crate) async fn resolve_entries_with(
        &self,
        name: &str,
        deadline: Option<tokio::time::Instant>,
        cancel: Option<&crate::cancel::CancelToken>,
    ) -> Result<Arc<Vec<Arc<EndpointEntry>>>, RpcError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("client is closed"));
        }
        {
            let cache = lock(&self.cache);
            if let Some(c) = cache.get(name) {
                if c.fetched_at.elapsed() < RESOLVER_CACHE_TTL {
                    return Ok(Arc::clone(&c.entries));
                }
            }
        }
        let addrs = await_resolver(
            self.config.resolver.resolve(name),
            deadline,
            cancel,
            &self.closed,
            &self.closed_notify,
        )
        .await
        .map_err(|e| {
            if e.code() == StatusCode::Unavailable
                && (e.origin() == Origin::Transport || e.origin() == Origin::Local)
            {
                e.mark_pre_send()
            } else {
                e
            }
        })?;
        if self.closed.load(Ordering::Acquire) {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("client is closed")
                .mark_pre_send());
        }
        if addrs.is_empty() {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message(format!("resolver returned no endpoints for '{name}'"))
                .mark_pre_send());
        }
        let (entries, removed) = {
            let mut cache = lock(&self.cache);
            if self.closed.load(Ordering::Acquire) {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                    .with_message("client is closed")
                    .mark_pre_send());
            }
            let previous = cache
                .get(name)
                .map(|c| Arc::clone(&c.entries))
                .unwrap_or_default();
            let mut entries = Vec::with_capacity(addrs.len());
            for addr in addrs {
                if let Some(existing) = previous.iter().find(|e| e.addr() == addr) {
                    entries.push(Arc::clone(existing));
                } else {
                    entries.push(Arc::new(EndpointEntry::new(addr)));
                }
            }
            let removed: Vec<Arc<EndpointEntry>> = previous
                .iter()
                .filter(|old| !entries.iter().any(|e| e.addr() == old.addr()))
                .cloned()
                .collect();
            let entries = Arc::new(entries);
            cache.insert(
                name.to_owned(),
                CachedEndpoints {
                    entries: Arc::clone(&entries),
                    fetched_at: Instant::now(),
                },
            );
            (entries, removed)
        };
        for old in removed {
            let addr = old.addr();
            self.config.load_balancer.on_endpoint_removed(addr);
            #[cfg(feature = "ipc")]
            if let Some(rt) = &self.ipc {
                rt.clear_endpoint_pool((addr.ip().to_canonical(), addr.port()));
            }
            close_endpoint_entry(&old, "endpoint removed from resolver result", true).await;
        }
        Ok(entries)
    }

    pub(crate) async fn pick_endpoint_keyed_with(
        &self,
        name: &str,
        key: &str,
        deadline: Option<tokio::time::Instant>,
        cancel: Option<&crate::cancel::CancelToken>,
    ) -> Result<(Arc<EndpointEntry>, u64), RpcError> {
        let entries = self.resolve_entries_with(name, deadline, cancel).await?;
        let reserved_route = name == "__fh_rpc" || name.starts_with("__fh_rpc/");
        let all_serving = reserved_route || entries.iter().all(|e| e.accepts_service(name));
        let mut filtered_serving: Vec<Arc<EndpointEntry>> = Vec::new();
        let serving: &[Arc<EndpointEntry>] = if all_serving {
            entries.as_slice()
        } else {
            filtered_serving.extend(entries.iter().filter(|e| e.accepts_service(name)).cloned());
            &filtered_serving
        };
        if serving.is_empty() {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message(format!("no available endpoints for '{name}'"))
                .mark_pre_send());
        }
        let all_healthy = serving.iter().all(|e| e.is_healthy());
        let picked = if all_healthy {
            self.config
                .load_balancer
                .pick_keyed_with_token(serving, Some(key))
        } else {
            let mut candidates: Vec<Arc<EndpointEntry>> =
                serving.iter().filter(|e| e.is_healthy()).cloned().collect();
            if candidates.is_empty() && self.config.fallback_to_all_endpoints {
                candidates.extend(serving.iter().cloned());
            }
            if candidates.is_empty() {
                None
            } else {
                self.config
                    .load_balancer
                    .pick_keyed_with_token(&candidates, Some(key))
            }
        }
        .ok_or_else(|| {
            RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message(format!("no available endpoints for '{name}'"))
                .mark_pre_send()
        })?;
        Ok(picked)
    }

    pub(crate) fn record_outcome_token(
        &self,
        entry: &EndpointEntry,
        result: &Result<(), RpcError>,
        token: u64,
    ) {
        // Local deterministic errors (configuration, encoding/size validation,
        // client closed, cancellation before transport) release any pending
        // probe slot via on_local_error but never feed health/outlier failure
        // accounting.
        if let Err(e) = result {
            if e.origin() == Origin::Local {
                self.config.load_balancer.on_local_error(entry, token);
                return;
            }
        }
        match result {
            Ok(()) => {
                entry.reset_passive_failures();
                if !entry.is_healthy() {
                    entry.mark_healthy();
                }
            }
            Err(e) => {
                if e.origin() == Origin::Remote {
                    // A remote application response proves the endpoint is
                    // reachable; reset passive transport failure streaks even
                    // when the application returned a non-OK status.
                    entry.reset_passive_failures();
                    if !entry.is_healthy() {
                        entry.mark_healthy();
                    }
                } else if e.code() == StatusCode::Unavailable && e.origin() == Origin::Transport {
                    entry.record_passive_failure(self.config.passive_unhealthy_threshold);
                }
            }
        }
        let outcome = match result {
            Ok(()) => CallOutcome::success(),
            Err(e) => CallOutcome::failure(e.code()),
        };
        self.config
            .load_balancer
            .on_result_with_token(entry, &outcome, token);
    }

    fn clear_stale_transport_on_failure(
        &self,
        entry: &EndpointEntry,
        kind: TransportKind,
        result: &Result<(), RpcError>,
    ) {
        if let Err(e) = result {
            if kind == TransportKind::Ipc
                && e.code() == StatusCode::Unavailable
                && e.origin() == crate::error::Origin::Transport
            {
                #[cfg(feature = "ipc")]
                if let Some(rt) = &self.ipc {
                    let addr = entry.addr();
                    rt.clear_endpoint_pool((addr.ip().to_canonical(), addr.port()));
                }
                entry.set_transport(None);
            }
        }
    }

    pub(crate) fn record_call_outcome_token(
        &self,
        entry: &EndpointEntry,
        kind: TransportKind,
        result: &Result<(), RpcError>,
        token: u64,
    ) {
        self.record_outcome_token(entry, result, token);
        self.clear_stale_transport_on_failure(entry, kind, result);
    }

    pub(crate) fn check_compression_preference(&self, opts: &CallOptions) -> Result<(), RpcError> {
        if let Some(alg) = opts.compression {
            let cfg = &self.config.mux.compression;
            if !cfg.enabled || cfg.algorithm != alg || !alg.feature_enabled() {
                return Err(RpcError::local_message(
                    StatusCode::Unimplemented,
                    "method compression policy requires matching enabled connection compression",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn all_entries(&self) -> Vec<Arc<EndpointEntry>> {
        let cache = lock(&self.cache);
        let mut out = Vec::new();
        for cached in cache.values() {
            out.extend(cached.entries.iter().cloned());
        }
        out
    }

    pub(crate) fn all_service_entries(&self) -> Vec<(String, Arc<EndpointEntry>)> {
        let cache = lock(&self.cache);
        let mut out = Vec::new();
        for (service, cached) in cache.iter() {
            for entry in cached.entries.iter() {
                out.push((service.clone(), Arc::clone(entry)));
            }
        }
        out
    }
}

async fn close_endpoint_entry(
    entry: &Arc<EndpointEntry>,
    reason: &'static str,
    clear_pending: bool,
) {
    entry.retire();
    // Never block close() waiting for an in-progress TCP connect/handshake;
    // get_tcp_client selects on the client-close notification and rechecks the
    // retired flag after connecting. If the lock is momentarily held, finish
    // the Ready-connection teardown on a detached cleanup task so close()
    // returns promptly without leaving an old socket alive.
    if let Ok(mut guard) = entry.tcp_conn.try_lock() {
        if let endpoint::EndpointConnState::Ready(conn) = &*guard {
            conn.close(
                RpcError::new(StatusCode::Unavailable, Origin::Transport).with_message(reason),
            );
        }
        *guard = endpoint::EndpointConnState::Idle;
    } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let entry = Arc::clone(entry);
        handle.spawn(async move {
            let mut guard = entry.tcp_conn.lock().await;
            if let endpoint::EndpointConnState::Ready(conn) = &*guard {
                conn.close(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport).with_message(reason),
                );
            }
            *guard = endpoint::EndpointConnState::Idle;
        });
    }
    if clear_pending {
        let drained: Vec<_> = {
            let current = entry.pending();
            let mut pending = lock(&current);
            pending
                .drain_pending()
                .into_iter()
                .map(|item| item.tx)
                .collect()
        };
        for tx in drained {
            let _ = tx.send(Err(RpcError::new(
                StatusCode::Unavailable,
                Origin::Transport,
            )
            .with_message(reason)));
        }
    }
}

/// Client endpoint.
pub struct Client {
    inner: Arc<ClientInner>,
    health_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Client {
    pub async fn new(config: ClientConfig) -> Result<Client, ClientError> {
        validate_client_config(&config)?;
        #[cfg(feature = "ipc")]
        let ipc = if config.ipc.enabled && crate::transport::ipc::ipc_supported() {
            match crate::transport::ipc::IpcClientRuntime::new(&config.ipc) {
                Ok(rt) => Some(Arc::new(rt)),
                Err(e) => {
                    if config.transport_mode == TransportMode::Ipc {
                        return Err(ClientError::Ipc(e));
                    }
                    None
                }
            }
        } else {
            None
        };
        let local_provider: Arc<dyn crate::transport::LocalAddressProvider> =
            match &config.local_ips {
                Some(ips) => Arc::new(FixedLocalAddresses::new(ips.clone())),
                None => Arc::new(SystemLocalAddressProvider),
            };
        let probe: Arc<dyn IpcAvailabilityProbe> = Arc::new(ProbeAdapter {
            #[cfg(feature = "ipc")]
            runtime: ipc.as_ref().map(Arc::clone),
        });
        let selector = TransportSelector::new(
            local_provider,
            probe,
            crate::transport::ipc_feature_enabled(),
        );
        let inner = Arc::new(ClientInner {
            config,
            selector,
            cache: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            closed_notify: tokio::sync::Notify::new(),
            next_call_id: AtomicU64::new(1),
            #[cfg(feature = "ipc")]
            ipc,
        });
        let handle = ClientHandle {
            inner: Arc::clone(&inner),
        };
        let health_task = spawn_health_task(&handle);
        Ok(Client {
            inner,
            health_task: Mutex::new(health_task),
        })
    }

    /// Get a cheaply clonable call handle.
    pub fn handle(&self) -> ClientHandle {
        ClientHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Construct a generated stub from this client's handle.
    pub fn stub<C: From<ClientHandle>>(&self) -> C {
        C::from(self.handle())
    }

    /// Read-only snapshot of currently known endpoints and their health.
    pub fn diagnostics(&self) -> Vec<crate::introspect::EndpointDiagnostics> {
        self.inner
            .all_entries()
            .into_iter()
            .map(|entry| crate::introspect::EndpointDiagnostics {
                address: entry.addr(),
                transport: entry.transport(),
                scope: self.inner.selector.scope(entry.addr()),
                healthy: entry.is_healthy(),
                service_status: entry.service_statuses(),
            })
            .collect()
    }

    /// Pre-resolve a service name and establish/prepare endpoints.
    pub async fn connect(&self, name: &str) -> Result<(), RpcError> {
        let entries = self.inner.resolve_entries(name).await?;
        for entry in entries.iter() {
            let kind = self.inner.select_transport(entry)?;
            match kind {
                TransportKind::Tcp => {
                    call::get_tcp_client(&self.inner, entry).await?;
                }
                TransportKind::Ipc => {
                    // IPC channels are created per call; verify service discovery.
                    if !self
                        .inner
                        .selector
                        .scope(entry.addr())
                        .eq(&crate::transport::EndpointScope::Local)
                        && self.inner.config.transport_mode == TransportMode::Ipc
                    {
                        return Err(crate::transport::SelectError::IpcRequiresLocal.to_rpc_error());
                    }
                }
            }
        }
        Ok(())
    }

    /// Close all connections, abort health checks and release resources.
    pub async fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.closed_notify.notify_waiters();
        if let Some(handle) = lock(&self.health_task).take() {
            handle.abort();
        }
        let entries = self.inner.all_entries();
        for entry in entries {
            self.inner
                .config
                .load_balancer
                .on_endpoint_removed(entry.addr());
            close_endpoint_entry(&entry, "client closed", true).await;
        }
        let mut cache = lock(&self.inner.cache);
        cache.clear();
        #[cfg(feature = "ipc")]
        if let Some(rt) = &self.inner.ipc {
            rt.close_all();
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.closed_notify.notify_waiters();
        if let Some(handle) = lock(&self.health_task).take() {
            handle.abort();
        }
        let entries = self.inner.all_entries();
        if !entries.is_empty() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                for entry in entries {
                    handle.spawn(async move {
                        close_endpoint_entry(&entry, "client dropped", true).await;
                    });
                }
            } else {
                for entry in &entries {
                    if let Ok(mut guard) = entry.tcp_conn.try_lock() {
                        if let endpoint::EndpointConnState::Ready(conn) = &*guard {
                            conn.close(
                                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                    .with_message("client dropped"),
                            );
                        }
                        *guard = endpoint::EndpointConnState::Idle;
                    }
                }
            }
        }
        #[cfg(feature = "ipc")]
        if let Some(rt) = &self.inner.ipc {
            rt.close_all();
        }
    }
}

/// Cheaply clonable client handle used by generated stubs.
#[derive(Clone)]
pub struct ClientHandle {
    pub(crate) inner: Arc<ClientInner>,
}

impl std::fmt::Debug for ClientHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientHandle").finish()
    }
}

fn effective_deadline(
    inner: &ClientInner,
    opts: &CallOptions,
    start: tokio::time::Instant,
) -> Option<tokio::time::Instant> {
    opts.deadline
        .or(inner.config.default_deadline)
        .and_then(|d| start.checked_add(d))
}

fn overall_call_deadline(
    inner: &ClientInner,
    opts: &CallOptions,
    start: tokio::time::Instant,
) -> Option<tokio::time::Instant> {
    let call_deadline = effective_deadline(inner, opts, start);
    let policy = opts.retry.clone().or_else(|| inner.config.retry.clone());
    let budget_deadline = policy
        .as_ref()
        .and_then(|p| p.total_budget)
        .and_then(|b| start.checked_add(b));
    match (call_deadline, budget_deadline) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

async fn await_resolver<F>(
    fut: F,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&crate::cancel::CancelToken>,
    closed: &AtomicBool,
    closed_notify: &tokio::sync::Notify,
) -> Result<Vec<SocketAddr>, RpcError>
where
    F: Future<Output = Result<Vec<SocketAddr>, RpcError>>,
{
    tokio::pin!(fut);
    let closed_fut = async {
        loop {
            if closed.load(Ordering::Acquire) {
                return;
            }
            let notified = closed_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if closed.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    };
    tokio::pin!(closed_fut);
    tokio::select! {
        biased;
        _ = &mut closed_fut => Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
            .with_message("client is closed")
            .mark_pre_send()),
        _ = async {
            match cancel {
                Some(token) => token.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        } => Err(RpcError::cancelled()),
        _ = async {
            match deadline {
                Some(limit) => tokio::time::sleep_until(limit).await,
                None => std::future::pending::<()>().await,
            }
        } => Err(RpcError::deadline_exceeded()),
        res = &mut fut => res,
    }
}

fn wait_for_ready_retry_allowed(
    inner: &ClientInner,
    entry: Option<&Arc<EndpointEntry>>,
    opts: &CallOptions,
    err: &RpcError,
    attempt: u32,
    streaming: bool,
) -> bool {
    if !opts.wait_for_ready
        || err.code() != StatusCode::Unavailable
        || err.origin() != Origin::Transport
    {
        return false;
    }
    let policy = opts.retry.clone().or_else(|| inner.config.retry.clone());
    if let Some(p) = &policy {
        if attempt >= p.max_attempts {
            return false;
        }
    }
    // Streaming calls are never replayed once any request bytes may have
    // reached the server, even when marked idempotent. Unary idempotent calls
    // retain wait_for_ready replay on transport Unavailable; other calls may
    // only retry failures that happened before request bytes left the client.
    if !streaming && opts.idempotent {
        return true;
    }
    let _ = entry;
    err.is_pre_send()
}

async fn ready_retry_delay(
    inner: &ClientInner,
    opts: &CallOptions,
    attempt: u32,
    deadline: Option<tokio::time::Instant>,
) -> Result<(), RpcError> {
    let policy = opts.retry.clone().or_else(|| inner.config.retry.clone());
    let delay = match &policy {
        Some(p) => p.backoff(attempt.saturating_sub(1), backoff_jitter_sample()),
        None => inner.config.backoff.delay(attempt, backoff_jitter_sample()),
    };
    wait_retry_delay(inner, delay, deadline, opts.cancel_token.as_ref()).await
}

impl ClientHandle {
    pub fn max_message_size(&self) -> usize {
        self.inner.config.max_message_size
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Future resolving when this client is closed.
    pub fn closed(&self) -> impl Future<Output = ()> + Send + 'static {
        let inner = Arc::clone(&self.inner);
        async move {
            loop {
                if inner.closed.load(Ordering::Acquire) {
                    return;
                }
                let notified = inner.closed_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if inner.closed.load(Ordering::Acquire) {
                    return;
                }
                notified.await;
            }
        }
    }

    pub fn default_deadline(&self) -> Option<Duration> {
        self.inner.config.default_deadline
    }

    /// Encode a message using the configured size limit.
    pub fn encode_request<M: Encode + ?Sized>(&self, msg: &M) -> Result<Vec<u8>, RpcError> {
        encode_message(msg, self.inner.config.max_message_size)
    }

    async fn dispatch_unary(
        &self,
        entry: Arc<EndpointEntry>,
        pick_token: u64,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
        record_health: bool,
    ) -> Result<(Message, Arc<crate::client::call::CallState>), RpcError> {
        let kind = match self.inner.select_transport(&entry) {
            Ok(k) => k,
            Err(e) => {
                if record_health {
                    self.inner
                        .record_outcome_token(&entry, &Err(e.clone()), pick_token);
                } else {
                    self.inner
                        .config
                        .load_balancer
                        .on_local_error(&entry, pick_token);
                }
                return Err(e);
            }
        };
        let suppress_span = !record_health;
        // If the caller drops this future (timeout/select/abort) while the
        // selected attempt is in flight, release any half-open probe slot tied
        // to this pick token instead of leaking it until its lease expires.
        struct UnaryPickGuard<'a> {
            inner: &'a ClientInner,
            entry: Arc<EndpointEntry>,
            token: u64,
            armed: bool,
        }
        impl Drop for UnaryPickGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.inner
                        .config
                        .load_balancer
                        .on_local_error(&self.entry, self.token);
                }
            }
        }
        let mut pick_guard = UnaryPickGuard {
            inner: &self.inner,
            entry: Arc::clone(&entry),
            token: pick_token,
            armed: record_health,
        };
        let result = match kind {
            TransportKind::Tcp => {
                call::unary_tcp(&self.inner, &entry, route, req, opts, suppress_span).await
            }
            TransportKind::Ipc => {
                #[cfg(feature = "ipc")]
                {
                    call::unary_ipc(&self.inner, &entry, route, req, opts, suppress_span).await
                }
                #[cfg(not(feature = "ipc"))]
                {
                    let _ = (route, req, opts);
                    Err(RpcError::unavailable().with_message("IPC transport is not compiled in"))
                }
            }
        };
        pick_guard.armed = false;
        if record_health {
            let outcome = result.as_ref().map(|_| ()).map_err(|e| e.clone());
            self.inner
                .record_call_outcome_token(&entry, kind, &outcome, pick_token);
        } else {
            let outcome = result.as_ref().map(|_| ()).map_err(|e| e.clone());
            self.inner
                .clear_stale_transport_on_failure(&entry, kind, &outcome);
            self.inner
                .config
                .load_balancer
                .on_local_error(&entry, pick_token);
        }
        result
    }

    async fn dispatch_unary_with_retry(
        &self,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
    ) -> Result<(Message, Arc<crate::client::call::CallState>), RpcError> {
        let policy = opts
            .retry
            .clone()
            .or_else(|| self.inner.config.retry.clone());
        if let Some(p) = &opts.retry {
            validate_retry_policy(p).map_err(|e| {
                RpcError::local_message(StatusCode::InvalidArgument, e.0).mark_pre_send()
            })?;
        }
        let retry_marked = opts.idempotent && policy.is_some();
        let wait_ready = opts.wait_for_ready;
        if !retry_marked && !wait_ready {
            let start = tokio::time::Instant::now();
            let deadline = effective_deadline(&self.inner, &opts, start);
            let (entry, token) = self
                .inner
                .pick_endpoint_keyed_with(
                    service_for_route(route),
                    route,
                    deadline,
                    opts.cancel_token.as_ref(),
                )
                .await?;
            let mut opts = opts;
            if let Some(limit) = deadline {
                opts.deadline = Some(limit.saturating_duration_since(tokio::time::Instant::now()));
            }
            return self
                .dispatch_unary(entry, token, route, req, opts, true)
                .await;
        }
        let start = tokio::time::Instant::now();
        let call_deadline = effective_deadline(&self.inner, &opts, start);
        let budget_deadline = policy
            .as_ref()
            .and_then(|p| p.total_budget)
            .and_then(|b| start.checked_add(b));
        let deadline = match (call_deadline, budget_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        let mut attempt: u32 = 1;
        let mut last_err: Option<RpcError> = None;
        loop {
            let now = tokio::time::Instant::now();
            if let Some(limit) = deadline {
                if now >= limit {
                    return Err(last_err
                        .filter(|e| e.code() == StatusCode::DeadlineExceeded)
                        .unwrap_or_else(RpcError::deadline_exceeded));
                }
            }
            let mut attempt_opts = opts.clone();
            attempt_opts.attempt = attempt;
            let (entry, token, result) = match self
                .inner
                .pick_endpoint_keyed_with(
                    service_for_route(route),
                    route,
                    deadline,
                    opts.cancel_token.as_ref(),
                )
                .await
            {
                Ok((entry, token)) => {
                    let after_pick = tokio::time::Instant::now();
                    if let Some(limit) = deadline {
                        if after_pick >= limit {
                            self.inner
                                .config
                                .load_balancer
                                .on_local_error(&entry, token);
                            return Err(last_err
                                .filter(|e| e.code() == StatusCode::DeadlineExceeded)
                                .unwrap_or_else(RpcError::deadline_exceeded));
                        }
                        attempt_opts.deadline = Some(limit.saturating_duration_since(after_pick));
                    }
                    let result = self
                        .dispatch_unary(
                            entry.clone(),
                            token,
                            route,
                            req.clone(),
                            attempt_opts,
                            true,
                        )
                        .await;
                    (Some(entry), token, result)
                }
                Err(e) => (None, 0, Err(e)),
            };
            let _ = token;
            let err = match result {
                Ok(v) => return Ok(v),
                Err(e) => e,
            };
            let attempts_left = policy.as_ref().is_none_or(|p| attempt < p.max_attempts);
            let policy_retry = retry_marked
                && attempts_left
                && err.origin() != Origin::Local
                && policy.as_ref().is_some_and(|p| p.should_retry(&err));
            let wait_retry = wait_for_ready_retry_allowed(
                &self.inner,
                entry.as_ref(),
                &opts,
                &err,
                attempt,
                false,
            );
            let can_retry = policy_retry || wait_retry;
            if !can_retry || self.inner.closed.load(Ordering::Acquire) {
                return Err(err);
            }
            let delay = match &policy {
                Some(p) => p.backoff(attempt.saturating_sub(1), backoff_jitter_sample()),
                None => self
                    .inner
                    .config
                    .backoff
                    .delay(attempt, backoff_jitter_sample()),
            };
            last_err = Some(err);
            attempt = attempt.saturating_add(1);
            wait_retry_delay(&self.inner, delay, deadline, opts.cancel_token.as_ref()).await?;
        }
    }

    /// Unary raw call returning the decoded response message container.
    pub async fn call_unary_bytes(
        &self,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
    ) -> Result<Message, RpcError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("client is closed")
                .mark_pre_send());
        }
        if req.len() > self.inner.config.max_message_size {
            return Err(RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("request message exceeds max_message_size")
                .mark_pre_send());
        }
        if route.is_empty() || !route.contains('/') {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "route must have the form Service/method",
            )
            .mark_pre_send());
        }
        self.inner
            .check_compression_preference(&opts)
            .map_err(|e| e.mark_pre_send())?;
        let (msg, state) = self.dispatch_unary_with_retry(route, req, opts).await?;
        state.finish_ok();
        Ok(msg)
    }

    /// Unary call decoded through the selected message type; decoding failures
    /// are reflected in the call Span/state instead of reporting transport
    /// success before decoding.
    #[doc(hidden)]
    pub async fn call_unary_decoded<T: DecodeOwned + Send + 'static>(
        &self,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
    ) -> Result<T, RpcError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("client is closed")
                .mark_pre_send());
        }
        if req.len() > self.inner.config.max_message_size {
            return Err(RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("request message exceeds max_message_size")
                .mark_pre_send());
        }
        if route.is_empty() || !route.contains('/') {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "route must have the form Service/method",
            )
            .mark_pre_send());
        }
        self.inner
            .check_compression_preference(&opts)
            .map_err(|e| e.mark_pre_send())?;
        let (msg, state) = self.dispatch_unary_with_retry(route, req, opts).await?;
        match crate::message::decode_owned_message::<T>(msg.into_payload()) {
            Ok(value) => {
                state.finish_ok();
                Ok(value)
            }
            Err(e) => {
                state.finish_err(&e);
                Err(e)
            }
        }
    }

    /// Start a server-streaming call.
    pub async fn start_server_stream<T: DecodeOwned + Send + 'static>(
        &self,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
    ) -> Result<ResponseStream<T>, RpcError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("client is closed")
                .mark_pre_send());
        }
        if req.len() > self.inner.config.max_message_size {
            return Err(RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                .with_message("request message exceeds max_message_size")
                .mark_pre_send());
        }
        self.inner
            .check_compression_preference(&opts)
            .map_err(|e| e.mark_pre_send())?;
        if let Some(p) = &opts.retry {
            validate_retry_policy(p).map_err(|e| {
                RpcError::local_message(StatusCode::InvalidArgument, e.0).mark_pre_send()
            })?;
        }
        let start = tokio::time::Instant::now();
        let deadline = overall_call_deadline(&self.inner, &opts, start);
        let mut attempt: u32 = 1;
        loop {
            if self.inner.closed.load(Ordering::Acquire) {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                    .with_message("client is closed"));
            }
            if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                return Err(RpcError::deadline_exceeded());
            }
            let (entry, token) = match self
                .inner
                .pick_endpoint_keyed_with(
                    service_for_route(route),
                    route,
                    deadline,
                    opts.cancel_token.as_ref(),
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    if wait_for_ready_retry_allowed(&self.inner, None, &opts, &e, attempt, true) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(e);
                }
            };
            let kind = match self.inner.select_transport(&entry) {
                Ok(k) => k,
                Err(err) => {
                    self.inner
                        .record_outcome_token(&entry, &Err(err.clone()), token);
                    if wait_for_ready_retry_allowed(
                        &self.inner,
                        Some(&entry),
                        &opts,
                        &err,
                        attempt,
                        true,
                    ) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(err);
                }
            };
            let mut attempt_opts = opts.clone();
            attempt_opts.attempt = attempt;
            let now = tokio::time::Instant::now();
            if let Some(limit) = deadline {
                if now >= limit {
                    self.inner
                        .config
                        .load_balancer
                        .on_local_error(&entry, token);
                    return Err(RpcError::deadline_exceeded());
                }
                attempt_opts.deadline = Some(limit.saturating_duration_since(now));
            }
            let result = match kind {
                TransportKind::Tcp => {
                    call::start_server_stream_tcp(
                        &self.inner,
                        &entry,
                        token,
                        route,
                        req.clone(),
                        attempt_opts,
                    )
                    .await
                }
                TransportKind::Ipc => {
                    #[cfg(feature = "ipc")]
                    {
                        call::start_server_stream_ipc(
                            &self.inner,
                            &entry,
                            token,
                            route,
                            req.clone(),
                            attempt_opts,
                        )
                        .await
                    }
                    #[cfg(not(feature = "ipc"))]
                    {
                        let _ = (&entry, token, route, &req, attempt_opts);
                        Err(RpcError::unavailable().with_message("IPC not compiled in"))
                    }
                }
            };
            match result {
                Ok(raw) => return Ok(ResponseStream::new(raw)),
                Err(e) => {
                    if wait_for_ready_retry_allowed(
                        &self.inner,
                        Some(&entry),
                        &opts,
                        &e,
                        attempt,
                        true,
                    ) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Start a client-streaming call.
    pub async fn start_client_stream<R: DecodeOwned + Send + 'static>(
        &self,
        route: &str,
        opts: CallOptions,
    ) -> Result<ClientStreamCall<R>, RpcError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("client is closed")
                .mark_pre_send());
        }
        self.inner
            .check_compression_preference(&opts)
            .map_err(|e| e.mark_pre_send())?;
        if let Some(p) = &opts.retry {
            validate_retry_policy(p).map_err(|e| {
                RpcError::local_message(StatusCode::InvalidArgument, e.0).mark_pre_send()
            })?;
        }
        let start = tokio::time::Instant::now();
        let deadline = overall_call_deadline(&self.inner, &opts, start);
        let mut attempt: u32 = 1;
        loop {
            if self.inner.closed.load(Ordering::Acquire) {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                    .with_message("client is closed"));
            }
            if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                return Err(RpcError::deadline_exceeded());
            }
            let (entry, token) = match self
                .inner
                .pick_endpoint_keyed_with(
                    service_for_route(route),
                    route,
                    deadline,
                    opts.cancel_token.as_ref(),
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    if wait_for_ready_retry_allowed(&self.inner, None, &opts, &e, attempt, true) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(e);
                }
            };
            let kind = match self.inner.select_transport(&entry) {
                Ok(k) => k,
                Err(err) => {
                    self.inner
                        .record_outcome_token(&entry, &Err(err.clone()), token);
                    if wait_for_ready_retry_allowed(
                        &self.inner,
                        Some(&entry),
                        &opts,
                        &err,
                        attempt,
                        true,
                    ) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(err);
                }
            };
            let mut attempt_opts = opts.clone();
            attempt_opts.attempt = attempt;
            let now = tokio::time::Instant::now();
            if let Some(limit) = deadline {
                if now >= limit {
                    self.inner
                        .config
                        .load_balancer
                        .on_local_error(&entry, token);
                    return Err(RpcError::deadline_exceeded());
                }
                attempt_opts.deadline = Some(limit.saturating_duration_since(now));
            }
            let result = match kind {
                TransportKind::Tcp => {
                    call::start_client_stream_tcp(&self.inner, &entry, token, route, attempt_opts)
                        .await
                }
                TransportKind::Ipc => {
                    #[cfg(feature = "ipc")]
                    {
                        call::start_client_stream_ipc(
                            &self.inner,
                            &entry,
                            token,
                            route,
                            attempt_opts,
                        )
                        .await
                    }
                    #[cfg(not(feature = "ipc"))]
                    {
                        let _ = (&entry, token, route, attempt_opts);
                        Err(RpcError::unavailable().with_message("IPC not compiled in"))
                    }
                }
            };
            match result {
                Ok(raw) => return Ok(ClientStreamCall::new(raw)),
                Err(e) => {
                    if wait_for_ready_retry_allowed(
                        &self.inner,
                        Some(&entry),
                        &opts,
                        &e,
                        attempt,
                        true,
                    ) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Start a bidirectional streaming call.
    pub async fn start_bidi<Req, Resp: DecodeOwned + Send + 'static>(
        &self,
        route: &str,
        opts: CallOptions,
    ) -> Result<BidiCall<Req, Resp>, RpcError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                .with_message("client is closed")
                .mark_pre_send());
        }
        self.inner
            .check_compression_preference(&opts)
            .map_err(|e| e.mark_pre_send())?;
        if let Some(p) = &opts.retry {
            validate_retry_policy(p).map_err(|e| {
                RpcError::local_message(StatusCode::InvalidArgument, e.0).mark_pre_send()
            })?;
        }
        let start = tokio::time::Instant::now();
        let deadline = overall_call_deadline(&self.inner, &opts, start);
        let mut attempt: u32 = 1;
        loop {
            if self.inner.closed.load(Ordering::Acquire) {
                return Err(RpcError::new(StatusCode::Unavailable, Origin::Local)
                    .with_message("client is closed"));
            }
            if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                return Err(RpcError::deadline_exceeded());
            }
            let (entry, token) = match self
                .inner
                .pick_endpoint_keyed_with(
                    service_for_route(route),
                    route,
                    deadline,
                    opts.cancel_token.as_ref(),
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    if wait_for_ready_retry_allowed(&self.inner, None, &opts, &e, attempt, true) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(e);
                }
            };
            let kind = match self.inner.select_transport(&entry) {
                Ok(k) => k,
                Err(err) => {
                    self.inner
                        .record_outcome_token(&entry, &Err(err.clone()), token);
                    if wait_for_ready_retry_allowed(
                        &self.inner,
                        Some(&entry),
                        &opts,
                        &err,
                        attempt,
                        true,
                    ) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(err);
                }
            };
            let mut attempt_opts = opts.clone();
            attempt_opts.attempt = attempt;
            let now = tokio::time::Instant::now();
            if let Some(limit) = deadline {
                if now >= limit {
                    self.inner
                        .config
                        .load_balancer
                        .on_local_error(&entry, token);
                    return Err(RpcError::deadline_exceeded());
                }
                attempt_opts.deadline = Some(limit.saturating_duration_since(now));
            }
            let result = match kind {
                TransportKind::Tcp => {
                    call::start_bidi_tcp(&self.inner, &entry, token, route, attempt_opts).await
                }
                TransportKind::Ipc => {
                    #[cfg(feature = "ipc")]
                    {
                        call::start_bidi_ipc(&self.inner, &entry, token, route, attempt_opts).await
                    }
                    #[cfg(not(feature = "ipc"))]
                    {
                        let _ = (&entry, token, route, attempt_opts);
                        Err(RpcError::unavailable().with_message("IPC not compiled in"))
                    }
                }
            };
            match result {
                Ok(raw) => return Ok(BidiCall::new(raw)),
                Err(e) => {
                    if wait_for_ready_retry_allowed(
                        &self.inner,
                        Some(&entry),
                        &opts,
                        &e,
                        attempt,
                        true,
                    ) {
                        ready_retry_delay(&self.inner, &opts, attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    pub(crate) async fn unary_on_entry(
        &self,
        entry: Arc<EndpointEntry>,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
        record_health: bool,
    ) -> Result<Message, RpcError> {
        let (msg, state) = self
            .dispatch_unary(entry, 0, route, req, opts, record_health)
            .await?;
        state.finish_ok();
        Ok(msg)
    }
}

fn backoff_jitter_sample() -> f64 {
    let mut buf = [0u8; 8];
    match getrandom::fill(&mut buf) {
        Ok(()) => (u64::from_le_bytes(buf) as f64) / (u64::MAX as f64 + 1.0),
        Err(_) => 0.5,
    }
}

async fn client_closed_future(inner: &ClientInner) -> () {
    loop {
        if inner.closed.load(Ordering::Acquire) {
            return;
        }
        let notified = inner.closed_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if inner.closed.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }
}

fn client_closed_error() -> RpcError {
    RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
}

async fn wait_retry_delay(
    inner: &ClientInner,
    delay: Duration,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&crate::cancel::CancelToken>,
) -> Result<(), RpcError> {
    if inner.closed.load(Ordering::Acquire) {
        return Err(client_closed_error());
    }
    if delay.is_zero() {
        if cancel.is_some_and(|t| t.is_cancelled()) {
            return Err(RpcError::cancelled());
        }
        if let Some(limit) = deadline {
            if tokio::time::Instant::now() >= limit {
                return Err(RpcError::deadline_exceeded());
            }
        }
        // Never spin in a single poll when a zero delay is configured.
        tokio::task::yield_now().await;
        if inner.closed.load(Ordering::Acquire) {
            return Err(client_closed_error());
        }
        return Ok(());
    }
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    tokio::select! {
        biased;
        _ = client_closed_future(inner) => Err(client_closed_error()),
        _ = async {
            match deadline {
                Some(limit) => tokio::time::sleep_until(limit).await,
                None => std::future::pending::<()>().await,
            }
        } => Err(RpcError::deadline_exceeded()),
        _ = async {
            match cancel {
                Some(token) => token.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        } => Err(RpcError::cancelled()),
        _ = &mut sleep => Ok(()),
    }
}

pub(crate) fn service_for_route(route: &str) -> &str {
    route
        .strip_prefix("__fh_rpc/health/")
        .unwrap_or_else(|| route_service(route))
}

pub(crate) fn route_service(route: &str) -> &str {
    match route.split_once('/') {
        Some((service, _)) => service,
        None => route,
    }
}

// Re-export endpoint internals for call.rs.
// Keep unused imports referenced.
#[allow(dead_code)]
fn _oneshot_ref(_: oneshot::Sender<()>) {}

#[allow(dead_code)]
fn _future_ref(_: Pin<Box<dyn Future<Output = ()> + Send>>) {}

use std::pin::Pin;

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct GateResolver {
        started: Arc<tokio::sync::Semaphore>,
        release: Arc<tokio::sync::Semaphore>,
        returned: Arc<AtomicUsize>,
    }

    impl crate::client::resolver::Resolver for GateResolver {
        fn resolve<'a>(
            &'a self,
            _name: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, RpcError>> + Send + 'a>> {
            let started = Arc::clone(&self.started);
            let release = Arc::clone(&self.release);
            let returned = Arc::clone(&self.returned);
            Box::pin(async move {
                started.add_permits(1);
                let permit = release.acquire().await.map_err(|_| RpcError::cancelled())?;
                permit.forget();
                returned.fetch_add(1, Ordering::SeqCst);
                Ok(vec!["127.0.0.1:9".parse().unwrap()])
            })
        }
    }

    #[tokio::test]
    #[allow(clippy::field_reassign_with_default)]
    async fn close_interrupts_blocked_resolver_and_keeps_cache_empty() {
        let started = Arc::new(tokio::sync::Semaphore::new(0));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let returned = Arc::new(AtomicUsize::new(0));
        let mut cfg = ClientConfig::default();
        cfg.transport_mode = TransportMode::Tcp;
        cfg.ipc.enabled = false;
        cfg.resolver = Arc::new(GateResolver {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            returned: Arc::clone(&returned),
        });
        let client = Client::new(cfg).await.unwrap();
        let inner = Arc::clone(&client.inner);
        let call = tokio::spawn(async move { inner.resolve_entries("svc").await });
        let permit = tokio::time::timeout(std::time::Duration::from_secs(1), started.acquire())
            .await
            .expect("resolver did not start")
            .unwrap();
        permit.forget();
        client.close().await;
        let resolved = tokio::time::timeout(std::time::Duration::from_secs(1), call)
            .await
            .expect("close did not interrupt blocked resolver")
            .unwrap();
        let err = resolved.expect_err("closed client must reject resolve");
        assert_eq!(err.code(), StatusCode::Unavailable);
        assert!(err.is_pre_send());
        assert!(
            client.inner.cache.lock().unwrap().is_empty(),
            "closed client must not repopulate resolver cache"
        );
        assert_eq!(returned.load(Ordering::SeqCst), 0);
        release.add_permits(1);
    }
}
