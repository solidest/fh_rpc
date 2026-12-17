//! Client endpoint, handles and call drivers.

pub mod call;
pub mod endpoint;
pub mod health;
pub mod lb;
pub mod resolver;

pub use endpoint::{EndpointEntry, HealthStatus};
pub use lb::{CallOutcome, LoadBalancer, Random, RoundRobin};
pub use resolver::{Resolver, StaticResolver};

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use crate::config::{validate_client_config, ClientConfig, ConfigError, TransportMode};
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
#[derive(Clone, Default)]
pub struct CallOptions {
    pub deadline: Option<Duration>,
    pub cancel_token: Option<crate::cancel::CancelToken>,
}

impl CallOptions {
    pub fn new() -> Self {
        CallOptions::default()
    }

    /// Create options with a deadline.
    pub fn deadline(duration: Duration) -> Self {
        CallOptions {
            deadline: Some(duration),
            cancel_token: None,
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

    /// Create options with a cancellation token.
    pub fn cancel_token(token: crate::cancel::CancelToken) -> Self {
        CallOptions {
            deadline: None,
            cancel_token: Some(token),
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
    pub(crate) next_call_id: AtomicU64,
    #[cfg(feature = "ipc")]
    pub(crate) ipc: Option<Arc<crate::transport::ipc::IpcClientRuntime>>,
}

impl ClientInner {
    pub(crate) fn select_transport(
        &self,
        entry: &EndpointEntry,
    ) -> Result<TransportKind, RpcError> {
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
        {
            let cache = lock(&self.cache);
            if let Some(c) = cache.get(name) {
                if c.fetched_at.elapsed() < RESOLVER_CACHE_TTL {
                    return Ok(Arc::clone(&c.entries));
                }
            }
        }
        let addrs = self.config.resolver.resolve(name).await?;
        if addrs.is_empty() {
            return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message(format!("resolver returned no endpoints for '{name}'")));
        }
        let (entries, removed) = {
            let mut cache = lock(&self.cache);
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
            close_endpoint_entry(&old, "endpoint removed from resolver result", true).await;
        }
        Ok(entries)
    }

    pub(crate) async fn pick_endpoint(&self, name: &str) -> Result<Arc<EndpointEntry>, RpcError> {
        let entries = self.resolve_entries(name).await?;
        if entries.len() == 1 {
            let only = &entries[0];
            if only.is_healthy() || self.config.fallback_to_all_endpoints {
                return Ok(Arc::clone(only));
            }
        }
        let mut candidates: Vec<Arc<EndpointEntry>> =
            entries.iter().filter(|e| e.is_healthy()).cloned().collect();
        if candidates.is_empty() && self.config.fallback_to_all_endpoints {
            candidates = entries.iter().cloned().collect();
        }
        let picked = self.config.load_balancer.pick(&candidates).ok_or_else(|| {
            RpcError::new(StatusCode::Unavailable, Origin::Transport)
                .with_message(format!("no available endpoints for '{name}'"))
        })?;
        Ok(picked)
    }

    pub(crate) fn record_outcome(&self, entry: &EndpointEntry, result: &Result<(), RpcError>) {
        match result {
            Ok(()) => {
                entry.reset_passive_failures();
                if !entry.is_healthy() {
                    entry.mark_healthy();
                }
            }
            Err(e) => {
                if e.code() == StatusCode::Unavailable
                    && e.origin() == crate::error::Origin::Transport
                {
                    entry.record_passive_failure(self.config.passive_unhealthy_threshold);
                }
            }
        }
        let outcome = match result {
            Ok(()) => CallOutcome::success(),
            Err(e) => CallOutcome::failure(e.code()),
        };
        self.config.load_balancer.on_result(entry, &outcome);
    }

    pub(crate) fn record_call_outcome(
        &self,
        entry: &EndpointEntry,
        kind: TransportKind,
        result: &Result<(), RpcError>,
    ) {
        self.record_outcome(entry, result);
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

    pub(crate) fn all_entries(&self) -> Vec<Arc<EndpointEntry>> {
        let cache = lock(&self.cache);
        let mut out = Vec::new();
        for cached in cache.values() {
            out.extend(cached.entries.iter().cloned());
        }
        out
    }
}

async fn close_endpoint_entry(entry: &EndpointEntry, reason: &'static str, clear_pending: bool) {
    {
        let mut guard = entry.tcp_conn.lock().await;
        if let endpoint::EndpointConnState::Ready(conn) = &*guard {
            conn.close(
                RpcError::new(StatusCode::Unavailable, Origin::Transport).with_message(reason),
            );
        }
        *guard = endpoint::EndpointConnState::Idle;
    }
    if clear_pending {
        let drained: Vec<_> = {
            let current = entry.pending();
            let mut pending = lock(&current);
            pending.drain().map(|(_, item)| item.tx).collect()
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
        if let Some(handle) = lock(&self.health_task).take() {
            handle.abort();
        }
        let entries = self.inner.all_entries();
        for entry in entries {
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

impl ClientHandle {
    pub fn max_message_size(&self) -> usize {
        self.inner.config.max_message_size
    }

    /// Encode a message using the configured size limit.
    pub fn encode_request<M: Encode + ?Sized>(&self, msg: &M) -> Result<Vec<u8>, RpcError> {
        encode_message(msg, self.inner.config.max_message_size)
    }

    async fn dispatch_unary(
        &self,
        entry: Arc<EndpointEntry>,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
        record_health: bool,
    ) -> Result<(Message, Arc<crate::client::call::CallState>), RpcError> {
        let kind = match self.inner.select_transport(&entry) {
            Ok(k) => k,
            Err(e) => {
                if record_health {
                    self.inner.record_outcome(&entry, &Err(e.clone()));
                }
                return Err(e);
            }
        };
        let suppress_span = !record_health;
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
        if record_health {
            let outcome = result.as_ref().map(|_| ()).map_err(|e| e.clone());
            self.inner.record_call_outcome(&entry, kind, &outcome);
        }
        result
    }

    /// Unary raw call returning the decoded response message container.
    pub async fn call_unary_bytes(
        &self,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
    ) -> Result<Message, RpcError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RpcError::unavailable().with_message("client is closed"));
        }
        if route.is_empty() || !route.contains('/') {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "route must have the form Service/method",
            ));
        }
        let entry = self.inner.pick_endpoint(route_service(route)).await?;
        let (msg, state) = self.dispatch_unary(entry, route, req, opts, true).await?;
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
            return Err(RpcError::unavailable().with_message("client is closed"));
        }
        if route.is_empty() || !route.contains('/') {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "route must have the form Service/method",
            ));
        }
        let entry = self.inner.pick_endpoint(route_service(route)).await?;
        let (msg, state) = self.dispatch_unary(entry, route, req, opts, true).await?;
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
            return Err(RpcError::unavailable().with_message("client is closed"));
        }
        let entry = self.inner.pick_endpoint(route_service(route)).await?;
        let kind = self.inner.select_transport(&entry)?;
        let result = match kind {
            TransportKind::Tcp => {
                call::start_server_stream_tcp(&self.inner, &entry, route, req, opts).await
            }
            TransportKind::Ipc => {
                #[cfg(feature = "ipc")]
                {
                    call::start_server_stream_ipc(&self.inner, &entry, route, req, opts).await
                }
                #[cfg(not(feature = "ipc"))]
                {
                    let _ = (route, req, opts);
                    Err(RpcError::unavailable().with_message("IPC not compiled in"))
                }
            }
        };
        match result {
            Ok(raw) => {
                self.inner.record_call_outcome(&entry, kind, &Ok(()));
                Ok(ResponseStream::new(raw))
            }
            Err(e) => {
                self.inner
                    .record_call_outcome(&entry, kind, &Err(e.clone()));
                Err(e)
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
            return Err(RpcError::unavailable().with_message("client is closed"));
        }
        let entry = self.inner.pick_endpoint(route_service(route)).await?;
        let kind = self.inner.select_transport(&entry)?;
        let result = match kind {
            TransportKind::Tcp => {
                call::start_client_stream_tcp(&self.inner, &entry, route, opts).await
            }
            TransportKind::Ipc => {
                #[cfg(feature = "ipc")]
                {
                    call::start_client_stream_ipc(&self.inner, &entry, route, opts).await
                }
                #[cfg(not(feature = "ipc"))]
                {
                    let _ = (route, opts);
                    Err(RpcError::unavailable().with_message("IPC not compiled in"))
                }
            }
        };
        match result {
            Ok(raw) => {
                self.inner.record_call_outcome(&entry, kind, &Ok(()));
                Ok(ClientStreamCall::new(raw))
            }
            Err(e) => {
                self.inner
                    .record_call_outcome(&entry, kind, &Err(e.clone()));
                Err(e)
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
            return Err(RpcError::unavailable().with_message("client is closed"));
        }
        let entry = self.inner.pick_endpoint(route_service(route)).await?;
        let kind = self.inner.select_transport(&entry)?;
        let result = match kind {
            TransportKind::Tcp => call::start_bidi_tcp(&self.inner, &entry, route, opts).await,
            TransportKind::Ipc => {
                #[cfg(feature = "ipc")]
                {
                    call::start_bidi_ipc(&self.inner, &entry, route, opts).await
                }
                #[cfg(not(feature = "ipc"))]
                {
                    let _ = (route, opts);
                    Err(RpcError::unavailable().with_message("IPC not compiled in"))
                }
            }
        };
        match result {
            Ok(raw) => {
                self.inner.record_call_outcome(&entry, kind, &Ok(()));
                Ok(BidiCall::new(raw))
            }
            Err(e) => {
                self.inner
                    .record_call_outcome(&entry, kind, &Err(e.clone()));
                Err(e)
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
            .dispatch_unary(entry, route, req, opts, record_health)
            .await?;
        state.finish_ok();
        Ok(msg)
    }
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
