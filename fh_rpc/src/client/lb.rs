//! Load balancing strategies (DESIGN 10.2).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::error::StatusCode;

use super::endpoint::EndpointEntry;
use crate::transport::selector::{endpoint_scope, EndpointScope};

/// Result summary passed to the optional `LoadBalancer::on_result` hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallOutcome {
    pub success: bool,
    pub code: StatusCode,
}

impl CallOutcome {
    pub fn success() -> Self {
        CallOutcome {
            success: true,
            code: StatusCode::Ok,
        }
    }

    pub fn failure(code: StatusCode) -> Self {
        CallOutcome {
            success: false,
            code,
        }
    }
}

/// Load-balancing strategy extension point.
pub trait LoadBalancer: Send + Sync {
    /// Pick one endpoint from the candidate list (already filtered by health).
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>>;

    /// Key-aware selection used by strategies such as ConsistentHash. The
    /// default delegates to `pick` (key-free strategies ignore the key).
    fn pick_keyed(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        _key: Option<&str>,
    ) -> Option<Arc<EndpointEntry>> {
        self.pick(endpoints)
    }

    /// Optional observability hook invoked after a call completes.
    fn on_result(&self, _endpoint: &EndpointEntry, _result: &CallOutcome) {}

    /// Key-aware selection returning an opaque probe token used to correlate
    /// half-open probe outcomes. Defaults to `pick_keyed` with token 0.
    #[doc(hidden)]
    fn pick_keyed_with_token(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
    ) -> Option<(Arc<EndpointEntry>, u64)> {
        self.pick_keyed(endpoints, key).map(|e| (e, 0))
    }

    /// Correlate an outcome with the token returned by
    /// `pick_keyed_with_token`.
    #[doc(hidden)]
    fn on_result_with_token(&self, endpoint: &EndpointEntry, result: &CallOutcome, _token: u64) {
        self.on_result(endpoint, result);
    }

    /// Release probe/admission state associated with an endpoint removed from
    /// the client's resolver cache.
    fn on_endpoint_removed(&self, _addr: SocketAddr) {}

    /// A local/non-endpoint error occurred after selecting `endpoint` with
    /// `token`: release half-open probe state without changing health counts.
    #[doc(hidden)]
    fn on_local_error(&self, _endpoint: &EndpointEntry, _token: u64) {}
}

/// Round-robin strategy with an atomic cursor.
#[derive(Debug, Default)]
pub struct RoundRobin {
    cursor: AtomicUsize,
}

impl RoundRobin {
    pub fn new() -> Self {
        RoundRobin {
            cursor: AtomicUsize::new(0),
        }
    }
}

impl LoadBalancer for RoundRobin {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        if endpoints.is_empty() {
            return None;
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % endpoints.len();
        endpoints.get(idx).cloned()
    }
}

/// Lock-free xorshift64* random strategy.
pub struct Random {
    state: AtomicU64,
}

impl Random {
    /// Seed from the OS CSPRNG.
    pub fn from_entropy() -> Self {
        let mut buf = [0u8; 8];
        let seed = match getrandom::fill(&mut buf) {
            Ok(()) => u64::from_le_bytes(buf),
            Err(_) => 0x9E37_79B9_7F4A_7C15,
        };
        Random::seed(seed)
    }

    /// Explicit deterministic seed; useful for tests.
    pub fn seed(seed: u64) -> Self {
        let state = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        Random {
            state: AtomicU64::new(state),
        }
    }

    fn next(&self) -> u64 {
        let mut prev = self.state.load(Ordering::Relaxed);
        loop {
            let mut x = prev;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            let next_state = if x == 0 { 0x9E37_79B9_7F4A_7C15 } else { x };
            match self.state.compare_exchange_weak(
                prev,
                next_state,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next_state.wrapping_mul(0x2545_F491_4F6C_DD1D),
                Err(actual) => prev = actual,
            }
        }
    }
}

impl Default for Random {
    fn default() -> Self {
        Self::from_entropy()
    }
}

impl LoadBalancer for Random {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        if endpoints.is_empty() {
            return None;
        }
        let idx = (self.next() % endpoints.len() as u64) as usize;
        endpoints.get(idx).cloned()
    }
}

/// Pick the first healthy candidate (candidate order comes from the resolver /
/// caller; unhealthy endpoints are already filtered out by the client).
#[derive(Debug, Default)]
pub struct PickFirst;

impl PickFirst {
    pub fn new() -> Self {
        PickFirst
    }
}

impl LoadBalancer for PickFirst {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        endpoints.first().cloned()
    }
}

fn fnv1a64(seed: u64, bytes: &[u8]) -> u64 {
    let mut hash = seed ^ 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    hash
}

/// Rendezvous (highest-random-weight) consistent hashing. The hash key is
/// derived only from the caller-provided routing key (typically the RPC route)
/// and endpoint address, never from business payload metadata.
#[derive(Debug, Default, Clone, Copy)]
pub struct ConsistentHash;

impl ConsistentHash {
    pub fn new() -> Self {
        ConsistentHash
    }
}

fn endpoint_score(key: &str, entry: &EndpointEntry) -> u64 {
    let addr = entry.addr().to_string();
    let seed = fnv1a64(0, key.as_bytes());
    fnv1a64(seed, addr.as_bytes())
}

impl LoadBalancer for ConsistentHash {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        self.pick_keyed(endpoints, None)
    }

    fn pick_keyed(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
    ) -> Option<Arc<EndpointEntry>> {
        let key = key.unwrap_or("");
        endpoints
            .iter()
            .max_by_key(|entry| endpoint_score(key, entry))
            .cloned()
    }
}

/// Locality-aware strategy wrapper: when any candidate is same-host (local
/// scope) only local candidates are offered to the inner strategy, so local
/// IPC-capable endpoints are preferred over remote TCP endpoints and mixed
/// backends cannot be selected ambiguously. `local_ips` mirrors
/// `ClientConfig::local_ips` (loopback is always local).
pub struct LocalityAware {
    local_ips: Option<Vec<std::net::IpAddr>>,
    inner: Arc<dyn LoadBalancer>,
}

impl LocalityAware {
    pub fn new(inner: Arc<dyn LoadBalancer>) -> Self {
        LocalityAware {
            local_ips: None,
            inner,
        }
    }

    pub fn with_local_ips(mut self, local_ips: Vec<std::net::IpAddr>) -> Self {
        self.local_ips = Some(local_ips);
        self
    }
}

impl LocalityAware {
    fn scoped_candidates(&self, endpoints: &[Arc<EndpointEntry>]) -> Vec<Arc<EndpointEntry>> {
        let local: Vec<Arc<EndpointEntry>> = endpoints
            .iter()
            .filter(|entry| {
                endpoint_scope(entry.addr(), self.local_ips.as_deref()) == EndpointScope::Local
            })
            .cloned()
            .collect();
        if local.is_empty() {
            endpoints.to_vec()
        } else {
            local
        }
    }
}

impl LoadBalancer for LocalityAware {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        self.pick_keyed(endpoints, None)
    }

    fn pick_keyed(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
    ) -> Option<Arc<EndpointEntry>> {
        let candidates = self.scoped_candidates(endpoints);
        self.inner.pick_keyed(&candidates, key)
    }

    fn pick_keyed_with_token(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
    ) -> Option<(Arc<EndpointEntry>, u64)> {
        let candidates = self.scoped_candidates(endpoints);
        self.inner.pick_keyed_with_token(&candidates, key)
    }

    fn on_result(&self, endpoint: &EndpointEntry, result: &CallOutcome) {
        self.inner.on_result(endpoint, result);
    }

    fn on_result_with_token(&self, endpoint: &EndpointEntry, result: &CallOutcome, token: u64) {
        self.inner.on_result_with_token(endpoint, result, token);
    }

    fn on_endpoint_removed(&self, addr: SocketAddr) {
        self.inner.on_endpoint_removed(addr);
    }

    fn on_local_error(&self, endpoint: &EndpointEntry, token: u64) {
        self.inner.on_local_error(endpoint, token);
    }
}

/// Outlier ejection policy parameters.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OutlierEjectionConfig {
    /// Consecutive failed calls before an endpoint is ejected.
    pub consecutive_failures: u32,
    /// Initial ejection cooldown.
    pub base_ejection: Duration,
    /// Maximum exponential ejection cooldown.
    pub max_ejection: Duration,
}

impl Default for OutlierEjectionConfig {
    fn default() -> Self {
        OutlierEjectionConfig {
            consecutive_failures: 3,
            base_ejection: Duration::from_secs(5),
            max_ejection: Duration::from_secs(60),
        }
    }
}

fn is_ejection_failure_code(code: StatusCode) -> bool {
    matches!(
        code,
        StatusCode::Unavailable
            | StatusCode::Internal
            | StatusCode::ResourceExhausted
            | StatusCode::DataLoss
            | StatusCode::Unknown
    )
}

#[derive(Debug, Clone, Copy)]
struct ProbeState {
    token: u64,
    started: Instant,
}

#[derive(Debug, Default)]
struct EjectState {
    consecutive: u32,
    ejections: u32,
    ejected_until: Option<Instant>,
    probe: Option<ProbeState>,
}

/// Outlier ejection wrapper: consecutive failures eject an endpoint for an
/// exponentially increasing cooldown; after the cooldown expires one half-open
/// probe is admitted (identified by a token so late/non-probe outcomes cannot
/// corrupt probe accounting). A success resets state; a failed probe
/// immediately re-ejects with a longer cooldown.
pub struct OutlierEjection {
    config: OutlierEjectionConfig,
    inner: Arc<dyn LoadBalancer>,
    state: Mutex<HashMap<SocketAddr, EjectState>>,
    /// Endpoints removed by the resolver; late results for them must not
    /// recreate state until a fresh pick selects the address again.
    removed: Mutex<RemovedEndpoints>,
    next_token: AtomicU64,
    /// Outer-token -> (endpoint address, inner token) mapping for nested
    /// token-aware load balancers. Bounded so lost results cannot leak memory.
    token_map: Mutex<PendingTokens>,
}

const MAX_PENDING_TOKENS: usize = 65_536;

#[derive(Default)]
struct PendingTokens {
    map: HashMap<u64, (SocketAddr, u64)>,
    order: std::collections::VecDeque<u64>,
}

impl PendingTokens {
    fn insert(&mut self, outer: u64, addr: SocketAddr, inner: u64) {
        if self.map.insert(outer, (addr, inner)).is_none() {
            self.order.push_back(outer);
        }
        while self.map.len() > MAX_PENDING_TOKENS {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            } else {
                break;
            }
        }
    }

    fn take(&mut self, outer: u64) -> Option<(SocketAddr, u64)> {
        let value = self.map.remove(&outer)?;
        if let Some(pos) = self.order.iter().position(|t| *t == outer) {
            self.order.remove(pos);
        }
        Some(value)
    }

    fn remove_addr(&mut self, addr: SocketAddr) {
        let ids: Vec<u64> = self
            .map
            .iter()
            .filter(|(_, (a, _))| *a == addr)
            .map(|(t, _)| *t)
            .collect();
        for id in ids {
            self.take(id);
        }
    }
}

const MAX_REMOVED_TOMBSTONES: usize = 4096;

#[derive(Default)]
struct RemovedEndpoints {
    set: std::collections::HashSet<SocketAddr>,
    order: std::collections::VecDeque<SocketAddr>,
}

impl RemovedEndpoints {
    fn insert(&mut self, addr: SocketAddr) {
        if !self.set.insert(addr) {
            return;
        }
        self.order.push_back(addr);
        while self.set.len() > MAX_REMOVED_TOMBSTONES {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
    }

    fn remove(&mut self, addr: &SocketAddr) {
        if self.set.remove(addr) {
            if let Some(pos) = self.order.iter().position(|a| a == addr) {
                self.order.remove(pos);
            }
        }
    }

    fn contains(&self, addr: &SocketAddr) -> bool {
        self.set.contains(addr)
    }
}

impl OutlierEjection {
    pub fn new(inner: Arc<dyn LoadBalancer>, config: OutlierEjectionConfig) -> Self {
        OutlierEjection {
            config,
            inner,
            state: Mutex::new(HashMap::new()),
            removed: Mutex::new(RemovedEndpoints::default()),
            next_token: AtomicU64::new(1),
            token_map: Mutex::new(PendingTokens::default()),
        }
    }

    fn cooldown(&self, ejections: u32) -> Duration {
        let shift = ejections.saturating_sub(1).min(31);
        let base_ms = self.config.base_ejection.as_secs_f64() * 1000.0;
        let max_ms = self.config.max_ejection.as_secs_f64() * 1000.0;
        let ms = (base_ms * 2f64.powi(shift as i32)).min(max_ms).max(0.0);
        Duration::try_from_secs_f64(ms / 1000.0).unwrap_or(self.config.max_ejection)
    }

    fn probe_lease(&self) -> Duration {
        self.config.max_ejection.max(self.config.base_ejection)
    }

    fn probe_active(state: &EjectState, now: Instant, lease: Duration) -> bool {
        state
            .probe
            .is_some_and(|p| now.saturating_duration_since(p.started) < lease)
    }

    fn next_token(&self) -> u64 {
        loop {
            let t = self.next_token.fetch_add(1, Ordering::Relaxed);
            if t != 0 {
                return t;
            }
        }
    }

    pub fn is_ejected(&self, addr: SocketAddr) -> bool {
        self.is_ejected_at(addr, Instant::now())
    }

    pub(crate) fn is_ejected_at(&self, addr: SocketAddr, now: Instant) -> bool {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(&addr)
            .and_then(|s| s.ejected_until)
            .is_some_and(|until| now < until)
    }

    /// Record a result with an explicit clock and probe token (tests use
    /// deterministic timestamps). Token 0 is the legacy/direct-call path.
    pub(crate) fn on_result_token_at(
        &self,
        endpoint: &EndpointEntry,
        result: &CallOutcome,
        token: u64,
        now: Instant,
    ) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if self
            .removed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&endpoint.addr())
        {
            return;
        }
        let state = guard.entry(endpoint.addr()).or_default();
        let lease = self.probe_lease();
        if state
            .probe
            .is_some_and(|p| now.saturating_duration_since(p.started) >= lease)
        {
            state.probe = None;
        }
        let probe_token = state.probe.map(|p| p.token);
        let is_probe = probe_token.is_some_and(|t| t == token);
        if !result.success {
            if matches!(
                result.code,
                StatusCode::Cancelled | StatusCode::DeadlineExceeded
            ) {
                // Inconclusive: release only a matching probe slot so another
                // probe can run; never let another call's cancellation clear it.
                if is_probe {
                    state.probe = None;
                }
                return;
            }
            if !is_ejection_failure_code(result.code) {
                // Reachable application response. Ignore stale non-probe
                // outcomes while a half-open probe is outstanding.
                if state.probe.is_some() && !is_probe {
                    return;
                }
                *state = EjectState::default();
                return;
            }
            // Endpoint failure.
            if state.probe.is_some() {
                if is_probe {
                    state.probe = None;
                    state.consecutive = 0;
                    state.ejections = state.ejections.saturating_add(1);
                    let cd = self.cooldown(state.ejections);
                    state.ejected_until = now.checked_add(cd);
                }
                return;
            }
            if state.ejected_until.is_some_and(|until| now < until) {
                return;
            }
            if state.ejected_until.is_some_and(|until| now >= until) {
                // Expired cooldown without a fresh probe token: only legacy
                // direct callers (token 0) treat this as a failed probe;
                // stale client calls from before ejection are ignored.
                if token == 0 {
                    state.consecutive = 0;
                    state.ejections = state.ejections.saturating_add(1);
                    let cd = self.cooldown(state.ejections);
                    state.ejected_until = now.checked_add(cd);
                }
                return;
            }
            state.consecutive = state.consecutive.saturating_add(1);
            if state.consecutive >= self.config.consecutive_failures.max(1) {
                state.consecutive = 0;
                state.ejections = state.ejections.saturating_add(1);
                let cd = self.cooldown(state.ejections);
                state.ejected_until = now.checked_add(cd);
                state.probe = None;
            }
            return;
        }
        // Success resets state, except a stale non-probe success while a
        // half-open probe is outstanding must not clear the probe.
        if state.probe.is_some() && !is_probe {
            return;
        }
        *state = EjectState::default();
    }

    /// Record a result with an explicit clock (tests use deterministic times).
    pub(crate) fn on_result_at(
        &self,
        endpoint: &EndpointEntry,
        result: &CallOutcome,
        now: Instant,
    ) {
        self.on_result_token_at(endpoint, result, 0, now);
    }

    pub(crate) fn pick_keyed_at(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
        now: Instant,
    ) -> Option<Arc<EndpointEntry>> {
        self.pick_keyed_token_at(endpoints, key, now, true)
            .map(|(entry, _)| entry)
    }

    pub(crate) fn pick_keyed_token_at(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
        now: Instant,
        legacy_zero_token: bool,
    ) -> Option<(Arc<EndpointEntry>, u64)> {
        let lease = self.probe_lease();
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let any_probing = endpoints.iter().any(|entry| {
            guard
                .get(&entry.addr())
                .is_some_and(|s| Self::probe_active(s, now, lease))
        });
        let available: Vec<Arc<EndpointEntry>> = endpoints
            .iter()
            .filter(|entry| {
                let Some(state) = guard.get(&entry.addr()) else {
                    return true;
                };
                match state.ejected_until {
                    None => true,
                    Some(until) if now < until => false,
                    Some(_) => !Self::probe_active(state, now, lease),
                }
            })
            .cloned()
            .collect();
        let candidates: &[Arc<EndpointEntry>] = if available.is_empty() {
            if any_probing {
                return None;
            }
            endpoints
        } else {
            &available
        };
        let (picked, inner_token) = if legacy_zero_token {
            (self.inner.pick_keyed(candidates, key)?, 0)
        } else {
            self.inner.pick_keyed_with_token(candidates, key)?
        };
        let token = if legacy_zero_token {
            0
        } else {
            let t = self.next_token();
            self.token_map
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(t, picked.addr(), inner_token);
            t
        };
        self.removed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&picked.addr());
        let state = guard.entry(picked.addr()).or_default();
        if state.ejected_until.is_some_and(|until| now >= until)
            && !Self::probe_active(state, now, lease)
        {
            state.probe = Some(ProbeState {
                token,
                started: now,
            });
        }
        Some((picked, token))
    }

    /// Resolve the token to forward to the inner strategy. A token-aware
    /// inner strategy receives its own token; legacy inner strategies that do
    /// not issue tokens receive the outer token (backwards-compatible hidden
    /// hook contract).
    fn forward_inner_token(&self, token: u64) -> u64 {
        if token == 0 {
            return 0;
        }
        match self
            .token_map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take(token)
        {
            Some((_addr, inner)) if inner != 0 => inner,
            _ => token,
        }
    }
}

impl LoadBalancer for OutlierEjection {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        self.pick_keyed(endpoints, None)
    }

    fn pick_keyed(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
    ) -> Option<Arc<EndpointEntry>> {
        self.pick_keyed_at(endpoints, key, Instant::now())
    }

    fn pick_keyed_with_token(
        &self,
        endpoints: &[Arc<EndpointEntry>],
        key: Option<&str>,
    ) -> Option<(Arc<EndpointEntry>, u64)> {
        self.pick_keyed_token_at(endpoints, key, Instant::now(), false)
    }

    fn on_result(&self, endpoint: &EndpointEntry, result: &CallOutcome) {
        self.on_result_at(endpoint, result, Instant::now());
        self.inner.on_result(endpoint, result);
    }

    fn on_result_with_token(&self, endpoint: &EndpointEntry, result: &CallOutcome, token: u64) {
        let inner_token = self.forward_inner_token(token);
        self.on_result_token_at(endpoint, result, token, Instant::now());
        self.inner
            .on_result_with_token(endpoint, result, inner_token);
    }

    fn on_endpoint_removed(&self, addr: SocketAddr) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&addr);
        self.removed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(addr);
        drop(guard);
        self.token_map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_addr(addr);
        self.inner.on_endpoint_removed(addr);
    }

    fn on_local_error(&self, endpoint: &EndpointEntry, token: u64) {
        let inner_token = self.forward_inner_token(token);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = guard.get_mut(&endpoint.addr()) {
            if state.probe.is_some_and(|p| p.token == token) {
                state.probe = None;
            }
        }
        self.inner.on_local_error(endpoint, inner_token);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::SocketAddr;

    use super::*;
    use crate::transport::TransportKind;

    fn entries(n: usize) -> Vec<Arc<EndpointEntry>> {
        (0..n)
            .map(|i| {
                let addr: SocketAddr = format!("127.0.0.1:{}", 10000 + i as u16).parse().unwrap();
                Arc::new(EndpointEntry::with_transport(addr, TransportKind::Tcp))
            })
            .collect()
    }

    #[test]
    fn round_robin_distributes_evenly() {
        let lb = RoundRobin::new();
        let eps = entries(3);
        let mut counts = HashMap::new();
        for _ in 0..9 {
            let p = lb.pick(&eps).unwrap();
            *counts.entry(p.addr()).or_insert(0usize) += 1;
        }
        assert_eq!(counts.len(), 3);
        for c in counts.values() {
            assert_eq!(*c, 3);
        }
        assert!(lb.pick(&[]).is_none());
    }

    #[test]
    fn random_seed_is_deterministic() {
        let eps = entries(5);
        let a = Random::seed(42);
        let b = Random::seed(42);
        let seq_a: Vec<_> = (0..50).map(|_| a.pick(&eps).unwrap().addr()).collect();
        let seq_b: Vec<_> = (0..50).map(|_| b.pick(&eps).unwrap().addr()).collect();
        assert_eq!(seq_a, seq_b);
        let c = Random::seed(43);
        let seq_c: Vec<_> = (0..50).map(|_| c.pick(&eps).unwrap().addr()).collect();
        assert_ne!(seq_a, seq_c);
        assert!(a.pick(&[]).is_none());
    }

    #[test]
    fn random_spreads_across_endpoints() {
        let eps = entries(4);
        let lb = Random::seed(7);
        let mut counts = HashMap::new();
        for _ in 0..400 {
            let addr = lb.pick(&eps).unwrap().addr();
            *counts.entry(addr).or_insert(0usize) += 1;
        }
        assert_eq!(counts.len(), 4);
        for c in counts.values() {
            assert!(*c > 40, "distribution too skewed: {c}");
        }
    }

    #[test]
    fn pick_first_and_consistent_hash_are_deterministic() {
        let eps = entries(4);
        let pf = PickFirst::new();
        assert_eq!(pf.pick(&eps).unwrap().addr(), eps[0].addr());
        assert!(pf.pick(&[]).is_none());

        let ch = ConsistentHash::new();
        let a: Vec<_> = (0..20)
            .map(|i| {
                ch.pick_keyed(&eps, Some(&format!("Svc/m{i}")))
                    .unwrap()
                    .addr()
            })
            .collect();
        let b: Vec<_> = (0..20)
            .map(|i| {
                ch.pick_keyed(&eps, Some(&format!("Svc/m{i}")))
                    .unwrap()
                    .addr()
            })
            .collect();
        assert_eq!(a, b);
        // Distribution spans multiple endpoints and is stable when removing an
        // unrelated endpoint for keys that did not map to it.
        let picked: std::collections::HashSet<_> = a.iter().copied().collect();
        assert!(
            picked.len() >= 2,
            "consistent hash distribution too narrow: {picked:?}"
        );
        let subset = vec![Arc::clone(&eps[0]), Arc::clone(&eps[1])];
        for key in ["Svc/a", "Svc/b", "Svc/c", "Svc/d", "Svc/e", "Svc/f"] {
            let full = ch.pick_keyed(&eps, Some(key)).unwrap().addr();
            if full == eps[0].addr() || full == eps[1].addr() {
                assert_eq!(full, ch.pick_keyed(&subset, Some(key)).unwrap().addr());
            }
        }
    }

    #[test]
    fn locality_aware_prefers_local_candidates() {
        let local_a = Arc::new(EndpointEntry::with_transport(
            "127.0.0.1:10001".parse().unwrap(),
            TransportKind::Ipc,
        ));
        let local_b = Arc::new(EndpointEntry::with_transport(
            "127.0.0.1:10002".parse().unwrap(),
            TransportKind::Tcp,
        ));
        let remote = Arc::new(EndpointEntry::with_transport(
            "203.0.113.5:10003".parse().unwrap(),
            TransportKind::Tcp,
        ));
        let all = vec![
            Arc::clone(&remote),
            Arc::clone(&local_a),
            Arc::clone(&local_b),
        ];
        let lb = LocalityAware::new(Arc::new(PickFirst::new()));
        for _ in 0..4 {
            assert!(lb.pick(&all).unwrap().addr().ip().is_loopback());
        }
        let remote_only = vec![Arc::clone(&remote)];
        assert_eq!(lb.pick(&remote_only).unwrap().addr(), remote.addr());
    }

    #[test]
    fn outlier_ejection_cools_down_and_recovers() {
        let eps = entries(2);
        let cfg = OutlierEjectionConfig {
            consecutive_failures: 2,
            base_ejection: Duration::from_millis(100),
            max_ejection: Duration::from_millis(250),
        };
        let lb = OutlierEjection::new(Arc::new(PickFirst::new()), cfg);
        let t0 = Instant::now();
        lb.on_result_at(&eps[0], &CallOutcome::failure(StatusCode::Unavailable), t0);
        assert!(!lb.is_ejected_at(eps[0].addr(), t0));
        lb.on_result_at(&eps[0], &CallOutcome::failure(StatusCode::Unavailable), t0);
        assert!(lb.is_ejected_at(eps[0].addr(), t0 + Duration::from_millis(50)));
        assert!(!lb.is_ejected_at(eps[0].addr(), t0 + Duration::from_millis(100)));
        // Ejected endpoint is skipped in favor of the healthy one.
        let picked = lb.pick(&eps).unwrap();
        assert_eq!(picked.addr(), eps[1].addr());
        // Success resets state.
        lb.on_result_at(
            &eps[0],
            &CallOutcome::success(),
            t0 + Duration::from_millis(100),
        );
        assert!(!lb.is_ejected_at(eps[0].addr(), t0 + Duration::from_millis(100)));
    }
    #[test]
    fn outlier_ejection_ignores_app_errors_and_probes_half_open() {
        let eps = entries(2);
        let cfg = OutlierEjectionConfig {
            consecutive_failures: 2,
            base_ejection: Duration::from_millis(100),
            max_ejection: Duration::from_millis(400),
        };
        let lb = OutlierEjection::new(Arc::new(PickFirst::new()), cfg);
        let t0 = Instant::now();
        // Application errors and client cancellations/deadlines are not
        // endpoint failures.
        lb.on_result_at(&eps[0], &CallOutcome::failure(StatusCode::NotFound), t0);
        lb.on_result_at(&eps[0], &CallOutcome::failure(StatusCode::Cancelled), t0);
        lb.on_result_at(
            &eps[0],
            &CallOutcome::failure(StatusCode::DeadlineExceeded),
            t0,
        );
        lb.on_result_at(
            &eps[0],
            &CallOutcome::failure(StatusCode::InvalidArgument),
            t0,
        );
        assert!(!lb.is_ejected_at(eps[0].addr(), t0));

        lb.on_result_at(&eps[0], &CallOutcome::failure(StatusCode::Unavailable), t0);
        lb.on_result_at(&eps[0], &CallOutcome::failure(StatusCode::Unavailable), t0);
        assert!(lb.is_ejected_at(eps[0].addr(), t0 + Duration::from_millis(50)));

        // After cooldown, exactly one half-open probe is admitted and a
        // failure immediately re-ejects for a longer cooldown.
        let t1 = t0 + Duration::from_millis(150);
        let probe = lb.pick_keyed_at(&eps, None, t1).unwrap();
        assert_eq!(probe.addr(), eps[0].addr());
        // While the probe is in flight the endpoint is not selected again.
        let other = lb.pick_keyed_at(&eps, None, t1).unwrap();
        assert_eq!(other.addr(), eps[1].addr());
        lb.on_result_at(&eps[0], &CallOutcome::failure(StatusCode::Unavailable), t1);
        assert!(lb.is_ejected_at(eps[0].addr(), t1 + Duration::from_millis(100)));
        // Cooldown doubled from 100ms to 200ms.
        assert!(!lb.is_ejected_at(eps[0].addr(), t1 + Duration::from_millis(200)));

        // Successful half-open probe clears state.
        let t2 = t1 + Duration::from_millis(250);
        let probe = lb.pick_keyed_at(&eps, None, t2).unwrap();
        assert_eq!(probe.addr(), eps[0].addr());
        lb.on_result_at(&eps[0], &CallOutcome::success(), t2);
        assert!(!lb.is_ejected_at(eps[0].addr(), t2));
        assert_eq!(
            lb.pick_keyed_at(&eps, None, t2).unwrap().addr(),
            eps[0].addr()
        );
    }

    #[test]
    fn removed_endpoint_late_result_does_not_recreate_state() {
        let lb = OutlierEjection::new(
            Arc::new(PickFirst::new()),
            OutlierEjectionConfig {
                consecutive_failures: 1,
                base_ejection: Duration::from_secs(10),
                max_ejection: Duration::from_secs(10),
            },
        );
        let eps = entries(1);
        let t0 = Instant::now();
        lb.pick_keyed_token_at(&eps, None, t0, false).unwrap();
        lb.on_result_token_at(&eps[0], &CallOutcome::success(), 0, t0);
        lb.on_endpoint_removed(eps[0].addr());
        assert!(lb.state.lock().unwrap().get(&eps[0].addr()).is_none());
        lb.on_result_token_at(
            &eps[0],
            &CallOutcome::failure(StatusCode::Unavailable),
            1u64,
            t0,
        );
        assert!(
            lb.state.lock().unwrap().get(&eps[0].addr()).is_none(),
            "late result recreated removed endpoint state"
        );
        assert!(!lb.is_ejected_at(eps[0].addr(), t0));
    }

    #[test]
    fn nested_outlier_ejection_propagates_inner_probe_token() {
        let cfg = OutlierEjectionConfig {
            consecutive_failures: 1,
            base_ejection: Duration::from_secs(30),
            max_ejection: Duration::from_secs(60),
        };
        let inner = Arc::new(OutlierEjection::new(Arc::new(RoundRobin::new()), cfg));
        let outer = OutlierEjection::new(inner.clone(), cfg);
        let eps = entries(1);
        {
            let mut st = inner.state.lock().unwrap();
            st.insert(
                eps[0].addr(),
                EjectState {
                    consecutive: 0,
                    ejections: 1,
                    ejected_until: Some(
                        Instant::now().checked_sub(Duration::from_secs(1)).unwrap(),
                    ),
                    probe: None,
                },
            );
        }
        let (picked, outer_token) = outer.pick_keyed_with_token(&eps, None).unwrap();
        {
            let st = inner.state.lock().unwrap();
            assert!(
                st.get(&picked.addr()).and_then(|s| s.probe).is_some(),
                "inner nested OutlierEjection must record its own probe token"
            );
        }
        outer.on_result_with_token(&picked, &CallOutcome::success(), outer_token);
        let st = inner.state.lock().unwrap();
        let state = st.get(&picked.addr());
        assert!(
            state.is_none_or(|s| s.probe.is_none() && s.ejected_until.is_none()),
            "success with forwarded inner token must clear inner probe/ejection"
        );
    }

    #[test]
    fn outlier_ejection_forwards_pick_token_and_bounds_tombstones() {
        use std::sync::Mutex as StdMutex;

        #[derive(Default)]
        struct RecordingLb {
            seen: StdMutex<Vec<u64>>,
        }
        impl LoadBalancer for RecordingLb {
            fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
                endpoints.first().cloned()
            }
            fn on_result_with_token(
                &self,
                _endpoint: &EndpointEntry,
                _result: &CallOutcome,
                token: u64,
            ) {
                self.seen.lock().unwrap().push(token);
            }
            fn on_local_error(&self, _endpoint: &EndpointEntry, token: u64) {
                self.seen.lock().unwrap().push(token);
            }
        }
        let recording = Arc::new(RecordingLb::default());
        let lb = OutlierEjection::new(recording.clone(), OutlierEjectionConfig::default());
        let eps = entries(1);
        let (picked, token) = lb.pick_keyed_with_token(&eps, None).unwrap();
        assert_ne!(token, 0);
        lb.on_result_with_token(&picked, &CallOutcome::success(), token);
        lb.on_local_error(&picked, token);
        assert_eq!(recording.seen.lock().unwrap().as_slice(), &[token, token]);

        let mut removed = RemovedEndpoints::default();
        for i in 0..(MAX_REMOVED_TOMBSTONES + 64) {
            let addr: SocketAddr = format!("127.0.0.1:{}", 20000 + i).parse().unwrap();
            removed.insert(addr);
        }
        assert_eq!(removed.set.len(), MAX_REMOVED_TOMBSTONES);
        let first: SocketAddr = "127.0.0.1:20000".parse().unwrap();
        assert!(!removed.contains(&first));
    }

    #[test]
    fn locality_aware_forwards_tokens_results_and_cleanup() {
        use std::sync::Mutex as StdMutex;

        #[derive(Default)]
        struct RecordingLb {
            calls: StdMutex<Vec<String>>,
        }
        impl LoadBalancer for RecordingLb {
            fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
                endpoints.first().cloned()
            }
            fn pick_keyed_with_token(
                &self,
                endpoints: &[Arc<EndpointEntry>],
                _key: Option<&str>,
            ) -> Option<(Arc<EndpointEntry>, u64)> {
                self.calls.lock().unwrap().push("pick_token".into());
                endpoints.first().cloned().map(|e| (e, 77))
            }
            fn on_result_with_token(
                &self,
                _endpoint: &EndpointEntry,
                _result: &CallOutcome,
                token: u64,
            ) {
                self.calls.lock().unwrap().push(format!("result:{token}"));
            }
            fn on_endpoint_removed(&self, addr: SocketAddr) {
                self.calls.lock().unwrap().push(format!("removed:{addr}"));
            }
            fn on_local_error(&self, _endpoint: &EndpointEntry, token: u64) {
                self.calls.lock().unwrap().push(format!("local:{token}"));
            }
        }

        let recording = Arc::new(RecordingLb::default());
        let lb = LocalityAware::new(recording.clone());
        let eps = entries(2);
        let (picked, token) = lb.pick_keyed_with_token(&eps, Some("k")).unwrap();
        assert_eq!(picked.addr(), eps[0].addr());
        assert_eq!(token, 77);
        lb.on_result_with_token(&picked, &CallOutcome::success(), token);
        lb.on_local_error(&picked, token);
        lb.on_endpoint_removed(eps[0].addr());
        let calls = recording.calls.lock().unwrap().clone();
        assert_eq!(
            calls,
            vec![
                "pick_token".to_string(),
                "result:77".to_string(),
                "local:77".to_string(),
                format!("removed:{}", eps[0].addr()),
            ]
        );
    }
}
