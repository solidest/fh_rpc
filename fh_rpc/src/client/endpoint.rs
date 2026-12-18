//! Endpoint entries shared by the client pool, load balancer and health checks.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

use crate::error::RpcError;
use crate::mux::{MuxConnection, MuxStream};
use crate::proto::CallMode;
use crate::server::ServingStatus;
use crate::transport::TransportKind;

/// Cached connection state for a TCP endpoint.
pub(crate) enum EndpointConnState {
    Idle,
    Ready(MuxConnection),
    Backoff {
        attempt: u32,
        until: tokio::time::Instant,
    },
}

pub(crate) struct PendingResponse {
    pub mode: CallMode,
    pub tx: oneshot::Sender<Result<Arc<MuxStream>, RpcError>>,
    /// Request-direction stream for this pending call (available after the
    /// request stream has been opened), used to reset/cancel the server
    /// handler when the response association fails.
    pub request_stream: Option<Arc<MuxStream>>,
}

pub(crate) const MAX_CANCELLED_PENDING_HISTORY: usize = 1024;

#[derive(Default)]
pub(crate) struct PendingStreams {
    pending: HashMap<u64, PendingResponse>,
    cancelled: VecDeque<u64>,
}

impl PendingStreams {
    pub(crate) fn insert(&mut self, call_id: u64, response: PendingResponse) {
        self.cancelled.retain(|id| *id != call_id);
        self.pending.insert(call_id, response);
    }

    pub(crate) fn take_response(&mut self, call_id: u64) -> Option<PendingResponse> {
        self.pending.remove(&call_id)
    }

    fn note_cancelled(&mut self, call_id: u64) {
        if !self.cancelled.contains(&call_id) {
            self.cancelled.push_back(call_id);
            while self.cancelled.len() > MAX_CANCELLED_PENDING_HISTORY {
                self.cancelled.pop_front();
            }
        }
    }

    pub(crate) fn cancel(&mut self, call_id: u64) {
        self.pending.remove(&call_id);
        self.note_cancelled(call_id);
    }

    /// Attach the opened request stream to a pending response entry.
    pub(crate) fn set_request_stream(&mut self, call_id: u64, stream: Arc<MuxStream>) {
        if let Some(item) = self.pending.get_mut(&call_id) {
            item.request_stream = Some(stream);
        }
    }

    /// Remove the oldest pending call (lowest monotonically allocated
    /// call_id) for an unattributable response-stream failure. The call_id is
    /// recorded in cancelled history so a delayed PREAMBLE for it is treated
    /// as stale rather than poisoning the connection.
    pub(crate) fn take_oldest_pending(&mut self) -> Option<PendingResponse> {
        let id = *self.pending.keys().min()?;
        let item = self.pending.remove(&id)?;
        self.note_cancelled(id);
        Some(item)
    }

    pub(crate) fn remove_silent(&mut self, call_id: u64) {
        self.pending.remove(&call_id);
    }

    pub(crate) fn was_cancelled(&self, call_id: u64) -> bool {
        self.cancelled.contains(&call_id)
    }

    pub(crate) fn drain_pending(&mut self) -> Vec<PendingResponse> {
        self.pending.drain().map(|(_, item)| item).collect()
    }
}

pub(crate) type PendingStreamMap = Arc<Mutex<PendingStreams>>;

/// Health status of an endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum HealthStatus {
    Healthy = 0,
    Unhealthy = 1,
}

impl HealthStatus {
    fn from_u8(v: u8) -> Self {
        if v == 1 {
            HealthStatus::Unhealthy
        } else {
            HealthStatus::Healthy
        }
    }
}

/// Endpoint metadata used by resolution, selection, balancing and health.
pub struct EndpointEntry {
    addr: SocketAddr,
    transport: Mutex<Option<TransportKind>>,
    health: AtomicU8,
    passive_failures: AtomicU32,
    active_failures: AtomicU32,
    active_successes: AtomicU32,
    pub(crate) tcp_conn: tokio::sync::Mutex<EndpointConnState>,
    pub(crate) pending_streams: Mutex<PendingStreamMap>,
    service_status: Mutex<HashMap<String, ServingStatus>>,
    retired: std::sync::atomic::AtomicBool,
}

impl EndpointEntry {
    /// Create an endpoint entry with no transport selected yet.
    pub fn new(addr: SocketAddr) -> Self {
        EndpointEntry {
            addr,
            transport: Mutex::new(None),
            health: AtomicU8::new(HealthStatus::Healthy as u8),
            passive_failures: AtomicU32::new(0),
            active_failures: AtomicU32::new(0),
            active_successes: AtomicU32::new(0),
            tcp_conn: tokio::sync::Mutex::new(EndpointConnState::Idle),
            pending_streams: Mutex::new(Arc::new(Mutex::new(PendingStreams::default()))),
            service_status: Mutex::new(HashMap::new()),
            retired: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Create an endpoint entry with a preselected transport (tests/tools).
    pub fn with_transport(addr: SocketAddr, transport: TransportKind) -> Self {
        let e = EndpointEntry::new(addr);
        e.set_transport(Some(transport));
        e
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub(crate) fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }

    pub fn transport(&self) -> Option<TransportKind> {
        self.transport.lock().ok().and_then(|g| *g)
    }

    pub fn set_transport(&self, kind: Option<TransportKind>) {
        if let Ok(mut guard) = self.transport.lock() {
            *guard = kind;
        }
    }

    pub fn health(&self) -> HealthStatus {
        HealthStatus::from_u8(self.health.load(Ordering::Acquire))
    }

    pub fn is_healthy(&self) -> bool {
        self.health() == HealthStatus::Healthy
    }

    pub fn set_health(&self, status: HealthStatus) {
        self.health.store(status as u8, Ordering::Release);
    }

    pub fn mark_healthy(&self) {
        self.set_health(HealthStatus::Healthy);
        self.passive_failures.store(0, Ordering::Relaxed);
        self.active_failures.store(0, Ordering::Relaxed);
        self.active_successes.store(0, Ordering::Relaxed);
    }

    pub fn mark_unhealthy(&self) {
        self.set_health(HealthStatus::Unhealthy);
    }

    /// Set the last observed serving status for one service on this endpoint.
    pub fn set_service_status(&self, service: &str, status: ServingStatus) {
        let mut guard = self
            .service_status
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.insert(service.to_owned(), status);
    }

    /// Last observed serving status for one service on this endpoint.
    /// Snapshot of all known per-service serving statuses (sorted by service).
    pub fn service_statuses(&self) -> Vec<(String, ServingStatus)> {
        let mut out: Vec<(String, ServingStatus)> = self
            .service_status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    pub fn service_status(&self, service: &str) -> Option<ServingStatus> {
        let guard = self
            .service_status
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.get(service).copied()
    }

    pub(crate) fn accepts_service(&self, service: &str) -> bool {
        !matches!(
            self.service_status(service),
            Some(ServingStatus::NotServing) | Some(ServingStatus::Unknown)
        )
    }

    pub(crate) fn record_passive_failure(&self, threshold: u32) -> bool {
        let n = self.passive_failures.fetch_add(1, Ordering::AcqRel) + 1;
        if n >= threshold {
            if self.is_healthy() {
                self.active_successes.store(0, Ordering::Relaxed);
                self.mark_unhealthy();
            }
            true
        } else {
            false
        }
    }

    pub(crate) fn reset_passive_failures(&self) {
        self.passive_failures.store(0, Ordering::Release);
    }

    pub(crate) fn record_active_success(&self, healthy_threshold: u32) -> bool {
        self.active_failures.store(0, Ordering::Release);
        let n = self.active_successes.fetch_add(1, Ordering::AcqRel) + 1;
        if !self.is_healthy() && n >= healthy_threshold {
            self.mark_healthy();
            true
        } else {
            false
        }
    }

    pub(crate) fn record_active_failure(&self, unhealthy_threshold: u32) -> bool {
        self.active_successes.store(0, Ordering::Release);
        let n = self.active_failures.fetch_add(1, Ordering::AcqRel) + 1;
        if self.is_healthy() && n >= unhealthy_threshold {
            self.mark_unhealthy();
            true
        } else {
            false
        }
    }
}

impl EndpointEntry {
    pub(crate) fn pending(&self) -> PendingStreamMap {
        let guard = self
            .pending_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(&guard)
    }

    pub(crate) fn reset_pending(&self) -> PendingStreamMap {
        let fresh: PendingStreamMap = Arc::new(Mutex::new(PendingStreams::default()));
        let mut guard = self
            .pending_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Arc::clone(&fresh);
        fresh
    }
}

impl std::fmt::Debug for EndpointEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EndpointEntry")
            .field("addr", &self.addr)
            .field("transport", &self.transport())
            .field("health", &self.health())
            .finish()
    }
}
