//! iceoryx2 IPC client runtime and call channels.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::client::call::{
    self, CallOptionsLike, CallState, RawBidiCall, RawClientStreamCall, RawResponseStream,
};
use crate::client::{CallOptions, ClientInner, EndpointEntry};
use crate::config::{ClientConfig, IpcConfig};
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::Message;
use crate::proto::{
    reset_code, CallMode, FrameLimits, FrameType, Preamble, Status, PROTOCOL_VERSION,
};
use crate::trace;
use crate::transport::TransportKind;

use super::{
    channel_id_for, channel_names, create_node, create_publisher, create_service,
    create_subscriber, decode_stream_frame_from_raw, effective_queue_capacity,
    encode_control_envelope_stack, inbox_name, open_service, parse_control_from_raw,
    parse_raw_sample, poll_idle, send_control_bytes_retry, send_control_bytes_retry_with_cancel,
    send_sample_bytes_with_cancel, send_stream_frame_bytes_with_cancel,
    send_stream_frame_parts_with_cancel, service_borrow_limit, ChannelSlot, ControlKind,
    ControlMessage, ControlQueueOutcome, CreditLimiter, CreditPermit, Discovery, FrameKind,
    IpcControlState, IpcNode, IpcPublisher, IpcServiceFactory, IpcSubscriber, OrderedControlQueue,
    PollWaiter,
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// Idle threshold before a cached free slot triggers dead-node cleanup; hot
/// consecutive calls reuse slots without paying the cleanup scan cost.
const CLEANUP_IDLE_NS: u64 = 25_000_000;
/// Minimum interval between dead-node cleanup scans (100 ms).
const CLEANUP_THROTTLE_NS: u64 = 100_000_000;

#[cfg(test)]
static TEST_CLOCK_OFFSET_NS: AtomicU64 = AtomicU64::new(0);

/// Client-side IPC runtime holding the iceoryx2 node, reusable channel slots
/// and the cached inbox discovery publishers.
pub(crate) struct IpcClientRuntime {
    pub(crate) node: IpcNode,
    pub(crate) config: IpcConfig,
    pub(crate) client_id: u64,
    pub(crate) active_channels: Arc<AtomicUsize>,
    pub(crate) closed: AtomicBool,
    slots: Mutex<HashMap<EndpointKey, Vec<Arc<IpcClientSlot>>>>,
    slot_generations: Mutex<HashMap<EndpointKey, u64>>,
    active: Mutex<Vec<Weak<IpcClientResources>>>,
    next_slot_id: AtomicU64,
    inbox_pubs: Mutex<HashMap<EndpointKey, Arc<IpcPublisher>>>,
    ns_cache: Mutex<HashMap<EndpointKey, Option<IpAddr>>>,
    created_at: Instant,
    last_cleanup_ns: AtomicU64,
}

impl IpcClientRuntime {
    pub(crate) fn new(config: &IpcConfig) -> Result<Self, String> {
        let node = create_node()?;
        let mut buf = [0u8; 8];
        let client_id = match getrandom::fill(&mut buf) {
            Ok(()) => {
                let v = u64::from_le_bytes(buf);
                if v == 0 {
                    1
                } else {
                    v
                }
            }
            Err(_) => 1,
        };
        Ok(IpcClientRuntime {
            node,
            config: config.clone(),
            client_id,
            active_channels: Arc::new(AtomicUsize::new(0)),
            closed: AtomicBool::new(false),
            slots: Mutex::new(HashMap::new()),
            slot_generations: Mutex::new(HashMap::new()),
            active: Mutex::new(Vec::new()),
            next_slot_id: AtomicU64::new(1),
            inbox_pubs: Mutex::new(HashMap::new()),
            ns_cache: Mutex::new(HashMap::new()),
            created_at: Instant::now(),
            last_cleanup_ns: AtomicU64::new(u64::MAX),
        })
    }

    /// Resolve the namespace IP token for an endpoint: specific bind address
    /// first, then the wildcard ("any") namespace used by 0.0.0.0/[::] binds.
    fn resolve_ns_ip(&self, ip: IpAddr, port: u16) -> Option<IpAddr> {
        let key = (ip.to_canonical(), port);
        if let Some(cached) = lock(&self.ns_cache).get(&key) {
            return *cached;
        }
        let resolved =
            if open_service(&self.node, &inbox_name(&self.config, Some(key.0), port)).is_ok() {
                Some(key.0)
            } else if open_service(&self.node, &inbox_name(&self.config, None, port)).is_ok() {
                None
            } else {
                Some(key.0)
            };
        lock(&self.ns_cache).insert(key, resolved);
        resolved
    }

    /// Probe whether the server's inbox service exists (same-host discovery).
    pub(crate) fn probe_service(&self, addr: SocketAddr, namespace_prefix: &str) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        let mut cfg = self.config.clone();
        cfg.namespace = namespace_prefix.to_string();
        let canonical_ip = addr.ip().to_canonical();
        let port = addr.port();
        let found = if open_service(&self.node, &inbox_name(&cfg, Some(canonical_ip), port)).is_ok()
        {
            Some(Some(canonical_ip))
        } else if open_service(&self.node, &inbox_name(&cfg, None, port)).is_ok() {
            Some(None)
        } else {
            None
        };
        if let Some(resolved) = found {
            lock(&self.ns_cache).insert((canonical_ip, port), resolved);
            true
        } else {
            false
        }
    }

    fn next_slot_id(&self) -> u64 {
        loop {
            let id = self.next_slot_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    fn inbox_publisher(
        &self,
        endpoint: EndpointKey,
        ns_ip: Option<IpAddr>,
    ) -> Result<Arc<IpcPublisher>, RpcError> {
        let mut map = lock(&self.inbox_pubs);
        if let Some(pub_) = map.get(&endpoint) {
            return Ok(Arc::clone(pub_));
        }
        let name = inbox_name(&self.config, ns_ip, endpoint.1);
        let factory = open_service(&self.node, &name).map_err(ipc_unavailable)?;
        let publisher = create_publisher(&factory, 64, 64).map_err(ipc_unavailable)?;
        let arc = Arc::new(publisher);
        map.insert(endpoint, Arc::clone(&arc));
        Ok(arc)
    }

    fn now_ns(&self) -> u64 {
        let base = self.created_at.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        #[cfg(test)]
        {
            base.saturating_add(TEST_CLOCK_OFFSET_NS.load(Ordering::Relaxed))
        }
        #[cfg(not(test))]
        {
            base
        }
    }

    fn slot_idle_timeout_ns(&self) -> u64 {
        self.config
            .channel_idle_timeout
            .as_nanos()
            .min(u64::MAX as u128) as u64
    }

    fn slot_alive(slot: &IpcClientSlot) -> bool {
        use iceoryx2::prelude::PortFactory as _;
        !slot.core.closed.load(Ordering::Acquire)
            && slot.core.resp_sub.has_samples().is_ok()
            && slot
                .core
                .resp_factory
                .dynamic_config()
                .number_of_publishers()
                > 0
            && slot
                .core
                .s2c_factory
                .dynamic_config()
                .number_of_publishers()
                > 0
    }

    fn cleanup_dead_nodes(&self) {
        let _ = self.node.try_cleanup_dead_nodes();
        // Stale inbox publishers may point at a crashed server node; drop the
        // cache so the next channel setup re-opens/fails promptly.
        lock(&self.inbox_pubs).clear();
    }

    /// Throttled scan used on non-hot triggers (creating a channel after an
    /// empty checkout or discarding dead/expired slots) so parallel slot
    /// creation does not repeatedly pay the dead-node scan cost.
    fn cleanup_dead_nodes_throttled(&self, reuse: u64) {
        let prev = self.last_cleanup_ns.load(Ordering::Acquire);
        if prev == reuse {
            return;
        }
        let now = self.now_ns();
        if prev != u64::MAX && now.saturating_sub(prev) < CLEANUP_THROTTLE_NS {
            return;
        }
        if self
            .last_cleanup_ns
            .compare_exchange(prev, now, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        self.cleanup_dead_nodes();
    }

    fn checkout_slot(&self, endpoint: EndpointKey) -> Option<Arc<IpcClientSlot>> {
        let mut cleaned = false;
        'checkout: loop {
            let now = self.now_ns();
            let timeout = self.slot_idle_timeout_ns();
            let mut pools = lock(&self.slots);
            let Some(list) = pools.get_mut(&endpoint) else {
                drop(pools);
                if !cleaned {
                    self.cleanup_dead_nodes_throttled(now);
                }
                return None;
            };
            let mut i = 0;
            while i < list.len() {
                let expired =
                    now.saturating_sub(list[i].core.last_used_ns.load(Ordering::Acquire)) > timeout;
                if expired || list[i].core.closed.load(Ordering::Acquire) {
                    let has_early_error =
                        list[i].core.early_error.load(Ordering::Acquire) != u64::MAX;
                    let slot = list.swap_remove(i);
                    if has_early_error {
                        // Hand the closed slot back so setup_channel can
                        // surface its sticky protocol error (Unimplemented).
                        return Some(slot);
                    }
                    drop(slot);
                    drop(pools);
                    if !cleaned {
                        self.cleanup_dead_nodes_throttled(now);
                        cleaned = true;
                    }
                    continue 'checkout;
                }
                if list[i].core.borrow_count.load(Ordering::Acquire) != 0 {
                    i += 1;
                    continue;
                }
                if !cleaned
                    && now.saturating_sub(list[i].core.last_used_ns.load(Ordering::Acquire))
                        > CLEANUP_IDLE_NS
                {
                    drop(pools);
                    self.cleanup_dead_nodes_throttled(now);
                    cleaned = true;
                    continue 'checkout;
                }
                if !Self::slot_alive(&list[i]) {
                    list.swap_remove(i);
                    drop(pools);
                    if !cleaned {
                        self.cleanup_dead_nodes_throttled(now);
                        cleaned = true;
                    }
                    continue 'checkout;
                }
                return Some(list.swap_remove(i));
            }
            drop(pools);
            if !cleaned {
                self.cleanup_dead_nodes_throttled(now);
            }
            return None;
        }
    }

    fn endpoint_generation(&self, endpoint: EndpointKey) -> u64 {
        lock(&self.slot_generations)
            .get(&endpoint)
            .copied()
            .unwrap_or(0)
    }

    fn return_slot(&self, endpoint: EndpointKey, generation: u64, slot: Arc<IpcClientSlot>) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let now = self.now_ns();
        slot.core.last_used_ns.store(now, Ordering::Release);
        // Hold the pool lock across the closed/generation validation so
        // clear_endpoint_pool/close_all cannot race between the check and
        // re-insertion and revive a cleared map entry.
        let mut pools = lock(&self.slots);
        if self.closed.load(Ordering::Acquire) || self.endpoint_generation(endpoint) != generation {
            return;
        }
        let list = pools.entry(endpoint).or_default();
        let cap = self.config.max_concurrent_channels.max(1);
        if list.len() >= cap {
            let timeout = self.slot_idle_timeout_ns();
            list.retain(|existing| {
                !existing.core.closed.load(Ordering::Acquire)
                    && now.saturating_sub(existing.core.last_used_ns.load(Ordering::Acquire))
                        <= timeout
            });
        }
        if list.len() < cap {
            list.push(slot);
        }
    }

    pub(crate) fn clear_endpoint_pool(&self, endpoint: (IpAddr, u16)) {
        {
            let mut gens = lock(&self.slot_generations);
            let gen = gens.entry(endpoint).or_insert(0);
            *gen = gen.wrapping_add(1);
        }
        {
            let mut pools = lock(&self.slots);
            pools.remove(&endpoint);
        }
        {
            let mut pubs = lock(&self.inbox_pubs);
            pubs.remove(&endpoint);
        }
        {
            let mut cache = lock(&self.ns_cache);
            cache.remove(&endpoint);
        }
    }

    pub(crate) fn close_all(&self) {
        self.closed.store(true, Ordering::Release);
        {
            let mut pools = lock(&self.slots);
            pools.clear();
        }
        {
            let mut pubs = lock(&self.inbox_pubs);
            pubs.clear();
        }
        {
            let mut cache = lock(&self.ns_cache);
            cache.clear();
        }
        let live: Vec<Arc<IpcClientResources>> = {
            let mut active = lock(&self.active);
            active.retain(|weak| weak.strong_count() > 0);
            active.iter().filter_map(Weak::upgrade).collect()
        };
        for resources in live {
            resources.close_for_runtime();
        }
    }
}

type EndpointKey = (IpAddr, u16);

struct ClientSlotCore {
    req_pub: IpcPublisher,
    c2s_pub: Arc<IpcPublisher>,
    c2s_factory: IpcServiceFactory,
    resp_sub: IpcSubscriber,
    resp_factory: IpcServiceFactory,
    s2c_sub: IpcSubscriber,
    s2c_factory: IpcServiceFactory,
    limits: FrameLimits,
    max_message_size: usize,
    max_status_detail_size: usize,
    sample_payload_limit: usize,
    max_borrowed_samples: usize,
    queue_capacity: usize,
    current: Mutex<Option<Weak<IpcClientResources>>>,
    borrow_count: Arc<AtomicUsize>,
    last_used_ns: AtomicU64,
    closed: AtomicBool,
    control_queue: OrderedControlQueue,
    status_terminated: AtomicBool,
    /// Early control messages observed before `current` was installed.
    pending_controls: Mutex<VecDeque<(u64, ControlMessage)>>,
    /// Sticky control-envelope protocol error (packed code+1; u64::MAX = none).
    early_error: AtomicU64,
    notify: tokio::sync::Notify,
    /// Serializes control routing against `current` installation and
    /// pending-control draining (prevents lost early controls).
    routing: Mutex<()>,
}

pub(crate) struct IpcClientSlot {
    core: Arc<ClientSlotCore>,
    control_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for IpcClientSlot {
    fn drop(&mut self) {
        self.core.closed.store(true, Ordering::Release);
        self.core.notify.notify_waiters();
        if let Some(handle) = lock(&self.control_task).take() {
            handle.abort();
        }
    }
}

/// Per-call handle over a pooled IPC channel slot.
pub(crate) struct IpcClientResources {
    pub(crate) runtime: Arc<IpcClientRuntime>,
    pub(crate) endpoint: EndpointKey,
    pub(crate) entry: Weak<EndpointEntry>,
    pub(crate) slot: Arc<IpcClientSlot>,
    generation: u64,
    req_credits: CreditLimiter,
    ctl_state: IpcControlState,
    pub(crate) channel_id: u64,
    pub(crate) _slot_permit: Option<ChannelSlot>,
    pub(crate) resp_seen_publisher: AtomicBool,
    pub(crate) reusable: AtomicBool,
    /// True once at least one request frame (including PREAMBLE) has been
    /// accepted by the IPC transport for this call. Later failures must not
    /// be reported as pre-send because the peer may already process the call.
    request_committed: AtomicBool,
}

impl IpcClientResources {
    pub(crate) fn max_env_payload(&self) -> usize {
        self.slot.core.sample_payload_limit.saturating_add(6)
    }

    fn mark_uncommitted(&self, err: RpcError) -> RpcError {
        if !self.request_committed.load(Ordering::Acquire) {
            err.mark_pre_send()
        } else {
            err
        }
    }

    fn mark_request_committed(&self) {
        self.request_committed.store(true, Ordering::Release);
    }

    fn send_cancelled(&self) -> bool {
        if self.is_closed() {
            return true;
        }
        let ctl = self.ctl_state();
        ctl.is_remote_fin() || ctl.is_peer_gone() || ctl.error().is_some()
    }

    pub(crate) fn req_pub(&self) -> &IpcPublisher {
        &self.slot.core.req_pub
    }

    pub(crate) fn resp_sub(&self) -> &IpcSubscriber {
        &self.slot.core.resp_sub
    }

    pub(crate) fn resp_factory(&self) -> &IpcServiceFactory {
        &self.slot.core.resp_factory
    }

    pub(crate) fn limits(&self) -> FrameLimits {
        self.slot.core.limits
    }

    pub(crate) fn max_message_size(&self) -> usize {
        self.slot.core.max_message_size
    }

    pub(crate) fn max_status_detail_size(&self) -> usize {
        self.slot.core.max_status_detail_size
    }

    pub(crate) fn sample_payload_limit(&self) -> usize {
        self.slot.core.sample_payload_limit
    }

    pub(crate) fn max_borrowed_samples(&self) -> usize {
        self.slot.core.max_borrowed_samples
    }

    pub(crate) fn ctl_state(&self) -> &IpcControlState {
        &self.ctl_state
    }

    pub(crate) fn mark_unusable(&self) {
        self.reusable.store(false, Ordering::Release);
    }

    pub(crate) fn send_control_sync(&self, msg: ControlMessage) {
        let env = encode_control_envelope_stack(self.channel_id, &msg);
        let core = &self.slot.core;
        if !self.server_accepts_control() {
            // Rejected channels never open the control service; best effort.
            if let Ok(sample) = core.c2s_pub.loan_slice_uninit(env.len()) {
                let sample = sample.write_from_fn(|i| env[i]);
                let _ = sample.send();
            }
            return;
        }
        let outcome = core.control_queue.send_or_queue(env.to_vec(), |bytes| {
            match core.c2s_pub.loan_slice_uninit(bytes.len()) {
                Ok(sample) => {
                    let sample = sample.write_from_slice(bytes);
                    matches!(sample.send(), Ok(n) if n > 0)
                }
                Err(_) => false,
            }
        });
        match outcome {
            ControlQueueOutcome::SentDirect | ControlQueueOutcome::Queued => {}
            ControlQueueOutcome::SpawnFlusher => {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let core = Arc::clone(core);
                    handle.spawn(async move {
                        flush_client_control_queue(core).await;
                    });
                } else {
                    flush_client_control_queue_blocking(core);
                }
            }
            ControlQueueOutcome::Full => {
                self.mark_unusable();
                // Wake credit/reader waiters with an explicit terminal state;
                // closed alone does not notify CreditLimiter/control waiters.
                self.ctl_state.set_peer_gone();
                core.closed.store(true, Ordering::Release);
                core.notify.notify_waiters();
            }
        }
    }

    fn server_accepts_control(&self) -> bool {
        use iceoryx2::prelude::PortFactory as _;
        self.slot
            .core
            .c2s_factory
            .dynamic_config()
            .number_of_subscribers()
            > 0
    }

    pub(crate) async fn send_control(&self, msg: ControlMessage) -> Result<(), RpcError> {
        let env = encode_control_envelope_stack(self.channel_id, &msg);
        if !self.server_accepts_control() {
            // Rejected channels never open the control service; deliver the
            // control message best-effort without waiting for a subscriber.
            if let Ok(sample) = self.slot.core.c2s_pub.loan_slice_uninit(env.len()) {
                let sample = sample.write_from_fn(|i| env[i]);
                let _ = sample.send();
            }
            return Ok(());
        }
        let cancel = || {
            self.is_closed()
                || self.ctl_state.is_remote_fin()
                || self.ctl_state.is_peer_gone()
                || self.ctl_state.error().is_some()
        };
        send_control_bytes_retry_with_cancel(&self.slot.core.c2s_pub, &env, &cancel)
            .await
            .map_err(|m| RpcError::new(StatusCode::Unavailable, Origin::Transport).with_message(m))
    }

    async fn acquire_req_credit(
        &self,
        state: &Arc<CallState>,
    ) -> Result<CreditPermit<'_>, RpcError> {
        loop {
            if let Some(code) = self.ctl_state.error() {
                self.mark_unusable();
                let err = RpcError::from_reset_code(code);
                state.finish_err(&err);
                return Err(err);
            }
            if self.is_closed() {
                self.mark_unusable();
                let err = self.mark_uncommitted(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("client is closed"),
                );
                state.finish_err(&err);
                return Err(err);
            }
            if self.ctl_state.is_peer_gone() {
                self.mark_unusable();
                let err = self.mark_uncommitted(
                    RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("IPC peer disappeared"),
                );
                state.finish_err(&err);
                return Err(err);
            }
            if self.ctl_state.is_remote_fin() {
                // The peer finished the call early (for example an error
                // response/rejection) and sent FIN; stop requesting credit so
                // the caller can observe the queued response STATUS.
                return Err(RpcError::new(StatusCode::Cancelled, Origin::Transport)
                    .with_message("IPC request direction closed by peer"));
            }
            if let Some(permit) = self.req_credits.try_take() {
                return Ok(permit);
            }
            let wait = self.req_credits.wait_for_credit();
            tokio::pin!(wait);
            let interrupt = async {
                tokio::select! {
                    biased;
                    _ = self.ctl_state.wait_error() => None,
                    err = state.wait_interrupt_raw() => Some(err),
                }
            };
            tokio::pin!(interrupt);
            tokio::select! {
                biased;
                _ = &mut wait => {}
                ctl = &mut interrupt => {
                    if let Some(code) = self.ctl_state.error() {
                        self.mark_unusable();
                        let err = RpcError::from_reset_code(code);
                        state.finish_err(&err);
                        return Err(err);
                    }
                    if let Some(err) = ctl {
                        let err = self.mark_uncommitted(err);
                        state.apply_interrupt(&err);
                        return Err(err);
                    }
                    return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("IPC control channel error"));
                }
                _ = wait_control_notify(&self.ctl_state) => {
                    // Loop and inspect control state / retry credit.
                }
            }
        }
    }

    pub(crate) fn send_credit(&self, count: u32) {
        self.send_control_sync(ControlMessage::credit(count));
    }

    /// Mark the slot unusable and best-effort notify the server that this
    /// call terminated with a local protocol/size error.
    pub(crate) fn fail_and_cancel(&self, code: u32) {
        self.mark_unusable();
        self.send_control_sync(ControlMessage::cancel(code));
    }

    pub(crate) fn invalidate_endpoint(&self) {
        self.runtime.clear_endpoint_pool(self.endpoint);
        if let Some(entry) = self.entry.upgrade() {
            entry.set_transport(None);
        }
    }

    fn close_for_runtime(&self) {
        self.mark_unusable();
        // Best-effort CANCEL so the server drops a running handler promptly.
        // Send it synchronously and bypass the ordered queue/closed flag so a
        // pre-existing queued control frame cannot delay or drop the CANCEL.
        let env = encode_control_envelope_stack(
            self.channel_id,
            &ControlMessage::cancel(reset_code::CANCELLED),
        );
        let core = &self.slot.core;
        for _ in 0..128 {
            if let Ok(sample) = core.c2s_pub.loan_slice_uninit(env.len()) {
                let sample = sample.write_from_slice(&env);
                if matches!(sample.send(), Ok(n) if n > 0) {
                    break;
                }
            }
            std::thread::yield_now();
        }
        self.ctl_state.set_peer_gone();
        self.slot.core.closed.store(true, Ordering::Release);
        self.slot.core.notify.notify_waiters();
    }

    fn is_closed(&self) -> bool {
        self.runtime.closed.load(Ordering::Acquire) || self.slot.core.closed.load(Ordering::Acquire)
    }
}

impl Drop for IpcClientResources {
    fn drop(&mut self) {
        {
            let _routing = lock(&self.slot.core.routing);
            *lock(&self.slot.core.current) = None;
        }
        self.ctl_state.notify_waiters();
        if self.reusable.load(Ordering::Acquire) {
            self.runtime
                .return_slot(self.endpoint, self.generation, Arc::clone(&self.slot));
        }
    }
}

async fn flush_client_control_queue(core: Arc<ClientSlotCore>) {
    loop {
        let next = core.control_queue.pop_next();
        let Some(bytes) = next else {
            break;
        };
        if core.closed.load(Ordering::Acquire) {
            core.control_queue.clear();
            break;
        }
        let _ = send_control_bytes_retry(&core.c2s_pub, &bytes, &core.closed).await;
    }
}

fn flush_client_control_queue_blocking(core: &ClientSlotCore) {
    while let Some(bytes) = core.control_queue.pop_next() {
        if core.closed.load(Ordering::Acquire) {
            core.control_queue.clear();
            break;
        }
        if let Ok(sample) = core.c2s_pub.loan_slice_uninit(bytes.len()) {
            let sample = sample.write_from_slice(&bytes);
            let _ = sample.send();
        }
    }
}

async fn wait_control_notify(state: &IpcControlState) {
    state.wait_cancel_or_fin().await;
}

/// Create a new pooled IPC channel slot (services, discovery, subscribers and
/// the persistent control task).
async fn create_slot(
    runtime: &Arc<IpcClientRuntime>,
    cfg: &ClientConfig,
    endpoint: EndpointKey,
    ns_ip: Option<IpAddr>,
    call_id: u64,
) -> Result<Arc<IpcClientSlot>, RpcError> {
    fn closed_error() -> RpcError {
        RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
    }
    if runtime.closed.load(Ordering::Acquire) {
        return Err(closed_error());
    }
    let port = endpoint.1;
    let slot_id = runtime.next_slot_id();
    let names = channel_names(&runtime.config, ns_ip, port, runtime.client_id, slot_id);
    let queue_capacity = cfg.ipc.channel_queue_capacity;
    let data_buffer = queue_capacity + 2;
    let ctl_buffer = queue_capacity + 32;
    let sample_payload_limit = cfg.ipc.sample_payload_limit;
    let data_borrow = cfg.ipc.max_borrowed_samples.min(data_buffer.max(1));

    let req_factory = create_service(&runtime.node, &names.req, data_buffer, 1, 1, data_borrow)
        .map_err(ipc_unavailable)?;
    let req_pub = create_publisher(&req_factory, 256, queue_capacity).map_err(ipc_unavailable)?;
    drop(req_factory);

    let c2s_factory =
        create_service(&runtime.node, &names.c2s, ctl_buffer, 1, 1, 4).map_err(ipc_unavailable)?;
    let c2s_pub =
        Arc::new(create_publisher(&c2s_factory, 64, ctl_buffer).map_err(ipc_unavailable)?);

    let inbox_pub = runtime.inbox_publisher(endpoint, ns_ip)?;
    let discovery = Discovery {
        client_instance_id: runtime.client_id,
        call_id,
        slot_id,
    };
    {
        let cancel = || runtime.closed.load(Ordering::Acquire);
        send_sample_bytes_with_cancel(&inbox_pub, &discovery.encode(), &cancel)
            .await
            .map_err(|e| e.to_rpc())?;
    }

    let deadline = tokio::time::Instant::now()
        .checked_add(cfg.connect_timeout)
        .ok_or_else(|| {
            RpcError::local_message(StatusCode::InvalidArgument, "connect_timeout overflow")
        })?;
    let resp_factory = loop {
        if runtime.closed.load(Ordering::Acquire) {
            return Err(closed_error());
        }
        match open_service(&runtime.node, &names.resp) {
            Ok(f) => break f,
            Err(_) => {
                if runtime.closed.load(Ordering::Acquire) {
                    return Err(closed_error());
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("IPC response channel not established"));
                }
                poll_idle().await;
            }
        }
    };
    let queue_capacity = effective_queue_capacity(&resp_factory, queue_capacity);
    let resp_max_borrowed = service_borrow_limit(&resp_factory);
    let resp_sub = create_subscriber(&resp_factory, data_buffer).map_err(ipc_unavailable)?;
    let s2c_factory = loop {
        if runtime.closed.load(Ordering::Acquire) {
            return Err(closed_error());
        }
        match open_service(&runtime.node, &names.s2c) {
            Ok(f) => break f,
            Err(_) => {
                if runtime.closed.load(Ordering::Acquire) {
                    return Err(closed_error());
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("IPC control channel not established"));
                }
                poll_idle().await;
            }
        }
    };
    let s2c_sub = create_subscriber(&s2c_factory, ctl_buffer).map_err(ipc_unavailable)?;

    let limits = FrameLimits::new(cfg.max_message_size, cfg.max_status_detail_size);
    let core = Arc::new(ClientSlotCore {
        req_pub,
        c2s_pub,
        c2s_factory,
        resp_sub,
        resp_factory,
        s2c_sub,
        s2c_factory,
        limits,
        max_message_size: cfg.max_message_size,
        max_status_detail_size: cfg.max_status_detail_size,
        sample_payload_limit,
        max_borrowed_samples: resp_max_borrowed,
        queue_capacity,
        current: Mutex::new(None),
        borrow_count: Arc::new(AtomicUsize::new(0)),
        last_used_ns: AtomicU64::new(0),
        closed: AtomicBool::new(false),
        control_queue: OrderedControlQueue::new(),
        status_terminated: AtomicBool::new(false),
        pending_controls: Mutex::new(VecDeque::new()),
        early_error: AtomicU64::new(u64::MAX),
        notify: tokio::sync::Notify::new(),
        routing: Mutex::new(()),
    });
    let control_task = {
        let core = Arc::clone(&core);
        tokio::spawn(async move {
            client_control_loop(core).await;
        })
    };
    Ok(Arc::new(IpcClientSlot {
        core,
        control_task: Mutex::new(Some(control_task)),
    }))
}

/// Build per-call resources over a pooled IPC channel slot, reusing existing
/// iceoryx2 services/ports whenever possible.
pub(crate) async fn setup_channel(
    runtime: &Arc<IpcClientRuntime>,
    cfg: &ClientConfig,
    entry: &Arc<EndpointEntry>,
    call_id: u64,
    _limits: FrameLimits,
) -> Result<Arc<IpcClientResources>, RpcError> {
    if runtime.closed.load(Ordering::Acquire) {
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
        );
    }
    let addr = entry.addr();
    let endpoint = (addr.ip().to_canonical(), addr.port());
    let generation = runtime.endpoint_generation(endpoint);
    let ns_ip = runtime.resolve_ns_ip(endpoint.0, endpoint.1);
    let permit = ChannelSlot::try_acquire(
        Arc::clone(&runtime.active_channels),
        cfg.ipc.max_concurrent_channels,
    )
    .ok_or_else(|| {
        RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("IPC max concurrent channels reached")
    })?;
    let slot = loop {
        let (candidate, reused) = match runtime.checkout_slot(endpoint) {
            Some(slot) => (slot, true),
            None => (
                create_slot(runtime, cfg, endpoint, ns_ip, call_id).await?,
                false,
            ),
        };
        let early = candidate.core.early_error.load(Ordering::Acquire);
        if early != u64::MAX {
            candidate.core.closed.store(true, Ordering::Release);
            candidate.core.notify.notify_waiters();
            return Err(RpcError::from_reset_code((early - 1) as u32));
        }
        if reused {
            // Drain stale data samples left from a previous call on this slot.
            // A sample arriving after the previous call's terminal STATUS is a
            // protocol violation; retire that slot instead of misattributing
            // the stale frame to (or failing) the next call.
            let mut had_stale = false;
            while let Ok(Some(_)) = candidate.core.resp_sub.receive() {
                had_stale = true;
            }
            let previous_terminated = candidate
                .core
                .status_terminated
                .swap(false, Ordering::AcqRel);
            if had_stale && previous_terminated {
                candidate.core.closed.store(true, Ordering::Release);
                candidate.core.notify.notify_waiters();
                continue;
            }
            candidate
                .core
                .status_terminated
                .store(false, Ordering::Release);
        } else {
            // Fresh slot: a rejection STATUS/FIN may already be queued before
            // setup finishes. Never drain it as stale; surface it to the call.
            candidate
                .core
                .status_terminated
                .store(false, Ordering::Release);
        }
        break candidate;
    };
    if runtime.closed.load(Ordering::Acquire) {
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
        );
    }
    let channel_id = channel_id_for(runtime.client_id, call_id);
    let queue_capacity = slot.core.queue_capacity;
    let resources = Arc::new(IpcClientResources {
        runtime: Arc::clone(runtime),
        endpoint,
        entry: Arc::downgrade(entry),
        slot,
        generation,
        req_credits: CreditLimiter::new(queue_capacity),
        ctl_state: IpcControlState::new(),
        channel_id,
        _slot_permit: Some(permit),
        resp_seen_publisher: AtomicBool::new(false),
        reusable: AtomicBool::new(true),
        request_committed: AtomicBool::new(false),
    });
    // Register with the runtime under the active lock, rejecting the call if
    // close_all raced with setup. This prevents a resource created just before
    // close from escaping cancellation.
    let registered = {
        let mut active = lock(&runtime.active);
        if runtime.closed.load(Ordering::Acquire) {
            false
        } else {
            if active.len() > 64 {
                active.retain(|weak| weak.strong_count() > 0);
            }
            active.push(Arc::downgrade(&resources));
            true
        }
    };
    if !registered {
        resources.mark_unusable();
        return Err(
            RpcError::new(StatusCode::Unavailable, Origin::Local).with_message("client is closed")
        );
    }
    {
        let _routing = lock(&resources.slot.core.routing);
        *lock(&resources.slot.core.current) = Some(Arc::downgrade(&resources));
        resources.slot.core.notify.notify_waiters();
        // Surface a control-envelope error observed before setup finished and
        // flush any early control messages matching this channel. Hold the
        // routing lock across install + drain so the control loop cannot check
        // `current` before installation and then push after the drain.
        let early = resources
            .slot
            .core
            .early_error
            .swap(u64::MAX, Ordering::AcqRel);
        if early != u64::MAX {
            resources.ctl_state.set_error((early - 1) as u32);
        }
        let early_msgs: Vec<ControlMessage> = {
            let mut pending = lock(&resources.slot.core.pending_controls);
            let mut keep = VecDeque::new();
            let mut matched = Vec::new();
            while let Some((cid, msg)) = pending.pop_front() {
                if cid == resources.channel_id {
                    matched.push(msg);
                } else {
                    keep.push_back((cid, msg));
                }
            }
            *pending = keep;
            matched
        };
        for msg in &early_msgs {
            apply_client_control(&resources, msg);
        }
    }
    Ok(resources)
}

fn ipc_unavailable(msg: String) -> RpcError {
    RpcError::new(StatusCode::Unavailable, Origin::Transport)
        .with_message(format!("IPC transport unavailable: {msg}"))
}

/// With `max_borrowed_samples == 1` a held MESSAGE sample would block the
/// receive of the following STATUS frame on the same subscriber. Copy the
/// message payload into owned bytes before reading the next frame.
pub(crate) fn release_borrow_for_next_frame(
    msg: crate::message::Message,
    limit: usize,
) -> crate::message::Message {
    if limit <= 1 {
        let bytes = msg.into_payload().into_bytes();
        crate::message::Message::new(crate::message::OwnedPayload::Bytes(bytes))
    } else {
        msg
    }
}

fn apply_client_control(resources: &IpcClientResources, msg: &ControlMessage) {
    match ControlKind::from_u8(msg.kind) {
        Some(ControlKind::Credit) => {
            resources.req_credits.add(msg.reserved as usize);
        }
        Some(ControlKind::Fin) => {
            resources
                .ctl_state
                .remote_fin
                .store(true, Ordering::Release);
            resources.ctl_state.notify_waiters();
        }
        Some(ControlKind::Cancel) | Some(ControlKind::StopSending) => {
            resources.ctl_state.set_error(msg.error_code);
        }
        Some(ControlKind::Close) => {
            resources.ctl_state.set_peer_gone();
        }
        _ => {}
    }
}

async fn client_control_loop(core: Arc<ClientSlotCore>) {
    use iceoryx2::prelude::PortFactory as _;
    let mut seen_publisher = false;
    let control_start = tokio::time::Instant::now().checked_add(Duration::from_millis(500));
    let mut waiter = PollWaiter::new();
    let mut idle_backoff = Duration::from_micros(50);
    loop {
        if core.closed.load(Ordering::Acquire) {
            return;
        }
        match core.s2c_sub.receive() {
            Ok(Some(sample)) => {
                waiter.activity();
                idle_backoff = Duration::from_micros(50);
                let raw = match parse_raw_sample(sample, None, 64) {
                    Ok(raw) => raw,
                    Err(super::EnvelopeError::UnsupportedVersion(_)) => {
                        // Keep the upgraded resources Arc alive past the
                        // routing critical section: dropping the last Arc runs
                        // IpcClientResources::drop, which itself takes routing.
                        let control;
                        {
                            let _routing = lock(&core.routing);
                            control = {
                                let guard = lock(&core.current);
                                guard.as_ref().and_then(Weak::upgrade)
                            };
                            if let Some(control) = control.as_ref() {
                                control
                                    .ctl_state
                                    .set_error(crate::proto::reset_code::UNIMPLEMENTED);
                            } else {
                                let _ = core.early_error.compare_exchange(
                                    u64::MAX,
                                    u64::from(crate::proto::reset_code::UNIMPLEMENTED) + 1,
                                    Ordering::AcqRel,
                                    Ordering::Acquire,
                                );
                            }
                        }
                        drop(control);
                        core.closed.store(true, Ordering::Release);
                        core.notify.notify_waiters();
                        return;
                    }
                    Err(e) => {
                        tracing::debug!(target: "fh_rpc", error=%e, "invalid/stale IPC control envelope dropped");
                        continue;
                    }
                };
                if raw.kind != FrameKind::Control {
                    continue;
                }
                let channel_id = raw.channel_id;
                let msg = match parse_control_from_raw(raw) {
                    Ok(msg) => msg,
                    Err(_) => {
                        tracing::error!(target: "fh_rpc", "invalid IPC control message dropped");
                        continue;
                    }
                };
                let control = {
                    let _routing = lock(&core.routing);
                    let control = {
                        let guard = lock(&core.current);
                        guard.as_ref().and_then(Weak::upgrade)
                    };
                    let applied = match control.as_ref() {
                        Some(c) if c.channel_id == channel_id => {
                            apply_client_control(c, &msg);
                            true
                        }
                        _ => false,
                    };
                    if !applied {
                        // Early control sample (slot setup has not installed
                        // `current` yet) or stale mismatched channel; stash it
                        // boundedly instead of dropping FIN/CANCEL/CREDIT.
                        let mut pending = lock(&core.pending_controls);
                        if pending.len() >= 64 {
                            pending.pop_front();
                        }
                        pending.push_back((channel_id, msg));
                    }
                    control
                };
                // Drop the upgraded resources Arc only after `routing` has
                // been released: IpcClientResources::drop also takes routing.
                drop(control);
            }
            Ok(None) => {
                let pubs = core.s2c_factory.dynamic_config().number_of_publishers();
                if pubs > 0 {
                    seen_publisher = true;
                } else if seen_publisher
                    || control_start.is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    let control = {
                        let guard = lock(&core.current);
                        guard.as_ref().and_then(Weak::upgrade)
                    };
                    if let Some(control) = control {
                        control.ctl_state.set_peer_gone();
                    }
                }
                if lock(&core.current).is_some() {
                    waiter.wait().await;
                } else {
                    let notified = core.notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if core.closed.load(Ordering::Acquire) {
                        return;
                    }
                    if lock(&core.current).is_some() {
                        waiter.activity();
                        idle_backoff = Duration::from_micros(50);
                        continue;
                    }
                    tokio::select! {
                        _ = &mut notified => {
                            waiter.activity();
                            idle_backoff = Duration::from_micros(50);
                        }
                        _ = tokio::time::sleep(idle_backoff) => {
                            idle_backoff = (idle_backoff * 2).min(Duration::from_millis(256));
                        }
                    }
                }
            }
            Err(_) => {
                core.closed.store(true, Ordering::Release);
                let control = {
                    let guard = lock(&core.current);
                    guard.as_ref().and_then(Weak::upgrade)
                };
                if let Some(control) = control {
                    control.ctl_state.set_peer_gone();
                }
                return;
            }
        }
    }
}

/// Request direction writer over one IPC call channel.
pub(crate) struct IpcRequestWriter {
    pub(crate) resources: Arc<IpcClientResources>,
    pub(crate) state: Arc<CallState>,
    finished_send: bool,
}

impl IpcRequestWriter {
    pub(crate) fn new(resources: Arc<IpcClientResources>, state: Arc<CallState>) -> Self {
        IpcRequestWriter {
            resources,
            state,
            finished_send: false,
        }
    }

    async fn send_frame_bytes(&mut self, frame_bytes: &[u8]) -> Result<(), RpcError> {
        if self.finished_send {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        if self.state.is_finished() {
            return Err(RpcError::cancelled());
        }
        if let Some(ctl_code) = self.resources.ctl_state.error() {
            let err = RpcError::from_reset_code(ctl_code);
            self.resources.fail_and_cancel(ctl_code);
            self.state.finish_err(&err);
            return Err(err);
        }
        if let Err(err) = self.state.check_interrupt_raw() {
            let err = self.resources.mark_uncommitted(err);
            self.state.apply_interrupt(&err);
            return Err(err);
        }
        let permit = self.resources.acquire_req_credit(&self.state).await?;
        let pub_ = self.resources.req_pub();
        let cancel = || self.resources.send_cancelled();
        let send = send_stream_frame_bytes_with_cancel(
            pub_,
            self.resources.channel_id,
            frame_bytes,
            &cancel,
        );
        tokio::pin!(send);
        let interrupt = async {
            tokio::select! {
                biased;
                _ = self.resources.ctl_state.wait_error() => None,
                err = self.state.wait_interrupt_raw() => Some(err),
            }
        };
        tokio::pin!(interrupt);
        let outcome = tokio::select! {
            biased;
            r = &mut send => Ok(r),
            ctl = &mut interrupt => Err(ctl),
        };
        match outcome {
            Ok(Ok(())) => {
                permit.forget();
                self.resources.mark_request_committed();
                Ok(())
            }
            Ok(Err(e)) => Err(self.finish_send_failure(e)),
            Err(interrupt_err) => {
                if let Some(ctl_code) = self.resources.ctl_state.error() {
                    let err = RpcError::from_reset_code(ctl_code);
                    self.resources.fail_and_cancel(ctl_code);
                    self.state.finish_err(&err);
                    return Err(err);
                }
                if let Some(err) = interrupt_err {
                    let err = self.resources.mark_uncommitted(err);
                    self.state.apply_interrupt(&err);
                    return Err(err);
                }
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC control channel error");
                self.state.finish_err(&err);
                Err(err)
            }
        }
    }

    fn finish_send_failure(&self, e: super::IpcSendError) -> RpcError {
        if let Some(ctl_code) = self.resources.ctl_state.error() {
            let err = RpcError::from_reset_code(ctl_code);
            self.resources.fail_and_cancel(ctl_code);
            self.state.finish_err(&err);
            return err;
        }
        let ctl = self.resources.ctl_state();
        if ctl.is_remote_fin() {
            // Early response/rejection FIN: caller must observe the queued
            // terminal STATUS instead of failing with Unavailable.
            return RpcError::new(StatusCode::Cancelled, Origin::Transport)
                .with_message("IPC request direction closed by peer");
        }
        if ctl.is_peer_gone() {
            self.resources.mark_unusable();
            self.resources.invalidate_endpoint();
            let err = self.resources.mark_uncommitted(
                RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC peer disappeared"),
            );
            self.state.finish_err(&err);
            return err;
        }
        self.resources.fail_and_cancel(reset_code::INTERNAL);
        self.resources.invalidate_endpoint();
        let err = self.resources.mark_uncommitted(e.to_rpc());
        self.state.finish_err(&err);
        err
    }

    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        if self.finished_send {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        if self.state.is_finished() {
            return Err(RpcError::cancelled());
        }
        if let Some(ctl_code) = self.resources.ctl_state.error() {
            let err = RpcError::from_reset_code(ctl_code);
            self.resources.fail_and_cancel(ctl_code);
            self.state.finish_err(&err);
            return Err(err);
        }
        if let Err(err) = self.state.check_interrupt_raw() {
            let err = self.resources.mark_uncommitted(err);
            self.state.apply_interrupt(&err);
            return Err(err);
        }
        if payload.len() > self.resources.max_message_size() {
            self.resources
                .fail_and_cancel(reset_code::MESSAGE_TOO_LARGE);
            let err = self.resources.mark_uncommitted(
                RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                    .with_message("request message exceeds max_message_size"),
            );
            self.state.finish_err(&err);
            return Err(err);
        }
        if payload.len() > self.resources.sample_payload_limit() {
            self.resources
                .fail_and_cancel(reset_code::MESSAGE_TOO_LARGE);
            let err = self.resources.mark_uncommitted(
                RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                    .with_message("request message exceeds ipc.sample_payload_limit"),
            );
            self.state.finish_err(&err);
            return Err(err);
        }
        let permit = self.resources.acquire_req_credit(&self.state).await?;
        let pub_ = self.resources.req_pub();
        let traced_len = payload.len();
        let cancel = || self.resources.send_cancelled();
        let send = send_stream_frame_parts_with_cancel(
            pub_,
            self.resources.channel_id,
            FrameType::Message.as_u8(),
            0,
            &payload,
            &cancel,
        );
        tokio::pin!(send);
        let interrupt = async {
            tokio::select! {
                biased;
                _ = self.resources.ctl_state.wait_error() => None,
                err = self.state.wait_interrupt_raw() => Some(err),
            }
        };
        tokio::pin!(interrupt);
        let outcome = tokio::select! {
            biased;
            r = &mut send => Ok(r),
            ctl = &mut interrupt => Err(ctl),
        };
        match outcome {
            Ok(Ok(())) => {
                permit.forget();
                self.resources.mark_request_committed();
            }
            Ok(Err(e)) => return Err(self.finish_send_failure(e)),
            Err(interrupt_err) => {
                if let Some(ctl_code) = self.resources.ctl_state.error() {
                    let err = RpcError::from_reset_code(ctl_code);
                    self.resources.fail_and_cancel(ctl_code);
                    self.state.finish_err(&err);
                    return Err(err);
                }
                if let Some(err) = interrupt_err {
                    let err = self.resources.mark_uncommitted(err);
                    self.state.apply_interrupt(&err);
                    return Err(err);
                }
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("IPC control channel error");
                self.state.finish_err(&err);
                return Err(err);
            }
        }
        self.state.messages_sent.fetch_add(1, Ordering::Relaxed);
        trace::emit_request_encoded(&self.state.span, self.state.event_level, traced_len);
        Ok(())
    }

    pub(crate) async fn send_preamble_request(
        &mut self,
        mode: CallMode,
        call_id: u64,
        deadline: Option<tokio::time::Instant>,
        route: &str,
        trace_ctx: Option<crate::proto::TraceContext>,
    ) -> Result<(), RpcError> {
        let mut buf = [0u8; crate::proto::STREAM_FRAME_HEADER_LEN + crate::proto::MAX_PREAMBLE_LEN];
        let len = crate::proto::preamble::encode_request_frame_slice(
            &mut buf,
            mode,
            call_id,
            call::remaining_ms(deadline),
            route,
            trace_ctx.as_ref(),
        )
        .map_err(|e| call::proto_rpc(e).mark_pre_send())?;
        self.send_frame_bytes(&buf[..len]).await
    }

    pub(crate) async fn send_preencoded_frame(
        &mut self,
        frame_bytes: &[u8],
    ) -> Result<(), RpcError> {
        if self.finished_send {
            return Err(RpcError::local_message(
                StatusCode::InvalidArgument,
                "request direction already finished",
            ));
        }
        if self.state.is_finished() {
            return Err(RpcError::cancelled());
        }
        let payload_len = frame_bytes
            .len()
            .saturating_sub(crate::proto::STREAM_FRAME_HEADER_LEN);
        if payload_len > self.resources.sample_payload_limit() {
            let err = self.resources.mark_uncommitted(
                RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
                    .with_message("request frame exceeds ipc.sample_payload_limit"),
            );
            self.resources
                .fail_and_cancel(reset_code::MESSAGE_TOO_LARGE);
            self.state.finish_err(&err);
            return Err(err);
        }
        match self.send_frame_bytes(frame_bytes).await {
            Ok(()) => {}
            Err(e)
                if self.resources.ctl_state().is_remote_fin()
                    && e.code() == StatusCode::Cancelled
                    && !self.state.is_finished()
                    && self.state.check_interrupt_raw().is_ok() =>
            {
                // Early rejection: stop accepting request batches and let the
                // queued terminal STATUS surface on finish()/response read.
                return Ok(());
            }
            Err(e) => return Err(e),
        }
        self.state.messages_sent.fetch_add(1, Ordering::Relaxed);
        trace::emit_request_encoded(&self.state.span, self.state.event_level, payload_len);
        Ok(())
    }

    pub(crate) async fn finish_send(&mut self) -> Result<(), RpcError> {
        if self.finished_send {
            return Ok(());
        }
        if self.state.is_finished() {
            return Err(RpcError::cancelled());
        }
        if let Some(ctl_code) = self.resources.ctl_state.error() {
            let err = RpcError::from_reset_code(ctl_code);
            self.resources.fail_and_cancel(ctl_code);
            self.state.finish_err(&err);
            return Err(err);
        }
        if let Err(err) = self.state.check_interrupt_raw() {
            let err = self.resources.mark_uncommitted(err);
            self.state.apply_interrupt(&err);
            return Err(err);
        }
        // The peer already FINished our request direction (typically an early
        // rejection whose terminal STATUS is queued): there is nothing left to
        // send and retrying a control FIN must not hide the queued STATUS.
        if self.resources.ctl_state.is_remote_fin() {
            self.finished_send = true;
            return Ok(());
        }
        enum FinOutcome {
            Sent(Result<(), RpcError>),
            Control,
            Interrupt(RpcError),
        }
        let send = self.resources.send_control(ControlMessage::fin());
        tokio::pin!(send);
        let outcome = tokio::select! {
            biased;
            r = &mut send => FinOutcome::Sent(r),
            err = self.state.wait_interrupt_raw() => FinOutcome::Interrupt(err),
            _ = self.resources.ctl_state.wait_cancel_or_fin() => FinOutcome::Control,
        };
        let res: Result<(), RpcError> = match outcome {
            FinOutcome::Sent(r) => r,
            FinOutcome::Interrupt(err) => {
                if let Some(ctl_code) = self.resources.ctl_state.error() {
                    Err(RpcError::from_reset_code(ctl_code))
                } else {
                    let err = self.resources.mark_uncommitted(err);
                    self.state.apply_interrupt(&err);
                    Err(err)
                }
            }
            FinOutcome::Control => {
                if let Some(ctl_code) = self.resources.ctl_state.error() {
                    Err(RpcError::from_reset_code(ctl_code))
                } else if self.resources.ctl_state.is_remote_fin() {
                    // Early remote FIN observed while waiting to enqueue our
                    // FIN; the request direction is already closed peer-side.
                    self.finished_send = true;
                    return Ok(());
                } else {
                    Err(RpcError::new(StatusCode::Unavailable, Origin::Transport)
                        .with_message("IPC peer disappeared"))
                }
            }
        };
        match res {
            Ok(()) => {
                if let Some(ctl_code) = self.resources.ctl_state.error() {
                    let err = RpcError::from_reset_code(ctl_code);
                    self.resources.fail_and_cancel(ctl_code);
                    self.state.finish_err(&err);
                    return Err(err);
                }
                self.finished_send = true;
                Ok(())
            }
            Err(e) => {
                if let Some(ctl_code) = self.resources.ctl_state.error() {
                    let err = RpcError::from_reset_code(ctl_code);
                    self.resources.fail_and_cancel(ctl_code);
                    self.state.finish_err(&err);
                    return Err(err);
                }
                if self.resources.ctl_state.is_remote_fin()
                    && !self.state.is_finished()
                    && self.state.check_interrupt_raw().is_ok()
                {
                    self.finished_send = true;
                    return Ok(());
                }
                let code = crate::proto::reset_code_for_error(&e);
                let local_interrupt = matches!(
                    e.code(),
                    StatusCode::Cancelled | StatusCode::DeadlineExceeded
                ) && e.origin() == Origin::Transport
                    && self.state.is_finished();
                self.resources.fail_and_cancel(code);
                if e.origin() == Origin::Transport && !local_interrupt {
                    self.resources.invalidate_endpoint();
                }
                let e = self.resources.mark_uncommitted(e);
                self.state.finish_err(&e);
                Err(e)
            }
        }
    }
}

/// Response direction reader over one IPC call channel.
pub(crate) struct IpcResponseReader {
    pub(crate) resources: Arc<IpcClientResources>,
    pub(crate) state: Arc<CallState>,
    pub(crate) terminal: bool,
    pending_credit: u32,
}

impl IpcResponseReader {
    pub(crate) fn new(resources: Arc<IpcClientResources>, state: Arc<CallState>) -> Self {
        IpcResponseReader {
            resources,
            state,
            terminal: false,
            pending_credit: 0,
        }
    }

    pub(crate) fn state(&self) -> &Arc<CallState> {
        &self.state
    }

    async fn next_raw_frame(&mut self) -> Result<super::ReceivedFrame, RpcError> {
        let mut waiter = PollWaiter::new();
        let mut publisher_grace_start: Option<tokio::time::Instant> = None;
        let mut remote_fin_rechecked = false;
        loop {
            if self.state.is_finished() {
                // Local cancel/deadline/finish was latched on the call state;
                // surface it immediately instead of waiting for idle timeout.
                self.terminal = true;
                return Err(RpcError::cancelled());
            }
            if let Some(code) = self.resources.ctl_state().error() {
                let err = RpcError::from_reset_code(code);
                self.resources.fail_and_cancel(reset_code::CANCELLED);
                self.terminal = true;
                self.state.finish_err(&err);
                return Err(err);
            }
            if let Err(e) = self.state.check_interrupt() {
                self.terminal = true;
                return Err(e);
            }
            if self.resources.is_closed() {
                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                    .with_message("client is closed");
                self.resources.mark_unusable();
                self.terminal = true;
                self.state.finish_err(&err);
                return Err(err);
            }
            let received = match super::try_receive(self.resources.resp_sub()) {
                Ok(r) => r,
                Err(e) => {
                    self.resources.fail_and_cancel(reset_code::INTERNAL);
                    self.resources.invalidate_endpoint();
                    self.terminal = true;
                    self.state.finish_err(&e);
                    return Err(e);
                }
            };
            match received {
                Some(sample) => {
                    waiter.activity();
                    let raw = match parse_raw_sample(
                        sample,
                        Some(self.resources.channel_id),
                        self.resources.max_env_payload(),
                    ) {
                        Ok(r) => r,
                        Err(super::EnvelopeError::UnsupportedVersion(_)) => {
                            let err = RpcError::new(StatusCode::Unimplemented, Origin::Transport)
                                .with_message("unsupported IPC envelope version");
                            self.resources.fail_and_cancel(reset_code::UNIMPLEMENTED);
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                        Err(super::EnvelopeError::ChannelMismatch { .. }) => {
                            // Late response samples from an older call on a
                            // reused slot are stale; discard and keep waiting.
                            continue;
                        }
                        Err(e) => {
                            tracing::error!(target: "fh_rpc", error=%e, "invalid IPC response envelope");
                            let err = RpcError::local_message(
                                StatusCode::Internal,
                                format!("invalid IPC response envelope: {e}"),
                            );
                            self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                    };
                    // Batch response credit returns to avoid a control sample
                    // per unary response frame while still bounding streaming
                    // queues at half capacity.
                    self.pending_credit = self.pending_credit.saturating_add(1);
                    let threshold = ((self.resources.slot.core.queue_capacity / 2).max(1)) as u32;
                    if self.pending_credit >= threshold {
                        let credit = std::mem::take(&mut self.pending_credit);
                        self.resources.send_credit(credit);
                    }
                    let frame = match decode_stream_frame_from_raw(
                        raw,
                        &self.resources.limits(),
                        self.resources.sample_payload_limit(),
                        Some(Arc::clone(&self.resources.slot.core.borrow_count)),
                        Some(self.resources.max_borrowed_samples()),
                    ) {
                        Ok(f) => f,
                        Err(e) => {
                            let err = call::proto_rpc(e);
                            let code = if err.code() == StatusCode::ResourceExhausted {
                                reset_code::MESSAGE_TOO_LARGE
                            } else {
                                reset_code::PROTOCOL_ERROR
                            };
                            self.resources.fail_and_cancel(code);
                            self.terminal = true;
                            self.state.finish_err(&err);
                            return Err(err);
                        }
                    };
                    return Ok(frame);
                }
                None => {
                    // Flush sub-threshold response credit only after a short
                    // idle window so steady streaming keeps half-window batching
                    // while mismatched peer queue capacities cannot deadlock.
                    if self.pending_credit > 0 && waiter.elapsed() >= Duration::from_millis(1) {
                        let credit = std::mem::take(&mut self.pending_credit);
                        self.resources.send_credit(credit);
                    }
                    if self.resources.ctl_state().is_remote_fin() {
                        // Control FIN and data samples travel on independent IPC
                        // channels; FIN may be observed in the window between a
                        // failed receive and the response frame being published.
                        // Re-check the data queue once before treating FIN as a
                        // stream end without STATUS.
                        if !remote_fin_rechecked {
                            remote_fin_rechecked = true;
                            tokio::task::yield_now().await;
                            continue;
                        }
                        let err = RpcError::new(StatusCode::Cancelled, Origin::Transport)
                            .with_message("response stream ended without STATUS");
                        self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                    if self.resources.ctl_state().is_peer_gone() {
                        let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                            .with_message("IPC peer disappeared");
                        self.resources.mark_unusable();
                        self.resources.invalidate_endpoint();
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                    {
                        use iceoryx2::prelude::PortFactory as _;
                        let pubs = self
                            .resources
                            .resp_factory()
                            .dynamic_config()
                            .number_of_publishers();
                        if pubs > 0 {
                            self.resources
                                .resp_seen_publisher
                                .store(true, Ordering::Release);
                        } else {
                            let vanished =
                                self.resources.resp_seen_publisher.load(Ordering::Acquire)
                                    || publisher_grace_start
                                        .get_or_insert_with(tokio::time::Instant::now)
                                        .elapsed()
                                        >= Duration::from_millis(500);
                            if vanished {
                                self.resources.mark_unusable();
                                self.resources.invalidate_endpoint();
                                let err = RpcError::new(StatusCode::Unavailable, Origin::Transport)
                                    .with_message("IPC peer disappeared");
                                self.terminal = true;
                                self.state.finish_err(&err);
                                return Err(err);
                            }
                        }
                    }
                    waiter.wait().await;
                }
            }
        }
    }

    pub(crate) async fn read_response_preamble(
        &mut self,
        expected_mode: CallMode,
        expected_call_id: u64,
    ) -> Result<(), RpcError> {
        let frame = match self.next_raw_frame().await {
            Ok(f) => f,
            Err(e) => return Err(e),
        };
        match frame.ty {
            t if t == FrameType::Preamble.as_u8() => {
                let pre = match Preamble::decode(frame.payload.as_slice()) {
                    Ok(p) => p,
                    Err(e) => {
                        let err = call::proto_rpc(e);
                        self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                };
                if pre.proto_version != PROTOCOL_VERSION || pre.call_mode().is_none() {
                    let err = RpcError::new(StatusCode::Unimplemented, Origin::Transport)
                        .with_message("invalid IPC response preamble version/mode");
                    self.resources.fail_and_cancel(reset_code::UNIMPLEMENTED);
                    self.terminal = true;
                    self.state.finish_err(&err);
                    return Err(err);
                }
                if pre.method_name.is_some()
                    || pre.call_mode() != Some(expected_mode)
                    || pre.call_id != expected_call_id
                {
                    let err = RpcError::local_message(
                        StatusCode::Internal,
                        "invalid IPC response preamble",
                    );
                    self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                    self.terminal = true;
                    self.state.finish_err(&err);
                    return Err(err);
                }
                Ok(())
            }
            t if t == FrameType::Status.as_u8() => {
                let status = match Status::decode(
                    frame.payload.as_slice(),
                    self.resources.max_status_detail_size(),
                ) {
                    Ok(s) => s,
                    Err(e) => {
                        let err = call::proto_rpc(e);
                        self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                        self.terminal = true;
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                };
                let err = if status.code == StatusCode::Ok {
                    RpcError::local_message(
                        StatusCode::Internal,
                        "response ended with OK before any message",
                    )
                } else {
                    call::status_to_error(status)
                };
                self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                self.terminal = true;
                self.state.finish_err(&err);
                Err(err)
            }
            _ => {
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected frame before response preamble",
                );
                self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                self.terminal = true;
                self.state.finish_err(&err);
                Err(err)
            }
        }
    }

    pub(crate) async fn next_message(&mut self) -> Result<Option<Message>, RpcError> {
        if self.terminal {
            return Ok(None);
        }
        let frame = match self.next_raw_frame().await {
            Ok(f) => f,
            Err(e) => return Err(e),
        };
        match frame.ty {
            t if t == FrameType::Message.as_u8() => {
                self.state.messages_received.fetch_add(1, Ordering::Relaxed);
                trace::emit_response_decoded(
                    &self.state.span,
                    self.state.event_level,
                    frame.payload.len(),
                );
                Ok(Some(Message::new(frame.payload)))
            }
            t if t == FrameType::Status.as_u8() => {
                self.terminal = true;
                let status = match Status::decode(
                    frame.payload.as_slice(),
                    self.resources.max_status_detail_size(),
                ) {
                    Ok(s) => s,
                    Err(e) => {
                        let err = call::proto_rpc(e);
                        self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                        self.state.finish_err(&err);
                        return Err(err);
                    }
                };
                // Drop the STATUS sample before probing for trailing frames.
                // Otherwise a full borrow budget would make the probe fail
                // spuriously (and previously look like "no trailing frame").
                drop(frame);
                self.resources
                    .slot
                    .core
                    .status_terminated
                    .store(true, Ordering::Release);
                // Any queued frame after the terminal STATUS is a protocol
                // violation; any inability to verify (receive error) is also
                // treated as unsafe rather than silently accepting success.
                let trailing = match super::try_receive(self.resources.resp_sub()) {
                    Ok(Some(sample)) => {
                        drop(sample);
                        true
                    }
                    Ok(None) => false,
                    Err(_) => true,
                };
                if trailing {
                    let err = RpcError::local_message(
                        StatusCode::Internal,
                        "trailing response frame after STATUS",
                    );
                    self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                    self.state.finish_err(&err);
                    return Err(err);
                }
                if status.code == StatusCode::Ok {
                    Ok(None)
                } else {
                    let err = call::status_to_error(status);
                    self.resources.mark_unusable();
                    self.state.finish_err(&err);
                    Err(err)
                }
            }
            _ => {
                self.terminal = true;
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected frame type in response stream",
                );
                self.resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                self.state.finish_err(&err);
                Err(err)
            }
        }
    }

    pub(crate) fn cancel(&self) {
        self.state.cancel_now(reset_code::CANCELLED);
        self.state.finish_err(&crate::error::RpcError::cancelled());
    }
}

pub(crate) struct IpcClientStream {
    pub(crate) writer: IpcRequestWriter,
    pub(crate) reader: IpcResponseReader,
    pub(crate) state: Arc<CallState>,
}

impl IpcClientStream {
    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        match self.writer.send_message(payload).await {
            Err(e)
                if self.writer.resources.ctl_state().is_remote_fin()
                    && e.code() == StatusCode::Cancelled
                    && !self.writer.state.is_finished()
                    && self.writer.state.check_interrupt_raw().is_ok() =>
            {
                // The server finished early and stopped accepting request
                // data; its terminal STATUS is surfaced by finish().
                let _ = e;
                Ok(())
            }
            other => other,
        }
    }

    pub(crate) async fn finish_in_place(&mut self) -> Result<Message, RpcError> {
        self.writer.finish_send().await?;
        let first = self.reader.next_message().await?;
        let msg = match first {
            Some(m) => m,
            None => {
                let err = RpcError::local_message(StatusCode::Internal, "response missing message");
                self.reader
                    .resources
                    .fail_and_cancel(reset_code::PROTOCOL_ERROR);
                self.state.finish_err(&err);
                return Err(err);
            }
        };
        let limit = self.reader.resources.max_borrowed_samples();
        let msg = release_borrow_for_next_frame(msg, limit);
        match self.reader.next_message().await {
            Ok(None) => Ok(msg),
            Ok(Some(_)) => {
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected extra response message",
                );
                self.reader
                    .resources
                    .fail_and_cancel(reset_code::PROTOCOL_ERROR);
                self.state.finish_err(&err);
                Err(err)
            }
            Err(e) => Err(e),
        }
    }

    pub(crate) fn cancel(&self) {
        self.state.cancel_now(reset_code::CANCELLED);
        self.state.finish_err(&crate::error::RpcError::cancelled());
    }
}

pub(crate) struct IpcBidi {
    pub(crate) writer: IpcRequestWriter,
    pub(crate) reader: IpcResponseReader,
    pub(crate) state: Arc<CallState>,
}

impl IpcBidi {
    pub(crate) async fn send_message(&mut self, payload: Bytes) -> Result<(), RpcError> {
        match self.writer.send_message(payload).await {
            Err(e)
                if self.writer.resources.ctl_state().is_remote_fin()
                    && e.code() == StatusCode::Cancelled
                    && !self.writer.state.is_finished()
                    && self.writer.state.check_interrupt_raw().is_ok() =>
            {
                let _ = e;
                Ok(())
            }
            other => other,
        }
    }

    pub(crate) async fn finish_send(&mut self) -> Result<(), RpcError> {
        self.writer.finish_send().await
    }

    pub(crate) async fn next_message(&mut self) -> Result<Option<Message>, RpcError> {
        self.reader.next_message().await
    }

    pub(crate) fn cancel(&self) {
        self.state.cancel_now(reset_code::CANCELLED);
        self.state.finish_err(&crate::error::RpcError::cancelled());
    }
}

fn attach_channel(state: &Arc<CallState>, resources: &Arc<IpcClientResources>) {
    state.set_cancel(call::CancelAction::ipc(Arc::clone(resources)));
}

fn make_state_and_options(
    inner: &Arc<ClientInner>,
    route: &str,
    mode: CallMode,
    call_id: u64,
    opts: &CallOptions,
    suppress_span: bool,
) -> (
    Arc<CallState>,
    Option<crate::proto::TraceContext>,
    CallOptionsLike,
) {
    let opt = call::options_like(inner, opts);
    let (state, trace_ctx) = call::make_client_state(
        inner,
        route,
        mode,
        call_id,
        TransportKind::Ipc,
        &opt,
        suppress_span,
    );
    state.set_max_message_size(inner.config.max_message_size);
    (state, trace_ctx, opt)
}

fn ipc_runtime(inner: &Arc<ClientInner>) -> Result<Arc<IpcClientRuntime>, RpcError> {
    inner
        .ipc
        .clone()
        .ok_or_else(|| ipc_unavailable("IPC runtime is not initialized".into()))
}

pub(crate) async fn client_unary(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    route: &str,
    req: Vec<u8>,
    opts: CallOptions,
    suppress_span: bool,
) -> Result<(Message, Arc<CallState>), RpcError> {
    let call_id = inner.next_call_id();
    let (state, trace_ctx, opt) =
        make_state_and_options(inner, route, CallMode::Unary, call_id, &opts, suppress_span);
    if req.len() > inner.config.max_message_size {
        let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("request message exceeds max_message_size")
            .mark_pre_send();
        state.finish_err(&err);
        return Err(err);
    }
    trace::emit_request_encoded(&state.span, state.event_level, req.len());
    let runtime = ipc_runtime(inner).map_err(|e| e.mark_pre_send())?;
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let resources = call::interruptible(
        &state,
        setup_channel(&runtime, &inner.config, entry, call_id, limits),
    )
    .await
    .map_err(|e| {
        let marked = e.mark_pre_send();
        state.finish_err(&marked);
        marked
    })?;
    attach_channel(&state, &resources);
    let mut writer = IpcRequestWriter::new(Arc::clone(&resources), Arc::clone(&state));
    let send_res = async {
        writer
            .send_preamble_request(CallMode::Unary, call_id, opt.deadline, route, trace_ctx)
            .await?;
        writer.send_message(Bytes::from(req)).await?;
        writer.finish_send().await?;
        Ok::<(), RpcError>(())
    }
    .await;
    if let Err(e) = send_res {
        // An early server response/rejection may FIN/stop the request side
        // while its terminal STATUS is already queued. Continue to the
        // response reader in that case so the real status is surfaced,
        // unless the failure was a local cancel/deadline.
        if !resources.ctl_state().is_remote_fin() || state.is_finished() {
            state.finish_err(&e);
            return Err(e);
        }
    }
    let mut reader = IpcResponseReader::new(Arc::clone(&resources), Arc::clone(&state));
    let result = async {
        let first = reader.next_message().await?;
        let msg = match first {
            Some(m) => m,
            None => {
                let err = RpcError::local_message(StatusCode::Internal, "response missing message");
                resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                state.finish_err(&err);
                return Err(err);
            }
        };
        let msg = release_borrow_for_next_frame(msg, resources.max_borrowed_samples());
        match reader.next_message().await {
            Ok(None) => Ok(msg),
            Ok(Some(_)) => {
                let err = RpcError::local_message(
                    StatusCode::Internal,
                    "unexpected extra response message",
                );
                resources.fail_and_cancel(reset_code::PROTOCOL_ERROR);
                state.finish_err(&err);
                Err(err)
            }
            Err(e) => Err(e),
        }
    }
    .await;
    match result {
        Ok(msg) => Ok((msg, Arc::clone(&state))),
        Err(e) => {
            state.finish_err(&e);
            Err(e)
        }
    }
}

pub(crate) async fn client_server_stream(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    req: Vec<u8>,
    opts: CallOptions,
) -> Result<RawResponseStream, RpcError> {
    let call_id = inner.next_call_id();
    let (state, trace_ctx, opt) =
        make_state_and_options(inner, route, CallMode::ServerStream, call_id, &opts, false);
    state.set_stream_outcome(
        Arc::clone(inner),
        Arc::clone(entry),
        TransportKind::Ipc,
        pick_token,
    );
    if req.len() > inner.config.max_message_size {
        let err = RpcError::new(StatusCode::ResourceExhausted, Origin::Local)
            .with_message("request message exceeds max_message_size")
            .mark_pre_send();
        state.finish_err(&err);
        return Err(err);
    }
    let runtime = ipc_runtime(inner).map_err(|e| e.mark_pre_send())?;
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let resources = call::interruptible(
        &state,
        setup_channel(&runtime, &inner.config, entry, call_id, limits),
    )
    .await
    .map_err(|e| {
        let marked = e.mark_pre_send();
        state.finish_err(&marked);
        marked
    })?;
    attach_channel(&state, &resources);
    let mut writer = IpcRequestWriter::new(Arc::clone(&resources), Arc::clone(&state));
    let send_res = async {
        writer
            .send_preamble_request(
                CallMode::ServerStream,
                call_id,
                opt.deadline,
                route,
                trace_ctx,
            )
            .await?;
        writer.send_message(Bytes::from(req)).await?;
        writer.finish_send().await?;
        Ok::<(), RpcError>(())
    }
    .await;
    if let Err(e) = send_res {
        // A rejection/early error may FIN the request direction while its
        // STATUS is already queued; continue to the response reader so the
        // real remote status is surfaced instead of a local Cancelled.
        if !resources.ctl_state().is_remote_fin() || state.is_finished() {
            state.finish_err(&e);
            return Err(e);
        }
    }
    let mut reader = IpcResponseReader::new(Arc::clone(&resources), Arc::clone(&state));
    if let Err(e) = reader
        .read_response_preamble(CallMode::ServerStream, call_id)
        .await
    {
        state.finish_err(&e);
        return Err(e);
    }
    Ok(RawResponseStream::Ipc(reader))
}

async fn start_ipc_streaming(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    mode: CallMode,
    opts: CallOptions,
) -> Result<(IpcRequestWriter, IpcResponseReader, Arc<CallState>), RpcError> {
    let call_id = inner.next_call_id();
    let (state, trace_ctx, opt) = make_state_and_options(inner, route, mode, call_id, &opts, false);
    state.set_stream_outcome(
        Arc::clone(inner),
        Arc::clone(entry),
        TransportKind::Ipc,
        pick_token,
    );
    let runtime = ipc_runtime(inner).map_err(|e| e.mark_pre_send())?;
    let limits = FrameLimits::new(
        inner.config.max_message_size,
        inner.config.max_status_detail_size,
    );
    let resources = call::interruptible(
        &state,
        setup_channel(&runtime, &inner.config, entry, call_id, limits),
    )
    .await
    .map_err(|e| {
        let marked = e.mark_pre_send();
        state.finish_err(&marked);
        marked
    })?;
    attach_channel(&state, &resources);
    let mut writer = IpcRequestWriter::new(Arc::clone(&resources), Arc::clone(&state));
    if let Err(e) = writer
        .send_preamble_request(mode, call_id, opt.deadline, route, trace_ctx)
        .await
    {
        // Early rejection/rejection FIN may arrive before the preamble is
        // accepted while the terminal STATUS is already queued.
        if !resources.ctl_state().is_remote_fin() || state.is_finished() {
            state.finish_err(&e);
            return Err(e);
        }
    }
    let mut reader = IpcResponseReader::new(Arc::clone(&resources), Arc::clone(&state));
    if let Err(e) = reader.read_response_preamble(mode, call_id).await {
        state.finish_err(&e);
        return Err(e);
    }
    Ok((writer, reader, state))
}

pub(crate) async fn client_client_stream(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    opts: CallOptions,
) -> Result<RawClientStreamCall, RpcError> {
    let (writer, reader, state) = start_ipc_streaming(
        inner,
        entry,
        pick_token,
        route,
        CallMode::ClientStream,
        opts,
    )
    .await?;
    let stream = IpcClientStream {
        writer,
        reader,
        state,
    };
    Ok(call::raw_client_stream_from_ipc(stream))
}

pub(crate) async fn client_bidi(
    inner: &Arc<ClientInner>,
    entry: &Arc<EndpointEntry>,
    pick_token: u64,
    route: &str,
    opts: CallOptions,
) -> Result<RawBidiCall, RpcError> {
    let (writer, reader, state) =
        start_ipc_streaming(inner, entry, pick_token, route, CallMode::Bidi, opts).await?;
    let bidi = IpcBidi {
        writer,
        reader,
        state,
    };
    Ok(call::raw_bidi_from_ipc(bidi))
}

#[cfg(all(test, feature = "ipc"))]
mod tests {
    use std::any::Any;
    use std::future::Future;
    use std::io::{BufRead, BufReader};
    use std::pin::Pin;
    use std::process::{Command, Stdio};
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::time::Duration;

    use crate::proto::CallMode;
    use crate::server::ServerCall;
    use crate::{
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
            .args([
                "--exact",
                "transport::ipc::client::tests::ipc_child_server_process",
                "--nocapture",
            ])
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
        let cfg = ClientConfig {
            transport_mode: TransportMode::Ipc,
            resolver,
            connect_timeout: Duration::from_millis(800),
            ..Default::default()
        };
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

        let _ = child.kill();
        let _ = child.wait();
        // Advance the deterministic per-runtime clock past the idle cleanup
        // threshold without sleeping on wall-clock time.
        super::TEST_CLOCK_OFFSET_NS.fetch_add(1_000_000_000, std::sync::atomic::Ordering::Relaxed);
        let err = tokio::time::timeout(
            Duration::from_secs(8),
            handle.call_unary_bytes(
                "ChildProbe/ping",
                req,
                CallOptions::deadline(Duration::from_secs(5)),
            ),
        )
        .await
        .expect("call after peer crash hung")
        .expect_err("call must fail after server process exit");
        assert_eq!(err.code(), StatusCode::Unavailable);
        client.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cleared_endpoint_pool_does_not_reinsert_inflight_returned_slot() {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ns = format!("unit_clear_pool_{}_{}", std::process::id(), seq);
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        let server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .unwrap();
        let addr = server.local_addr();
        let mut cfg = ClientConfig {
            transport_mode: TransportMode::Ipc,
            ..Default::default()
        };
        cfg.ipc.namespace = ns;
        let runtime = Arc::new(super::IpcClientRuntime::new(&cfg.ipc).unwrap());
        let entry = Arc::new(crate::client::EndpointEntry::with_transport(
            addr,
            crate::transport::TransportKind::Ipc,
        ));
        let resources = tokio::time::timeout(
            Duration::from_secs(5),
            super::setup_channel(
                &runtime,
                &cfg,
                &entry,
                1,
                crate::proto::FrameLimits::default(),
            ),
        )
        .await
        .expect("setup_channel timed out")
        .expect("setup_channel failed");
        let endpoint = (addr.ip().to_canonical(), addr.port());
        runtime.clear_endpoint_pool(endpoint);
        assert!(runtime.slots.lock().unwrap().get(&endpoint).is_none());
        // Dropping the in-flight resources must not recreate the cleared pool
        // entry (old generation slot is discarded).
        drop(resources);
        assert!(runtime.slots.lock().unwrap().get(&endpoint).is_none());
        runtime.close_all();
        server.shutdown().await;
    }
}
