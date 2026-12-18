//! Configuration structures and validation (DESIGN 8.1).

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::client::{LoadBalancer, Resolver, RoundRobin, StaticResolver};
use crate::error::{RpcError, StatusCode};
use crate::proto::STATUS_FIXED_OVERHEAD;
use crate::proto::{DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_MAX_STATUS_DETAIL_SIZE};

/// Minimum stream receive window (1 KiB).
pub const MIN_STREAM_WINDOW: u32 = 1024;
/// Maximum stream receive window (1 GiB).
pub const MAX_STREAM_WINDOW: u32 = 1024 * 1024 * 1024;
/// Minimum connection receive window (64 KiB) without compression. When
/// optional TCP payload compression is enabled, `check_mux` additionally
/// requires `conn_recv_window >= 2 * stream_recv_window + decoder workspace`
/// (48 KiB for gzip; the runtime streaming workspace formula including
/// unknown-size frames for zstd).
pub const MIN_CONN_WINDOW: u32 = 64 * 1024;
/// Maximum mux frame payload configuration / receive hard cap (64 KiB).
pub const MAX_MUX_PAYLOAD: u32 = 64 * 1024;
/// Upper bound for configured durations that feed Tokio/Instant deadlines, so
/// `Instant::checked_add` cannot overflow and silently disable timeouts.
pub const MAX_CONFIG_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

/// Event verbosity level for framework-emitted tracing events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum EventLevel {
    Off,
    Error,
    #[default]
    Info,
    Debug,
}

/// TCP socket options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpConfig {
    pub no_delay: bool,
    pub send_buffer_size: Option<usize>,
    pub recv_buffer_size: Option<usize>,
    pub backlog: u32,
}

impl Default for TcpConfig {
    fn default() -> Self {
        TcpConfig {
            no_delay: true,
            send_buffer_size: None,
            recv_buffer_size: None,
            backlog: 128,
        }
    }
}

/// Multiplexing parameters (TCP-specific).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MuxConfig {
    pub stream_recv_window: u32,
    pub conn_recv_window: u32,
    pub max_incoming_streams: u32,
    pub max_mux_frame_payload: u32,
    pub keepalive_interval: Option<Duration>,
    pub keepalive_timeout: Duration,
    pub write_timeout: Option<Duration>,
    /// Optional gzip/zstd payload compression negotiated in the TCP preface.
    pub compression: CompressionConfig,
}

/// Transport selection mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransportMode {
    #[default]
    Auto,
    Tcp,
    Ipc,
}

/// iceoryx2 IPC transport parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IpcConfig {
    pub enabled: bool,
    pub namespace: String,
    pub max_concurrent_channels: usize,
    /// Maximum concurrent client inbox publishers (bounded discovery
    /// connection table; default 32 keeps idle heap under 200 KiB).
    pub max_inbox_publishers: usize,
    pub channel_queue_capacity: usize,
    /// Maximum concurrently borrowed shared-memory samples per channel
    /// subscriber (bounds active slot memory; default 16).
    pub max_borrowed_samples: usize,
    pub channel_idle_timeout: Duration,
    pub sample_payload_limit: usize,
    pub require_ipc: bool,
}

impl Default for IpcConfig {
    fn default() -> Self {
        IpcConfig {
            enabled: true,
            namespace: "fh_rpc".into(),
            max_concurrent_channels: 256,
            max_inbox_publishers: 32,
            channel_queue_capacity: 64,
            max_borrowed_samples: 16,
            channel_idle_timeout: Duration::from_secs(30),
            sample_payload_limit: DEFAULT_MAX_MESSAGE_SIZE,
            require_ipc: false,
        }
    }
}

/// Token-bucket rate limiter configuration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateLimit {
    /// Sustained refill rate in requests per second.
    pub rate_per_second: u32,
    /// Bucket capacity (burst). Defaults to 2x rate.
    pub burst: u32,
}

impl RateLimit {
    pub fn new(rate_per_second: u32) -> Self {
        RateLimit {
            rate_per_second,
            burst: rate_per_second.saturating_mul(2),
        }
    }

    pub fn with_burst(rate_per_second: u32, burst: u32) -> Self {
        RateLimit {
            rate_per_second,
            burst,
        }
    }
}

/// Reconnect backoff parameters.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BackoffConfig {
    pub base: Duration,
    pub max: Duration,
    pub jitter: f64,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        BackoffConfig {
            base: Duration::from_millis(100),
            max: Duration::from_secs(10),
            jitter: 0.2,
        }
    }
}

impl BackoffConfig {
    /// Compute delay for a 1-based attempt number with additive jitter.
    ///
    /// `unit_jitter` is in `[-1.0, 1.0]` and is clamped before scaling by
    /// `jitter`; deterministic callers (tests) can pass an explicit value.
    pub fn delay_with_jitter(&self, attempt: u32, unit_jitter: f64) -> Duration {
        let shift = attempt.saturating_sub(1).min(31);
        let base_ms = self.base.as_secs_f64() * 1000.0;
        let max_ms = self.max.as_secs_f64() * 1000.0;
        let scaled = base_ms * 2f64.powi(shift as i32);
        let capped = scaled.min(max_ms).max(0.0);
        let j = self.jitter.clamp(0.0, 1.0) * unit_jitter.clamp(-1.0, 1.0);
        let adjusted = (capped * (1.0 + j)).max(0.0);
        Duration::try_from_secs_f64(adjusted / 1000.0).unwrap_or(Duration::MAX)
    }

    /// Compute delay using an RNG sample in `[0, 1)` for symmetric jitter.
    pub fn delay(&self, attempt: u32, sample01: f64) -> Duration {
        let unit = sample01.clamp(0.0, 1.0) * 2.0 - 1.0;
        self.delay_with_jitter(attempt, unit)
    }
}

/// Call-level retry policy for unary idempotent calls (DESIGN 10.5).
#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    /// Total attempts including the initial attempt (>= 1).
    pub max_attempts: u32,
    /// Base exponential backoff before the first retry.
    pub initial_backoff: Duration,
    /// Upper bound for exponential backoff.
    pub max_backoff: Duration,
    /// Symmetric jitter ratio in [0, 1].
    pub jitter: f64,
    /// Status codes eligible for `RetryPolicy` retry. Policy retries only
    /// apply to idempotent unary calls; non-idempotent calls never use the
    /// policy, though `wait_for_ready` may still retry a pre-send
    /// `Unavailable` where the request never left the client.
    pub retryable_codes: Vec<StatusCode>,
    /// Optional total wall-clock budget across all attempts.
    pub total_budget: Option<Duration>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
            jitter: 0.2,
            retryable_codes: vec![
                StatusCode::Unavailable,
                StatusCode::ResourceExhausted,
                StatusCode::Aborted,
            ],
            total_budget: None,
        }
    }
}

impl RetryPolicy {
    pub fn new(max_attempts: u32) -> Self {
        RetryPolicy {
            max_attempts,
            ..RetryPolicy::default()
        }
    }

    pub fn with_initial_backoff(mut self, d: Duration) -> Self {
        self.initial_backoff = d;
        self
    }

    pub fn with_max_backoff(mut self, d: Duration) -> Self {
        self.max_backoff = d;
        self
    }

    pub fn with_jitter(mut self, jitter: f64) -> Self {
        self.jitter = jitter;
        self
    }

    pub fn with_retryable_codes(mut self, codes: Vec<StatusCode>) -> Self {
        self.retryable_codes = codes;
        self
    }

    pub fn with_total_budget(mut self, budget: Duration) -> Self {
        self.total_budget = Some(budget);
        self
    }

    pub fn should_retry(&self, err: &RpcError) -> bool {
        self.retryable_codes.contains(&err.code())
    }

    /// Exponential backoff with symmetric jitter for retry index 0,1,...
    pub fn backoff(&self, retry_index: u32, sample01: f64) -> Duration {
        let shift = retry_index.min(31);
        let base_ms = self.initial_backoff.as_secs_f64() * 1000.0;
        let max_ms = self.max_backoff.as_secs_f64() * 1000.0;
        let scaled = (base_ms * 2f64.powi(shift as i32)).min(max_ms).max(0.0);
        let unit = sample01.clamp(0.0, 1.0) * 2.0 - 1.0;
        let j = self.jitter.clamp(0.0, 1.0) * unit;
        let adjusted = (scaled * (1.0 + j)).max(0.0);
        Duration::try_from_secs_f64(adjusted / 1000.0).unwrap_or(Duration::MAX)
    }
}

/// Compression algorithm for optional TCP message/status payload compression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompressionAlgorithm {
    #[default]
    Gzip,
    Zstd,
}

impl CompressionAlgorithm {
    pub const fn as_str(self) -> &'static str {
        match self {
            CompressionAlgorithm::Gzip => "gzip",
            CompressionAlgorithm::Zstd => "zstd",
        }
    }

    pub const fn feature_enabled(self) -> bool {
        match self {
            CompressionAlgorithm::Gzip => cfg!(feature = "compression-gzip"),
            CompressionAlgorithm::Zstd => cfg!(feature = "compression-zstd"),
        }
    }
}

/// Optional compression configuration (default disabled; TCP mux only).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionConfig {
    pub enabled: bool,
    pub algorithm: CompressionAlgorithm,
    /// Payloads smaller than this many bytes are sent uncompressed.
    pub threshold: usize,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        CompressionConfig {
            enabled: false,
            algorithm: CompressionAlgorithm::Gzip,
            threshold: 1024,
        }
    }
}

/// Active health-check configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthCheckConfig {
    pub interval: Duration,
    pub timeout: Duration,
    pub unhealthy_threshold: u32,
    pub healthy_threshold: u32,
}

impl Default for HealthCheckConfig {
    fn default() -> Self {
        HealthCheckConfig {
            interval: Duration::from_secs(5),
            timeout: Duration::from_secs(1),
            unhealthy_threshold: 2,
            healthy_threshold: 1,
        }
    }
}

/// Server endpoint configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerConfig {
    pub tcp: TcpConfig,
    pub mux: MuxConfig,
    pub ipc: IpcConfig,
    pub max_concurrent_calls: usize,
    pub max_concurrent_streams_per_conn: usize,
    pub rate_limit: Option<RateLimit>,
    pub max_message_size: usize,
    pub max_status_detail_size: usize,
    pub event_level: EventLevel,
    pub graceful_timeout: Duration,
    pub accept_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            tcp: TcpConfig::default(),
            mux: MuxConfig::default(),
            ipc: IpcConfig::default(),
            max_concurrent_calls: 1024,
            max_concurrent_streams_per_conn: 256,
            rate_limit: None,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            max_status_detail_size: DEFAULT_MAX_STATUS_DETAIL_SIZE,
            event_level: EventLevel::Info,
            graceful_timeout: Duration::from_secs(5),
            accept_timeout: Duration::from_secs(5),
        }
    }
}

/// Client endpoint configuration.
#[derive(Clone)]
pub struct ClientConfig {
    pub transport_mode: TransportMode,
    pub allow_ipc_fallback_to_tcp: bool,
    pub local_ips: Option<Vec<IpAddr>>,
    pub tcp: TcpConfig,
    pub mux: MuxConfig,
    pub ipc: IpcConfig,
    pub max_message_size: usize,
    pub max_status_detail_size: usize,
    pub connect_timeout: Duration,
    pub default_deadline: Option<Duration>,
    pub backoff: BackoffConfig,
    pub resolver: Arc<dyn Resolver>,
    pub load_balancer: Arc<dyn LoadBalancer>,
    pub passive_unhealthy_threshold: u32,
    pub health_check: Option<HealthCheckConfig>,
    pub fallback_to_all_endpoints: bool,
    pub propagate_trace_context: bool,
    pub event_level: EventLevel,
    /// Optional call-level retry policy for unary idempotent calls.
    pub retry: Option<RetryPolicy>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig {
            transport_mode: TransportMode::Auto,
            allow_ipc_fallback_to_tcp: true,
            local_ips: None,
            tcp: TcpConfig::default(),
            mux: MuxConfig::default(),
            ipc: IpcConfig::default(),
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            max_status_detail_size: DEFAULT_MAX_STATUS_DETAIL_SIZE,
            connect_timeout: Duration::from_secs(5),
            default_deadline: None,
            backoff: BackoffConfig::default(),
            resolver: Arc::new(StaticResolver::new()),
            load_balancer: Arc::new(RoundRobin::new()),
            passive_unhealthy_threshold: 3,
            health_check: None,
            fallback_to_all_endpoints: true,
            propagate_trace_context: true,
            event_level: EventLevel::Info,
            retry: None,
        }
    }
}

impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig")
            .field("transport_mode", &self.transport_mode)
            .field("allow_ipc_fallback_to_tcp", &self.allow_ipc_fallback_to_tcp)
            .field("local_ips", &self.local_ips)
            .field("max_message_size", &self.max_message_size)
            .field("max_status_detail_size", &self.max_status_detail_size)
            .field("connect_timeout", &self.connect_timeout)
            .field("default_deadline", &self.default_deadline)
            .finish_non_exhaustive()
    }
}

impl ClientConfig {
    pub fn with_tcp(mut self, f: impl FnOnce(&mut TcpConfig)) -> Self {
        f(&mut self.tcp);
        self
    }

    pub fn with_mux(mut self, f: impl FnOnce(&mut MuxConfig)) -> Self {
        f(&mut self.mux);
        self
    }

    pub fn with_ipc(mut self, f: impl FnOnce(&mut IpcConfig)) -> Self {
        f(&mut self.ipc);
        self
    }

    pub fn with_resolver(mut self, resolver: Arc<dyn Resolver>) -> Self {
        self.resolver = resolver;
        self
    }

    pub fn with_load_balancer(mut self, lb: Arc<dyn LoadBalancer>) -> Self {
        self.load_balancer = lb;
        self
    }
}

impl ServerConfig {
    pub fn with_tcp(mut self, f: impl FnOnce(&mut TcpConfig)) -> Self {
        f(&mut self.tcp);
        self
    }

    pub fn with_mux(mut self, f: impl FnOnce(&mut MuxConfig)) -> Self {
        f(&mut self.mux);
        self
    }

    pub fn with_ipc(mut self, f: impl FnOnce(&mut IpcConfig)) -> Self {
        f(&mut self.ipc);
        self
    }
}

/// Configuration validation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl ConfigError {
    pub fn new(msg: impl Into<String>) -> Self {
        ConfigError(msg.into())
    }
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid configuration: {}", self.0)
    }
}

impl std::error::Error for ConfigError {}

fn check_mux(mux: &MuxConfig) -> Result<(), ConfigError> {
    if mux.stream_recv_window < MIN_STREAM_WINDOW || mux.stream_recv_window > MAX_STREAM_WINDOW {
        return Err(ConfigError::new(format!(
            "mux.stream_recv_window {} out of range {}..={}",
            mux.stream_recv_window, MIN_STREAM_WINDOW, MAX_STREAM_WINDOW
        )));
    }
    if mux.conn_recv_window < MIN_CONN_WINDOW {
        return Err(ConfigError::new(format!(
            "mux.conn_recv_window {} below minimum {}",
            mux.conn_recv_window, MIN_CONN_WINDOW
        )));
    }
    if mux.max_incoming_streams == 0 || mux.max_incoming_streams > 65535 {
        return Err(ConfigError::new(format!(
            "mux.max_incoming_streams {} out of range 1..=65535",
            mux.max_incoming_streams
        )));
    }
    if mux.max_mux_frame_payload == 0 || mux.max_mux_frame_payload > MAX_MUX_PAYLOAD {
        return Err(ConfigError::new(format!(
            "mux.max_mux_frame_payload {} out of range 1..={}",
            mux.max_mux_frame_payload, MAX_MUX_PAYLOAD
        )));
    }
    check_duration("mux.keepalive_timeout", mux.keepalive_timeout)?;
    if let Some(d) = mux.keepalive_interval {
        check_duration("mux.keepalive_interval", d)?;
    }
    if let Some(d) = mux.write_timeout {
        check_duration("mux.write_timeout", d)?;
    }
    if mux.compression.enabled && !mux.compression.algorithm.feature_enabled() {
        return Err(ConfigError::new(format!(
            "mux.compression algorithm '{}' requires the corresponding compression feature",
            mux.compression.algorithm.as_str()
        )));
    }
    if mux.compression.threshold > u32::MAX as usize {
        return Err(ConfigError::new(
            "mux.compression.threshold must fit in u32",
        ));
    }
    if mux.compression.enabled {
        // A compressed frame is decoded while its compressed input, decoder
        // workspace and decompressed output are simultaneously accounted
        // against `conn_recv_window`. A full stream-window frame can expand
        // to the stream payload capacity from an almost-as-large compressed
        // input, so require room for both plus the worst-case legal decoder
        // workspace. For zstd this must include the unknown-content-size
        // streaming workspace (DCtx + window + 3×min(window,128 KiB)).
        let max_output =
            (mux.stream_recv_window as usize).saturating_sub(crate::proto::FrameHeader::LEN);
        let workspace = crate::proto::compression::max_decompression_workspace(
            mux.compression.algorithm,
            max_output,
        );
        let required = (mux.stream_recv_window as usize)
            .saturating_mul(2)
            .saturating_add(workspace);
        if (mux.conn_recv_window as usize) < required {
            return Err(ConfigError::new(format!(
                "mux.conn_recv_window {} below {} required when compression is enabled (stream_recv_window={} and decoder workspace={})",
                mux.conn_recv_window, required, mux.stream_recv_window, workspace
            )));
        }
    }
    Ok(())
}

fn check_limits(
    max_message_size: usize,
    max_status_detail_size: usize,
    ipc: &IpcConfig,
) -> Result<(), ConfigError> {
    if max_message_size == 0 || max_message_size > u32::MAX as usize {
        return Err(ConfigError::new(format!(
            "max_message_size {max_message_size} out of range 1..=u32::MAX"
        )));
    }
    let max_detail = u32::MAX as usize - STATUS_FIXED_OVERHEAD;
    if max_status_detail_size > max_detail {
        return Err(ConfigError::new(format!(
            "max_status_detail_size {max_status_detail_size} exceeds {max_detail}"
        )));
    }
    if ipc.max_concurrent_channels == 0 || ipc.max_concurrent_channels > 65535 {
        return Err(ConfigError::new(format!(
            "ipc.max_concurrent_channels {} out of range 1..=65535",
            ipc.max_concurrent_channels
        )));
    }
    if ipc.max_inbox_publishers == 0 || ipc.max_inbox_publishers > 256 {
        return Err(ConfigError(format!(
            "ipc.max_inbox_publishers {} out of range 1..=256",
            ipc.max_inbox_publishers
        )));
    }
    if ipc.max_borrowed_samples == 0 || ipc.max_borrowed_samples > 4096 {
        return Err(ConfigError(format!(
            "ipc.max_borrowed_samples {} out of range 1..=4096",
            ipc.max_borrowed_samples
        )));
    }
    if ipc.channel_queue_capacity == 0 || ipc.channel_queue_capacity > 4096 {
        return Err(ConfigError::new(format!(
            "ipc.channel_queue_capacity {} out of range 1..=4096",
            ipc.channel_queue_capacity
        )));
    }
    check_duration("ipc.channel_idle_timeout", ipc.channel_idle_timeout)?;
    let max_frame =
        max_message_size.max(STATUS_FIXED_OVERHEAD.saturating_add(max_status_detail_size));
    // The default 64 MiB sample limit remains valid when the caller lowers
    // `max_message_size` without touching the IPC config; any other explicit
    // value above the configured frame limit is rejected.
    // PREAMBLE and STATUS control frames share the sample channel, so the
    // configured limit must at least fit the maximum PREAMBLE payload and the
    // fixed STATUS framing overhead (the larger of the two).
    let min_sample = crate::proto::MAX_PREAMBLE_LEN.max(STATUS_FIXED_OVERHEAD);
    if ipc.sample_payload_limit < min_sample
        || (ipc.sample_payload_limit > max_frame
            && ipc.sample_payload_limit != DEFAULT_MAX_MESSAGE_SIZE)
    {
        return Err(ConfigError::new(format!(
            "ipc.sample_payload_limit {} out of range {}..={max_frame}",
            ipc.sample_payload_limit, min_sample
        )));
    }
    Ok(())
}

pub(crate) fn validate_retry_policy(retry: &RetryPolicy) -> Result<(), ConfigError> {
    if retry.max_attempts == 0 || retry.max_attempts > 100 {
        return Err(ConfigError::new("retry.max_attempts out of range 1..=100"));
    }
    check_duration("retry.initial_backoff", retry.initial_backoff)?;
    check_duration("retry.max_backoff", retry.max_backoff)?;
    if retry.initial_backoff > retry.max_backoff {
        return Err(ConfigError::new(
            "retry.initial_backoff must be <= retry.max_backoff",
        ));
    }
    if !retry.jitter.is_finite() || retry.jitter < 0.0 || retry.jitter > 1.0 {
        return Err(ConfigError::new("retry.jitter must be in 0.0..=1.0"));
    }
    if let Some(budget) = retry.total_budget {
        check_duration("retry.total_budget", budget)?;
    }
    Ok(())
}

fn check_duration(name: &str, value: Duration) -> Result<(), ConfigError> {
    if value.is_zero() {
        return Err(ConfigError::new(format!("{name} must be > 0")));
    }
    if value > MAX_CONFIG_TIMEOUT {
        return Err(ConfigError::new(format!(
            "{name} exceeds maximum {:?}",
            MAX_CONFIG_TIMEOUT
        )));
    }
    Ok(())
}

pub fn validate_server_config(cfg: &ServerConfig) -> Result<(), ConfigError> {
    check_mux(&cfg.mux)?;
    check_limits(cfg.max_message_size, cfg.max_status_detail_size, &cfg.ipc)?;
    if cfg.max_concurrent_calls == 0 {
        return Err(ConfigError::new("max_concurrent_calls must be >= 1"));
    }
    if cfg.max_concurrent_calls > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(ConfigError::new(format!(
            "max_concurrent_calls exceeds Semaphore::MAX_PERMITS ({})",
            tokio::sync::Semaphore::MAX_PERMITS
        )));
    }
    if cfg.max_concurrent_streams_per_conn == 0 {
        return Err(ConfigError::new(
            "max_concurrent_streams_per_conn must be >= 1",
        ));
    }
    if cfg.max_concurrent_streams_per_conn > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(ConfigError::new(format!(
            "max_concurrent_streams_per_conn exceeds Semaphore::MAX_PERMITS ({})",
            tokio::sync::Semaphore::MAX_PERMITS
        )));
    }
    if let Some(rl) = &cfg.rate_limit {
        if rl.rate_per_second == 0 || rl.burst == 0 {
            return Err(ConfigError::new("rate_limit rate and burst must be > 0"));
        }
    }
    check_duration("graceful_timeout", cfg.graceful_timeout)?;
    check_duration("accept_timeout", cfg.accept_timeout)?;
    Ok(())
}

pub fn validate_client_config(cfg: &ClientConfig) -> Result<(), ConfigError> {
    check_mux(&cfg.mux)?;
    check_limits(cfg.max_message_size, cfg.max_status_detail_size, &cfg.ipc)?;
    if cfg.passive_unhealthy_threshold == 0 {
        return Err(ConfigError::new("passive_unhealthy_threshold must be >= 1"));
    }
    if let Some(hc) = &cfg.health_check {
        check_duration("health_check.interval", hc.interval)?;
        check_duration("health_check.timeout", hc.timeout)?;
        if hc.unhealthy_threshold == 0 || hc.healthy_threshold == 0 {
            return Err(ConfigError::new("health_check thresholds must be >= 1"));
        }
    }
    check_duration("connect_timeout", cfg.connect_timeout)?;
    if let Some(default_deadline) = cfg.default_deadline {
        check_duration("default_deadline", default_deadline)?;
    }
    if let Some(retry) = &cfg.retry {
        validate_retry_policy(retry)?;
    }
    if cfg.backoff.base.is_zero() || cfg.backoff.max.is_zero() || cfg.backoff.base > cfg.backoff.max
    {
        return Err(ConfigError::new(
            "backoff.base and backoff.max must be > 0 and base <= max",
        ));
    }
    check_duration("backoff.base", cfg.backoff.base)?;
    check_duration("backoff.max", cfg.backoff.max)?;
    if !cfg.backoff.jitter.is_finite() || cfg.backoff.jitter < 0.0 || cfg.backoff.jitter > 1.0 {
        return Err(ConfigError::new("backoff.jitter must be in 0.0..=1.0"));
    }
    if cfg.transport_mode == TransportMode::Ipc
        && (!crate::transport::ipc_supported() || !cfg.ipc.enabled)
    {
        return Err(ConfigError::new(
            "TransportMode::Ipc requested but the ipc feature/platform is unavailable or ipc.enabled is false",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_design() {
        let s = ServerConfig::default();
        assert_eq!(s.mux.stream_recv_window, 256 * 1024);
        assert_eq!(s.mux.conn_recv_window, 4 * 1024 * 1024);
        assert_eq!(s.mux.max_incoming_streams, 256);
        assert_eq!(s.mux.max_mux_frame_payload, 16 * 1024);
        assert_eq!(s.max_message_size, 64 * 1024 * 1024);
        assert_eq!(s.max_status_detail_size, 64 * 1024);
        assert_eq!(s.event_level, EventLevel::Info);
        assert_eq!(s.max_concurrent_calls, 1024);
        assert_eq!(s.max_concurrent_streams_per_conn, 256);
        let c = ClientConfig::default();
        assert_eq!(c.transport_mode, TransportMode::Auto);
        assert!(c.allow_ipc_fallback_to_tcp);
        assert!(c.fallback_to_all_endpoints);
        assert!(c.propagate_trace_context);
        assert_eq!(c.passive_unhealthy_threshold, 3);
        assert_eq!(c.connect_timeout, Duration::from_secs(5));
        assert_eq!(c.backoff.base, Duration::from_millis(100));
        assert_eq!(c.backoff.max, Duration::from_secs(10));
    }

    #[test]
    fn invalid_bounds_rejected() {
        let mut s = ServerConfig::default();
        assert!(validate_server_config(&s).is_ok());
        s.mux.stream_recv_window = MIN_STREAM_WINDOW - 1;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.mux.stream_recv_window = MIN_STREAM_WINDOW;
        assert!(validate_server_config(&s).is_ok());
        s = ServerConfig::default();
        s.mux.max_mux_frame_payload = MAX_MUX_PAYLOAD + 1;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.mux.max_incoming_streams = 0;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.max_message_size = 0;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.max_message_size = u32::MAX as usize;
        assert!(validate_server_config(&s).is_ok());
        s.max_message_size = u32::MAX as usize + 1;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.max_status_detail_size = u32::MAX as usize - STATUS_FIXED_OVERHEAD;
        assert!(validate_server_config(&s).is_ok());
        s.max_status_detail_size += 1;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.ipc.channel_queue_capacity = 4097;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.max_concurrent_calls = tokio::sync::Semaphore::MAX_PERMITS;
        assert!(validate_server_config(&s).is_ok());
        s.max_concurrent_calls = tokio::sync::Semaphore::MAX_PERMITS.saturating_add(1);
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.max_concurrent_streams_per_conn = tokio::sync::Semaphore::MAX_PERMITS.saturating_add(1);
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.ipc.max_concurrent_channels = 0;
        assert!(validate_server_config(&s).is_err());
        s = ServerConfig::default();
        s.ipc.channel_idle_timeout = Duration::ZERO;
        assert!(validate_server_config(&s).is_err());
        let mut c = ClientConfig::default();
        c.passive_unhealthy_threshold = 0;
        assert!(validate_client_config(&c).is_err());
        let mut c = ClientConfig::default();
        c.connect_timeout = Duration::ZERO;
        assert!(validate_client_config(&c).is_err());
    }

    #[test]
    fn backoff_delay_bounds_and_jitter() {
        let b = BackoffConfig::default();
        assert_eq!(b.delay_with_jitter(1, 0.0), Duration::from_millis(100));
        assert_eq!(b.delay_with_jitter(2, 0.0), Duration::from_millis(200));
        assert_eq!(b.delay_with_jitter(20, 0.0), Duration::from_secs(10));
        let lo = b.delay_with_jitter(3, -1.0);
        let hi = b.delay_with_jitter(3, 1.0);
        assert!(lo < Duration::from_millis(400) && lo >= Duration::from_millis(319));
        assert!(hi > Duration::from_millis(400) && hi <= Duration::from_millis(480));
        assert_eq!(b.delay(1, 0.0), b.delay_with_jitter(1, -1.0));
        assert_eq!(b.delay(1, 1.0), b.delay_with_jitter(1, 1.0));
    }
    #[test]
    fn compression_window_bounds_follow_runtime_workspace() {
        for alg in [CompressionAlgorithm::Gzip, CompressionAlgorithm::Zstd] {
            if !alg.feature_enabled() {
                continue;
            }
            let stream = 64 * 1024u32;
            let max_output = (stream as usize).saturating_sub(crate::proto::FrameHeader::LEN);
            let workspace = crate::proto::compression::max_decompression_workspace(alg, max_output);
            let required = stream as usize * 2 + workspace;
            let mut c = ClientConfig::default();
            c.mux.stream_recv_window = stream;
            c.mux.conn_recv_window = u32::try_from(required - 1).unwrap();
            c.mux.compression.enabled = true;
            c.mux.compression.algorithm = alg;
            assert!(
                validate_client_config(&c).is_err(),
                "one byte below workspace requirement must be rejected for {}",
                alg.as_str()
            );
            c.mux.conn_recv_window = u32::try_from(required).unwrap();
            assert!(
                validate_client_config(&c).is_ok(),
                "exact workspace requirement must be accepted for {}",
                alg.as_str()
            );
        }
    }
}
