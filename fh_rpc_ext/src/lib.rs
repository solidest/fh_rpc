//! Optional, composable client resilience layer for `fh_rpc`.
//!
//! This crate lives outside the core dependency set and adds no public API to
//! `fh_rpc`. It provides:
//!
//! * [`CircuitBreaker`] — failure-rate and consecutive-failure thresholds with
//!   an open/half-open probe state machine.
//! * [`ConcurrencyLimiter`] and [`RateLimiter`] — client-side admission limits.
//! * [`RetryBudget`] — global cap on retries consumed across calls.
//! * [`ResilientClient`] — a thin wrapper over [`fh_rpc::ClientHandle`] that
//!   composes the above with `RetryPolicy` and call deadlines/cancellation.
//!
//! Security/API boundaries are unchanged: no metadata, interceptor, TLS or
//! metrics API is introduced.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Configuration validation errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

// ---------------------------------------------------------------------------
// Circuit breaker
// ---------------------------------------------------------------------------

/// Circuit breaker configuration.
#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    /// Open when the observed failure rate in `window` reaches this ratio.
    pub failure_rate_threshold: f64,
    /// Minimum samples in the window before rate checks apply.
    pub minimum_calls: u32,
    /// Open after this many consecutive failures.
    pub consecutive_failure_threshold: u32,
    /// Time the breaker stays open before allowing half-open probes.
    pub open_duration: Duration,
    /// Sliding observation window used for failure-rate calculation.
    pub window: Duration,
    /// Maximum concurrent half-open probes.
    pub half_open_max_probes: u32,
    /// Successful half-open probes required to close the breaker.
    pub half_open_success_threshold: u32,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        CircuitBreakerConfig {
            failure_rate_threshold: 0.5,
            minimum_calls: 10,
            consecutive_failure_threshold: 5,
            open_duration: Duration::from_secs(30),
            window: Duration::from_secs(60),
            half_open_max_probes: 1,
            half_open_success_threshold: 1,
        }
    }
}

const BREAKER_MAX_WINDOW_SAMPLES: usize = 4096;

impl CircuitBreakerConfig {
    /// Validate configuration bounds.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !(self.failure_rate_threshold > 0.0 && self.failure_rate_threshold <= 1.0) {
            return Err(ConfigError(
                "failure_rate_threshold must be in (0, 1]".into(),
            ));
        }
        if self.minimum_calls == 0 {
            return Err(ConfigError("minimum_calls must be >= 1".into()));
        }
        if self.minimum_calls as usize > BREAKER_MAX_WINDOW_SAMPLES {
            return Err(ConfigError(format!(
                "minimum_calls must be <= {BREAKER_MAX_WINDOW_SAMPLES}"
            )));
        }
        if self.consecutive_failure_threshold == 0 {
            return Err(ConfigError(
                "consecutive_failure_threshold must be >= 1".into(),
            ));
        }
        if self.consecutive_failure_threshold as usize > BREAKER_MAX_WINDOW_SAMPLES {
            return Err(ConfigError(format!(
                "consecutive_failure_threshold must be <= {BREAKER_MAX_WINDOW_SAMPLES}"
            )));
        }
        if self.open_duration.is_zero() {
            return Err(ConfigError("open_duration must be > 0".into()));
        }
        if self.window.is_zero() {
            return Err(ConfigError("window must be > 0".into()));
        }
        if self.half_open_max_probes == 0 {
            return Err(ConfigError("half_open_max_probes must be >= 1".into()));
        }
        if self.half_open_success_threshold == 0 {
            return Err(ConfigError(
                "half_open_success_threshold must be >= 1".into(),
            ));
        }
        Ok(())
    }
}

/// Observed breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

/// Rejection reason returned when the breaker refuses a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BreakerError {
    /// Breaker is open; `retry_after` is the remaining open duration.
    Open { retry_after: Duration },
    /// Half-open probe slots are currently exhausted.
    HalfOpenBusy,
}

impl fmt::Display for BreakerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BreakerError::Open { retry_after } => {
                write!(f, "circuit breaker open (retry after {:?})", retry_after)
            }
            BreakerError::HalfOpenBusy => f.write_str("circuit breaker half-open probes busy"),
        }
    }
}

impl std::error::Error for BreakerError {}

struct BreakerInner {
    state: BreakerState,
    window: VecDeque<(Instant, bool)>,
    window_failures: u32,
    /// Chronological success/failure outcomes for consecutive-failure
    /// detection, independent of the rate-limit time window and bounded by
    /// BREAKER_MAX_WINDOW_SAMPLES.
    consecutive: VecDeque<(Instant, bool)>,
    consecutive_failures: u32,
    /// Latest event timestamp observed while closed/half-open; out-of-order
    /// late observations must not move pruning or cooldown backwards.
    latest_event_ts: Option<Instant>,
    opened_at: Instant,
    half_open_in_flight: u32,
    half_open_successes: u32,
    /// State-transition epoch. Permits from an older epoch are stale and
    /// their late outcomes must not affect the current breaker state.
    epoch: u64,
}

impl BreakerInner {
    fn reset_counts(&mut self) {
        self.window.clear();
        self.window_failures = 0;
        self.consecutive.clear();
        self.consecutive_failures = 0;
        self.latest_event_ts = None;
        self.half_open_in_flight = 0;
        self.half_open_successes = 0;
    }

    fn trip_open(&mut self, now: Instant, _open_duration: Duration) {
        self.state = BreakerState::Open;
        self.opened_at = now;
        self.epoch = self.epoch.wrapping_add(1);
        self.reset_counts();
    }

    fn close(&mut self) {
        self.state = BreakerState::Closed;
        self.epoch = self.epoch.wrapping_add(1);
        self.reset_counts();
    }
}

/// Thread-safe circuit breaker with a closed → open → half-open → closed cycle.
pub struct CircuitBreaker {
    config: CircuitBreakerConfig,
    inner: Mutex<BreakerInner>,
}

impl fmt::Debug for CircuitBreaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CircuitBreaker")
            .field("config", &self.config)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BreakerOutcome {
    Success,
    Failure,
    Neutral,
}

/// RAII permit representing one admitted call. Dropping a permit without
/// recording an explicit outcome (external cancellation, timeout, select, or
/// abandonment) records a neutral outcome and releases any half-open probe
/// slot; callers must invoke [`BreakerPermit::failure`] for backend failures.
#[derive(Debug)]
pub struct BreakerPermit<'a> {
    breaker: &'a CircuitBreaker,
    half_open: bool,
    epoch: u64,
    finished: bool,
}

impl<'a> BreakerPermit<'a> {
    /// Record a successful call outcome.
    pub fn success(mut self) {
        self.finished = true;
        self.breaker.record_permit_at(
            self.epoch,
            self.half_open,
            BreakerOutcome::Success,
            Instant::now(),
        );
    }

    /// Record a failed call outcome.
    pub fn failure(mut self) {
        self.finished = true;
        self.breaker.record_permit_at(
            self.epoch,
            self.half_open,
            BreakerOutcome::Failure,
            Instant::now(),
        );
    }

    /// Release the permit without recording a backend success or failure
    /// (used for local/admission/cancellation outcomes), while still freeing
    /// any half-open probe slot held by this permit.
    pub fn neutral(mut self) {
        self.finished = true;
        self.breaker.record_permit_at(
            self.epoch,
            self.half_open,
            BreakerOutcome::Neutral,
            Instant::now(),
        );
    }

    /// Record a successful call outcome at an explicit timestamp.
    pub fn success_at(mut self, now: Instant) {
        self.finished = true;
        self.breaker
            .record_permit_at(self.epoch, self.half_open, BreakerOutcome::Success, now);
    }

    /// Record a failed call outcome at an explicit timestamp.
    pub fn failure_at(mut self, now: Instant) {
        self.finished = true;
        self.breaker
            .record_permit_at(self.epoch, self.half_open, BreakerOutcome::Failure, now);
    }
}

impl Drop for BreakerPermit<'_> {
    fn drop(&mut self) {
        if !self.finished {
            // Dropping an active future (external timeout/select/cancel) is
            // an inconclusive outcome: release any half-open slot without
            // counting a backend failure. Explicit failures use `failure()`.
            self.breaker.record_permit_at(
                self.epoch,
                self.half_open,
                BreakerOutcome::Neutral,
                Instant::now(),
            );
        }
    }
}

impl CircuitBreaker {
    pub fn new(config: CircuitBreakerConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(CircuitBreaker {
            config,
            inner: Mutex::new(BreakerInner {
                state: BreakerState::Closed,
                window: VecDeque::new(),
                window_failures: 0,
                consecutive: VecDeque::new(),
                consecutive_failures: 0,
                latest_event_ts: None,
                opened_at: Instant::now(),
                half_open_in_flight: 0,
                half_open_successes: 0,
                epoch: 0,
            }),
        })
    }

    pub fn config(&self) -> &CircuitBreakerConfig {
        &self.config
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BreakerInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Acquire an admission permit at the current time.
    pub fn try_acquire(&self) -> Result<BreakerPermit<'_>, BreakerError> {
        self.try_acquire_at(Instant::now())
    }

    /// Acquire an admission permit at an explicit timestamp (deterministic tests).
    pub fn try_acquire_at(&self, now: Instant) -> Result<BreakerPermit<'_>, BreakerError> {
        self.try_acquire_at_inner(now)
    }

    fn try_acquire_at_deferred(&self, now: Instant) -> Result<BreakerPermit<'_>, BreakerError> {
        self.try_acquire_at_inner(now)
    }

    fn try_acquire_at_inner(&self, now: Instant) -> Result<BreakerPermit<'_>, BreakerError> {
        let mut inner = self.lock();
        match inner.state {
            BreakerState::Closed => Ok(BreakerPermit {
                breaker: self,
                half_open: false,
                epoch: inner.epoch,
                finished: false,
            }),
            BreakerState::Open => {
                let elapsed = now.saturating_duration_since(inner.opened_at);
                if elapsed >= self.config.open_duration {
                    inner.state = BreakerState::HalfOpen;
                    inner.epoch = inner.epoch.wrapping_add(1);
                    inner.half_open_in_flight = 1;
                    inner.half_open_successes = 0;
                    Ok(BreakerPermit {
                        breaker: self,
                        half_open: true,
                        epoch: inner.epoch,
                        finished: false,
                    })
                } else {
                    Err(BreakerError::Open {
                        retry_after: self.config.open_duration - elapsed,
                    })
                }
            }
            BreakerState::HalfOpen => {
                if inner.half_open_in_flight >= self.config.half_open_max_probes
                    || inner.half_open_successes >= self.config.half_open_success_threshold
                {
                    Err(BreakerError::HalfOpenBusy)
                } else {
                    inner.half_open_in_flight += 1;
                    Ok(BreakerPermit {
                        breaker: self,
                        half_open: true,
                        epoch: inner.epoch,
                        finished: false,
                    })
                }
            }
        }
    }

    fn record_permit_at(&self, epoch: u64, half_open: bool, outcome: BreakerOutcome, now: Instant) {
        let mut inner = self.lock();
        if inner.epoch != epoch {
            // Stale permit from an earlier state epoch; ignore its outcome.
            return;
        }
        match (inner.state, half_open) {
            (BreakerState::Closed, false) if outcome != BreakerOutcome::Neutral => {
                self.observe_closed_locked(&mut inner, outcome == BreakerOutcome::Success, now);
            }
            (BreakerState::HalfOpen, true) => {
                inner.half_open_in_flight = inner.half_open_in_flight.saturating_sub(1);
                match outcome {
                    BreakerOutcome::Neutral => {
                        if inner.half_open_successes >= self.config.half_open_success_threshold
                            && inner.half_open_in_flight == 0
                        {
                            inner.close();
                        }
                    }
                    BreakerOutcome::Success => {
                        inner.half_open_successes = inner.half_open_successes.saturating_add(1);
                        if inner.half_open_successes >= self.config.half_open_success_threshold
                            && inner.half_open_in_flight == 0
                        {
                            inner.close();
                        }
                    }
                    BreakerOutcome::Failure => {
                        let open_duration = self.config.open_duration;
                        let effective_now =
                            inner.latest_event_ts.map_or(now, |latest| latest.max(now));
                        inner.trip_open(effective_now, open_duration);
                    }
                }
            }
            _ => {
                // State changed since admission; ignore the stale outcome and
                // release any probe bookkeeping only via epoch transitions.
            }
        }
    }

    fn observe_closed_locked(&self, inner: &mut BreakerInner, ok: bool, now: Instant) {
        // Event-time pruning/cooldown uses the latest known timestamp so a
        // late out-of-order observation cannot prune newer samples or start
        // an already-expired cooldown in the past.
        let effective_now = inner.latest_event_ts.map_or(now, |latest| latest.max(now));
        inner.latest_event_ts = Some(effective_now);
        inner.window.push_back((now, !ok));
        if inner.window.len() >= 2 && !inner.window.iter().is_sorted_by_key(|(ts, _)| *ts) {
            // Concurrent/explicit timestamps can arrive out of chronological
            // order. Keep the bounded window ordered so rate calculations
            // follow event time, not lock arrival time.
            inner.window.make_contiguous().sort_by_key(|(ts, _)| *ts);
        }
        let cutoff = effective_now.checked_sub(self.config.window);
        inner
            .window
            .retain(|(ts, _)| cutoff.is_none_or(|c| *ts >= c));
        while inner.window.len() > BREAKER_MAX_WINDOW_SAMPLES {
            inner.window.pop_front();
        }
        inner.window_failures = inner.window.iter().filter(|(_, failed)| *failed).count() as u32;

        // Consecutive failures are tracked in event-time order across a
        // bounded history that is NOT pruned by the rate window, so spaced
        // failures still trip and thresholds up to the sample cap are
        // reachable.
        inner.consecutive.push_back((now, !ok));
        if inner.consecutive.len() >= 2 && !inner.consecutive.iter().is_sorted_by_key(|(ts, _)| *ts)
        {
            inner
                .consecutive
                .make_contiguous()
                .sort_by_key(|(ts, _)| *ts);
        }
        while inner.consecutive.len() > BREAKER_MAX_WINDOW_SAMPLES {
            inner.consecutive.pop_front();
        }
        inner.consecutive_failures = inner
            .consecutive
            .iter()
            .rev()
            .take_while(|(_, failed)| *failed)
            .count() as u32;

        let failures = f64::from(inner.window_failures);
        let total = inner.window.len() as f64;
        let rate_trip = total >= f64::from(self.config.minimum_calls)
            && total > 0.0
            && failures / total >= self.config.failure_rate_threshold;
        let consecutive_trip =
            inner.consecutive_failures >= self.config.consecutive_failure_threshold;
        if (rate_trip || consecutive_trip) && inner.state == BreakerState::Closed {
            let open_duration = self.config.open_duration;
            inner.trip_open(effective_now, open_duration);
        }
    }

    /// Record an outcome directly (convenience for tests/tools). Prefer the
    /// RAII permit returned by [`Self::try_acquire`] in production paths.
    pub fn record_at(&self, now: Instant, half_open: bool, ok: bool) {
        let mut inner = self.lock();
        if half_open {
            // Lazily evaluate an expired Open state as HalfOpen so a direct
            // probe outcome is not discarded.
            if inner.state == BreakerState::Open {
                if now.saturating_duration_since(inner.opened_at) >= self.config.open_duration {
                    inner.state = BreakerState::HalfOpen;
                    inner.epoch = inner.epoch.wrapping_add(1);
                    inner.half_open_in_flight = 0;
                    inner.half_open_successes = 0;
                } else {
                    return;
                }
            }
            if inner.state != BreakerState::HalfOpen {
                return;
            }
            inner.half_open_in_flight = inner.half_open_in_flight.saturating_sub(1);
            if ok {
                inner.half_open_successes = inner.half_open_successes.saturating_add(1);
                if inner.half_open_successes >= self.config.half_open_success_threshold
                    && inner.half_open_in_flight == 0
                {
                    inner.close();
                }
            } else {
                let open_duration = self.config.open_duration;
                let effective_now = inner.latest_event_ts.map_or(now, |latest| latest.max(now));
                inner.trip_open(effective_now, open_duration);
            }
            return;
        }
        // A closed-state observation is only valid while actually Closed; a
        // half_open=false call against HalfOpen must not consume probe slots.
        if inner.state == BreakerState::Closed {
            self.observe_closed_locked(&mut inner, ok, now);
        }
    }

    /// Snapshot the breaker state at `now` without consuming a probe slot.
    pub fn state_at(&self, now: Instant) -> BreakerState {
        let inner = self.lock();
        match inner.state {
            BreakerState::Open
                if now.saturating_duration_since(inner.opened_at) >= self.config.open_duration =>
            {
                BreakerState::HalfOpen
            }
            s => s,
        }
    }

    /// Current state snapshot.
    pub fn state(&self) -> BreakerState {
        self.state_at(Instant::now())
    }

    /// Force the breaker closed and clear observations (admin/test hook).
    pub fn force_close(&self) {
        let mut inner = self.lock();
        inner.close();
    }
}

// ---------------------------------------------------------------------------
// Concurrency limiter
// ---------------------------------------------------------------------------

/// Async concurrency limiter backed by a semaphore.
pub struct ConcurrencyLimiter {
    semaphore: Arc<Semaphore>,
}

impl fmt::Debug for ConcurrencyLimiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConcurrencyLimiter")
            .field("available", &self.available_permits())
            .finish()
    }
}

impl ConcurrencyLimiter {
    pub fn new(max_concurrent: usize) -> Result<Self, ConfigError> {
        if max_concurrent == 0 {
            return Err(ConfigError("max_concurrent must be >= 1".into()));
        }
        if max_concurrent > Semaphore::MAX_PERMITS {
            return Err(ConfigError(format!(
                "max_concurrent exceeds Semaphore::MAX_PERMITS ({})",
                Semaphore::MAX_PERMITS
            )));
        }
        Ok(ConcurrencyLimiter {
            semaphore: Arc::new(Semaphore::new(max_concurrent)),
        })
    }

    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// Wait for a concurrency permit.
    pub async fn acquire(&self) -> Result<ConcurrencyPermit, RpcError> {
        let permit = Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .map_err(|_| RpcError::unavailable().with_message("concurrency limiter closed"))?;
        Ok(ConcurrencyPermit { _permit: permit })
    }

    /// Try to take a permit without waiting.
    pub fn try_acquire(&self) -> Result<ConcurrencyPermit, RpcError> {
        let permit = Arc::clone(&self.semaphore)
            .try_acquire_owned()
            .map_err(|_| {
                RpcError::local_message(
                    fh_rpc::StatusCode::ResourceExhausted,
                    "client concurrency limit reached",
                )
            })?;
        Ok(ConcurrencyPermit { _permit: permit })
    }
}

/// RAII concurrency permit; dropping releases the slot.
pub struct ConcurrencyPermit {
    _permit: OwnedSemaphorePermit,
}

// ---------------------------------------------------------------------------
// Token-bucket rate limiter
// ---------------------------------------------------------------------------

/// Client-side token-bucket rate limiter. `try_acquire_at` allows deterministic
/// unit tests without real sleeps.
pub struct RateLimiter {
    rate_per_second: f64,
    burst: f64,
    bucket: Mutex<TokenBucket>,
}

struct TokenBucket {
    tokens: f64,
    last: Option<std::time::Instant>,
}

impl fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RateLimiter")
            .field("rate_per_second", &self.rate_per_second)
            .field("burst", &self.burst)
            .finish()
    }
}

/// Timestamp accepted by [`RateLimiter::try_acquire_at`].
///
/// The bucket stores a single `std::time::Instant` timeline. Explicit
/// `std::time::Instant` values are used verbatim (deterministic and immune to
/// later virtual-time advances); `tokio::time::Instant` values are converted
/// through `into_std()`, which maps paused virtual time onto its underlying
/// absolute instant. The same explicit timestamp therefore always maps to the
/// same bucket instant.
pub trait RateClockInstant {
    fn into_bucket_instant(self) -> std::time::Instant;
}

impl RateClockInstant for std::time::Instant {
    fn into_bucket_instant(self) -> std::time::Instant {
        self
    }
}

impl RateClockInstant for tokio::time::Instant {
    fn into_bucket_instant(self) -> std::time::Instant {
        self.into_std()
    }
}

impl RateLimiter {
    pub fn new(rate_per_second: u32, burst: u32) -> Result<Self, ConfigError> {
        if rate_per_second == 0 {
            return Err(ConfigError("rate_per_second must be >= 1".into()));
        }
        if burst == 0 {
            return Err(ConfigError("burst must be >= 1".into()));
        }
        Ok(RateLimiter {
            rate_per_second: f64::from(rate_per_second),
            burst: f64::from(burst),
            bucket: Mutex::new(TokenBucket {
                tokens: f64::from(burst),
                last: None,
            }),
        })
    }

    fn refill(&self, bucket: &mut TokenBucket, now: std::time::Instant) {
        let Some(last) = bucket.last else {
            bucket.last = Some(now);
            return;
        };
        if now <= last {
            // Never move `last` backwards; a backwards timestamp would
            // otherwise grant extra tokens on the following call.
            return;
        }
        let elapsed = now.duration_since(last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rate_per_second).min(self.burst);
        bucket.last = Some(now);
    }

    fn try_acquire_instant(&self, now: std::time::Instant) -> Result<(), Duration> {
        let mut bucket = self.bucket.lock().unwrap_or_else(|e| e.into_inner());
        self.refill(&mut bucket, now);
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            Ok(())
        } else {
            let missing = 1.0 - bucket.tokens;
            let secs = (missing / self.rate_per_second).max(0.0);
            let wait = Duration::try_from_secs_f64(secs).unwrap_or(Duration::MAX);
            // Avoid a zero-duration tight loop when rate is extremely high.
            if wait.is_zero() {
                Err(Duration::from_micros(1))
            } else {
                Err(wait)
            }
        }
    }

    /// Try to consume one token at an explicit tokio timestamp. Prefer this
    /// form in `tokio::time::pause` tests so explicit timestamps and
    /// [`RateLimiter::acquire`] share the same virtual clock domain.
    pub fn try_acquire_at_tokio(&self, now: tokio::time::Instant) -> Result<(), Duration> {
        self.try_acquire_instant(now.into_std())
    }

    /// Try to consume one token at an explicit timestamp. Accepts either
    /// `std::time::Instant` (used verbatim on the deterministic bucket
    /// timeline) or `tokio::time::Instant` (converted to its absolute
    /// `std::time::Instant`), preserving timestamp differences and ensuring
    /// the same explicit timestamp always maps to the same bucket instant.
    pub fn try_acquire_at<I: RateClockInstant>(&self, now: I) -> Result<(), Duration> {
        self.try_acquire_instant(now.into_bucket_instant())
    }

    /// Try to consume one token immediately.
    pub fn try_acquire(&self) -> Result<(), Duration> {
        self.try_acquire_instant(tokio::time::Instant::now().into_std())
    }

    /// Wait until one token is available, then consume it.
    pub async fn acquire(&self) {
        loop {
            match self.try_acquire() {
                Ok(()) => return,
                Err(wait) => tokio::time::sleep(wait).await,
            }
        }
    }

    fn refund_one(&self) {
        let mut bucket = self.bucket.lock().unwrap_or_else(|e| e.into_inner());
        bucket.tokens = (bucket.tokens + 1.0).min(self.burst);
    }
}

// ---------------------------------------------------------------------------
// Retry budget
// ---------------------------------------------------------------------------

/// Global retry-budget configuration: retries consume tokens; successful calls
/// replenish a fraction of a token (classic retry-storm protection).
#[derive(Debug, Clone)]
pub struct RetryBudgetConfig {
    /// Maximum retry tokens accumulated.
    pub max_tokens: f64,
    /// Tokens added per successful call.
    pub refill_per_success: f64,
    /// Initial token count.
    pub initial_tokens: f64,
}

impl Default for RetryBudgetConfig {
    fn default() -> Self {
        RetryBudgetConfig {
            max_tokens: 10.0,
            refill_per_success: 0.1,
            initial_tokens: 10.0,
        }
    }
}

impl RetryBudgetConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !(self.max_tokens > 0.0 && self.max_tokens.is_finite())
            || self.max_tokens > MAX_RETRY_BUDGET_TOKENS
        {
            return Err(ConfigError(
                "max_tokens must be finite and in (0, 1e9]".into(),
            ));
        }
        if !(self.refill_per_success >= 0.0 && self.refill_per_success.is_finite()) {
            return Err(ConfigError("refill_per_success must be >= 0".into()));
        }
        if self.refill_per_success > 0.0
            && (self.max_tokens + self.refill_per_success) == self.max_tokens
        {
            return Err(ConfigError(
                "refill_per_success is too small to affect max_tokens at f64 precision".into(),
            ));
        }
        if !(self.initial_tokens >= 0.0 && self.initial_tokens <= self.max_tokens) {
            return Err(ConfigError(
                "initial_tokens must be in [0, max_tokens]".into(),
            ));
        }
        Ok(())
    }
}

/// Shared retry budget across calls.
const MAX_RETRY_BUDGET_TOKENS: f64 = 1_000_000_000.0;

pub struct RetryBudget {
    config: RetryBudgetConfig,
    tokens: Mutex<f64>,
}

impl RetryBudget {
    pub fn new(config: RetryBudgetConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        let initial = config.initial_tokens;
        Ok(RetryBudget {
            config,
            tokens: Mutex::new(initial),
        })
    }

    /// Whether at least one retry token is available after epsilon snapping.
    fn has_retry_token(&self) -> bool {
        let tokens = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        *tokens + 1e-9 >= 1.0
    }

    /// Consume one retry token if available.
    pub fn try_acquire_retry(&self) -> bool {
        let mut tokens = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        if *tokens + 1e-9 >= 1.0 {
            *tokens = (*tokens - 1.0).max(0.0);
            true
        } else {
            false
        }
    }

    /// Replenish after a successful call.
    pub fn on_success(&self) {
        let mut tokens = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        let mut next = (*tokens + self.config.refill_per_success).min(self.config.max_tokens);
        // Snap accumulated fractional refills (e.g. ten 0.1 refills) upward to
        // the next integer so a token is not lost to binary floating-point
        // drift. Never round tiny positive refills down to zero and never snap
        // above `max_tokens`.
        let rounded = next.round();
        if rounded >= next && rounded <= self.config.max_tokens && (rounded - next) <= 1e-9 {
            next = rounded;
        }
        *tokens = next;
    }

    /// Current token count.
    pub fn tokens(&self) -> f64 {
        *self.tokens.lock().unwrap_or_else(|e| e.into_inner())
    }
}

const MAX_CONFIG_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

fn check_timeout(name: &str, value: Duration) -> Result<(), ConfigError> {
    if value.is_zero() {
        return Err(ConfigError(format!("{name} must be > 0")));
    }
    if value > MAX_CONFIG_TIMEOUT {
        return Err(ConfigError(format!(
            "{name} exceeds maximum {:?}",
            MAX_CONFIG_TIMEOUT
        )));
    }
    Ok(())
}

/// Mirror of the core RetryPolicy validation for wrapper-owned retries and
/// per-call overrides (the inner handle clears retry before forwarding).
fn validate_retry_policy_compat(p: &RetryPolicy) -> Result<(), ConfigError> {
    if p.max_attempts == 0 || p.max_attempts > 100 {
        return Err(ConfigError(
            "retry.max_attempts out of range 1..=100".into(),
        ));
    }
    check_timeout("retry.initial_backoff", p.initial_backoff)?;
    check_timeout("retry.max_backoff", p.max_backoff)?;
    if p.initial_backoff > p.max_backoff {
        return Err(ConfigError(
            "retry.initial_backoff must be <= retry.max_backoff".into(),
        ));
    }
    if !p.jitter.is_finite() || !(0.0..=1.0).contains(&p.jitter) {
        return Err(ConfigError("retry.jitter must be in [0.0, 1.0]".into()));
    }
    if let Some(budget) = p.total_budget {
        check_timeout("retry.total_budget", budget)?;
    }
    Ok(())
}

fn jitter_sample() -> f64 {
    let mut buf = [0u8; 8];
    match getrandom::fill(&mut buf) {
        Ok(()) => (u64::from_le_bytes(buf) as f64) / (u64::MAX as f64 + 1.0),
        Err(_) => 0.5,
    }
}

// ---------------------------------------------------------------------------
// Resilient client wrapper
// ---------------------------------------------------------------------------

use fh_rpc::{CallOptions, ClientHandle, Message, RetryPolicy, RpcError, StatusCode};

/// Configuration for [`ResilientClient`].
#[derive(Debug, Clone)]
pub struct ResilienceConfig {
    pub breaker: CircuitBreakerConfig,
    pub max_concurrent: Option<usize>,
    pub rate_limit: Option<(u32, u32)>,
    pub retry: Option<RetryPolicy>,
    pub retry_budget: Option<RetryBudgetConfig>,
}

impl Default for ResilienceConfig {
    fn default() -> Self {
        ResilienceConfig {
            breaker: CircuitBreakerConfig::default(),
            max_concurrent: Some(64),
            rate_limit: None,
            retry: None,
            retry_budget: None,
        }
    }
}

impl ResilienceConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.breaker.validate()?;
        match self.max_concurrent {
            Some(0) => return Err(ConfigError("max_concurrent must be >= 1".into())),
            Some(n) if n > Semaphore::MAX_PERMITS => {
                return Err(ConfigError(format!(
                    "max_concurrent exceeds Semaphore::MAX_PERMITS ({})",
                    Semaphore::MAX_PERMITS
                )))
            }
            _ => {}
        }
        if let Some((rate, burst)) = self.rate_limit {
            if rate == 0 || burst == 0 {
                return Err(ConfigError("rate_limit rate/burst must be >= 1".into()));
            }
        }
        if let Some(p) = &self.retry {
            validate_retry_policy_compat(p)?;
        }
        if let Some(b) = &self.retry_budget {
            b.validate()?;
        }
        Ok(())
    }
}

/// Composable client wrapper applying circuit breaking, admission limits and
/// retry-budget-aware unary retries around a [`ClientHandle`].
pub struct ResilientClient {
    handle: ClientHandle,
    breaker: CircuitBreaker,
    concurrency: Option<ConcurrencyLimiter>,
    rate: Option<RateLimiter>,
    retry: Option<RetryPolicy>,
    retry_budget: Option<Arc<RetryBudget>>,
}

impl fmt::Debug for ResilientClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResilientClient")
            .field("breaker", &self.breaker)
            .field("concurrency", &self.concurrency)
            .field("rate", &self.rate)
            .finish()
    }
}

impl ResilientClient {
    pub fn new(handle: ClientHandle, config: ResilienceConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(ResilientClient {
            handle,
            breaker: CircuitBreaker::new(config.breaker)?,
            concurrency: config
                .max_concurrent
                .map(ConcurrencyLimiter::new)
                .transpose()?,
            rate: config
                .rate_limit
                .map(|(r, b)| RateLimiter::new(r, b))
                .transpose()?,
            retry: config.retry,
            retry_budget: config
                .retry_budget
                .map(RetryBudget::new)
                .transpose()?
                .map(Arc::new),
        })
    }

    /// Access the breaker (diagnostics/admin).
    pub fn breaker(&self) -> &CircuitBreaker {
        &self.breaker
    }

    /// Access the shared retry budget if configured.
    pub fn retry_budget(&self) -> Option<Arc<RetryBudget>> {
        self.retry_budget.clone()
    }

    /// Perform a unary call through the resilience stack.
    ///
    /// Retries are performed by this wrapper (the inner handle is called with
    /// retry/idempotency markers cleared to avoid double retries). Retry
    /// policy retries require `opts.idempotent == true`; `wait_for_ready`
    /// retries require either `opts.idempotent` or a pre-send error marked by
    /// the core client. `#[fh_rpc(idempotent)]` applies to calls made through
    /// the generated stub; callers using `ResilientClient::call_unary` should
    /// pass `CallOptions::default().with_idempotent(true)` explicitly.
    pub async fn call_unary(
        &self,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
    ) -> Result<Message, RpcError> {
        if let Some(p) = &opts.retry {
            validate_retry_policy_compat(p)
                .map_err(|e| RpcError::local_message(StatusCode::InvalidArgument, e.0))?;
        }
        if self.handle.is_closed() {
            return Err(client_closed_error());
        }
        let now = Instant::now();
        let start = tokio::time::Instant::now();
        let retry = opts.retry.clone().or_else(|| self.retry.clone());
        let retry_marked = opts.idempotent && retry.is_some();
        let wait_ready = opts.wait_for_ready;
        let call_deadline = opts
            .deadline
            .or_else(|| self.handle.default_deadline())
            .and_then(|d| start.checked_add(d));
        let budget_deadline = retry
            .as_ref()
            .and_then(|p| p.total_budget)
            .and_then(|b| start.checked_add(b));
        let deadline = min_deadline(call_deadline, budget_deadline);

        // Admission: breaker → rate limit → concurrency. Admission/cancel
        // outcomes are neutral for the breaker.
        let permit = match self.breaker.try_acquire_at_deferred(now) {
            Ok(p) => p,
            Err(e) => {
                return Err(RpcError::local_message(
                    StatusCode::Unavailable,
                    e.to_string(),
                ))
            }
        };

        let mut rate_guard = if let Some(rate) = &self.rate {
            if let Err(e) =
                wait_rate(rate, deadline, opts.cancel_token.as_ref(), &self.handle).await
            {
                permit.neutral();
                return Err(e);
            }
            Some(RateTokenGuard {
                rate,
                charged: true,
            })
        } else {
            None
        };
        let _guard = if let Some(limiter) = &self.concurrency {
            match wait_concurrency(limiter, deadline, opts.cancel_token.as_ref(), &self.handle)
                .await
            {
                Ok(g) => Some(g),
                Err(e) => {
                    // The request was never sent; refund the rate token.
                    drop(rate_guard.take());
                    permit.neutral();
                    return Err(e);
                }
            }
        } else {
            None
        };

        let mut attempt: u32 = 1;
        let mut last_err: Option<RpcError> = None;
        let mut retry_token_due = false;
        let mut retry_token_err: Option<RpcError> = None;
        // Monotonic: once any attempt reached the wire (not pre-send), the
        // rate token must stay consumed even if a later retry attempt fails
        // before sending (e.g. reconnect backoff error).
        let mut any_attempt_sent = false;
        loop {
            if self.handle.is_closed() {
                permit.neutral();
                return Err(client_closed_error());
            }
            if opts.cancel_token.as_ref().is_some_and(|t| t.is_cancelled()) {
                permit.neutral();
                return Err(RpcError::cancelled());
            }
            let now = tokio::time::Instant::now();
            if let Some(limit) = deadline {
                if now >= limit {
                    let err = last_err
                        .take()
                        .or_else(|| retry_token_err.clone())
                        .filter(|e| e.code() == StatusCode::DeadlineExceeded)
                        .unwrap_or_else(RpcError::deadline_exceeded);
                    finish_breaker(permit, &Err(err.clone()));
                    return Err(err);
                }
            }
            // Only consume the retry budget token once the retry is actually
            // about to start; close/cancel/deadline exits above never deduct.
            if std::mem::take(&mut retry_token_due) {
                let prior_err = retry_token_err.take();
                if let Some(budget) = &self.retry_budget {
                    if !budget.try_acquire_retry() {
                        let err = prior_err.unwrap_or_else(|| {
                            RpcError::local_message(
                                StatusCode::ResourceExhausted,
                                "retry budget exhausted",
                            )
                        });
                        finish_breaker(permit, &Err(err.clone()));
                        return Err(err);
                    }
                }
            }
            let mut inner_opts = opts.clone();
            inner_opts.idempotent = false;
            inner_opts.retry = None;
            inner_opts.wait_for_ready = false;
            inner_opts.attempt = attempt;
            if let Some(limit) = deadline {
                inner_opts.deadline = Some(limit.saturating_duration_since(now));
            }
            // Optimistically consume the rate token for this attempt. If the
            // future is dropped mid-flight (when request bytes may already be
            // on the wire), the token stays consumed; only an explicit
            // pre-send rejection restores refundability.
            if let Some(guard) = rate_guard.as_mut() {
                guard.charged = false;
            }
            match self
                .handle
                .call_unary_bytes(route, req.clone(), inner_opts)
                .await
            {
                Ok(v) => {
                    if let Some(budget) = &self.retry_budget {
                        budget.on_success();
                    }
                    permit.success();
                    return Ok(v);
                }
                Err(e) => {
                    if e.is_pre_send() {
                        if !any_attempt_sent {
                            if let Some(guard) = rate_guard.as_mut() {
                                guard.charged = true;
                            }
                        }
                    } else {
                        any_attempt_sent = true;
                    }
                    last_err = Some(e);
                }
            }
            let err = match last_err.take() {
                Some(e) => e,
                None => {
                    permit.neutral();
                    return Err(RpcError::local_message(
                        StatusCode::Internal,
                        "resilience retry loop lost error",
                    ));
                }
            };
            let attempts_left = retry.as_ref().is_none_or(|p| attempt < p.max_attempts);
            let policy_retry = retry_marked
                && attempts_left
                && err.origin() != fh_rpc::Origin::Local
                && retry.as_ref().is_some_and(|p| p.should_retry(&err));
            let wait_retry = wait_ready
                && attempts_left
                && err.code() == StatusCode::Unavailable
                && err.origin() == fh_rpc::Origin::Transport
                && (opts.idempotent || err.is_pre_send());
            if !(policy_retry || wait_retry) {
                finish_breaker(permit, &Err(err.clone()));
                return Err(err);
            }
            if self.handle.is_closed() {
                permit.neutral();
                return Err(client_closed_error());
            }
            if opts.cancel_token.as_ref().is_some_and(|t| t.is_cancelled()) {
                permit.neutral();
                return Err(RpcError::cancelled());
            }
            // Verify a retry token is available before waiting; consume it
            // only after the backoff completes so cancellation/deadline/drop
            // during the wait cannot leak budget tokens.
            if let Some(budget) = &self.retry_budget {
                if !budget.has_retry_token() {
                    finish_breaker(permit, &Err(err.clone()));
                    return Err(err);
                }
            }
            let delay = match &retry {
                Some(p) => p.backoff(attempt.saturating_sub(1), jitter_sample()),
                None => default_ready_backoff(attempt),
            };
            attempt = attempt.saturating_add(1);
            if let Err(wait_err) =
                wait_retry_delay(&self.handle, delay, deadline, opts.cancel_token.as_ref()).await
            {
                finish_breaker(permit, &Err(wait_err.clone()));
                return Err(wait_err);
            }
            retry_token_due = true;
            retry_token_err = Some(err);
        }
    }

    /// Access the underlying client handle.
    pub fn handle(&self) -> &ClientHandle {
        &self.handle
    }
}

fn client_closed_error() -> RpcError {
    RpcError::local_message(StatusCode::Unavailable, "client is closed")
}

fn endpoint_failure_for_breaker(err: &RpcError) -> bool {
    match err.origin() {
        fh_rpc::Origin::Transport => matches!(
            err.code(),
            StatusCode::Unavailable
                | StatusCode::Internal
                | StatusCode::ResourceExhausted
                | StatusCode::DataLoss
                | StatusCode::Unknown
        ),
        // Remote Unavailable/Internal indicate backend unavailability; business
        // statuses (NotFound/InvalidArgument/etc.) and client cancellations or
        // deadlines are neutral.
        fh_rpc::Origin::Remote => matches!(
            err.code(),
            StatusCode::Unavailable | StatusCode::Internal | StatusCode::DataLoss
        ),
        fh_rpc::Origin::Local => false,
    }
}

fn finish_breaker(permit: BreakerPermit<'_>, result: &Result<(), RpcError>) {
    match result {
        Ok(()) => permit.success(),
        Err(e) if endpoint_failure_for_breaker(e) => permit.failure(),
        Err(_) => permit.neutral(),
    }
}

fn min_deadline(
    a: Option<tokio::time::Instant>,
    b: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

struct RateTokenGuard<'a> {
    rate: &'a RateLimiter,
    charged: bool,
}

impl Drop for RateTokenGuard<'_> {
    fn drop(&mut self) {
        if self.charged {
            self.rate.refund_one();
        }
    }
}

async fn wait_rate(
    rate: &RateLimiter,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
    handle: &ClientHandle,
) -> Result<(), RpcError> {
    let fut = rate.acquire();
    tokio::pin!(fut);
    wait_until_ready(fut, deadline, cancel, handle)
        .await
        .map(|_| ())
}

async fn wait_concurrency(
    limiter: &ConcurrencyLimiter,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
    handle: &ClientHandle,
) -> Result<ConcurrencyPermit, RpcError> {
    let fut = limiter.acquire();
    tokio::pin!(fut);
    wait_until_ready(fut, deadline, cancel, handle).await?
}

async fn wait_until_ready<F, T>(
    fut: F,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
    handle: &ClientHandle,
) -> Result<T, RpcError>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    let deadline_sleep = async {
        match deadline {
            Some(limit) => tokio::time::sleep_until(limit).await,
            None => std::future::pending::<()>().await,
        }
    };
    let cancel_fut = async {
        match cancel {
            Some(token) => token.cancelled().await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        biased;
        _ = handle.closed() => Err(client_closed_error()),
        _ = cancel_fut => Err(RpcError::cancelled()),
        _ = deadline_sleep => Err(RpcError::deadline_exceeded()),
        res = &mut fut => Ok(res),
    }
}

fn default_ready_backoff(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(6);
    let ms = 10u64.saturating_mul(1u64 << shift);
    Duration::from_millis(ms.min(1000))
}

async fn wait_retry_delay(
    handle: &ClientHandle,
    delay: Duration,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
) -> Result<(), RpcError> {
    if handle.is_closed() {
        return Err(client_closed_error());
    }
    if cancel.is_some_and(|t| t.is_cancelled()) {
        return Err(RpcError::cancelled());
    }
    if let Some(limit) = deadline {
        if tokio::time::Instant::now() >= limit {
            return Err(RpcError::deadline_exceeded());
        }
    }
    if delay.is_zero() {
        // Yield once instead of spinning in a single poll.
        tokio::task::yield_now().await;
        if handle.is_closed() {
            return Err(client_closed_error());
        }
        if cancel.is_some_and(|t| t.is_cancelled()) {
            return Err(RpcError::cancelled());
        }
        return Ok(());
    }
    let sleep_until = tokio::time::Instant::now().checked_add(delay);
    let sleep = async {
        match sleep_until {
            Some(target) => tokio::time::sleep_until(target).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(sleep);
    let deadline_fut = async {
        match deadline {
            Some(limit) => tokio::time::sleep_until(limit).await,
            None => std::future::pending::<()>().await,
        }
    };
    let cancel_fut = async {
        match cancel {
            Some(token) => token.cancelled().await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        biased;
        _ = handle.closed() => Err(client_closed_error()),
        _ = cancel_fut => Err(RpcError::cancelled()),
        _ = deadline_fut => Err(RpcError::deadline_exceeded()),
        _ = &mut sleep => Ok(()),
    }
}

#[cfg(test)]
#[allow(unused_imports)]
mod tests {
    use super::*;

    #[fh_rpc::service]
    pub trait HangSvc {
        async fn hang(&self, req: String) -> Result<String, RpcError>;
    }

    struct HangImpl {
        entered: Arc<std::sync::atomic::AtomicBool>,
        notify: Arc<tokio::sync::Notify>,
    }

    impl HangSvc for HangImpl {
        async fn hang(&self, _req: String) -> Result<String, RpcError> {
            self.entered
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self.notify.notify_waiters();
            std::future::pending::<()>().await;
            Ok(String::new())
        }
    }

    #[test]
    fn config_validation_rejects_bad_values() {
        let mut c = CircuitBreakerConfig {
            failure_rate_threshold: 0.0,
            ..Default::default()
        };
        assert!(c.validate().is_err());
        c.failure_rate_threshold = 1.5;
        assert!(c.validate().is_err());
        c = CircuitBreakerConfig {
            minimum_calls: 0,
            ..Default::default()
        };
        assert!(c.validate().is_err());
        assert!(ConcurrencyLimiter::new(0).is_err());
        assert!(RateLimiter::new(0, 1).is_err());
        assert!(RetryBudget::new(RetryBudgetConfig {
            initial_tokens: 99.0,
            max_tokens: 10.0,
            ..Default::default()
        })
        .is_err());
    }

    #[test]
    fn breaker_consecutive_failure_opens_and_half_open_recovers() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 3,
            minimum_calls: 100,
            open_duration: Duration::from_secs(5),
            half_open_success_threshold: 2,
            half_open_max_probes: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, false);
        b.record_at(t0, false, false);
        assert_eq!(b.state_at(t0), BreakerState::Closed);
        b.record_at(t0, false, false);
        assert_eq!(b.state_at(t0), BreakerState::Open);
        let err = b.try_acquire_at(t0 + Duration::from_secs(1)).unwrap_err();
        assert!(matches!(err, BreakerError::Open { .. }));
        let p = b.try_acquire_at(t0 + Duration::from_secs(5)).unwrap();
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(5)),
            BreakerState::HalfOpen
        );
        assert!(matches!(
            b.try_acquire_at(t0 + Duration::from_secs(5)),
            Err(BreakerError::HalfOpenBusy)
        ));
        p.success_at(t0 + Duration::from_secs(6));
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(6)),
            BreakerState::HalfOpen
        );
        let p = b.try_acquire_at(t0 + Duration::from_secs(6)).unwrap();
        p.success_at(t0 + Duration::from_secs(7));
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(7)),
            BreakerState::Closed
        );
    }

    #[test]
    fn breaker_rate_threshold_opens_and_clears_old_window() {
        let cfg = CircuitBreakerConfig {
            failure_rate_threshold: 0.5,
            minimum_calls: 4,
            consecutive_failure_threshold: 100,
            window: Duration::from_secs(10),
            open_duration: Duration::from_secs(30),
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, true);
        b.record_at(t0, false, true);
        b.record_at(t0, false, false);
        assert_eq!(b.state_at(t0), BreakerState::Closed);
        b.record_at(t0, false, false);
        assert_eq!(b.state_at(t0), BreakerState::Open);
    }

    #[test]
    fn breaker_half_open_failure_reopens() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            open_duration: Duration::from_secs(1),
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, false);
        assert_eq!(b.state_at(t0), BreakerState::Open);
        let p = b.try_acquire_at(t0 + Duration::from_secs(1)).unwrap();
        p.failure_at(t0 + Duration::from_secs(2));
        assert_eq!(b.state_at(t0 + Duration::from_secs(2)), BreakerState::Open);
        assert!(b.try_acquire_at(t0 + Duration::from_secs(2)).is_err());
    }

    #[test]
    fn breaker_drop_is_neutral() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let p = b.try_acquire().unwrap();
        drop(p);
        assert_eq!(b.state(), BreakerState::Closed);
        // Explicit failure outcomes still open the breaker.
        let p = b.try_acquire().unwrap();
        p.failure();
        assert_eq!(b.state(), BreakerState::Open);
    }

    #[test]
    fn rate_limiter_refills_deterministically() {
        let r = RateLimiter::new(10, 2).unwrap();
        let t0 = Instant::now();
        assert!(r.try_acquire_at(t0).is_ok());
        assert!(r.try_acquire_at(t0).is_ok());
        let err = r.try_acquire_at(t0).unwrap_err();
        assert!(err > Duration::ZERO);
        assert!(r.try_acquire_at(t0 + Duration::from_millis(100)).is_ok());
    }

    #[test]
    fn retry_budget_consumes_and_refills() {
        let b = RetryBudget::new(RetryBudgetConfig {
            max_tokens: 2.0,
            refill_per_success: 0.5,
            initial_tokens: 1.0,
        })
        .unwrap();
        assert!(b.try_acquire_retry());
        assert!(!b.try_acquire_retry());
        b.on_success();
        b.on_success();
        assert!(b.try_acquire_retry());
    }

    #[tokio::test]
    async fn concurrency_limiter_bounds_in_flight() {
        let l = ConcurrencyLimiter::new(1).unwrap();
        let p1 = l.try_acquire().unwrap();
        assert!(l.try_acquire().is_err());
        drop(p1);
        let p2 = l.try_acquire().unwrap();
        drop(p2);
        assert_eq!(l.available_permits(), 1);
    }
    #[test]
    fn stale_permits_do_not_mutate_new_epochs() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            open_duration: Duration::from_secs(1),
            half_open_max_probes: 2,
            half_open_success_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        // Old closed-state permit admitted before the breaker opens.
        let old = b.try_acquire_at(t0).unwrap();
        b.record_at(t0, false, false);
        assert_eq!(b.state_at(t0), BreakerState::Open);
        let probe = b.try_acquire_at(t0 + Duration::from_secs(1)).unwrap();
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(1)),
            BreakerState::HalfOpen
        );
        // Late success of the pre-open permit must be ignored.
        old.success_at(t0 + Duration::from_secs(1));
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(1)),
            BreakerState::HalfOpen
        );
        probe.success_at(t0 + Duration::from_secs(1));
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(1)),
            BreakerState::Closed
        );

        // Reopen and verify a stale half-open permit from the previous epoch
        // cannot close the breaker after the first probe failed and reopened it.
        b.record_at(t0 + Duration::from_secs(2), false, false);
        assert_eq!(b.state_at(t0 + Duration::from_secs(2)), BreakerState::Open);
        let p1 = b.try_acquire_at(t0 + Duration::from_secs(3)).unwrap();
        let p2 = b.try_acquire_at(t0 + Duration::from_secs(3)).unwrap();
        p1.failure_at(t0 + Duration::from_secs(3));
        assert_eq!(b.state_at(t0 + Duration::from_secs(3)), BreakerState::Open);
        p2.success_at(t0 + Duration::from_secs(3));
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(3)),
            BreakerState::Open,
            "stale half-open permit must not close the new epoch"
        );
    }

    #[test]
    fn validation_rejects_extreme_limits_and_retry_policies() {
        assert!(ConcurrencyLimiter::new(usize::MAX).is_err());
        let cfg = ResilienceConfig {
            max_concurrent: Some(usize::MAX),
            ..Default::default()
        };
        assert!(cfg.validate().is_err());
        let bad_retry = ResilienceConfig {
            retry: Some(RetryPolicy {
                max_attempts: 101,
                ..RetryPolicy::default()
            }),
            ..Default::default()
        };
        assert!(bad_retry.validate().is_err());
        let bad_backoff = ResilienceConfig {
            retry: Some(RetryPolicy {
                initial_backoff: Duration::from_secs(2),
                max_backoff: Duration::from_secs(1),
                ..RetryPolicy::default()
            }),
            ..Default::default()
        };
        assert!(bad_backoff.validate().is_err());
        let bad_budget = ResilienceConfig {
            retry: Some(RetryPolicy {
                total_budget: Some(Duration::from_secs(25 * 3600)),
                ..RetryPolicy::default()
            }),
            ..Default::default()
        };
        assert!(bad_budget.validate().is_err());
        assert!(validate_retry_policy_compat(&RetryPolicy {
            max_attempts: 0,
            ..RetryPolicy::default()
        })
        .is_err());
        assert!(validate_retry_policy_compat(&RetryPolicy {
            initial_backoff: Duration::ZERO,
            ..RetryPolicy::default()
        })
        .is_err());
        assert!(validate_retry_policy_compat(&RetryPolicy {
            jitter: f64::NAN,
            ..RetryPolicy::default()
        })
        .is_err());
    }

    #[tokio::test]
    async fn retry_wait_honors_cancel_before_deadline_and_extreme_delay() {
        let mut cfg = fh_rpc::ClientConfig {
            transport_mode: fh_rpc::TransportMode::Tcp,
            ..Default::default()
        };
        cfg.ipc.enabled = false;
        let client = fh_rpc::Client::new(cfg).await.unwrap();
        let handle = client.handle();
        let (cancel, token) = fh_rpc::CancelToken::new();
        cancel.cancel();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let err = wait_retry_delay(
            &handle,
            Duration::from_secs(10),
            Some(deadline),
            Some(&token),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::Cancelled);
        let err = wait_retry_delay(&handle, Duration::MAX, None, Some(&token))
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Cancelled);
        // Zero-delay path yields instead of spinning and checks cancellation.
        let err = wait_retry_delay(&handle, Duration::ZERO, None, Some(&token))
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Cancelled);
        // Closing the client interrupts a retry backoff promptly.
        let (tx, rx) = tokio::sync::oneshot::channel();
        let wait_handle = handle.clone();
        let task = tokio::spawn(async move {
            let res = wait_retry_delay(&wait_handle, Duration::from_secs(60), None, None).await;
            let _ = tx.send(res);
        });
        tokio::task::yield_now().await;
        client.close().await;
        let res = tokio::time::timeout(Duration::from_secs(1), rx)
            .await
            .expect("close did not wake retry wait")
            .unwrap();
        assert_eq!(res.unwrap_err().code(), StatusCode::Unavailable);
        task.await.unwrap();
    }

    #[test]
    fn rate_limiter_does_not_grant_extra_tokens_on_clock_regression() {
        let r = RateLimiter::new(10, 2).unwrap();
        let t0 = Instant::now();
        assert!(r.try_acquire_at(t0).is_ok());
        assert!(r.try_acquire_at(t0).is_ok());
        assert!(r.try_acquire_at(t0 - Duration::from_secs(5)).is_err());
        assert!(r.try_acquire_at(t0).is_err());
        assert!(r.try_acquire_at(t0 + Duration::from_millis(100)).is_ok());
    }

    #[test]
    fn half_open_multiple_probes_wait_for_outstanding_before_closing() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            open_duration: Duration::from_secs(1),
            half_open_max_probes: 2,
            half_open_success_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, false);
        let t1 = t0 + Duration::from_secs(1);
        let p1 = b.try_acquire_at(t1).unwrap();
        let p2 = b.try_acquire_at(t1).unwrap();
        p1.success_at(t1);
        // Threshold met but p2 is still in flight: state stays HalfOpen and no
        // new probes are admitted.
        assert_eq!(b.state_at(t1), BreakerState::HalfOpen);
        assert!(matches!(
            b.try_acquire_at(t1),
            Err(BreakerError::HalfOpenBusy)
        ));
        p2.failure_at(t1);
        assert_eq!(b.state_at(t1), BreakerState::Open);
        // Next cooldown probe can close.
        let t2 = t1 + Duration::from_secs(1);
        let p3 = b.try_acquire_at(t2).unwrap();
        p3.success_at(t2);
        assert_eq!(b.state_at(t2), BreakerState::Closed);
    }

    #[test]
    fn record_at_uses_half_open_parameter() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            open_duration: Duration::from_secs(1),
            half_open_max_probes: 1,
            half_open_success_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, false);
        let t1 = t0 + Duration::from_secs(1);
        let permit = b.try_acquire_at(t1).unwrap();
        std::mem::forget(permit);
        // half_open=false must not consume/close a HalfOpen probe.
        b.record_at(t1, false, true);
        assert_eq!(b.state_at(t1), BreakerState::HalfOpen);
        b.record_at(t1, true, true);
        assert_eq!(b.state_at(t1), BreakerState::Closed);
    }

    #[test]
    fn record_at_lazy_half_open_accepts_probe_result() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            open_duration: Duration::from_secs(1),
            half_open_max_probes: 1,
            half_open_success_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, false);
        let t1 = t0 + Duration::from_secs(1);
        assert_eq!(b.state_at(t1), BreakerState::HalfOpen);
        // Internal state was lazily Open; a half_open=true outcome must apply.
        b.record_at(t1, true, true);
        assert_eq!(b.state_at(t1), BreakerState::Closed);
    }

    #[test]
    fn neutral_permit_releases_half_open_probe_slot() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            open_duration: Duration::from_secs(1),
            half_open_max_probes: 1,
            half_open_success_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, false);
        let t1 = t0 + Duration::from_secs(1);
        let p = b.try_acquire_at(t1).unwrap();
        p.neutral();
        assert_eq!(b.state_at(t1), BreakerState::HalfOpen);
        let p2 = b.try_acquire_at(t1).unwrap();
        p2.success_at(t1);
        assert_eq!(b.state_at(t1), BreakerState::Closed);
    }

    #[test]
    fn deferred_permit_drop_is_neutral_during_admission() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            open_duration: Duration::from_secs(1),
            half_open_max_probes: 1,
            half_open_success_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        let deferred = b.try_acquire_at_deferred(t0).unwrap();
        drop(deferred);
        assert_eq!(b.state_at(t0), BreakerState::Closed);
        // Half-open deferred probe also releases its slot on neutral drop.
        b.record_at(t0, false, false);
        let t1 = t0 + Duration::from_secs(1);
        let probe = b.try_acquire_at_deferred(t1).unwrap();
        drop(probe);
        assert_eq!(b.state_at(t1), BreakerState::HalfOpen);
        let p = b.try_acquire_at(t1).unwrap();
        p.success_at(t1);
        assert_eq!(b.state_at(t1), BreakerState::Closed);
    }

    #[test]
    fn breaker_window_prunes_expired_out_of_order_samples() {
        let cfg = CircuitBreakerConfig {
            failure_rate_threshold: 0.5,
            minimum_calls: 3,
            consecutive_failure_threshold: 100,
            window: Duration::from_secs(10),
            open_duration: Duration::from_secs(30),
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        // Latest event time is t0+20s; a late out-of-order t0 failure is
        // outside the 10s window relative to that latest event time.
        b.record_at(t0 + Duration::from_secs(20), false, true);
        b.record_at(t0, false, false);
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(20)),
            BreakerState::Closed,
            "expired out-of-order sample must not count toward failure rate"
        );
        b.record_at(t0 + Duration::from_secs(20), false, false);
        b.record_at(t0 + Duration::from_secs(20), false, false);
        assert_eq!(b.state_at(t0 + Duration::from_secs(20)), BreakerState::Open);
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limiter_acquire_uses_virtual_time_and_extreme_rate_is_bounded() {
        let limiter = std::sync::Arc::new(RateLimiter::new(1, 1).unwrap());
        limiter.acquire().await;
        let l2 = std::sync::Arc::clone(&limiter);
        let waiter = tokio::spawn(async move { l2.acquire().await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "rate limiter must wait for refill");
        tokio::time::advance(Duration::from_millis(999)).await;
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter did not wake after one second")
            .unwrap();

        // Maximum rate must not produce a zero-duration tight loop.
        let fast = std::sync::Arc::new(RateLimiter::new(u32::MAX, 1).unwrap());
        fast.acquire().await;
        let f2 = std::sync::Arc::clone(&fast);
        let waiter = tokio::spawn(async move { f2.acquire().await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        tokio::time::advance(Duration::from_micros(1)).await;
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("extreme-rate waiter did not wake")
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn rate_token_refunded_when_concurrency_admission_fails() {
        let mut cfg = fh_rpc::ClientConfig {
            transport_mode: fh_rpc::TransportMode::Tcp,
            ..Default::default()
        };
        cfg.ipc.enabled = false;
        let client = fh_rpc::Client::new(cfg).await.unwrap();
        let mut resilient = ResilientClient::new(
            client.handle(),
            ResilienceConfig {
                breaker: CircuitBreakerConfig {
                    consecutive_failure_threshold: 100,
                    ..Default::default()
                },
                max_concurrent: Some(1),
                rate_limit: Some((1, 1)),
                retry: None,
                retry_budget: None,
            },
        )
        .unwrap();
        let limiter = ConcurrencyLimiter::new(1).unwrap();
        let held = limiter.try_acquire().unwrap();
        resilient.concurrency = Some(limiter);
        let err = resilient
            .call_unary(
                "Svc/m",
                vec![1, 2, 3],
                CallOptions::default().with_deadline(Duration::from_millis(50)),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::DeadlineExceeded);
        let tokens = resilient
            .rate
            .as_ref()
            .unwrap()
            .bucket
            .lock()
            .unwrap()
            .tokens;
        assert!(
            (tokens - 1.0).abs() < 1e-9,
            "rate token was not refunded after failed admission: {tokens}"
        );
        assert_eq!(resilient.breaker().state(), BreakerState::Closed);
        drop(held);
        client.close().await;
    }

    #[test]
    fn retry_budget_accumulates_fractional_refills_and_rejects_extreme_max() {
        let b = RetryBudget::new(RetryBudgetConfig {
            max_tokens: 1.0,
            refill_per_success: 0.1,
            initial_tokens: 0.0,
        })
        .unwrap();
        for _ in 0..10 {
            b.on_success();
        }
        assert!(b.tokens() >= 1.0 - 1e-12, "tokens={}", b.tokens());
        assert!(b.try_acquire_retry());
        assert!(!b.try_acquire_retry());
        assert!(RetryBudget::new(RetryBudgetConfig {
            max_tokens: 1e300,
            refill_per_success: 0.1,
            initial_tokens: 1e300,
        })
        .is_err());
    }

    #[test]
    fn breaker_older_failure_after_newer_success_does_not_open() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            failure_rate_threshold: 1.0,
            minimum_calls: 10,
            window: Duration::from_secs(10),
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0 + Duration::from_secs(5), false, true);
        // Delayed older failure timestamp must not override the newer success.
        b.record_at(t0, false, false);
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(5)),
            BreakerState::Closed
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limiter_tokio_timestamps_share_virtual_clock() {
        let r = RateLimiter::new(1, 1).unwrap();
        let t0 = tokio::time::Instant::now();
        r.try_acquire_at_tokio(t0).unwrap();
        assert!(r.try_acquire_at_tokio(t0).is_err());
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(r.try_acquire().is_err());
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(r.try_acquire().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn local_presend_rejection_refunds_rate_token() {
        let mut cfg = fh_rpc::ClientConfig {
            transport_mode: fh_rpc::TransportMode::Tcp,
            ..Default::default()
        };
        cfg.ipc.enabled = false;
        let client = fh_rpc::Client::new(cfg).await.unwrap();
        let resilient = ResilientClient::new(
            client.handle(),
            ResilienceConfig {
                breaker: CircuitBreakerConfig {
                    consecutive_failure_threshold: 100,
                    ..Default::default()
                },
                max_concurrent: Some(1),
                rate_limit: Some((1, 1)),
                retry: None,
                retry_budget: None,
            },
        )
        .unwrap();
        for _ in 0..2 {
            let err = resilient
                .call_unary("bad-route", vec![], CallOptions::default())
                .await
                .unwrap_err();
            assert_eq!(
                err.code(),
                StatusCode::InvalidArgument,
                "local validation should not consume the rate token"
            );
        }
        client.close().await;
    }

    #[test]
    fn minimum_calls_above_window_bound_is_rejected() {
        let cfg = CircuitBreakerConfig {
            minimum_calls: 4097,
            ..Default::default()
        };
        assert!(cfg.validate().is_err());
        let ok = CircuitBreakerConfig {
            minimum_calls: 4096,
            ..Default::default()
        };
        assert!(ok.validate().is_ok());
    }

    #[tokio::test]
    async fn wait_until_ready_checks_cancel_and_deadline_before_admission() {
        let mut cfg = fh_rpc::ClientConfig {
            transport_mode: fh_rpc::TransportMode::Tcp,
            ..Default::default()
        };
        cfg.ipc.enabled = false;
        let client = fh_rpc::Client::new(cfg).await.unwrap();
        let handle = client.handle();
        let limiter = ConcurrencyLimiter::new(1).unwrap();
        let (cancel, token) = fh_rpc::CancelToken::new();
        cancel.cancel();
        let res = wait_until_ready(limiter.acquire(), None, Some(&token), &handle).await;
        assert!(res.is_err());
        // Canceled admission must not consume the permit/token.
        let permit = limiter
            .try_acquire()
            .expect("canceled wait consumed permit");
        drop(permit);
        let past = tokio::time::Instant::now() - Duration::from_millis(1);
        let res = wait_until_ready(limiter.acquire(), Some(past), None, &handle).await;
        assert!(res.is_err());
        let permit = limiter.try_acquire().expect("expired wait consumed permit");
        drop(permit);
        client.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limiter_explicit_std_timestamps_are_deterministic() {
        let r = RateLimiter::new(1, 1).unwrap();
        let t = std::time::Instant::now();
        r.try_acquire_at(t).unwrap();
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(
            r.try_acquire_at(t).is_err(),
            "the same explicit timestamp must map identically after virtual time advances"
        );
        assert!(
            r.try_acquire_at(t + Duration::from_secs(1)).is_ok(),
            "explicit std timestamp differences must be preserved"
        );
        // Tokio explicit timestamps use the virtual clock domain.
        let r2 = RateLimiter::new(1, 1).unwrap();
        let t0 = tokio::time::Instant::now();
        r2.try_acquire_at_tokio(t0).unwrap();
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(r2.try_acquire().is_err());
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(r2.try_acquire().is_ok());
    }

    #[test]
    fn rate_guard_drop_only_refunds_when_charged() {
        let r = RateLimiter::new(10, 1).unwrap();
        let t0 = Instant::now();
        r.try_acquire_at(t0).unwrap();
        {
            let mut guard = RateTokenGuard {
                rate: &r,
                charged: true,
            };
            // In-flight attempt: request may already be on the wire, so a
            // dropped future must keep the token consumed.
            guard.charged = false;
        }
        assert!(r.try_acquire_at(t0).is_err());
        // Explicit pre-send failure restores refundability.
        let guard = RateTokenGuard {
            rate: &r,
            charged: true,
        };
        drop(guard);
        assert!(r.try_acquire_at(t0).is_ok());
    }

    #[test]
    fn breaker_consecutive_failures_ignore_rate_window_and_respect_sample_bound() {
        let cfg = CircuitBreakerConfig {
            failure_rate_threshold: 1.0,
            minimum_calls: 100,
            consecutive_failure_threshold: 3,
            window: Duration::from_secs(10),
            open_duration: Duration::from_secs(30),
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0, false, false);
        b.record_at(t0 + Duration::from_secs(20), false, false);
        b.record_at(t0 + Duration::from_secs(40), false, false);
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(40)),
            BreakerState::Open,
            "spaced failures must still trip the consecutive threshold"
        );
        let over = CircuitBreakerConfig {
            consecutive_failure_threshold: 4097,
            ..Default::default()
        };
        assert!(over.validate().is_err());
        let at_bound = CircuitBreakerConfig {
            consecutive_failure_threshold: 4096,
            ..Default::default()
        };
        assert!(at_bound.validate().is_ok());
    }

    #[test]
    fn breaker_late_old_failure_uses_latest_event_time_for_cooldown() {
        let cfg = CircuitBreakerConfig {
            failure_rate_threshold: 1.0,
            minimum_calls: 2,
            consecutive_failure_threshold: 100,
            window: Duration::from_secs(200),
            open_duration: Duration::from_secs(30),
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let t0 = Instant::now();
        b.record_at(t0 + Duration::from_secs(100), false, false);
        // Late out-of-order failure triggers the rate threshold; cooldown must
        // start at the latest event time, not the old timestamp.
        b.record_at(t0, false, false);
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(105)),
            BreakerState::Open
        );
        assert_eq!(
            b.state_at(t0 + Duration::from_secs(130)),
            BreakerState::HalfOpen
        );
    }

    #[test]
    fn retry_budget_tiny_refill_accumulates_and_never_snaps_above_max() {
        let tiny = RetryBudget::new(RetryBudgetConfig {
            max_tokens: 1.0,
            refill_per_success: 5e-10,
            initial_tokens: 0.0,
        })
        .unwrap();
        tiny.on_success();
        assert!(
            tiny.tokens() > 0.0,
            "tiny positive refill must not round to zero"
        );
        let capped = RetryBudget::new(RetryBudgetConfig {
            max_tokens: 0.999_999_999_5,
            refill_per_success: 0.999_999_999_5,
            initial_tokens: 0.0,
        })
        .unwrap();
        capped.on_success();
        assert!(
            capped.tokens() <= 0.999_999_999_5,
            "snapping must never exceed max_tokens: {}",
            capped.tokens()
        );
    }

    #[test]
    fn retry_budget_rejects_refill_below_f64_resolution_at_max_tokens() {
        let cfg = RetryBudgetConfig {
            max_tokens: 1e9,
            refill_per_success: 1e-8,
            initial_tokens: 999_999_999.0,
        };
        assert!(cfg.validate().is_err());
        let ok = RetryBudgetConfig {
            max_tokens: 1e9,
            refill_per_success: 1e-6,
            initial_tokens: 999_999_999.0,
        };
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn retry_budget_epsilon_predicate_matches_consumption_boundary() {
        let b = RetryBudget::new(RetryBudgetConfig {
            max_tokens: 2.0,
            refill_per_success: 0.0,
            initial_tokens: 0.999_999_999_5,
        })
        .unwrap();
        assert!(b.has_retry_token());
        assert!(b.try_acquire_retry());
        assert!(!b.try_acquire_retry());
        assert!(!b.has_retry_token());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::field_reassign_with_default)]
    async fn dropped_inflight_call_does_not_refund_rate_token() {
        tokio::time::timeout(Duration::from_secs(20), async {
            let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let notify = Arc::new(tokio::sync::Notify::new());
            let mut scfg = fh_rpc::ServerConfig::default();
            scfg.ipc.enabled = false;
            let mut server = fh_rpc::Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
                .await
                .unwrap();
            let addr = server.local_addr();
            register_hang_svc(
                &mut server,
                HangImpl {
                    entered: Arc::clone(&entered),
                    notify: Arc::clone(&notify),
                },
            )
            .unwrap();
            let resolver = Arc::new(fh_rpc::StaticResolver::new());
            resolver.insert("HangSvc", vec![addr]);
            let mut ccfg = fh_rpc::ClientConfig::default();
            ccfg.transport_mode = fh_rpc::TransportMode::Tcp;
            ccfg.ipc.enabled = false;
            ccfg.resolver = resolver;
            let client = fh_rpc::Client::new(ccfg).await.unwrap();
            let resilient = Arc::new(
                ResilientClient::new(
                    client.handle(),
                    ResilienceConfig {
                        breaker: CircuitBreakerConfig {
                            consecutive_failure_threshold: 100,
                            ..Default::default()
                        },
                        max_concurrent: None,
                        rate_limit: Some((1, 1)),
                        retry: None,
                        retry_budget: None,
                    },
                )
                .unwrap(),
            );
            let req = client.handle().encode_request("hang").unwrap();
            let call = {
                let resilient = Arc::clone(&resilient);
                tokio::spawn(async move {
                    resilient
                        .call_unary(
                            "HangSvc/hang",
                            req,
                            CallOptions::default().with_deadline(Duration::from_secs(5)),
                        )
                        .await
                })
            };
            let wait = async {
                loop {
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if entered.load(std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                    notified.await;
                }
            };
            tokio::time::timeout(Duration::from_secs(5), wait)
                .await
                .expect("server never entered handler");
            call.abort();
            let _ = call.await;
            // Inspect the bucket directly: refill happens only on acquire, so
            // this is deterministic and independent of wall-clock elapsed time.
            let tokens = resilient
                .rate
                .as_ref()
                .unwrap()
                .bucket
                .lock()
                .unwrap()
                .tokens;
            assert!(
                tokens < 1e-9,
                "in-flight dropped call refunded rate token: {tokens}"
            );
            client.close().await;
            server.shutdown().await;
        })
        .await
        .expect("dropped-inflight rate token test timed out");
    }
}
