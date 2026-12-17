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
        if self.consecutive_failure_threshold == 0 {
            return Err(ConfigError(
                "consecutive_failure_threshold must be >= 1".into(),
            ));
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
    consecutive_failures: u32,
    opened_at: Instant,
    half_open_in_flight: u32,
    half_open_successes: u32,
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

/// RAII permit representing one admitted call. Dropping without an outcome
/// records a failure (cancellation/timeout counts against the breaker).
#[derive(Debug)]
pub struct BreakerPermit<'a> {
    breaker: &'a CircuitBreaker,
    half_open: bool,
    finished: bool,
}

impl<'a> BreakerPermit<'a> {
    /// Record a successful call outcome.
    pub fn success(mut self) {
        self.finished = true;
        self.breaker.record_at(Instant::now(), self.half_open, true);
    }

    /// Record a failed call outcome.
    pub fn failure(mut self) {
        self.finished = true;
        self.breaker
            .record_at(Instant::now(), self.half_open, false);
    }

    /// Record a successful call outcome at an explicit timestamp.
    pub fn success_at(mut self, now: Instant) {
        self.finished = true;
        self.breaker.record_at(now, self.half_open, true);
    }

    /// Record a failed call outcome at an explicit timestamp.
    pub fn failure_at(mut self, now: Instant) {
        self.finished = true;
        self.breaker.record_at(now, self.half_open, false);
    }
}

impl Drop for BreakerPermit<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.breaker
                .record_at(Instant::now(), self.half_open, false);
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
                consecutive_failures: 0,
                opened_at: Instant::now(),
                half_open_in_flight: 0,
                half_open_successes: 0,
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
        let mut inner = self.lock();
        match inner.state {
            BreakerState::Closed => Ok(BreakerPermit {
                breaker: self,
                half_open: false,
                finished: false,
            }),
            BreakerState::Open => {
                let elapsed = now.saturating_duration_since(inner.opened_at);
                if elapsed >= self.config.open_duration {
                    inner.state = BreakerState::HalfOpen;
                    inner.half_open_in_flight = 0;
                    inner.half_open_successes = 0;
                    inner.half_open_in_flight = 1;
                    Ok(BreakerPermit {
                        breaker: self,
                        half_open: true,
                        finished: false,
                    })
                } else {
                    Err(BreakerError::Open {
                        retry_after: self.config.open_duration - elapsed,
                    })
                }
            }
            BreakerState::HalfOpen => {
                if inner.half_open_in_flight >= self.config.half_open_max_probes {
                    Err(BreakerError::HalfOpenBusy)
                } else {
                    inner.half_open_in_flight += 1;
                    Ok(BreakerPermit {
                        breaker: self,
                        half_open: true,
                        finished: false,
                    })
                }
            }
        }
    }

    /// Record an outcome directly (convenience for tests/tools). Prefer the
    /// RAII permit returned by [`Self::try_acquire`] in production paths.
    pub fn record_at(&self, now: Instant, half_open: bool, ok: bool) {
        let mut inner = self.lock();
        if half_open || inner.state == BreakerState::HalfOpen {
            inner.half_open_in_flight = inner.half_open_in_flight.saturating_sub(1);
            if ok {
                inner.half_open_successes += 1;
                if inner.half_open_successes >= self.config.half_open_success_threshold {
                    inner.state = BreakerState::Closed;
                    inner.window.clear();
                    inner.consecutive_failures = 0;
                    inner.half_open_in_flight = 0;
                    inner.half_open_successes = 0;
                }
            } else {
                inner.state = BreakerState::Open;
                inner.opened_at = now;
                inner.half_open_in_flight = 0;
                inner.half_open_successes = 0;
                inner.window.clear();
                inner.consecutive_failures = 0;
            }
            return;
        }
        // Closed state observation.
        inner.window.push_back((now, ok));
        let cutoff = now.checked_sub(self.config.window);
        while let Some(&(ts, _)) = inner.window.front() {
            if cutoff.is_some_and(|c| ts < c) {
                inner.window.pop_front();
            } else {
                break;
            }
        }
        if ok {
            inner.consecutive_failures = 0;
        } else {
            inner.consecutive_failures = inner.consecutive_failures.saturating_add(1);
        }
        let failures = inner.window.iter().filter(|(_, ok)| !*ok).count() as f64;
        let total = inner.window.len() as f64;
        let rate_trip = total >= f64::from(self.config.minimum_calls)
            && total > 0.0
            && failures / total >= self.config.failure_rate_threshold;
        let consecutive_trip =
            inner.consecutive_failures >= self.config.consecutive_failure_threshold;
        if (rate_trip || consecutive_trip) && inner.state == BreakerState::Closed {
            inner.state = BreakerState::Open;
            inner.opened_at = now;
            inner.half_open_in_flight = 0;
            inner.half_open_successes = 0;
            inner.window.clear();
            inner.consecutive_failures = 0;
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
        inner.state = BreakerState::Closed;
        inner.window.clear();
        inner.consecutive_failures = 0;
        inner.half_open_in_flight = 0;
        inner.half_open_successes = 0;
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

struct TokenBucket {
    tokens: f64,
    last: Instant,
}

/// Client-side token-bucket rate limiter. `try_acquire_at` allows deterministic
/// unit tests without real sleeps.
pub struct RateLimiter {
    rate_per_second: f64,
    burst: f64,
    bucket: Mutex<TokenBucket>,
}

impl fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RateLimiter")
            .field("rate_per_second", &self.rate_per_second)
            .field("burst", &self.burst)
            .finish()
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
                last: Instant::now(),
            }),
        })
    }

    fn refill(&self, bucket: &mut TokenBucket, now: Instant) {
        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rate_per_second).min(self.burst);
        bucket.last = now;
    }

    /// Try to consume one token at an explicit timestamp.
    pub fn try_acquire_at(&self, now: Instant) -> Result<(), Duration> {
        let mut bucket = self.bucket.lock().unwrap_or_else(|e| e.into_inner());
        self.refill(&mut bucket, now);
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            Ok(())
        } else {
            let missing = 1.0 - bucket.tokens;
            Err(Duration::from_secs_f64(missing / self.rate_per_second))
        }
    }

    /// Try to consume one token immediately.
    pub fn try_acquire(&self) -> Result<(), Duration> {
        self.try_acquire_at(Instant::now())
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
        if !(self.max_tokens > 0.0 && self.max_tokens.is_finite()) {
            return Err(ConfigError("max_tokens must be > 0".into()));
        }
        if !(self.refill_per_success >= 0.0 && self.refill_per_success.is_finite()) {
            return Err(ConfigError("refill_per_success must be >= 0".into()));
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

    /// Consume one retry token if available.
    pub fn try_acquire_retry(&self) -> bool {
        let mut tokens = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Replenish after a successful call.
    pub fn on_success(&self) {
        let mut tokens = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        *tokens = (*tokens + self.config.refill_per_success).min(self.config.max_tokens);
    }

    /// Current token count.
    pub fn tokens(&self) -> f64 {
        *self.tokens.lock().unwrap_or_else(|e| e.into_inner())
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
        if self.max_concurrent == Some(0) {
            return Err(ConfigError("max_concurrent must be >= 1".into()));
        }
        if let Some((rate, burst)) = self.rate_limit {
            if rate == 0 || burst == 0 {
                return Err(ConfigError("rate_limit rate/burst must be >= 1".into()));
            }
        }
        if let Some(p) = &self.retry {
            if p.max_attempts == 0 {
                return Err(ConfigError("retry.max_attempts must be >= 1".into()));
            }
            if !(0.0..=1.0).contains(&p.jitter) || !p.jitter.is_finite() {
                return Err(ConfigError("retry.jitter must be in [0, 1]".into()));
            }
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
    /// retry/idempotency markers cleared to avoid double retries). Retries
    /// require `opts.idempotent` to be set — either explicitly or via the
    /// `#[fh_rpc(idempotent)]` method attribute — and a `RetryPolicy` from
    /// `opts.retry` or [`ResilienceConfig::retry`].
    pub async fn call_unary(
        &self,
        route: &str,
        req: Vec<u8>,
        opts: CallOptions,
    ) -> Result<Message, RpcError> {
        let now = Instant::now();
        let start = tokio::time::Instant::now();
        let call_deadline = opts.deadline.and_then(|d| start.checked_add(d));
        let retry = opts.retry.clone().or_else(|| self.retry.clone());
        let retry_marked = opts.idempotent && retry.is_some();
        let wait_ready = opts.wait_for_ready;
        let budget_deadline = retry
            .as_ref()
            .and_then(|p| p.total_budget)
            .and_then(|b| start.checked_add(b));

        // Admission: breaker → rate limit → concurrency. Breaker rejection is
        // immediate and does not consume admission tokens.
        let permit = match self.breaker.try_acquire_at(now) {
            Ok(p) => p,
            Err(e) => {
                return Err(RpcError::local_message(
                    StatusCode::Unavailable,
                    e.to_string(),
                ))
            }
        };

        // Rate limit and concurrency admission honor cancellation/deadline.
        if let Some(rate) = &self.rate {
            let deadline = min_deadline(call_deadline, budget_deadline);
            if let Err(e) = wait_rate(rate, deadline, opts.cancel_token.as_ref()).await {
                permit.failure();
                return Err(e);
            }
        }
        let _guard = if let Some(limiter) = &self.concurrency {
            let deadline = min_deadline(call_deadline, budget_deadline);
            match wait_concurrency(limiter, deadline, opts.cancel_token.as_ref()).await {
                Ok(g) => Some(g),
                Err(e) => {
                    permit.failure();
                    return Err(e);
                }
            }
        } else {
            None
        };

        let deadline = min_deadline(call_deadline, budget_deadline);
        let mut attempt: u32 = 1;
        let mut last_err: Option<RpcError> = None;
        loop {
            let now = tokio::time::Instant::now();
            if let Some(limit) = deadline {
                if now >= limit {
                    let err = last_err
                        .filter(|e| e.code() == StatusCode::DeadlineExceeded)
                        .unwrap_or_else(RpcError::deadline_exceeded);
                    permit.failure();
                    return Err(err);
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
            let result = self
                .handle
                .call_unary_bytes(route, req.clone(), inner_opts)
                .await;
            let err = match result {
                Ok(v) => {
                    if let Some(budget) = &self.retry_budget {
                        budget.on_success();
                    }
                    permit.success();
                    return Ok(v);
                }
                Err(e) => e,
            };
            let policy_retry = retry_marked && retry.as_ref().is_some_and(|p| p.should_retry(&err));
            let wait_retry = wait_ready && err.code() == StatusCode::Unavailable;
            let attempts_left = retry.as_ref().is_none_or(|p| attempt < p.max_attempts);
            let can_retry = (policy_retry && attempts_left) || wait_retry;
            if !can_retry || opts.cancel_token.as_ref().is_some_and(|t| t.is_cancelled()) {
                permit.failure();
                return Err(err);
            }
            if policy_retry {
                if let Some(budget) = &self.retry_budget {
                    if !budget.try_acquire_retry() {
                        permit.failure();
                        return Err(err);
                    }
                }
            }
            let delay = retry
                .as_ref()
                .map(|p| p.backoff(attempt.saturating_sub(1), 0.5))
                .unwrap_or(Duration::ZERO);
            last_err = Some(err);
            attempt = attempt.saturating_add(1);
            if let Err(e) = wait_retry_delay(delay, deadline, opts.cancel_token.as_ref()).await {
                permit.failure();
                return Err(e);
            }
        }
    }

    /// Access the underlying client handle.
    pub fn handle(&self) -> &ClientHandle {
        &self.handle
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

async fn wait_rate(
    rate: &RateLimiter,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
) -> Result<(), RpcError> {
    let fut = rate.acquire();
    tokio::pin!(fut);
    wait_until_ready(fut, deadline, cancel).await.map(|_| ())
}

async fn wait_concurrency(
    limiter: &ConcurrencyLimiter,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
) -> Result<ConcurrencyPermit, RpcError> {
    let fut = limiter.acquire();
    tokio::pin!(fut);
    wait_until_ready(fut, deadline, cancel).await?
}

async fn wait_until_ready<F, T>(
    fut: F,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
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
        res = &mut fut => Ok(res),
        _ = cancel_fut => Err(RpcError::local_message(StatusCode::Cancelled, "call cancelled")),
        _ = deadline_sleep => Err(RpcError::deadline_exceeded()),
    }
}

async fn wait_retry_delay(
    delay: Duration,
    deadline: Option<tokio::time::Instant>,
    cancel: Option<&fh_rpc::CancelToken>,
) -> Result<(), RpcError> {
    if delay.is_zero() {
        if cancel.is_some_and(|t| t.is_cancelled()) {
            return Err(RpcError::local_message(
                StatusCode::Cancelled,
                "call cancelled",
            ));
        }
        if let Some(limit) = deadline {
            if tokio::time::Instant::now() >= limit {
                return Err(RpcError::deadline_exceeded());
            }
        }
        return Ok(());
    }
    let sleep_until = tokio::time::Instant::now() + delay;
    let target = match deadline {
        Some(limit) if limit < sleep_until => {
            tokio::time::sleep_until(limit).await;
            return Err(RpcError::deadline_exceeded());
        }
        _ => sleep_until,
    };
    let sleep = tokio::time::sleep_until(target);
    tokio::pin!(sleep);
    let cancel_fut = async {
        match cancel {
            Some(token) => token.cancelled().await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        biased;
        _ = &mut sleep => Ok(()),
        _ = cancel_fut => Err(RpcError::local_message(StatusCode::Cancelled, "call cancelled")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn breaker_drop_marks_failure() {
        let cfg = CircuitBreakerConfig {
            consecutive_failure_threshold: 1,
            ..Default::default()
        };
        let b = CircuitBreaker::new(cfg).unwrap();
        let p = b.try_acquire().unwrap();
        drop(p);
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
}
