//! Tracing helpers: Span construction, field recording and event gating
//! (DESIGN 11). `tracing` is a required dependency; no subscriber is bundled.

use std::time::Instant;

use tracing::{field::Empty, Level, Span};

use crate::config::EventLevel;
use crate::error::StatusCode;
use crate::proto::{CallMode, TraceContext};
use crate::transport::TransportKind;

/// Generate a random non-zero 128-bit trace id.
pub(crate) fn generate_trace_id() -> u128 {
    let mut buf = [0u8; 16];
    match getrandom::fill(&mut buf) {
        Ok(()) => {
            let v = u128::from_le_bytes(buf);
            if v == 0 {
                1
            } else {
                v
            }
        }
        Err(_) => 1,
    }
}

/// Generate a random non-zero 64-bit span id.
pub(crate) fn generate_span_id() -> u64 {
    let mut buf = [0u8; 8];
    match getrandom::fill(&mut buf) {
        Ok(()) => {
            let v = u64::from_le_bytes(buf);
            if v == 0 {
                1
            } else {
                v
            }
        }
        Err(_) => 1,
    }
}

fn trace_id_str(id: u128) -> String {
    format!("{id:032x}")
}

fn span_id_str(id: u64) -> String {
    format!("{id:016x}")
}

/// Split a route `"Service/method"` into its components.
pub(crate) fn split_route(route: &str) -> (&str, &str) {
    match route.split_once('/') {
        Some((s, m)) => (s, m),
        None => (route, ""),
    }
}

/// New client-side trace identifiers for one call.
pub(crate) fn new_client_trace() -> TraceContext {
    TraceContext {
        trace_id: generate_trace_id(),
        span_id: generate_span_id(),
        trace_flags: crate::proto::preamble::TRACE_FLAG_SAMPLED,
    }
}

/// Create a client or server span with the DESIGN fields.
#[allow(clippy::too_many_arguments)]
pub(crate) fn make_span(
    server: bool,
    route: &str,
    mode: CallMode,
    call_id: u64,
    transport: TransportKind,
    trace_id: u128,
    span_id: u64,
    parent_span_id: Option<u64>,
    sampled: bool,
) -> Span {
    if !tracing::span_enabled!(Level::INFO) {
        return Span::none();
    }
    let (service, method) = split_route(route);
    let name = if server {
        format!("fh_rpc.server {service}/{method}")
    } else {
        format!("fh_rpc.client {service}/{method}")
    };
    let trace_id = trace_id_str(trace_id);
    let span_id = span_id_str(span_id);
    let parent = parent_span_id.map(span_id_str);
    macro_rules! build_span {
        ($literal:literal) => {
            tracing::span!(
                Level::INFO,
                $literal,
                rpc.system = "fh_rpc",
                rpc.transport = transport.as_str(),
                rpc.service = service,
                rpc.method = method,
                rpc.call_mode = mode.as_str(),
                rpc.call_id = call_id,
                rpc.status_code = Empty,
                rpc.success = Empty,
                rpc.duration_ms = Empty,
                rpc.messages_sent = Empty,
                rpc.messages_received = Empty,
                rpc.attempts = Empty,
                fh.trace_id = trace_id.as_str(),
                fh.span_id = span_id.as_str(),
                fh.parent_span_id = Empty,
                fh.sampled = sampled,
                span.name = name.as_str(),
            )
        };
    }
    let span = if server {
        build_span!("fh_rpc.server")
    } else {
        build_span!("fh_rpc.client")
    };
    if let Some(parent) = parent {
        span.record("fh.parent_span_id", parent.as_str());
    }
    span
}

pub(crate) fn record_attempts(span: &Span, attempts: u32) {
    if !span.is_disabled() {
        span.record("rpc.attempts", attempts);
    }
}

pub(crate) fn emit_call_start(span: &Span, level: EventLevel, call_id: u64, route: &str) {
    if span.is_disabled() {
        return;
    }
    if level >= EventLevel::Info {
        let _g = span.enter();
        tracing::info!(target: "fh_rpc", call_id = call_id, route = route, "call.start");
    }
}

pub(crate) fn emit_request_encoded(span: &Span, level: EventLevel, bytes: usize) {
    if span.is_disabled() {
        return;
    }
    if level >= EventLevel::Debug {
        let _g = span.enter();
        tracing::debug!(target: "fh_rpc", bytes, "request.encoded");
    }
}

pub(crate) fn emit_response_decoded(span: &Span, level: EventLevel, bytes: usize) {
    if span.is_disabled() {
        return;
    }
    if level >= EventLevel::Debug {
        let _g = span.enter();
        tracing::debug!(target: "fh_rpc", bytes, "response.decoded");
    }
}

pub(crate) fn emit_cancelled(span: &Span, level: EventLevel, reason: &str) {
    if span.is_disabled() {
        return;
    }
    if level >= EventLevel::Debug {
        let _g = span.enter();
        tracing::debug!(target: "fh_rpc", reason, "call.cancelled");
    }
}

pub(crate) fn emit_error(
    span: &Span,
    level: EventLevel,
    raw_code: u32,
    code: StatusCode,
    reason: Option<&str>,
) {
    if level < EventLevel::Error {
        return;
    }
    let reason = reason.unwrap_or("");
    if span.is_disabled() {
        tracing::error!(
            target: "fh_rpc",
            status_code = raw_code,
            status_name = code.name(),
            reason,
            "call.error"
        );
        return;
    }
    let _g = span.enter();
    tracing::error!(
        target: "fh_rpc",
        status_code = raw_code,
        status_name = code.name(),
        reason,
        "call.error"
    );
}

pub(crate) struct FinishInfo {
    pub code: StatusCode,
    pub raw_code: u32,
    pub success: bool,
    pub duration_ms: u64,
    pub messages_sent: u64,
    pub messages_received: u64,
    pub reason: Option<String>,
    pub cancelled: bool,
}

/// Record terminal fields and emit the terminal events for a Span.
pub(crate) fn finish_span(span: &Span, level: EventLevel, info: FinishInfo) {
    if span.is_disabled() {
        if !info.success {
            emit_error(
                span,
                level,
                info.raw_code,
                info.code,
                info.reason.as_deref(),
            );
        }
        return;
    }
    span.record("rpc.status_code", info.raw_code);
    span.record("rpc.success", info.success);
    span.record("rpc.duration_ms", info.duration_ms);
    span.record("rpc.messages_sent", info.messages_sent);
    span.record("rpc.messages_received", info.messages_received);
    if info.cancelled {
        emit_cancelled(span, level, info.reason.as_deref().unwrap_or("cancelled"));
    }
    if info.success {
        if level >= EventLevel::Info {
            let _g = span.enter();
            tracing::info!(
                target: "fh_rpc",
                status_code = info.raw_code,
                duration_ms = info.duration_ms,
                "call.end"
            );
        }
    } else {
        emit_error(
            span,
            level,
            info.raw_code,
            info.code,
            info.reason.as_deref(),
        );
    }
}

pub(crate) fn elapsed_ms(start: Instant) -> u64 {
    start.elapsed().as_millis().min(u64::MAX as u128) as u64
}
