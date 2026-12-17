//! Prometheus-style metrics export built entirely from fh_rpc tracing events.
//!
//! No metrics API is added to the core crate; this example installs a small
//! `tracing_subscriber::Layer` that counts `call.end`, `call.error`,
//! `transport.selected` and per-span `rpc.transport` attributes, then renders
//! Prometheus text exposition format.
//!
//! For OpenTelemetry, bridge the same spans/events with `tracing-opentelemetry`
//! (see `docs/COOKBOOK.md`); fh_rpc's span fields `fh.trace_id`, `fh.span_id`
//! and `fh.parent_span_id` map directly to OTel trace context.
//!
//! Run with: `cargo run -p fh_rpc --example metrics --features macros`
#![allow(clippy::field_reassign_with_default)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fh_rpc::{
    CallOptions, Client, ClientConfig, EventLevel, RpcError, Server, ServerConfig, StatusCode,
    TransportMode,
};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::LookupSpan;

#[derive(Default)]
struct Metrics {
    calls_ok: u64,
    errors_by_code: BTreeMap<String, u64>,
    duration_ms_sum: u64,
    transport_selected: BTreeMap<String, u64>,
    spans_by_transport: BTreeMap<String, u64>,
}

struct MetricsLayer {
    metrics: Arc<Mutex<Metrics>>,
}

#[derive(Default)]
struct SpanFields {
    transport: Option<String>,
}

#[derive(Default)]
struct EventVisitor {
    status_code: Option<u64>,
    status_name: Option<String>,
    duration_ms: Option<u64>,
    transport: Option<String>,
    message: Option<String>,
}

impl Visit for EventVisitor {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "status_code" {
            self.status_code = Some(value);
        } else if field.name() == "duration_ms" {
            self.duration_ms = Some(value);
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if value >= 0 {
            self.record_u64(field, value as u64);
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "status_name" {
            self.status_name = Some(value.to_owned());
        } else if field.name() == "transport" {
            self.transport = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}").trim_matches('"').to_owned());
        } else if field.name() == "status_name" && self.status_name.is_none() {
            self.status_name = Some(format!("{value:?}").trim_matches('"').to_owned());
        } else if field.name() == "transport" && self.transport.is_none() {
            self.transport = Some(format!("{value:?}").trim_matches('"').to_owned());
        }
    }
}

impl SpanFields {
    fn visit(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "rpc.transport" {
            self.transport = Some(format!("{value:?}").trim_matches('"').to_owned());
        }
    }
}

impl<S> Layer<S> for MetricsLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut fields = SpanFields::default();
        attrs.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
            fields.visit(field, value);
        });
        if let Some(transport) = &fields.transport {
            let mut m = self.metrics.lock().unwrap_or_else(|e| e.into_inner());
            *m.spans_by_transport.entry(transport.clone()).or_insert(0) += 1;
        }
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(fields);
        }
    }

    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut v = EventVisitor::default();
        event.record(&mut v);
        let name = v.message.clone().unwrap_or_default();
        if !matches!(
            name.as_str(),
            "call.end" | "call.error" | "transport.selected"
        ) {
            return;
        }
        let mut m = self.metrics.lock().unwrap_or_else(|e| e.into_inner());
        match name.as_str() {
            "call.end" => {
                m.calls_ok += 1;
                if let Some(d) = v.duration_ms {
                    m.duration_ms_sum += d;
                }
            }
            "call.error" => {
                let code = v
                    .status_name
                    .or_else(|| v.status_code.map(|c| format!("code_{c}")))
                    .unwrap_or_else(|| "Unknown".into());
                *m.errors_by_code.entry(code).or_insert(0) += 1;
            }
            "transport.selected" => {
                if let Some(t) = v.transport {
                    *m.transport_selected.entry(t).or_insert(0) += 1;
                }
            }
            _ => {}
        }
    }
}

impl Metrics {
    fn render_prometheus(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "# HELP fh_rpc_calls_total Successful calls observed via call.end events."
        );
        let _ = writeln!(out, "# TYPE fh_rpc_calls_total counter");
        let _ = writeln!(out, "fh_rpc_calls_total {}", self.calls_ok);
        let _ = writeln!(
            out,
            "# HELP fh_rpc_errors_total Failed calls observed via call.error events."
        );
        let _ = writeln!(out, "# TYPE fh_rpc_errors_total counter");
        for (code, n) in &self.errors_by_code {
            let _ = writeln!(out, "fh_rpc_errors_total{{code=\"{code}\"}} {n}");
        }
        let _ = writeln!(
            out,
            "# HELP fh_rpc_call_duration_ms_sum Sum of reported call duration_ms."
        );
        let _ = writeln!(out, "# TYPE fh_rpc_call_duration_ms_sum counter");
        let _ = writeln!(out, "fh_rpc_call_duration_ms_sum {}", self.duration_ms_sum);
        let _ = writeln!(
            out,
            "# HELP fh_rpc_transport_selected_total Transport selections from transport.selected events."
        );
        let _ = writeln!(out, "# TYPE fh_rpc_transport_selected_total counter");
        for (t, n) in &self.transport_selected {
            let _ = writeln!(
                out,
                "fh_rpc_transport_selected_total{{transport=\"{t}\"}} {n}"
            );
        }
        let _ = writeln!(
            out,
            "# HELP fh_rpc_spans_total Call spans created, labelled by rpc.transport."
        );
        let _ = writeln!(out, "# TYPE fh_rpc_spans_total counter");
        for (t, n) in &self.spans_by_transport {
            let _ = writeln!(out, "fh_rpc_spans_total{{transport=\"{t}\"}} {n}");
        }
        out
    }
}

#[fh_rpc::service]
pub trait Echo {
    async fn echo(&self, req: String) -> Result<String, RpcError>;
}

struct EchoImpl;

impl Echo for EchoImpl {
    async fn echo(&self, req: String) -> Result<String, RpcError> {
        if req == "fail" {
            return Err(RpcError::local_message(
                StatusCode::NotFound,
                "requested item not found",
            ));
        }
        Ok(format!("echo:{req}"))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let metrics = Arc::new(Mutex::new(Metrics::default()));
    let layer = MetricsLayer {
        metrics: Arc::clone(&metrics),
    };
    tracing_subscriber::registry().with(layer).init();

    let mut server = Server::bind("127.0.0.1:0".parse()?, ServerConfig::default()).await?;
    let addr = server.local_addr();
    register_echo(&mut server, EchoImpl)?;

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Echo", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    cfg.event_level = EventLevel::Debug; // enables transport.selected
    let client = Client::new(cfg).await?;
    let stub: EchoClient = client.stub();
    let opts = CallOptions::deadline(Duration::from_secs(3));

    let ok = stub.echo_with(opts.clone(), String::from("hello")).await?;
    println!("response: {ok}");
    let err = stub
        .echo_with(opts, String::from("fail"))
        .await
        .unwrap_err();
    println!("expected error: {:?} {}", err.code(), err.code().name());

    let text = metrics
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .render_prometheus();
    println!("\n--- /metrics ---\n{text}");

    client.close().await;
    server.shutdown().await;
    Ok(())
}
