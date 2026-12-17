#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default)]

macro_rules! timeout_test {
    ($(#[$meta:meta])* async fn $name:ident() $body:block) => {
        $(#[$meta])*
        async fn $name() {
            ::tokio::time::timeout(
                ::std::time::Duration::from_secs(30),
                async move $body,
            )
            .await
            .expect(concat!(stringify!($name), " timed out"));
        }
    };
}

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fh_data::Doc;
use fh_rpc::{Client, ClientConfig, EventLevel, RpcError, Server, ServerConfig, TransportMode};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

#[fh_rpc::service]
pub trait TraceService {
    async fn echo(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
    async fn delay(&self, req: i64) -> Result<i64, RpcError>;
    async fn flaky(&self, req: i64) -> Result<i64, RpcError>;
}

static FLAKY_FAILS: AtomicU64 = AtomicU64::new(0);

struct TraceSvc;

impl TraceService for TraceSvc {
    async fn echo<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        Ok(req)
    }
    async fn delay(&self, req: i64) -> Result<i64, RpcError> {
        tokio::time::sleep(Duration::from_millis(req.max(0) as u64)).await;
        Ok(req)
    }
    async fn flaky(&self, req: i64) -> Result<i64, RpcError> {
        if FLAKY_FAILS.load(Ordering::SeqCst) > 0 {
            FLAKY_FAILS.fetch_sub(1, Ordering::SeqCst);
            return Err(
                RpcError::new(fh_rpc::StatusCode::Unavailable, fh_rpc::Origin::Remote)
                    .with_message("transient"),
            );
        }
        Ok(req + 1)
    }
}

#[derive(Default, Clone)]
struct CapturedFields(HashMap<String, String>);

impl Visit for CapturedFields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}

#[derive(Clone, Debug)]
struct SpanRec {
    id: u64,
    name: String,
    fields: HashMap<String, String>,
}

#[derive(Clone, Debug)]
struct EventRec {
    fields: HashMap<String, String>,
}

#[derive(Clone, Default)]
struct Collector {
    spans: Arc<Mutex<Vec<SpanRec>>>,
    events: Arc<Mutex<Vec<EventRec>>>,
    next: Arc<AtomicU64>,
    notify: Arc<tokio::sync::Notify>,
}

impl Collector {
    async fn wait_for(&self, timeout: Duration, pred: impl Fn(&Collector) -> bool) {
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(tokio::time::Instant::now);
        loop {
            if pred(self) {
                return;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if pred(self) {
                return;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                assert!(pred(self), "timed out waiting for tracing records");
                return;
            }
        }
    }

    fn events(&self) -> Vec<EventRec> {
        self.events.lock().unwrap().clone()
    }
    fn spans(&self) -> Vec<SpanRec> {
        self.spans.lock().unwrap().clone()
    }
    fn event_messages(&self) -> Vec<String> {
        self.events()
            .into_iter()
            .map(|e| e.fields.get("message").cloned().unwrap_or_default())
            .collect()
    }
}

impl Subscriber for Collector {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }
    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::TRACE)
    }
    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let mut fields = CapturedFields::default();
        attrs.record(&mut fields);
        self.spans.lock().unwrap().push(SpanRec {
            id,
            name: attrs.metadata().name().to_string(),
            fields: fields.0,
        });
        self.notify.notify_waiters();
        Id::from_u64(id)
    }
    fn record(&self, span: &Id, values: &Record<'_>) {
        let mut fields = CapturedFields::default();
        values.record(&mut fields);
        let id = span.into_u64();
        if let Some(rec) = self.spans.lock().unwrap().iter_mut().find(|s| s.id == id) {
            for (k, v) in fields.0 {
                rec.fields.insert(k, v);
            }
        }
        self.notify.notify_waiters();
    }
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = CapturedFields::default();
        event.record(&mut fields);
        let _ = event.metadata().level();
        self.events
            .lock()
            .unwrap()
            .push(EventRec { fields: fields.0 });
        self.notify.notify_waiters();
    }
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

fn unique_ns() -> String {
    format!(
        "trace_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(1)
    )
}

fn empty_doc() -> Doc<'static> {
    let mut b = fh_data::DocBuilder::new();
    b.begin_object().unwrap();
    b.end_object().unwrap();
    b.finish().unwrap()
}

async fn start_tcp_pair(
    mutate: impl FnOnce(&mut ServerConfig, &mut ClientConfig),
    propagate: bool,
) -> (Server, Client, TraceServiceClient) {
    let ns = unique_ns();
    let mut scfg = ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    let mut ccfg = ClientConfig::default();
    ccfg.ipc.namespace = ns;
    ccfg.transport_mode = TransportMode::Tcp;
    ccfg.propagate_trace_context = propagate;
    mutate(&mut scfg, &mut ccfg);
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    register_trace_service(&mut server, TraceSvc).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TraceService", vec![addr]);
    ccfg.resolver = resolver;
    let client = Client::new(ccfg).await.unwrap();
    let stub = TraceServiceClient::new(client.handle());
    (server, client, stub)
}

timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn spans_are_linked_and_levels_gated() {
    // Info default: spans exist, call.start/call.end events, no debug events.
    let collector = Collector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let (server, client, stub) = start_tcp_pair(
        |s, c| {
            s.event_level = EventLevel::Info;
            c.event_level = EventLevel::Info;
        },
        true,
    )
    .await;
    stub.echo(empty_doc()).await.unwrap();
    collector
        .wait_for(Duration::from_secs(2), |c| {
            let spans = c.spans();
            let has_client = spans.iter().any(|s| {
                s.name == "fh_rpc.client"
                    && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
                    && s.fields.contains_key("rpc.status_code")
            });
            let has_server = spans.iter().any(|s| {
                s.name == "fh_rpc.server"
                    && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
                    && s.fields.contains_key("rpc.success")
            });
            has_client && has_server
        })
        .await;

    let spans = collector.spans();
    let client_span = spans
        .iter()
        .find(|s| {
            s.name == "fh_rpc.client"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
        })
        .expect("client span");
    let server_span = spans
        .iter()
        .find(|s| {
            s.name == "fh_rpc.server"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
        })
        .expect("server span");
    assert_eq!(
        client_span.fields.get("rpc.transport").map(|v| v.as_str()),
        Some("tcp")
    );
    assert_eq!(
        server_span.fields.get("rpc.transport").map(|v| v.as_str()),
        Some("tcp")
    );
    let client_trace = client_span.fields.get("fh.trace_id").cloned().unwrap();
    let server_trace = server_span.fields.get("fh.trace_id").cloned().unwrap();
    assert_eq!(client_trace, server_trace);
    let client_id = client_span.fields.get("fh.span_id").cloned().unwrap();
    let server_id = server_span.fields.get("fh.span_id").cloned().unwrap();
    assert_ne!(client_id, server_id);
    assert_eq!(
        server_span.fields.get("fh.parent_span_id").cloned(),
        Some(client_id)
    );
    assert_eq!(
        client_span
            .fields
            .get("rpc.status_code")
            .map(|v| v.as_str()),
        Some("0")
    );
    assert_eq!(
        server_span.fields.get("rpc.success").map(|v| v.as_str()),
        Some("true")
    );

    let msgs = collector.event_messages();
    assert!(
        msgs.iter().any(|m| m.contains("call.start")),
        "events: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("call.end")),
        "events: {msgs:?}"
    );
    assert!(!msgs.iter().any(|m| m.contains("request.encoded")));
    assert!(!msgs.iter().any(|m| m.contains("response.decoded")));
    assert!(!msgs.iter().any(|m| m.contains("call.error")));

    client.close().await;
    server.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn debug_event_level_and_disabled_propagation() {
    let collector = Collector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let (server, client, stub) = start_tcp_pair(
        |s, c| {
            s.event_level = EventLevel::Debug;
            c.event_level = EventLevel::Debug;
        },
        false,
    )
    .await;
    stub.echo(empty_doc()).await.unwrap();
    collector
        .wait_for(Duration::from_secs(2), |c| {
            let msgs = c.event_messages();
            let spans = c.spans();
            msgs.iter().any(|m| m.contains("request.encoded"))
                && msgs.iter().any(|m| m.contains("response.decoded"))
                && spans.iter().any(|s| s.name == "fh_rpc.server")
                && spans.iter().any(|s| s.name == "fh_rpc.client")
        })
        .await;

    let msgs = collector.event_messages();
    assert!(
        msgs.iter().any(|m| m.contains("request.encoded")),
        "events: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("response.decoded")),
        "events: {msgs:?}"
    );

    let spans = collector.spans();
    let client_span = spans
        .iter()
        .find(|s| {
            s.name == "fh_rpc.client"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
        })
        .expect("client span");
    let server_span = spans
        .iter()
        .find(|s| {
            s.name == "fh_rpc.server"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
        })
        .expect("server span");
    // Propagate disabled: server span is a root span with an independent trace id.
    assert!(server_span
        .fields
        .get("fh.parent_span_id")
        .map(|v| v.is_empty())
        .unwrap_or(true));
    assert_ne!(
        client_span.fields.get("fh.trace_id"),
        server_span.fields.get("fh.trace_id")
    );

    client.close().await;
    server.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn event_level_off_silences_events() {
    let collector = Collector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let (server, client, stub) = start_tcp_pair(
        |s, c| {
            s.event_level = EventLevel::Off;
            c.event_level = EventLevel::Off;
        },
        true,
    )
    .await;
    stub.echo(empty_doc()).await.unwrap();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        collector.events().is_empty(),
        "events: {:?}",
        collector.event_messages()
    );
    client.close().await;
    server.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn health_probes_emit_no_call_spans() {
    let collector = Collector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let (server, client, stub) = start_tcp_pair(
        |s, c| {
            s.event_level = EventLevel::Debug;
            c.event_level = EventLevel::Debug;
            c.health_check = Some(fh_rpc::HealthCheckConfig {
                interval: Duration::from_millis(30),
                timeout: Duration::from_millis(150),
                unhealthy_threshold: 1,
                healthy_threshold: 1,
            });
        },
        true,
    )
    .await;
    stub.echo(empty_doc()).await.unwrap();
    collector
        .wait_for(Duration::from_secs(2), |c| {
            c.event_messages()
                .iter()
                .filter(|m| m.contains("health.probe_result"))
                .count()
                >= 2
        })
        .await;
    let span_count = collector.spans().len();
    collector
        .wait_for(Duration::from_secs(2), |c| {
            c.event_messages()
                .iter()
                .filter(|m| m.contains("health.probe_result"))
                .count()
                >= 4
        })
        .await;
    client.close().await;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        collector.spans().len(),
        span_count,
        "health probes created call spans: {:?}",
        collector
            .spans()
            .iter()
            .map(|s| (s.name.clone(), s.fields.get("rpc.method").cloned()))
            .collect::<Vec<_>>()
    );
    assert!(
        collector
            .event_messages()
            .iter()
            .any(|m| m.contains("health.probe_result")),
        "missing health.probe_result debug event"
    );
    server.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn auto_transport_selects_ipc_and_traces_it() {
    // This test uses a current-thread runtime so the tracing dispatcher is
    // visible to all framework tasks on the same thread.
    let collector = Collector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let ns = unique_ns();
    let mut scfg = ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    scfg.event_level = EventLevel::Info;
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    let addr = server.local_addr();
    register_trace_service(&mut server, TraceSvc).unwrap();
    let mut ccfg = ClientConfig::default();
    ccfg.ipc.namespace = ns;
    ccfg.transport_mode = TransportMode::Auto;
    ccfg.event_level = EventLevel::Info;
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TraceService", vec![addr]);
    ccfg.resolver = resolver;
    let client = Client::new(ccfg).await.unwrap();
    let stub = TraceServiceClient::new(client.handle());
    tokio::time::timeout(Duration::from_secs(8), stub.echo(empty_doc()))
        .await
        .expect("timeout")
        .expect("auto ipc call");
    collector
        .wait_for(Duration::from_secs(2), |c| {
            let spans = c.spans();
            spans.iter().any(|s| s.name == "fh_rpc.client"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo"))
                && spans.iter().any(|s| s.name == "fh_rpc.server"
                    && s.fields.get("rpc.transport").map(|v| v.as_str()) == Some("ipc"))
        })
        .await;
    let spans = collector.spans();
    let client_span = spans
        .iter()
        .find(|s| {
            s.name == "fh_rpc.client"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
        })
        .expect("client span");
    assert_eq!(
        client_span.fields.get("rpc.transport").map(|v| v.as_str()),
        Some("ipc")
    );
    assert!(spans.iter().any(|s| s.name == "fh_rpc.server"
        && s.fields.get("rpc.transport").map(|v| v.as_str()) == Some("ipc")));
    client.close().await;
    server.shutdown().await;
}
}

#[derive(Clone, Default)]
struct ErrorOnlyCollector {
    events: Arc<Mutex<Vec<EventRec>>>,
    notify: Arc<tokio::sync::Notify>,
}

impl Subscriber for ErrorOnlyCollector {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::WARN
    }
    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::WARN)
    }
    fn new_span(&self, _attrs: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = CapturedFields::default();
        event.record(&mut fields);
        self.events
            .lock()
            .unwrap()
            .push(EventRec { fields: fields.0 });
        self.notify.notify_waiters();
    }
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn error_events_survive_disabled_info_spans() {
    let collector = ErrorOnlyCollector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let (server, client, stub) = start_tcp_pair(
        |s, c| {
            s.event_level = EventLevel::Info;
            c.event_level = EventLevel::Info;
        },
        true,
    )
    .await;
    let bytes = stub.inner.encode_request(&empty_doc()).unwrap();
    let err = stub
        .inner
        .call_unary_bytes(
            "TraceService/missing",
            bytes,
            fh_rpc::CallOptions::deadline(Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), fh_rpc::StatusCode::Unimplemented);
    // Wait for the server task's terminal error event via the collector's
    // notification instead of polling.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let count = collector
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| {
                e.fields
                    .get("message")
                    .map(|m| m.contains("call.error"))
                    .unwrap_or(false)
            })
            .count();
        if count >= 2 {
            break;
        }
        let notified = collector.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            break;
        }
    }
    let events = collector.events.lock().unwrap().clone();
    let error_events = events
        .iter()
        .filter(|e| {
            e.fields
                .get("message")
                .map(|m| m.contains("call.error"))
                .unwrap_or(false)
        })
        .count();
    assert!(
        error_events >= 1,
        "expected call.error events even with INFO spans disabled, got {events:?}"
    );
    client.close().await;
    server.shutdown().await;
}
}

#[derive(Debug)]
struct FailingDecode;

impl fh_rpc::DecodeOwned for FailingDecode {
    fn decode_owned(_src: bytes::Bytes) -> Result<Self, fh_rpc::DecodeError> {
        Err(fh_rpc::DecodeError::Other("forced decode failure".into()))
    }
}

timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn tcp_unary_decode_failure_marks_span_error() {
    let collector = Collector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let (server, client, stub) = start_tcp_pair(|_, _| {}, true).await;
    let bytes = stub.inner.encode_request(&empty_doc()).unwrap();
    let err = stub
        .inner
        .call_unary_decoded::<FailingDecode>(
            "TraceService/echo",
            bytes,
            fh_rpc::CallOptions::deadline(Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), fh_rpc::StatusCode::Internal);
    collector
        .wait_for(Duration::from_secs(2), |c| {
            let spans = c.spans();
            spans.iter().any(|s| {
                s.name == "fh_rpc.client"
                    && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
                    && s.fields.get("rpc.success").map(|v| v.as_str()) == Some("false")
            }) && c.event_messages().iter().any(|m| m.contains("call.error"))
        })
        .await;
    let spans = collector.spans();
    let span = spans
        .iter()
        .find(|s| {
            s.name == "fh_rpc.client"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("echo")
        })
        .expect("client span");
    assert_eq!(
        span.fields.get("rpc.success").map(|v| v.as_str()),
        Some("false")
    );
    assert_ne!(
        span.fields.get("rpc.status_code").map(|v| v.as_str()),
        Some("0")
    );
    client.close().await;
    server.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "current_thread")]
async fn retry_records_attempts_and_final_status_on_span() {
    let collector = Collector::default();
    let _guard = tracing::subscriber::set_default(collector.clone());
    let (server, client, stub) = start_tcp_pair(|_, _| {}, true).await;
    FLAKY_FAILS.store(1, Ordering::SeqCst);
    let policy = fh_rpc::RetryPolicy::new(3)
        .with_initial_backoff(Duration::from_millis(1))
        .with_max_backoff(Duration::from_millis(2))
        .with_jitter(0.0)
        .with_retryable_codes(vec![fh_rpc::StatusCode::Unavailable]);
    let bytes = stub.inner.encode_request(&41i64).unwrap();
    let out = stub
        .inner
        .call_unary_decoded::<i64>(
            "TraceService/flaky",
            bytes,
            fh_rpc::CallOptions::deadline(Duration::from_secs(2))
                .idempotent()
                .with_retry_policy(policy),
        )
        .await
        .unwrap();
    assert_eq!(out, 42);
    collector
        .wait_for(Duration::from_secs(2), |c| {
            c.spans().iter().any(|s| {
                s.name == "fh_rpc.client"
                    && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("flaky")
                    && s.fields.get("rpc.attempts").map(|v| v.as_str()) == Some("2")
                    && s.fields.get("rpc.success").map(|v| v.as_str()) == Some("true")
            })
        })
        .await;
    let spans = collector.spans();
    let flaky_client_spans: Vec<_> = spans
        .iter()
        .filter(|s| {
            s.name == "fh_rpc.client"
                && s.fields.get("rpc.method").map(|v| v.as_str()) == Some("flaky")
        })
        .collect();
    assert!(
        flaky_client_spans.len() >= 2,
        "expected separate spans per attempt: {flaky_client_spans:?}"
    );
    let first = flaky_client_spans
        .iter()
        .find(|s| s.fields.get("rpc.attempts").map(|v| v.as_str()) == Some("1"))
        .expect("attempt 1 span");
    assert_eq!(
        first.fields.get("rpc.success").map(|v| v.as_str()),
        Some("false")
    );
    let second = flaky_client_spans
        .iter()
        .find(|s| s.fields.get("rpc.attempts").map(|v| v.as_str()) == Some("2"))
        .expect("attempt 2 span");
    assert_eq!(
        second.fields.get("rpc.success").map(|v| v.as_str()),
        Some("true")
    );
    assert_eq!(
        second.fields.get("rpc.status_code").map(|v| v.as_str()),
        Some("0")
    );
    client.close().await;
    server.shutdown().await;
}
}
