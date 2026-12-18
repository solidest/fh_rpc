#![cfg(feature = "macros")]
#![allow(clippy::field_reassign_with_default, dead_code)]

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

mod common;
use common::TestTcpProxy;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Notify;

use bytes::Bytes;
use fh_data::{Doc, DocBuilder};
use fh_rpc::{
    CallOptions, Client, ClientConfig, Origin, RequestStream, ResponseSink, RpcError, Server,
    ServerConfig, StatusCode, TransportMode,
};

// ---- Test service ----

#[fh_rpc::service]
pub trait TestService {
    async fn echo(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
    async fn add(&self, req: i64) -> Result<i64, RpcError>;
    async fn fail(&self, req: i64) -> Result<i64, RpcError>;
    async fn panic_call(&self, req: i64) -> Result<i64, RpcError>;
    async fn slow(&self, req: i64) -> Result<i64, RpcError>;
    async fn stream_n(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError>;
    async fn stream_n_batch(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError>;
    async fn stream_n_encoded(&self, req: String, tx: ResponseSink<String>)
        -> Result<(), RpcError>;
    async fn upload(&self, req: RequestStream<String>) -> Result<String, RpcError>;
    async fn bidi(
        &self,
        req: RequestStream<String>,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError>;
    async fn early_error(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError>;
    async fn slow_stream(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError>;
    async fn big(&self, req: i64) -> Result<String, RpcError>;
    async fn big_error(&self, req: i64) -> Result<i64, RpcError>;
}

#[derive(Clone, Default)]
struct Counters {
    active_slow: Arc<AtomicUsize>,
    active_slow_notify: Arc<Notify>,
    stream_sent: Arc<AtomicUsize>,
    stream_sent_notify: Arc<Notify>,
    active_stream_n: Arc<AtomicUsize>,
    active_stream_n_notify: Arc<Notify>,
    slow_stream_active: Arc<AtomicUsize>,
    slow_stream_notify: Arc<Notify>,
    calls: Arc<AtomicUsize>,
    calls_notify: Arc<Notify>,
    slow_release: Arc<Notify>,
    slow_open: Arc<std::sync::atomic::AtomicBool>,
}

impl Counters {
    fn release_slow(&self) {
        self.slow_open.store(true, Ordering::SeqCst);
        self.slow_release.notify_waiters();
    }
}

struct ActiveGuard {
    counter: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl ActiveGuard {
    fn new(counter: Arc<AtomicUsize>, notify: Arc<Notify>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        notify.notify_waiters();
        ActiveGuard { counter, notify }
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

struct TestSvc {
    c: Counters,
}

fn detail_bytes(code: i64) -> Vec<u8> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"detail").unwrap();
    b.int(code).unwrap();
    b.end_object().unwrap();
    let doc = b.finish().unwrap();
    let mut out = Vec::new();
    doc.encode_fhbin_into(&mut out).unwrap();
    out
}

impl TestService for TestSvc {
    async fn echo<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        self.c.calls.fetch_add(1, Ordering::SeqCst);
        self.c.calls_notify.notify_waiters();
        Ok(req)
    }

    async fn add(&self, req: i64) -> Result<i64, RpcError> {
        Ok(req + 1)
    }

    async fn fail(&self, req: i64) -> Result<i64, RpcError> {
        if req == 77 {
            return Err(RpcError::with_raw_code(77, Origin::Remote)
                .with_message("unknown raw")
                .with_detail(Bytes::from(detail_bytes(77))));
        }
        if req == -1 {
            return Err(RpcError::new(StatusCode::Cancelled, Origin::Remote).with_message("c"));
        }
        let code = StatusCode::from_u32(req as u32);
        Err(RpcError::new(code, Origin::Remote)
            .with_message(format!("fail-{req}"))
            .with_detail(Bytes::from(detail_bytes(req))))
    }

    async fn panic_call(&self, _req: i64) -> Result<i64, RpcError> {
        panic!("boom from handler");
    }

    async fn slow(&self, req: i64) -> Result<i64, RpcError> {
        let _guard = ActiveGuard::new(
            Arc::clone(&self.c.active_slow),
            Arc::clone(&self.c.active_slow_notify),
        );
        loop {
            let notified = self.c.slow_release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.c.slow_open.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
        Ok(req)
    }

    async fn stream_n(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        let _guard = ActiveGuard::new(
            Arc::clone(&self.c.active_stream_n),
            Arc::clone(&self.c.active_stream_n_notify),
        );
        let mut parts = req.split(',');
        let count: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
        let size: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
        for i in 0..count {
            let mut msg = format!("{i}:");
            while msg.len() < size {
                msg.push('x');
            }
            tx.send(msg).await?;
            self.c.stream_sent.fetch_add(1, Ordering::SeqCst);
            self.c.stream_sent_notify.notify_waiters();
        }
        Ok(())
    }

    async fn stream_n_batch(&self, req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        let mut parts = req.split(',');
        let count: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
        let size: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
        let mut msgs = Vec::with_capacity(count);
        for i in 0..count {
            let mut msg = format!("{i}:");
            while msg.len() < size {
                msg.push('y');
            }
            self.c.stream_sent.fetch_add(1, Ordering::SeqCst);
            msgs.push(msg);
        }
        tx.send_batch(msgs).await
    }

    async fn stream_n_encoded(
        &self,
        req: String,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError> {
        let mut parts = req.split(',');
        let count: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
        let size: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
        let mut frames = Vec::with_capacity(count);
        for i in 0..count {
            let mut msg = format!("{i}:");
            while msg.len() < size {
                msg.push('q');
            }
            frames.push(tx.encode_frame(msg)?);
        }
        self.c.stream_sent.fetch_add(count, Ordering::SeqCst);
        tx.send_encoded_batch(frames.as_slice()).await
    }

    async fn upload(&self, mut req: RequestStream<String>) -> Result<String, RpcError> {
        let mut out = String::new();
        while let Some(msg) = req.next().await {
            out.push_str(&msg?);
        }
        Ok(out)
    }

    async fn bidi(
        &self,
        mut req: RequestStream<String>,
        tx: ResponseSink<String>,
    ) -> Result<(), RpcError> {
        while let Some(msg) = req.next().await {
            tx.send(msg?).await?;
        }
        Ok(())
    }

    async fn early_error(&self, _req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        tx.send("first".to_string()).await?;
        Err(RpcError::new(StatusCode::NotFound, Origin::Remote)
            .with_message("early stop")
            .with_detail(Bytes::from(detail_bytes(404))))
    }

    async fn slow_stream(&self, _req: String, tx: ResponseSink<String>) -> Result<(), RpcError> {
        let _guard = ActiveGuard::new(
            Arc::clone(&self.c.slow_stream_active),
            Arc::clone(&self.c.slow_stream_notify),
        );
        tx.send("s0".to_string()).await?;
        // Stay open until the client cancels/drops the stream (or the
        // connection closes); no wall-clock sleeps are needed to model a
        // long-lived server stream.
        std::future::pending::<()>().await;
        Ok(())
    }

    async fn big(&self, req: i64) -> Result<String, RpcError> {
        let n = req.max(0) as usize;
        let mut out = String::with_capacity(n);
        for _ in 0..n {
            out.push('z');
        }
        Ok(out)
    }

    async fn big_error(&self, req: i64) -> Result<i64, RpcError> {
        let n = req.max(0) as usize;
        let mut b = DocBuilder::new();
        b.begin_object().unwrap();
        b.key(b"blob").unwrap();
        b.str(&"e".repeat(n)).unwrap();
        b.end_object().unwrap();
        let doc = b.finish().unwrap();
        let mut bytes = Vec::new();
        doc.encode_fhbin_into(&mut bytes).unwrap();
        Err(RpcError::new(StatusCode::NotFound, Origin::Remote)
            .with_message("big detail")
            .with_detail(Bytes::from(bytes)))
    }
}

// ---- Helpers ----

fn unique_ns() -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!(
        "test_{}_{}_{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(1)
    )
}

fn build_doc(v: i64) -> Doc<'static> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"v").unwrap();
    b.int(v).unwrap();
    b.end_object().unwrap();
    b.finish().unwrap()
}

fn doc_value(doc: &Doc<'_>) -> i64 {
    doc.get_path("v").and_then(|n| n.as_i64()).unwrap_or(-999)
}

#[derive(Clone, Copy, Debug)]
enum Tr {
    Tcp,
    #[cfg(feature = "ipc")]
    Ipc,
    #[allow(dead_code)]
    Auto,
}

impl Tr {
    fn modes() -> Vec<Tr> {
        #[allow(unused_mut)]
        let mut v = vec![Tr::Tcp];
        #[cfg(feature = "ipc")]
        v.push(Tr::Ipc);
        v
    }
}

struct Env {
    server: Option<Server>,
    client: Client,
    stub: TestServiceClient,
    c: Counters,
}

impl Env {
    async fn start(tr: Tr, configure: impl FnOnce(&mut ServerConfig, &mut ClientConfig)) -> Env {
        let ns = unique_ns();
        let c = Counters::default();
        let mut scfg = ServerConfig::default();
        scfg.ipc.namespace = ns.clone();
        let mut ccfg = ClientConfig::default();
        ccfg.ipc.namespace = ns.clone();
        ccfg.transport_mode = match tr {
            Tr::Tcp => TransportMode::Tcp,
            #[cfg(feature = "ipc")]
            Tr::Ipc => TransportMode::Ipc,
            Tr::Auto => TransportMode::Auto,
        };
        configure(&mut scfg, &mut ccfg);
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
            .await
            .expect("bind");
        let addr = server.local_addr();
        register_test_service(&mut server, TestSvc { c: c.clone() }).expect("register");
        let resolver = Arc::new(fh_rpc::StaticResolver::new());
        resolver.insert("TestService", vec![addr]);
        ccfg.resolver = resolver;
        let client = Client::new(ccfg).await.expect("client");
        let stub = TestServiceClient::new(client.handle());
        Env {
            server: Some(server),
            client,
            stub,
            c,
        }
    }

    async fn shutdown(mut self) {
        self.client.close().await;
        if let Some(s) = self.server.take() {
            s.shutdown().await;
        }
    }
}

fn deadline_opts() -> CallOptions {
    CallOptions::deadline(Duration::from_secs(5))
}

async fn wait_counter(
    counter: &AtomicUsize,
    notify: &Notify,
    pred: impl Fn(usize) -> bool,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(tokio::time::Instant::now);
    loop {
        if pred(counter.load(Ordering::SeqCst)) {
            return true;
        }
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if pred(counter.load(Ordering::SeqCst)) {
            return true;
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return pred(counter.load(Ordering::SeqCst));
        }
    }
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_codes_and_details() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let resp = env
            .stub
            .echo_with(deadline_opts(), build_doc(11))
            .await
            .unwrap();
        assert_eq!(doc_value(&resp.as_doc()), 11);
        assert_eq!(env.stub.add(41).await.unwrap(), 42);

        for code in [
            (1, StatusCode::Cancelled),
            (3, StatusCode::InvalidArgument),
            (4, StatusCode::DeadlineExceeded),
            (5, StatusCode::NotFound),
            (6, StatusCode::AlreadyExists),
            (7, StatusCode::PermissionDenied),
            (9, StatusCode::FailedPrecondition),
            (10, StatusCode::Aborted),
            (11, StatusCode::OutOfRange),
            (15, StatusCode::DataLoss),
            (16, StatusCode::Unauthenticated),
            (8, StatusCode::ResourceExhausted),
            (12, StatusCode::Unimplemented),
            (13, StatusCode::Internal),
            (14, StatusCode::Unavailable),
            (2, StatusCode::Unknown),
        ] {
            let err = env
                .stub
                .fail_with(deadline_opts(), code.0)
                .await
                .unwrap_err();
            assert_eq!(err.code(), code.1, "transport={tr:?} raw={}", code.0);
            assert_eq!(err.raw_code(), code.0 as u32);
            assert!(err.is_remote());
            assert_eq!(err.message(), Some(format!("fail-{}", code.0).as_str()));
            let detail = err.detail().expect("detail decodes");
            assert_eq!(
                detail.get_path("detail").and_then(|n| n.as_i64()),
                Some(code.0)
            );
        }
        let err = env.stub.fail_with(deadline_opts(), 77).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::Unknown);
        assert_eq!(err.raw_code(), 77);
        assert_eq!(
            err.detail()
                .and_then(|d| d.get_path("detail").and_then(|n| n.as_i64())),
            Some(77)
        );
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_modes_and_early_error() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;

        // Server stream 0 messages
        let mut stream = env.stub.stream_n("0,10".to_string()).await.unwrap();
        assert!(stream.message().await.is_none());

        // Server stream N messages
        let mut stream = env.stub.stream_n("4,16".to_string()).await.unwrap();
        let mut got = Vec::new();
        while let Some(m) = stream.message().await {
            got.push(m.unwrap());
        }
        assert_eq!(got.len(), 4);
        assert!(got[0].starts_with("0:"));

        // Client stream 0 and N messages
        let call = env.stub.upload().await.unwrap();
        assert_eq!(call.finish().await.unwrap(), "");
        let mut call = env.stub.upload().await.unwrap();
        call.send("a".to_string()).await.unwrap();
        call.send("b".to_string()).await.unwrap();
        call.send("c".to_string()).await.unwrap();
        assert_eq!(call.finish().await.unwrap(), "abc");

        // Bidi with 0 and 3 messages
        let mut bidi = env.stub.bidi().await.unwrap();
        bidi.finish_send().await.unwrap();
        assert!(bidi.message().await.is_none());

        let mut bidi = env.stub.bidi().await.unwrap();
        for i in 0..3 {
            bidi.send(format!("m{i}")).await.unwrap();
        }
        bidi.finish_send().await.unwrap();
        let mut echoed = Vec::new();
        while let Some(m) = bidi.message().await {
            echoed.push(m.unwrap());
        }
        assert_eq!(echoed, vec!["m0", "m1", "m2"]);

        // Early error after one message
        let mut stream = env.stub.early_error("x".to_string()).await.unwrap();
        let first = stream.message().await.unwrap().unwrap();
        assert_eq!(first, "first");
        let err = stream.message().await.unwrap().unwrap_err();
        assert_eq!(err.code(), StatusCode::NotFound);
        assert_eq!(
            err.detail()
                .and_then(|d| d.get_path("detail").and_then(|n| n.as_i64())),
            Some(404)
        );
        assert!(stream.message().await.is_none());

        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn panic_is_isolated_and_followup_works() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let err = env
            .stub
            .panic_call_with(deadline_opts(), 1)
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Internal);
        let resp = env
            .stub
            .echo_with(deadline_opts(), build_doc(5))
            .await
            .unwrap();
        assert_eq!(doc_value(&resp.as_doc()), 5);
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_cancel_and_drop_cleanup() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;

        // Deadline expiry
        let err = env
            .stub
            .slow_with(CallOptions::deadline(Duration::from_millis(60)), 1000)
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::DeadlineExceeded, "transport={tr:?}");
        assert!(
            wait_counter(
                &env.c.active_slow,
                &env.c.active_slow_notify,
                |v| v == 0,
                Duration::from_secs(1)
            )
            .await,
            "server handler did not stop after deadline"
        );

        // Explicit cancel token
        let (handle, token) = fh_rpc::CancelToken::new();
        let client_stub = env.stub.clone();
        let call = tokio::spawn(async move {
            client_stub
                .slow_with(CallOptions::default().with_cancel_token(token), 1000)
                .await
        });
        assert!(
            wait_counter(
                &env.c.active_slow,
                &env.c.active_slow_notify,
                |v| v > 0,
                Duration::from_secs(1)
            )
            .await
        );
        handle.cancel();
        let err = call.await.unwrap().unwrap_err();
        assert_eq!(err.code(), StatusCode::Cancelled);
        assert!(
            wait_counter(
                &env.c.active_slow,
                &env.c.active_slow_notify,
                |v| v == 0,
                Duration::from_secs(1)
            )
            .await
        );

        // Dropping the call future cancels server processing
        let drop_stub = env.stub.clone();
        let drop_task =
            tokio::spawn(async move { drop_stub.slow_with(deadline_opts(), 1000).await });
        assert!(
            wait_counter(
                &env.c.active_slow,
                &env.c.active_slow_notify,
                |v| v > 0,
                Duration::from_secs(1)
            )
            .await,
            "drop-cancel handler never started"
        );
        drop_task.abort();
        let _ = drop_task.await;
        assert!(
            wait_counter(
                &env.c.active_slow,
                &env.c.active_slow_notify,
                |v| v == 0,
                Duration::from_secs(1)
            )
            .await,
            "drop-cancel did not stop handler"
        );

        // Dropping a streaming call cancels the server handler
        let mut stream = env.stub.slow_stream("x".to_string()).await.unwrap();
        let first = stream.message().await.unwrap().unwrap();
        assert!(first.starts_with('s'));
        drop(stream);
        assert!(
            wait_counter(
                &env.c.slow_stream_active,
                &env.c.slow_stream_notify,
                |v| v == 0,
                Duration::from_secs(2)
            )
            .await,
            "stream drop did not stop handler"
        );

        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrency_and_rate_rejection() {
    for tr in Tr::modes() {
        // Endpoint concurrency limit
        let env = Env::start(tr, |s, _| {
            s.max_concurrent_calls = 1;
        })
        .await;
        let stub = env.stub.clone();
        let slow_task = tokio::spawn(async move { stub.slow(300).await });
        assert!(
            wait_counter(
                &env.c.active_slow,
                &env.c.active_slow_notify,
                |v| v > 0,
                Duration::from_secs(1)
            )
            .await
        );
        let err = env
            .stub
            .echo_with(deadline_opts(), build_doc(1))
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::ResourceExhausted);
        env.c.release_slow();
        assert_eq!(slow_task.await.unwrap().unwrap(), 300);
        let resp = env
            .stub
            .echo_with(deadline_opts(), build_doc(2))
            .await
            .unwrap();
        assert_eq!(doc_value(&resp.as_doc()), 2);
        env.shutdown().await;

        // Rate limit (high refill rate keeps the recovery wait short and
        // bounded without a fixed sleep).
        let env = Env::start(tr, |s, _| {
            s.rate_limit = Some(fh_rpc::RateLimit::with_burst(20, 1));
        })
        .await;
        env.stub.add(1).await.unwrap();
        let err = env.stub.add(1).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::ResourceExhausted);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                match env.stub.add(2).await {
                    Ok(_) => break,
                    Err(e) if e.code() == StatusCode::ResourceExhausted => {
                        tokio::task::yield_now().await;
                    }
                    Err(e) => panic!("unexpected rate-limit recovery error: {e:?}"),
                }
            }
        })
        .await
        .expect("rate limit token did not refill");
        env.shutdown().await;
    }
}
}

fn big_doc(len: usize) -> Doc<'static> {
    let mut b = DocBuilder::new();
    b.begin_object().unwrap();
    b.key(b"blob").unwrap();
    b.str(&"a".repeat(len)).unwrap();
    b.end_object().unwrap();
    b.finish().unwrap()
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_backpressure_and_no_loss() {
    let env = Env::start(Tr::Tcp, |s, c| {
        for cfg in [&mut s.mux, &mut c.mux] {
            cfg.stream_recv_window = 4096;
            cfg.conn_recv_window = 64 * 1024;
            cfg.max_mux_frame_payload = 512;
        }
    })
    .await;
    let mut stream = env.stub.stream_n("60,512".to_string()).await.unwrap();
    assert!(
        wait_counter(
            &env.c.stream_sent,
            &env.c.stream_sent_notify,
            |v| v >= 1,
            Duration::from_secs(2)
        )
        .await
    );
    let sent_while_blocked = env.c.stream_sent.load(Ordering::SeqCst);
    assert!(
        sent_while_blocked < 60,
        "sender was not backpressured: sent={sent_while_blocked}"
    );
    let mut got = Vec::new();
    while let Some(m) = stream.message().await {
        got.push(m.unwrap());
    }
    assert_eq!(got.len(), 60);
    for (i, msg) in got.iter().enumerate() {
        assert!(msg.starts_with(&format!("{i}:")));
    }
    assert_eq!(env.c.stream_sent.load(Ordering::SeqCst), 60);
    env.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_backpressure_queue_and_isolation() {
    // Queue backpressure
    let env = Env::start(Tr::Ipc, |s, c| {
        s.ipc.channel_queue_capacity = 2;
        c.ipc.channel_queue_capacity = 2;
    })
    .await;
    let mut stream = env.stub.stream_n("12,64".to_string()).await.unwrap();
    assert!(
        wait_counter(
            &env.c.stream_sent,
            &env.c.stream_sent_notify,
            |v| v >= 1,
            Duration::from_secs(2)
        )
        .await
    );
    let sent_while_blocked = env.c.stream_sent.load(Ordering::SeqCst);
    assert!(
        sent_while_blocked < 12,
        "IPC channel queue was not bounded: sent={sent_while_blocked}"
    );
    let mut got = Vec::new();
    while let Some(m) = stream.message().await {
        got.push(m.unwrap());
    }
    assert_eq!(got.len(), 12);
    assert_eq!(env.c.stream_sent.load(Ordering::SeqCst), 12);
    env.shutdown().await;

    // Channel isolation: slow call does not block another call
    let env = Env::start(Tr::Ipc, |_, _| {}).await;
    let stub = env.stub.clone();
    let slow = tokio::spawn(async move { stub.slow(400).await });
    assert!(
        wait_counter(
            &env.c.active_slow,
            &env.c.active_slow_notify,
            |v| v > 0,
            Duration::from_secs(1)
        )
        .await
    );
    env.stub
        .echo_with(
            CallOptions::deadline(Duration::from_millis(150)),
            build_doc(9),
        )
        .await
        .unwrap();
    env.c.release_slow();
    assert_eq!(slow.await.unwrap().unwrap(), 400);
    env.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_channel_pool_limits_and_sample_limit() {
    // Server-side max_concurrent_channels rejection
    let env = Env::start(Tr::Ipc, |s, c| {
        s.ipc.max_concurrent_channels = 1;
        c.ipc.max_concurrent_channels = 64;
    })
    .await;
    let stub = env.stub.clone();
    let slow = tokio::spawn(async move { stub.slow(350).await });
    assert!(
        wait_counter(
            &env.c.active_slow,
            &env.c.active_slow_notify,
            |v| v > 0,
            Duration::from_secs(1)
        )
        .await
    );
    let err = env
        .stub
        .echo_with(CallOptions::deadline(Duration::from_secs(2)), build_doc(1))
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::ResourceExhausted);
    env.c.release_slow();
    assert_eq!(slow.await.unwrap().unwrap(), 350);
    env.stub
        .echo_with(CallOptions::deadline(Duration::from_secs(2)), build_doc(2))
        .await
        .unwrap();
    env.shutdown().await;

    // Client-side channel pool limit
    let env = Env::start(Tr::Ipc, |s, c| {
        s.ipc.max_concurrent_channels = 64;
        c.ipc.max_concurrent_channels = 1;
    })
    .await;
    let stub = env.stub.clone();
    let slow = tokio::spawn(async move { stub.slow(300).await });
    assert!(
        wait_counter(
            &env.c.active_slow,
            &env.c.active_slow_notify,
            |v| v > 0,
            Duration::from_secs(1)
        )
        .await
    );
    let err = env
        .stub
        .echo_with(CallOptions::deadline(Duration::from_secs(2)), build_doc(1))
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::ResourceExhausted);
    env.c.release_slow();
    assert_eq!(slow.await.unwrap().unwrap(), 300);
    env.shutdown().await;

    // Sample size limit (request and response)
    let env = Env::start(Tr::Ipc, |s, c| {
        s.ipc.sample_payload_limit = 1024;
        c.ipc.sample_payload_limit = 1024;
    })
    .await;
    let err = env
        .stub
        .echo_with(deadline_opts(), big_doc(2000))
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::ResourceExhausted);
    let err = env.stub.big_with(deadline_opts(), 2000).await.unwrap_err();
    assert_eq!(err.code(), StatusCode::ResourceExhausted);
    // Small calls still work
    env.stub.big_with(deadline_opts(), 10).await.unwrap();
    env.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_peer_exit_maps_unavailable() {
    let mut env = Env::start(Tr::Ipc, |_, _| {}).await;
    let stub = env.stub.clone();
    let slow = tokio::spawn(async move {
        stub.slow_with(CallOptions::deadline(Duration::from_secs(2)), 1500)
            .await
    });
    assert!(
        wait_counter(
            &env.c.active_slow,
            &env.c.active_slow_notify,
            |v| v > 0,
            Duration::from_secs(1)
        )
        .await
    );
    // Drop the server abruptly, simulating peer process exit.
    drop(env.server.take());
    let res = tokio::time::timeout(Duration::from_secs(2), slow)
        .await
        .expect("client call should finish after server exit")
        .unwrap();
    let err = res.unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    env.client.close().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_reconnect_with_backoff() {
    let ns = unique_ns();
    let c = Counters::default();
    let mut scfg = ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg.clone())
        .await
        .unwrap();
    let proxy = TestTcpProxy::bind().await;
    proxy.route_to(server.local_addr());
    register_test_service(&mut server, TestSvc { c: c.clone() }).unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TestService", vec![proxy.addr]);
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    ccfg.ipc.namespace = ns.clone();
    ccfg.resolver = resolver;
    // Long enough that the immediate retry below reliably lands inside the
    // backoff window even on a slow/loaded CI worker.
    ccfg.backoff.base = Duration::from_secs(1);
    ccfg.backoff.max = Duration::from_secs(2);
    ccfg.backoff.jitter = 0.0;
    let client = Client::new(ccfg).await.unwrap();
    let stub = TestServiceClient::new(client.handle());
    stub.echo_with(deadline_opts(), build_doc(1)).await.unwrap();

    server.shutdown().await;
    proxy.set_down();

    // Drive calls until the client observes the closed connection and enters
    // its reconnect backoff state (explicit bounded timeout, no wall-clock
    // elapsed assertion).
    let _backoff_err = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let err = stub
                .echo_with(deadline_opts(), build_doc(2))
                .await
                .unwrap_err();
            assert_eq!(err.code(), StatusCode::Unavailable);
            if err
                .message()
                .is_some_and(|m| m.contains("backoff") || m.contains("backing off"))
            {
                return err;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("client never entered reconnect backoff");
    let attempts_after_backoff = proxy.attempts();
    // Immediate retry stays in backoff and does not open a socket attempt.
    let err2 = stub
        .echo_with(deadline_opts(), build_doc(3))
        .await
        .unwrap_err();
    assert_eq!(err2.code(), StatusCode::Unavailable);
    assert_eq!(
        proxy.attempts(),
        attempts_after_backoff,
        "immediate retry bypassed reconnect backoff"
    );

    // Restart the backend on a fresh ephemeral port and point the stable
    // proxy at it; wait_for_ready retries after the backoff expires.
    let mut server2 = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    register_test_service(&mut server2, TestSvc { c: c.clone() }).unwrap();
    proxy.route_to(server2.local_addr());
    let resp = tokio::time::timeout(
        Duration::from_secs(5),
        stub.echo_with(
            CallOptions::deadline(Duration::from_secs(4)).with_wait_for_ready(true),
            build_doc(4),
        ),
    )
    .await
    .expect("reconnect call hung")
    .unwrap();
    assert_eq!(doc_value(&resp.as_doc()), 4);
    assert!(
        proxy.attempts() > attempts_after_backoff,
        "client did not attempt a reconnect through the proxy"
    );
    client.close().await;
    server2.shutdown().await;
    proxy.abort();
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_fallback_to_tcp_and_disabled_fallback() {
    // Server with IPC disabled -> Auto must fall back to TCP when allowed.
    let env = Env::start(Tr::Auto, |s, _| {
        s.ipc.enabled = false;
    })
    .await;
    env.stub
        .echo_with(deadline_opts(), build_doc(21))
        .await
        .unwrap();
    env.shutdown().await;

    let env = Env::start(Tr::Auto, |s, c| {
        s.ipc.enabled = false;
        c.allow_ipc_fallback_to_tcp = false;
    })
    .await;
    let err = env
        .stub
        .echo_with(deadline_opts(), build_doc(22))
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    env.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_mode_rejects_remote_target() {
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Ipc;
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TestService", vec!["203.0.113.9:9999".parse().unwrap()]);
    cfg.resolver = resolver;
    let client = Client::new(cfg).await.unwrap();
    let stub = TestServiceClient::new(client.handle());
    let err = stub
        .echo_with(
            CallOptions::deadline(Duration::from_millis(500)),
            build_doc(1),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    client.close().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn load_balancing_and_active_health_recovery() {
    let ns1 = unique_ns();
    let c1 = Counters::default();
    let c2 = Counters::default();
    let mut s1 = Server::bind("127.0.0.1:0".parse().unwrap(), {
        let mut cfg = ServerConfig::default();
        cfg.ipc.enabled = false;
        cfg
    })
    .await
    .unwrap();
    let a1 = s1.local_addr();
    register_test_service(&mut s1, TestSvc { c: c1.clone() }).unwrap();
    let mut s2 = Server::bind("127.0.0.1:0".parse().unwrap(), {
        let mut cfg = ServerConfig::default();
        cfg.ipc.enabled = false;
        cfg
    })
    .await
    .unwrap();
    let proxy2 = TestTcpProxy::bind().await;
    proxy2.route_to(s2.local_addr());
    let a2 = proxy2.addr;
    register_test_service(&mut s2, TestSvc { c: c2.clone() }).unwrap();

    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TestService", vec![a1, a2]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.ipc.namespace = ns1;
    cfg.resolver = resolver;
    cfg.passive_unhealthy_threshold = 1;
    cfg.health_check = Some(fh_rpc::HealthCheckConfig {
        interval: Duration::from_millis(40),
        timeout: Duration::from_millis(150),
        unhealthy_threshold: 1,
        healthy_threshold: 1,
    });
    let client = Client::new(cfg).await.unwrap();
    let stub = TestServiceClient::new(client.handle());
    for i in 0..8 {
        stub.echo_with(deadline_opts(), build_doc(i)).await.unwrap();
    }
    assert_eq!(c1.calls.load(Ordering::SeqCst), 4);
    assert_eq!(c2.calls.load(Ordering::SeqCst), 4);

    // Shut down server 2 and keep its stable proxy address down; health
    // checks should remove it from the candidate set without any port rebind.
    s2.shutdown().await;
    proxy2.set_down();
    // Wait until active health checks mark the downed endpoint unhealthy,
    // then verify all new calls succeed on server 1.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let unhealthy = client
                .diagnostics()
                .iter()
                .any(|d| d.address == a2 && !d.healthy);
            if unhealthy {
                break;
            }
            let _ = stub.echo_with(deadline_opts(), build_doc(1)).await;
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("health check did not mark downed endpoint unhealthy");
    let before = c1.calls.load(Ordering::SeqCst);
    for i in 0..4 {
        stub.echo_with(deadline_opts(), build_doc(i)).await.unwrap();
    }
    assert_eq!(c1.calls.load(Ordering::SeqCst), before + 4);

    // Start server 2b on a fresh port and route the stable proxy to it;
    // active health checks restore the endpoint.
    let mut s2b = Server::bind("127.0.0.1:0".parse().unwrap(), {
        let mut cfg = ServerConfig::default();
        cfg.ipc.enabled = false;
        cfg
    })
    .await
    .unwrap();
    register_test_service(&mut s2b, TestSvc { c: c2.clone() }).unwrap();
    proxy2.route_to(s2b.local_addr());
    let c2_before = c2.calls.load(Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let _ = stub.echo_with(deadline_opts(), build_doc(1)).await;
            if c2.calls.load(Ordering::SeqCst) > c2_before {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unhealthy endpoint did not recover");

    client.close().await;
    s1.shutdown().await;
    s2b.shutdown().await;
    proxy2.abort();
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_payload_and_status_detail_roundtrip() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let mut b = DocBuilder::new();
        b.begin_object().unwrap();
        b.key(b"text").unwrap();
        let big = "Q".repeat(48 * 1024);
        b.str(&big).unwrap();
        b.end_object().unwrap();
        let doc = b.finish().unwrap();
        let resp = env
            .stub
            .echo_with(CallOptions::deadline(Duration::from_secs(5)), doc)
            .await
            .unwrap();
        let got = resp
            .as_doc()
            .get_path("text")
            .and_then(|n| n.as_str().ok().map(|s| s.to_owned()))
            .unwrap();
        assert_eq!(got.len(), big.len());
        assert_eq!(got, big);

        let err = env
            .stub
            .big_error_with(CallOptions::deadline(Duration::from_secs(5)), 6000)
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::NotFound);
        let detail = err.detail().expect("detail decodes");
        let blob = detail
            .get_path("blob")
            .and_then(|n| n.as_str().ok().map(|s| s.to_owned()))
            .unwrap();
        assert_eq!(blob.len(), 6000);

        // Raw request decode failure maps to InvalidArgument from the server.
        let handle = env.client.handle();
        let err = handle
            .call_unary_bytes(
                "TestService/add",
                vec![0xff, 0xff, 0xff],
                CallOptions::deadline(Duration::from_secs(3)),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::InvalidArgument);
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_concurrent_streams_and_reset_credit_recovery() {
    // Multiple logical streams share one connection without blocking each
    // other when the connection window has room.
    let env = Env::start(Tr::Tcp, |s, c| {
        for cfg in [&mut s.mux, &mut c.mux] {
            cfg.stream_recv_window = 16 * 1024;
            cfg.conn_recv_window = 4 * 1024 * 1024;
            cfg.max_mux_frame_payload = 4096;
        }
    })
    .await;
    let mut streams = Vec::new();
    for _ in 0..3 {
        streams.push(env.stub.stream_n("25,1024".to_string()).await.unwrap());
    }
    assert!(
        wait_counter(
            &env.c.stream_sent,
            &env.c.stream_sent_notify,
            |v| v >= 1,
            Duration::from_secs(2)
        )
        .await
    );
    assert!(
        env.c.stream_sent.load(Ordering::SeqCst) < 75,
        "expected per-stream backpressure"
    );
    for stream in streams.iter_mut() {
        let mut count = 0;
        while let Some(m) = stream.message().await {
            m.unwrap();
            count += 1;
        }
        assert_eq!(count, 25);
    }
    assert_eq!(env.c.stream_sent.load(Ordering::SeqCst), 75);
    env.shutdown().await;

    // Reset/drop returns connection-level credit so later calls still work.
    let env = Env::start(Tr::Tcp, |s, c| {
        for cfg in [&mut s.mux, &mut c.mux] {
            cfg.stream_recv_window = 16 * 1024;
            cfg.conn_recv_window = 64 * 1024;
            cfg.max_mux_frame_payload = 2048;
        }
    })
    .await;
    let mut streams = Vec::new();
    for _ in 0..4 {
        streams.push(
            tokio::time::timeout(
                Duration::from_secs(2),
                env.stub.stream_n("100,1024".to_string()),
            )
            .await
            .expect("stream start should not block while conn window has room")
            .unwrap(),
        );
    }
    assert!(
        wait_counter(
            &env.c.active_stream_n,
            &env.c.active_stream_n_notify,
            |v| v >= 4,
            Duration::from_secs(2)
        )
        .await
    );
    assert!(env.c.stream_sent.load(Ordering::SeqCst) < 400);
    drop(streams);
    assert!(
        wait_counter(
            &env.c.active_stream_n,
            &env.c.active_stream_n_notify,
            |v| v == 0,
            Duration::from_secs(2)
        )
        .await
    );
    let resp = tokio::time::timeout(
        Duration::from_secs(2),
        env.stub.echo_with(
            CallOptions::deadline(Duration::from_millis(800)),
            build_doc(55),
        ),
    )
    .await
    .expect("echo timed out: connection window leaked?")
    .expect("echo failed after stream resets");
    assert_eq!(doc_value(&resp.as_doc()), 55);
    env.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_connection_window_backpressure_and_resume() {
    let env = Env::start(Tr::Tcp, |s, c| {
        for cfg in [&mut s.mux, &mut c.mux] {
            // A large stream window makes the stream itself non-limiting;
            // the small connection window must bound total in-flight bytes.
            cfg.stream_recv_window = 1024 * 1024;
            cfg.conn_recv_window = 64 * 1024;
            cfg.max_mux_frame_payload = 4096;
        }
    })
    .await;
    let mut stream = env.stub.stream_n("20,10000".to_string()).await.unwrap();
    assert!(
        wait_counter(
            &env.c.stream_sent,
            &env.c.stream_sent_notify,
            |v| v >= 1,
            Duration::from_secs(2)
        )
        .await
    );
    let sent_blocked = env.c.stream_sent.load(Ordering::SeqCst);
    assert!(
        sent_blocked > 0 && sent_blocked < 20,
        "connection window did not bound aggregate sends: sent={sent_blocked}"
    );
    let mut got = 0usize;
    while let Some(msg) = stream.message().await {
        msg.unwrap();
        got += 1;
    }
    assert_eq!(got, 20);
    assert_eq!(env.c.stream_sent.load(Ordering::SeqCst), 20);
    env.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_keepalive_preserves_idle_connection() {
    let ns = unique_ns();
    let mut scfg = ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    scfg.mux.keepalive_interval = Some(Duration::from_millis(25));
    scfg.mux.keepalive_timeout = Duration::from_secs(2);
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    register_test_service(
        &mut server,
        TestSvc {
            c: Counters::default(),
        },
    )
    .unwrap();
    let proxy = TestTcpProxy::bind().await;
    proxy.route_to(server.local_addr());
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TestService", vec![proxy.addr]);
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    ccfg.ipc.namespace = ns;
    ccfg.resolver = resolver;
    ccfg.mux.keepalive_interval = Some(Duration::from_millis(25));
    ccfg.mux.keepalive_timeout = Duration::from_secs(2);
    let client = Client::new(ccfg).await.unwrap();
    let stub = TestServiceClient::new(client.handle());
    let warm = stub
        .echo_with(deadline_opts(), build_doc(40))
        .await
        .unwrap();
    assert_eq!(doc_value(&warm.as_doc()), 40);
    // Event-driven wait for three client->server PING frames. The third PING
    // can only be sent once earlier PONG replies have been processed (pending
    // ping cap is two), proving keepalive PING/PONG operates without any real
    // sleep wait or tight timeout.
    assert!(
        proxy.wait_pings(3, Duration::from_secs(5)).await,
        "keepalive did not exchange repeated PING/PONG (pings={})",
        proxy.pings()
    );
    let resp = stub
        .echo_with(deadline_opts(), build_doc(41))
        .await
        .unwrap();
    assert_eq!(doc_value(&resp.as_doc()), 41);
    client.close().await;
    server.shutdown().await;
    proxy.abort();
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_keepalive_timeout_closes_blackholed_peer() {
    let ns = unique_ns();
    let mut scfg = ServerConfig::default();
    scfg.ipc.namespace = ns.clone();
    let mut server = Server::bind("127.0.0.1:0".parse().unwrap(), scfg)
        .await
        .unwrap();
    register_test_service(
        &mut server,
        TestSvc {
            c: Counters::default(),
        },
    )
    .unwrap();
    let proxy = TestTcpProxy::bind().await;
    proxy.route_to(server.local_addr());
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TestService", vec![proxy.addr]);
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    ccfg.ipc.namespace = ns;
    ccfg.resolver = resolver;
    ccfg.mux.keepalive_interval = Some(Duration::from_millis(20));
    ccfg.mux.keepalive_timeout = Duration::from_millis(200);
    let client = Client::new(ccfg).await.unwrap();
    let stub = TestServiceClient::new(client.handle());
    let warm = stub
        .echo_with(deadline_opts(), build_doc(42))
        .await
        .unwrap();
    assert_eq!(doc_value(&warm.as_doc()), 42);
    // Drop all server->client bytes (including PONGs) while keeping TCP
    // open: the client keepalive timeout must close the dead connection and
    // surface Unavailable without waiting for the call deadline.
    proxy.set_blackhole_s2c(true);
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        stub.echo_with(
            CallOptions::deadline(Duration::from_secs(4)),
            build_doc(43),
        ),
    )
    .await
    .expect("call did not fail after keepalive timeout")
    .unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    client.close().await;
    server.shutdown().await;
    proxy.abort();
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_shutdown_drains_inflight_call() {
    let mut env = Env::start(Tr::Tcp, |s, _| {
        s.graceful_timeout = Duration::from_secs(2);
    })
    .await;
    let stub = env.stub.clone();
    let slow = tokio::spawn(async move { stub.slow(200).await });
    assert!(
        wait_counter(
            &env.c.active_slow,
            &env.c.active_slow_notify,
            |v| v > 0,
            Duration::from_secs(1)
        )
        .await
    );
    let server = env.server.take().unwrap();
    let shutdown = tokio::spawn(async move { server.shutdown().await });
    env.c.release_slow();
    let res = tokio::time::timeout(Duration::from_secs(2), slow)
        .await
        .expect("in-flight call did not finish during graceful shutdown")
        .unwrap()
        .unwrap();
    assert_eq!(res, 200);
    tokio::time::timeout(Duration::from_secs(3), shutdown)
        .await
        .expect("shutdown hung")
        .unwrap();
    // After shutdown the endpoint is closed; new calls must fail (not hang).
    let err = tokio::time::timeout(
        Duration::from_secs(3),
        env.stub.echo_with(deadline_opts(), build_doc(7)),
    )
    .await
    .expect("call after shutdown hung")
    .unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    env.client.close().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_slot_idle_timeout_rebinds_on_next_call() {
    // A tiny client-side idle timeout is already exceeded once the first call
    // returns and its slot is back in the pool; no real wait is needed to
    // exercise expiry and rebinding. Keep a normal server idle timeout so the
    // server keeps the new channel open through its handshake/PREAMBLE.
    let env = Env::start(Tr::Ipc, |s, c| {
        s.ipc.channel_idle_timeout = Duration::from_millis(500);
        c.ipc.channel_idle_timeout = Duration::from_nanos(1);
    })
    .await;
    let first = env
        .stub
        .echo_with(deadline_opts(), build_doc(1))
        .await
        .unwrap();
    assert_eq!(doc_value(&first.as_doc()), 1);
    let second = tokio::time::timeout(
        Duration::from_secs(3),
        env.stub.echo_with(deadline_opts(), build_doc(2)),
    )
    .await
    .expect("call after IPC slot idle timeout hung")
    .unwrap();
    assert_eq!(doc_value(&second.as_doc()), 2);
    env.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_stream_cancellation_keeps_credits_healthy() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        for i in 0..12 {
            let mut stream = tokio::time::timeout(
                Duration::from_secs(2),
                env.stub.slow_stream("x".to_string()),
            )
            .await
            .expect("slow_stream start hung")
            .unwrap();
            let first = tokio::time::timeout(Duration::from_secs(2), stream.message())
                .await
                .expect("first stream message hung");
            assert!(first.is_some());
            drop(stream);
            let resp = tokio::time::timeout(
                Duration::from_secs(2),
                env.stub.echo_with(deadline_opts(), build_doc(i)),
            )
            .await
            .expect("echo after cancellation hung")
            .unwrap();
            assert_eq!(doc_value(&resp.as_doc()), i);
        }
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_streaming_api_roundtrip() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let mut stream = env.stub.stream_n_batch("24,64".to_string()).await.unwrap();
        let mut got = Vec::new();
        while let Some(m) = stream.message().await {
            got.push(m.unwrap());
        }
        assert_eq!(got.len(), 24);
        for (i, m) in got.iter().enumerate() {
            assert!(m.starts_with(&format!("{i}:")));
        }
        let mut call = env.stub.upload().await.unwrap();
        let batch: Vec<String> = (0..6).map(|i| format!("b{i}")).collect();
        let expected: String = batch.concat();
        call.send_batch(batch).await.unwrap();
        let total = call.finish().await.unwrap();
        assert_eq!(total, expected);

        let mut stream = env
            .stub
            .stream_n_encoded("12,48".to_string())
            .await
            .unwrap();
        let mut encoded_got = Vec::new();
        while let Some(m) = stream.message().await {
            encoded_got.push(m.unwrap());
        }
        assert_eq!(encoded_got.len(), 12);
        for (i, m) in encoded_got.iter().enumerate() {
            assert!(m.starts_with(&format!("{i}:")));
        }

        let mut call = env.stub.upload().await.unwrap();
        let pre: Vec<String> = (0..5).map(|i| format!("e{i}")).collect();
        let mut frames = Vec::new();
        for msg in &pre {
            frames.push(call.encode_frame(msg.clone()).unwrap());
        }
        let expected: String = pre.concat();
        call.send_encoded_batch(frames.as_slice()).await.unwrap();
        let total = call.finish().await.unwrap();
        assert_eq!(total, expected);
        env.shutdown().await;
    }
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_docbuf_samples_are_not_reused_while_held() {
    let env = Env::start(Tr::Ipc, |_, _| {}).await;
    let first = tokio::time::timeout(
        Duration::from_secs(2),
        env.stub.echo_with(deadline_opts(), build_doc(101)),
    )
    .await
    .expect("first IPC call hung")
    .unwrap();
    // Holding `first` keeps a shared-memory sample borrowed; a second call
    // must use another slot (or wait) without corrupting the first sample.
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        env.stub.echo_with(deadline_opts(), build_doc(202)),
    )
    .await
    .expect("second IPC call hung while previous DocBuf held")
    .unwrap();
    assert_eq!(doc_value(&first.as_doc()), 101);
    assert_eq!(doc_value(&second.as_doc()), 202);
    drop(first);
    let third = env
        .stub
        .echo_with(deadline_opts(), build_doc(303))
        .await
        .unwrap();
    assert_eq!(doc_value(&third.as_doc()), 303);
    env.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_graceful_shutdown_drains_inflight_call() {
    let mut env = Env::start(Tr::Ipc, |s, _| {
        s.graceful_timeout = Duration::from_secs(2);
    })
    .await;
    let stub = env.stub.clone();
    let slow = tokio::spawn(async move { stub.slow(180).await });
    assert!(
        wait_counter(
            &env.c.active_slow,
            &env.c.active_slow_notify,
            |v| v > 0,
            Duration::from_secs(1)
        )
        .await
    );
    let server = env.server.take().unwrap();
    let shutdown = tokio::spawn(async move { server.shutdown().await });
    env.c.release_slow();
    let res = tokio::time::timeout(Duration::from_secs(2), slow)
        .await
        .expect("in-flight IPC call did not finish during graceful shutdown")
        .unwrap()
        .unwrap();
    assert_eq!(res, 180);
    tokio::time::timeout(Duration::from_secs(3), shutdown)
        .await
        .expect("IPC shutdown hung")
        .unwrap();
    env.client.close().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_request_credit_backpressure_no_loss() {
    let env = Env::start(Tr::Ipc, |s, c| {
        s.ipc.channel_queue_capacity = 2;
        c.ipc.channel_queue_capacity = 2;
    })
    .await;
    let mut call = env.stub.upload().await.unwrap();
    let mut expected = String::new();
    for i in 0..30 {
        let msg = format!("m{i}-{}", "z".repeat(32));
        expected.push_str(&msg);
        tokio::time::timeout(Duration::from_secs(2), call.send(msg))
            .await
            .expect("IPC request send blocked past credit recovery")
            .unwrap();
    }
    let total = tokio::time::timeout(Duration::from_secs(2), call.finish())
        .await
        .expect("IPC upload finish hung")
        .unwrap();
    assert_eq!(total, expected);
    env.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encoded_batch_validation_and_reuse() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let valid = {
            let mut call = env.stub.upload().await.unwrap();
            let frame = call.encode_frame("ok".to_string()).unwrap();
            call.send_encoded_batch([frame.clone(), frame.clone()])
                .await
                .unwrap();
            assert_eq!(call.finish().await.unwrap(), "okok");
            frame
        };
        let max = ClientConfig::default().max_message_size;
        let mut bad_ty = valid.to_vec();
        bad_ty[0] = 0xFF;
        let mut bad_flags = valid.to_vec();
        bad_flags[1] = 1;
        let mut trailing = valid.to_vec();
        trailing.push(0);
        let oversized = fh_rpc::proto::FrameHeader {
            ty: fh_rpc::proto::FrameType::Message.as_u8(),
            flags: 0,
            len: (max + 1) as u32,
        }
        .encode()
        .to_vec();
        let cases = [
            (bad_ty, StatusCode::InvalidArgument),
            (bad_flags, StatusCode::InvalidArgument),
            (trailing, StatusCode::InvalidArgument),
            (oversized, StatusCode::ResourceExhausted),
        ];
        for (bytes, expected) in cases {
            let mut call = env.stub.upload().await.unwrap();
            let err = call.send_encoded_batch([bytes]).await.unwrap_err();
            assert_eq!(err.code(), expected);
            drop(call);
        }
        // Failed batches must not poison subsequent calls on the same client.
        let mut call = env.stub.upload().await.unwrap();
        call.send("next".to_string()).await.unwrap();
        assert_eq!(call.finish().await.unwrap(), "next");
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_streaming_frames_roundtrip() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let mut stream = env.stub.stream_n("4,70000".to_string()).await.unwrap();
        let mut total = 0usize;
        let mut count = 0usize;
        while let Some(m) = stream.message().await {
            total += m.unwrap().len();
            count += 1;
        }
        assert_eq!(count, 4);
        assert_eq!(total, 4 * 70_000);

        let big = "x".repeat(70_000);
        let mut call = env.stub.upload().await.unwrap();
        call.send(big.clone()).await.unwrap();
        assert_eq!(call.finish().await.unwrap(), big);

        let mut call = env.stub.upload().await.unwrap();
        let frames = vec![
            call.encode_frame("a".repeat(40_000)).unwrap(),
            call.encode_frame("b".repeat(40_000)).unwrap(),
        ];
        call.send_encoded_batch(frames).await.unwrap();
        let total = call.finish().await.unwrap();
        assert_eq!(total.len(), 80_000);
        assert!(total.starts_with('a'));
        assert!(total.ends_with('b'));
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_stream_unknown_method_and_drop_cleanup() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let handle = env.client.handle();
        let opts = CallOptions::deadline(Duration::from_secs(3));
        match handle
            .start_client_stream::<String>("TestService/does_not_exist", opts)
            .await
        {
            Ok(call) => {
                let err = tokio::time::timeout(Duration::from_secs(2), call.finish())
                    .await
                    .expect("unknown client stream finish hung")
                    .unwrap_err();
                assert_eq!(err.code(), StatusCode::Unimplemented);
            }
            Err(err) => assert_eq!(err.code(), StatusCode::Unimplemented),
        }

        let mut call = env.stub.upload().await.unwrap();
        call.send("partial".to_string()).await.unwrap();
        drop(call);
        let mut call = env.stub.upload().await.unwrap();
        call.send("ok".to_string()).await.unwrap();
        let out = tokio::time::timeout(Duration::from_secs(2), call.finish())
            .await
            .expect("upload finish hung after cancelled stream")
            .unwrap();
        assert_eq!(out, "ok");
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_small_send_buffer_partial_writes_roundtrip() {
    let env = Env::start(Tr::Tcp, |s, c| {
        s.tcp.send_buffer_size = Some(4096);
        c.tcp.send_buffer_size = Some(4096);
        s.mux.stream_recv_window = 1024 * 1024;
        c.mux.stream_recv_window = 1024 * 1024;
        s.mux.conn_recv_window = 4 * 1024 * 1024;
        c.mux.conn_recv_window = 4 * 1024 * 1024;
    })
    .await;
    let mut call = env.stub.upload().await.unwrap();
    let chunk = "p".repeat(100_000);
    let mut expected = String::new();
    for _ in 0..4 {
        tokio::time::timeout(Duration::from_secs(10), call.send(chunk.clone()))
            .await
            .expect("large send blocked under small send buffer")
            .unwrap();
        expected.push_str(&chunk);
    }
    let total = tokio::time::timeout(Duration::from_secs(10), call.finish())
        .await
        .expect("large upload finish hung under small send buffer")
        .unwrap();
    assert_eq!(total.len(), expected.len());
    assert_eq!(total, expected);
    env.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_method_returns_unimplemented() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let handle = env.client.handle();
        let bytes = handle.encode_request(&"x".to_string()).unwrap();
        let err = handle
            .call_unary_bytes(
                "TestService/does_not_exist",
                bytes,
                CallOptions::deadline(Duration::from_secs(3)),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_method_streaming_keeps_remote_unimplemented() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let handle = env.client.handle();
        // Server-stream: server responds early on the response stream with
        // STATUS(Unimplemented) while STOP_SENDING the request stream.
        let bytes = handle.encode_request(&"x".to_string()).unwrap();
        let mut stream = handle
            .start_server_stream::<String>(
                "TestService/missing",
                bytes,
                CallOptions::deadline(Duration::from_secs(3)),
            )
            .await
            .expect("server-stream handle");
        let mut err = None;
        while let Some(msg) = stream.message().await {
            if let Err(e) = msg {
                err = Some(e);
                break;
            }
        }
        let err = err.expect("server-stream terminal error");
        assert_eq!(err.code(), StatusCode::Unimplemented, "transport={tr:?}");

        // Client-stream: finish must not be lost to request STOP_SENDING; the
        // response stream still carries the remote Unimplemented status.
        let call = handle
            .start_client_stream::<i64>(
                "TestService/missing",
                CallOptions::deadline(Duration::from_secs(3)),
            )
            .await
            .expect("client-stream handle");
        let err = call.finish().await.unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented, "transport={tr:?}");
        env.shutdown().await;
    }
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_queue_capacity_mismatch_negotiates() {
    for (server_cap, client_cap) in [(4usize, 32usize), (32, 4)] {
        let env = Env::start(Tr::Ipc, |s, c| {
            s.ipc.channel_queue_capacity = server_cap;
            c.ipc.channel_queue_capacity = client_cap;
        })
        .await;
        let resp = env
            .stub
            .echo_with(deadline_opts(), build_doc(5))
            .await
            .unwrap();
        assert_eq!(doc_value(&resp.as_doc()), 5);
        let mut stream = env.stub.stream_n("16,64".to_string()).await.unwrap();
        let mut count = 0usize;
        while let Some(msg) = stream.message().await {
            msg.unwrap();
            count += 1;
        }
        assert_eq!(count, 16);
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_batch_sends_are_chunked_and_complete() {
    for tr in Tr::modes() {
        // The final client-stream response is a single >1 MiB MESSAGE frame, so
        // both directions need a stream window large enough to reassemble it.
        let env = Env::start(tr, |s, c| {
            for cfg in [&mut s.mux, &mut c.mux] {
                cfg.stream_recv_window = 2 * 1024 * 1024;
                cfg.conn_recv_window = 8 * 1024 * 1024;
            }
        })
        .await;
        // >1 MiB server-stream batch (260 x 4 KiB) exercises bounded chunking.
        let mut stream = tokio::time::timeout(
            Duration::from_secs(5),
            env.stub.stream_n_batch("260,4096".to_string()),
        )
        .await
        .expect("start batch stream")
        .unwrap();
        let mut count = 0usize;
        loop {
            match tokio::time::timeout(Duration::from_secs(10), stream.message()).await {
                Ok(Some(m)) => {
                    assert_eq!(m.unwrap().len(), 4096);
                    count += 1;
                }
                Ok(None) => break,
                Err(_) => panic!("batch stream timed out ({tr:?})"),
            }
        }
        assert_eq!(count, 260, "transport {tr:?}");
        assert_eq!(env.c.stream_sent.load(Ordering::SeqCst), 260);

        let mut stream = tokio::time::timeout(
            Duration::from_secs(5),
            env.stub.stream_n_encoded("260,4096".to_string()),
        )
        .await
        .expect("start encoded batch stream")
        .unwrap();
        let mut count = 0usize;
        loop {
            match tokio::time::timeout(Duration::from_secs(10), stream.message()).await {
                Ok(Some(m)) => {
                    assert_eq!(m.unwrap().len(), 4096);
                    count += 1;
                }
                Ok(None) => break,
                Err(_) => panic!("encoded batch stream timed out ({tr:?})"),
            }
        }
        assert_eq!(count, 260, "transport {tr:?}");

        // Client-streaming batch >1 MiB.
        let mut call = env.stub.upload().await.unwrap();
        let msgs: Vec<String> = (0..260)
            .map(|i| {
                let mut s = format!("{i:04}");
                s.push_str(&"b".repeat(4092));
                s
            })
            .collect();
        tokio::time::timeout(Duration::from_secs(10), call.send_batch(msgs))
            .await
            .expect("send_batch hung")
            .unwrap();
        let out = tokio::time::timeout(Duration::from_secs(10), call.finish())
            .await
            .expect("finish hung")
            .unwrap();
        assert_eq!(out.len(), 260 * 4096, "transport {tr:?}");
        env.shutdown().await;
    }
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn half_window_credit_flush_prevents_reassembly_deadlock() {
    let env = Env::start(Tr::Tcp, |s, c| {
        for cfg in [&mut s.mux, &mut c.mux] {
            cfg.stream_recv_window = 4096;
            cfg.conn_recv_window = 64 * 1024;
        }
    })
    .await;
    let mut call = tokio::time::timeout(Duration::from_secs(3), env.stub.bidi())
        .await
        .expect("start bidi hung")
        .unwrap();
    let first = "a".repeat(2000);
    let second = "b".repeat(3000);
    tokio::time::timeout(Duration::from_secs(3), call.send(first.clone()))
        .await
        .expect("first bidi send hung")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), call.send(second.clone()))
        .await
        .expect("second bidi send hung (window deadlock)")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), call.finish_send())
        .await
        .expect("finish_send hung")
        .unwrap();
    let mut got = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(3), call.message()).await {
            Ok(Some(msg)) => got.push(msg.unwrap()),
            Ok(None) => break,
            Err(_) => panic!("bidi response hung (window deadlock)"),
        }
    }
    assert_eq!(got, vec![first, second]);
    env.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_stream_refused_wakes_waiter() {
    let env = Env::start(Tr::Tcp, |s, _| {
        s.mux.max_incoming_streams = 1;
    })
    .await;
    let first = tokio::time::timeout(
        Duration::from_secs(3),
        env.stub.slow_stream("x".to_string()),
    )
    .await
    .expect("first slow_stream hung")
    .unwrap();
    let second = tokio::time::timeout(
        Duration::from_secs(3),
        env.stub.stream_n("4,16".to_string()),
    )
    .await
    .expect("second stream hung instead of observing REFUSED");
    match second {
        Ok(_) => panic!("second stream unexpectedly accepted"),
        Err(err) => assert_eq!(err.code(), StatusCode::ResourceExhausted),
    }
    drop(first);
    env.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_preencoded_sample_limit_and_active_stream_idle_timeout() {
    let env = Env::start(Tr::Ipc, |s, c| {
        s.ipc.sample_payload_limit = 1024;
        c.ipc.sample_payload_limit = 1024;
        // Tiny client-side idle timeout already elapses during the active
        // call round-trip; active streams must not be cancelled by slot idle
        // expiry. The server uses its idle timeout only between calls.
        s.ipc.channel_idle_timeout = Duration::from_millis(60);
        c.ipc.channel_idle_timeout = Duration::from_nanos(1);
    })
    .await;
    let mut call = env.stub.upload().await.unwrap();
    let big = call.encode_frame("z".repeat(2000)).unwrap();
    let err = call.send_encoded_batch([big]).await.unwrap_err();
    assert_eq!(err.code(), StatusCode::ResourceExhausted);
    drop(call);

    // Active stream messages continue on the borrowed slot even though the
    // configured idle timeout has already elapsed: slot expiry is only
    // evaluated when a slot is idle (between calls / at checkout).
    let mut bidi = env.stub.bidi().await.unwrap();
    bidi.send("one".to_string()).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), bidi.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first, "one");
    bidi.send("two".to_string()).await.unwrap();
    let second = tokio::time::timeout(Duration::from_secs(2), bidi.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second, "two");
    bidi.finish_send().await.unwrap();
    env.shutdown().await;
}
}

#[cfg(feature = "ipc")]
timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ipc_streaming_cancel_latches_local_terminal() {
    let env = Env::start(Tr::Ipc, |_, _| {}).await;
    let mut stream = env.stub.slow_stream("x".to_string()).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), stream.message())
        .await
        .expect("first message hung")
        .unwrap()
        .unwrap();
    assert_eq!(first, "s0");
    stream.cancel();
    let after = tokio::time::timeout(Duration::from_secs(1), stream.message())
        .await
        .expect("message after cancel hung until idle timeout")
        .unwrap()
        .unwrap_err();
    assert_eq!(after.code(), StatusCode::Cancelled);
    drop(stream);

    let mut bidi = env.stub.bidi().await.unwrap();
    bidi.cancel();
    let send_err = tokio::time::timeout(Duration::from_secs(1), bidi.send("late".to_string()))
        .await
        .expect("send after cancel hung")
        .unwrap_err();
    assert_eq!(send_err.code(), StatusCode::Cancelled);
    let msg_err = tokio::time::timeout(Duration::from_secs(1), bidi.message())
        .await
        .expect("message after cancel hung")
        .unwrap()
        .unwrap_err();
    assert_eq!(msg_err.code(), StatusCode::Cancelled);
    let bidi_finish = tokio::time::timeout(Duration::from_secs(1), bidi.finish_send())
        .await
        .expect("finish_send after cancel hung")
        .unwrap_err();
    assert_eq!(bidi_finish.code(), StatusCode::Cancelled);

    let call = env.stub.upload().await.unwrap();
    call.cancel();
    let finish_err = tokio::time::timeout(Duration::from_secs(1), call.finish())
        .await
        .expect("finish after cancel hung")
        .unwrap_err();
    assert_eq!(finish_err.code(), StatusCode::Cancelled);
    env.shutdown().await;
}
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn request_sink_finish_stops_response_and_rejects_post_finish_send() {
    for tr in Tr::modes() {
        let env = Env::start(tr, |_, _| {}).await;
        let bidi = env.stub.bidi().await.unwrap();
        let mut sink: fh_rpc::RequestSink<String> = bidi.into_request_sink();
        sink.send("x".to_string()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), sink.finish())
            .await
            .expect("RequestSink finish hung")
            .unwrap();
        let err = sink.send("late".to_string()).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::InvalidArgument);
        env.shutdown().await;
    }
}
}

struct TerminalCheckSvc {
    checked: std::sync::atomic::AtomicBool,
    notify: Notify,
}

fn dispatch_terminal_check(
    svc: Arc<dyn std::any::Any + Send + Sync>,
    call: fh_rpc::server::ServerCall,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        let call2 = call.clone();
        let res: Result<(), RpcError> = async {
            let _ = call.recv_unary_message().await?;
            call.send_message(&1i64).await?;
            let extra = call.send_message(&2i64).await.unwrap_err();
            assert_eq!(extra.code(), StatusCode::InvalidArgument);
            call.finish_ok().await?;
            let late = call2.send_message(&3i64).await.unwrap_err();
            assert_eq!(late.code(), StatusCode::InvalidArgument);
            if let Some(svc) = svc.downcast_ref::<TerminalCheckSvc>() {
                svc.checked.store(true, Ordering::SeqCst);
                svc.notify.notify_waiters();
            }
            Ok(())
        }
        .await;
        if let Err(e) = res {
            let _ = call.finish_error(&e).await;
        }
    })
}

timeout_test! {
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_rejects_extra_and_post_terminal_response_messages() {
    let mut server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        ServerConfig::default(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    let svc: Arc<dyn std::any::Any + Send + Sync> = Arc::new(TerminalCheckSvc {
        checked: std::sync::atomic::AtomicBool::new(false),
        notify: Notify::new(),
    });
    server
        .register_descriptor(
            fh_rpc::ServiceDescriptor::new("TerminalCheck", Arc::clone(&svc)).method(
                "check",
                fh_rpc::CallMode::Unary,
                dispatch_terminal_check,
            ),
        )
        .unwrap();
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("TerminalCheck", vec![addr]);
    let mut ccfg = ClientConfig::default();
    ccfg.transport_mode = TransportMode::Tcp;
    ccfg.resolver = resolver;
    let client = Client::new(ccfg).await.unwrap();
    let handle = client.handle();
    let bytes = handle.encode_request(&0i64).unwrap();
    let resp = handle
        .call_unary_decoded::<i64>("TerminalCheck/check", bytes, deadline_opts())
        .await
        .unwrap();
    assert_eq!(resp, 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let svc = svc.downcast_ref::<TerminalCheckSvc>().unwrap();
    loop {
        if svc.checked.load(Ordering::SeqCst) {
            break;
        }
        let notified = svc.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        assert!(
            tokio::time::timeout_at(deadline, notified).await.is_ok(),
            "server terminal-send check did not run"
        );
    }
    client.close().await;
    server.shutdown().await;
}
}
