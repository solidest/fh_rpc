#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;

/// Stable local TCP listener used by tests that need to simulate backend
/// unavailability/restart without rebinding an ephemeral port (which is racy
/// across platforms and concurrent tests). Every accepted connection counts
/// as one connection attempt and is deterministically closed while the proxy
/// is "down"; while "up" it is forwarded to the configured backend address.
pub struct TestTcpProxy {
    pub addr: SocketAddr,
    ready: Arc<AtomicBool>,
    target: Arc<Mutex<Option<SocketAddr>>>,
    attempts: Arc<AtomicUsize>,
    attempts_notify: Arc<Notify>,
    pings: Arc<AtomicUsize>,
    pings_notify: Arc<Notify>,
    blackhole_s2c: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl TestTcpProxy {
    pub async fn bind() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ready = Arc::new(AtomicBool::new(false));
        let target = Arc::new(Mutex::new(None));
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_notify = Arc::new(Notify::new());
        let pings = Arc::new(AtomicUsize::new(0));
        let pings_notify = Arc::new(Notify::new());
        let blackhole_s2c = Arc::new(AtomicBool::new(false));
        let (ready_task, target_task, attempts_task, notify_task) = (
            Arc::clone(&ready),
            Arc::clone(&target),
            Arc::clone(&attempts),
            Arc::clone(&attempts_notify),
        );
        let pings_task = Arc::clone(&pings);
        let pings_notify_task = Arc::clone(&pings_notify);
        let blackhole_task = Arc::clone(&blackhole_s2c);
        let task = tokio::spawn(async move {
            loop {
                let Ok((inbound, _)) = listener.accept().await else {
                    break;
                };
                // Decide synchronously with the accept whether this connection
                // is dropped or forwarded, before notifying waiters that the
                // attempt was observed. Otherwise route_to() racing after the
                // notify could turn a supposed rejection into a forward.
                let forward_to = if ready_task.load(Ordering::Acquire) {
                    *target_task.lock().unwrap()
                } else {
                    None
                };
                attempts_task.fetch_add(1, Ordering::SeqCst);
                notify_task.notify_waiters();
                let Some(dst) = forward_to else {
                    drop(inbound);
                    continue;
                };
                let pings = Arc::clone(&pings_task);
                let pings_notify = Arc::clone(&pings_notify_task);
                let blackhole = Arc::clone(&blackhole_task);
                tokio::spawn(async move {
                    if let Ok(outbound) = tokio::net::TcpStream::connect(dst).await {
                        let (mut ir, mut iw) = tokio::io::split(inbound);
                        let (mut or, mut ow) = tokio::io::split(outbound);
                        let c2s = async {
                            let mut buf = [0u8; 16 * 1024];
                            let mut counter = FramePingCounter::default();
                            loop {
                                match ir.read(&mut buf).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => {
                                        let pings_seen = counter.feed(&buf[..n]);
                                        if pings_seen > 0 {
                                            pings.fetch_add(pings_seen, Ordering::SeqCst);
                                            pings_notify.notify_waiters();
                                        }
                                        if ow.write_all(&buf[..n]).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            let _ = ow.shutdown().await;
                        };
                        let s2c = async {
                            let mut buf = [0u8; 16 * 1024];
                            loop {
                                match or.read(&mut buf).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => {
                                        if blackhole.load(Ordering::Acquire) {
                                            // Simulate a peer that reads but
                                            // never replies (e.g. blackholed
                                            // PONGs) without closing TCP.
                                            continue;
                                        }
                                        if iw.write_all(&buf[..n]).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            let _ = iw.shutdown().await;
                        };
                        tokio::join!(c2s, s2c);
                    }
                });
            }
        });
        TestTcpProxy {
            addr,
            ready,
            target,
            attempts,
            attempts_notify,
            pings,
            pings_notify,
            blackhole_s2c,
            task,
        }
    }

    pub fn pings(&self) -> usize {
        self.pings.load(Ordering::SeqCst)
    }

    /// When enabled, server->client bytes are drained and discarded so the
    /// peer appears alive at the TCP level but never answers PING frames.
    pub fn set_blackhole_s2c(&self, blackhole: bool) {
        self.blackhole_s2c.store(blackhole, Ordering::Release);
    }

    /// Wait until the proxy has observed at least `at_least` client->server
    /// MuxFrame PING frames (bounded event-driven wait).
    pub async fn wait_pings(&self, at_least: usize, timeout: std::time::Duration) -> bool {
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(tokio::time::Instant::now);
        loop {
            let notified = self.pings_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.pings() >= at_least {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.pings() >= at_least;
            }
        }
    }

    pub fn attempts(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }

    pub async fn wait_attempts(&self, at_least: usize) {
        loop {
            let notified = self.attempts_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.attempts() >= at_least {
                return;
            }
            notified.await;
        }
    }

    pub fn route_to(&self, target: SocketAddr) {
        *self.target.lock().unwrap() = Some(target);
        self.ready.store(true, Ordering::Release);
    }

    pub fn set_down(&self) {
        self.ready.store(false, Ordering::Release);
        *self.target.lock().unwrap() = None;
    }

    pub fn abort(&self) {
        self.task.abort();
    }
}

impl Drop for TestTcpProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Counts client->server PING frames in a plaintext TCP multiplexing stream
/// after the 22-byte connection preface, without altering forwarded bytes.
#[derive(Default)]
struct FramePingCounter {
    preface_remaining: usize,
    header: [u8; 14],
    header_len: usize,
    payload_remaining: u64,
    started: bool,
}

impl FramePingCounter {
    fn feed(&mut self, mut bytes: &[u8]) -> usize {
        if !self.started {
            self.started = true;
            self.preface_remaining = 22;
        }
        let mut pings = 0usize;
        while !bytes.is_empty() {
            if self.preface_remaining > 0 {
                let take = self.preface_remaining.min(bytes.len());
                self.preface_remaining -= take;
                bytes = &bytes[take..];
                continue;
            }
            if self.payload_remaining > 0 {
                let take = (self.payload_remaining as usize).min(bytes.len());
                self.payload_remaining -= take as u64;
                bytes = &bytes[take..];
                continue;
            }
            let take = (14 - self.header_len).min(bytes.len());
            self.header[self.header_len..self.header_len + take].copy_from_slice(&bytes[..take]);
            self.header_len += take;
            bytes = &bytes[take..];
            if self.header_len == 14 {
                let ty = self.header[0];
                let plen = u32::from_le_bytes([
                    self.header[10],
                    self.header[11],
                    self.header[12],
                    self.header[13],
                ]);
                self.header_len = 0;
                if ty == 0x06 && plen == 0 {
                    pings += 1;
                }
                self.payload_remaining = u64::from(plen);
            }
        }
        pings
    }
}
