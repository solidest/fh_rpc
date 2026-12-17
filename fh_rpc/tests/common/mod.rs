#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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
        let (ready_task, target_task, attempts_task, notify_task) = (
            Arc::clone(&ready),
            Arc::clone(&target),
            Arc::clone(&attempts),
            Arc::clone(&attempts_notify),
        );
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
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
                tokio::spawn(async move {
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(dst).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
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
            task,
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
