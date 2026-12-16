//! Cancellation primitives (DESIGN 9.2).

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::Notify;

struct Shared {
    cancelled: AtomicBool,
}

fn cancel_notify() -> &'static Notify {
    static NOTIFY: OnceLock<Notify> = OnceLock::new();
    NOTIFY.get_or_init(Notify::new)
}

/// Token passed to a call; resolves when cancelled.
#[derive(Clone)]
pub struct CancelToken {
    inner: Arc<Shared>,
}

/// Handle used to trigger cancellation.
#[derive(Clone)]
pub struct CancelHandle {
    inner: Arc<Shared>,
}

impl CancelToken {
    /// Create a linked `(CancelHandle, CancelToken)` pair.
    pub fn new() -> (CancelHandle, CancelToken) {
        let shared = Arc::new(Shared {
            cancelled: AtomicBool::new(false),
        });
        (
            CancelHandle {
                inner: shared.clone(),
            },
            CancelToken { inner: shared },
        )
    }

    /// Create a linked `(CancelHandle, CancelToken)` pair.
    pub fn pair() -> (CancelHandle, CancelToken) {
        Self::new()
    }

    /// Obtain a handle that triggers this token's cancellation.
    pub fn handle(&self) -> CancelHandle {
        CancelHandle {
            inner: self.inner.clone(),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    /// Future that completes when the token is cancelled.
    pub fn cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        let inner = Arc::clone(&self.inner);
        let notify = cancel_notify();
        async move {
            loop {
                if inner.cancelled.load(Ordering::Acquire) {
                    return;
                }
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if inner.cancelled.load(Ordering::Acquire) {
                    return;
                }
                notified.await;
            }
        }
    }
}

impl CancelHandle {
    /// Create a linked `(CancelHandle, CancelToken)` pair.
    pub fn new() -> (CancelHandle, CancelToken) {
        CancelToken::new()
    }

    /// Trigger cancellation. Idempotent.
    pub fn cancel(&self) {
        if !self.inner.cancelled.swap(true, Ordering::AcqRel) {
            cancel_notify().notify_waiters();
        }
    }
}

impl Default for CancelHandle {
    fn default() -> Self {
        Self::new().0
    }
}

impl Default for CancelToken {
    fn default() -> Self {
        Self::new().1
    }
}

impl std::fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl std::fmt::Debug for CancelHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelHandle").finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancel_is_observed() {
        let (handle, token) = CancelToken::new();
        assert!(!token.is_cancelled());
        let waiter = {
            let token = token.clone();
            tokio::spawn(async move {
                token.cancelled().await;
                true
            })
        };
        handle.cancel();
        assert!(token.is_cancelled());
        assert!(waiter.await.unwrap());
        handle.cancel();
        token.cancelled().await;
    }

    #[tokio::test]
    async fn late_waiter_completes_immediately() {
        let (handle, token) = CancelToken::new();
        handle.cancel();
        tokio::time::timeout(std::time::Duration::from_millis(50), token.cancelled())
            .await
            .unwrap();
    }
}
