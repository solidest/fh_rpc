//! Cancellation primitives (DESIGN 9.2).

use std::future::Future;
use std::sync::Arc;

use tokio::sync::watch;

struct Shared {
    tx: watch::Sender<bool>,
}

/// Token passed to a call; resolves when cancelled.
#[derive(Clone)]
pub struct CancelToken {
    inner: Arc<Shared>,
    rx: watch::Receiver<bool>,
}

/// Handle used to trigger cancellation.
#[derive(Clone)]
pub struct CancelHandle {
    inner: Arc<Shared>,
}

impl CancelToken {
    /// Create a linked `(CancelHandle, CancelToken)` pair.
    pub fn new() -> (CancelHandle, CancelToken) {
        let (tx, rx) = watch::channel(false);
        let shared = Arc::new(Shared { tx });
        (
            CancelHandle {
                inner: shared.clone(),
            },
            CancelToken { inner: shared, rx },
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
        *self.rx.borrow()
    }

    /// Future that completes when the token is cancelled.
    pub fn cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut rx = self.rx.clone();
        async move {
            loop {
                if *rx.borrow_and_update() {
                    return;
                }
                if rx.changed().await.is_err() {
                    return;
                }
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
        let _ = self.inner.tx.send(true);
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
