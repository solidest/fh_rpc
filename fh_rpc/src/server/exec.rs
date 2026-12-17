//! In-task dispatch execution with panic isolation.
//!
//! Each server call is already driven inside its own connection/stream task
//! (one tokio task per logical call), so the dispatch future can be polled
//! directly with `catch_unwind` instead of spawning a second task. This keeps
//! the panic boundary required by DESIGN 9.4 while removing an extra task hop
//! and allocation per call.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DispatchOutcome {
    Done,
    Panicked,
    Cancelled,
    Deadline,
}

struct CatchUnwind<F: Future<Output = ()>>(F);

impl<F: Future<Output = ()> + Unpin> Future for CatchUnwind<F> {
    type Output = Result<(), ()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(AssertUnwindSafe(|| Pin::new(&mut self.0).poll(cx))) {
            Ok(Poll::Ready(())) => Poll::Ready(Ok(())),
            Ok(Poll::Pending) => Poll::Pending,
            Err(_) => Poll::Ready(Err(())),
        }
    }
}

pub(crate) async fn run_dispatch(
    fut: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    cancel: impl Future<Output = ()>,
    deadline: Option<tokio::time::Instant>,
) -> DispatchOutcome {
    if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
        return DispatchOutcome::Deadline;
    }
    let mut guarded = CatchUnwind(fut);
    tokio::pin!(cancel);
    tokio::select! {
        biased;
        res = &mut guarded => match res {
            Ok(()) => DispatchOutcome::Done,
            Err(()) => DispatchOutcome::Panicked,
        },
        _ = &mut cancel => DispatchOutcome::Cancelled,
        _ = async {
            match deadline {
                Some(d) => tokio::time::sleep_until(d).await,
                None => std::future::pending::<()>().await,
            }
        } => DispatchOutcome::Deadline,
    }
}
