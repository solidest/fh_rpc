//! Active health checking (DESIGN 10.3).

use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::config::HealthCheckConfig;
use crate::message::encode_empty_doc;

use super::{CallOptions, ClientHandle};

/// Spawn the active health-check task if configured.
pub fn spawn_health_task(handle: &ClientHandle) -> Option<tokio::task::JoinHandle<()>> {
    let config: HealthCheckConfig = handle.inner.config.health_check?;
    let handle = handle.clone();
    Some(tokio::spawn(async move {
        health_loop(handle, config).await;
    }))
}

async fn health_loop(handle: ClientHandle, cfg: HealthCheckConfig) {
    let mut ticker = tokio::time::interval(cfg.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        if handle.inner.closed.load(Ordering::Acquire) {
            break;
        }
        let entries = handle.inner.all_entries();
        for entry in entries {
            if handle.inner.closed.load(Ordering::Acquire) {
                break;
            }
            let req = match encode_empty_doc() {
                Ok(v) => v,
                Err(_) => continue,
            };
            let opts = CallOptions::deadline(cfg.timeout);
            let result = handle
                .unary_on_entry(Arc::clone(&entry), "__fh_rpc/health", req, opts, false)
                .await;
            let success = result.is_ok();
            let changed = if success {
                entry.record_active_success(cfg.healthy_threshold)
            } else {
                entry.record_active_failure(cfg.unhealthy_threshold)
            };
            if handle.inner.config.event_level >= crate::config::EventLevel::Debug {
                tracing::debug!(
                    target: "fh_rpc",
                    addr = %entry.addr(),
                    success,
                    changed,
                    "health.probe_result"
                );
            }
        }
    }
}
