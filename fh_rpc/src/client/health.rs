//! Active health checking (DESIGN 10.3).

use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::config::HealthCheckConfig;
use crate::message::Decode;
use crate::server::ServingStatus;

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
        let entries = handle.inner.all_service_entries();
        for (service, entry) in entries {
            if service == "__fh_rpc" || service.starts_with("__fh_rpc/") {
                continue;
            }
            if handle.inner.closed.load(Ordering::Acquire) {
                break;
            }
            let req = match crate::message::encode_empty_doc() {
                Ok(v) => v,
                Err(_) => continue,
            };
            let route = format!("__fh_rpc/health/{service}");
            let opts = CallOptions::deadline(cfg.timeout);
            let result = handle
                .unary_on_entry(Arc::clone(&entry), &route, req, opts, false)
                .await;
            let observed = match result {
                Ok(msg) => match ServingStatus::decode(msg.as_slice()) {
                    Ok(status) => status,
                    Err(_) => ServingStatus::Unknown,
                },
                Err(_) => ServingStatus::Unknown,
            };
            entry.set_service_status(&service, observed);
            let success = observed == ServingStatus::Serving;
            let changed = if success {
                entry.record_active_success(cfg.healthy_threshold)
            } else {
                entry.record_active_failure(cfg.unhealthy_threshold)
            };
            if handle.inner.config.event_level >= crate::config::EventLevel::Debug {
                tracing::debug!(
                    target: "fh_rpc",
                    addr = %entry.addr(),
                    service = %service,
                    status = observed.as_str(),
                    success,
                    changed,
                    "health.probe_result"
                );
            }
        }
    }
}
