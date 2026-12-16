//! Load balancing strategies (DESIGN 10.2).

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use crate::error::StatusCode;

use super::endpoint::EndpointEntry;

/// Result summary passed to the optional `LoadBalancer::on_result` hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallOutcome {
    pub success: bool,
    pub code: StatusCode,
}

impl CallOutcome {
    pub fn success() -> Self {
        CallOutcome {
            success: true,
            code: StatusCode::Ok,
        }
    }

    pub fn failure(code: StatusCode) -> Self {
        CallOutcome {
            success: false,
            code,
        }
    }
}

/// Load-balancing strategy extension point.
pub trait LoadBalancer: Send + Sync {
    /// Pick one endpoint from the candidate list (already filtered by health).
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>>;

    /// Optional observability hook invoked after a call completes.
    fn on_result(&self, _endpoint: &EndpointEntry, _result: &CallOutcome) {}
}

/// Round-robin strategy with an atomic cursor.
#[derive(Debug, Default)]
pub struct RoundRobin {
    cursor: AtomicUsize,
}

impl RoundRobin {
    pub fn new() -> Self {
        RoundRobin {
            cursor: AtomicUsize::new(0),
        }
    }
}

impl LoadBalancer for RoundRobin {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        if endpoints.is_empty() {
            return None;
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % endpoints.len();
        endpoints.get(idx).cloned()
    }
}

/// Lock-free xorshift64* random strategy.
pub struct Random {
    state: AtomicU64,
}

impl Random {
    /// Seed from the OS CSPRNG.
    pub fn from_entropy() -> Self {
        let mut buf = [0u8; 8];
        let seed = match getrandom::fill(&mut buf) {
            Ok(()) => u64::from_le_bytes(buf),
            Err(_) => 0x9E37_79B9_7F4A_7C15,
        };
        Random::seed(seed)
    }

    /// Explicit deterministic seed; useful for tests.
    pub fn seed(seed: u64) -> Self {
        let state = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        Random {
            state: AtomicU64::new(state),
        }
    }

    fn next(&self) -> u64 {
        let mut prev = self.state.load(Ordering::Relaxed);
        loop {
            let mut x = prev;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            let next_state = if x == 0 { 0x9E37_79B9_7F4A_7C15 } else { x };
            match self.state.compare_exchange_weak(
                prev,
                next_state,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next_state.wrapping_mul(0x2545_F491_4F6C_DD1D),
                Err(actual) => prev = actual,
            }
        }
    }
}

impl Default for Random {
    fn default() -> Self {
        Self::from_entropy()
    }
}

impl LoadBalancer for Random {
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>> {
        if endpoints.is_empty() {
            return None;
        }
        let idx = (self.next() % endpoints.len() as u64) as usize;
        endpoints.get(idx).cloned()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::SocketAddr;

    use super::*;
    use crate::transport::TransportKind;

    fn entries(n: usize) -> Vec<Arc<EndpointEntry>> {
        (0..n)
            .map(|i| {
                let addr: SocketAddr = format!("127.0.0.1:{}", 10000 + i as u16).parse().unwrap();
                Arc::new(EndpointEntry::with_transport(addr, TransportKind::Tcp))
            })
            .collect()
    }

    #[test]
    fn round_robin_distributes_evenly() {
        let lb = RoundRobin::new();
        let eps = entries(3);
        let mut counts = HashMap::new();
        for _ in 0..9 {
            let p = lb.pick(&eps).unwrap();
            *counts.entry(p.addr()).or_insert(0usize) += 1;
        }
        assert_eq!(counts.len(), 3);
        for c in counts.values() {
            assert_eq!(*c, 3);
        }
        assert!(lb.pick(&[]).is_none());
    }

    #[test]
    fn random_seed_is_deterministic() {
        let eps = entries(5);
        let a = Random::seed(42);
        let b = Random::seed(42);
        let seq_a: Vec<_> = (0..50).map(|_| a.pick(&eps).unwrap().addr()).collect();
        let seq_b: Vec<_> = (0..50).map(|_| b.pick(&eps).unwrap().addr()).collect();
        assert_eq!(seq_a, seq_b);
        let c = Random::seed(43);
        let seq_c: Vec<_> = (0..50).map(|_| c.pick(&eps).unwrap().addr()).collect();
        assert_ne!(seq_a, seq_c);
        assert!(a.pick(&[]).is_none());
    }

    #[test]
    fn random_spreads_across_endpoints() {
        let eps = entries(4);
        let lb = Random::seed(7);
        let mut counts = HashMap::new();
        for _ in 0..400 {
            let addr = lb.pick(&eps).unwrap().addr();
            *counts.entry(addr).or_insert(0usize) += 1;
        }
        assert_eq!(counts.len(), 4);
        for c in counts.values() {
            assert!(*c > 40, "distribution too skewed: {c}");
        }
    }
}
