//! Pure-logic transport selector (DESIGN 8.5).
//!
//! The selector is decoupled from real iceoryx2 / network interfaces through
//! the `LocalAddressProvider` and `IpcAvailabilityProbe` traits so every
//! matrix combination can be unit-tested deterministically.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use super::TransportKind;
use crate::config::TransportMode;

/// Communication scope of an endpoint address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndpointScope {
    Local,
    Remote,
}

/// Provides the set of local interface addresses.
pub trait LocalAddressProvider: Send + Sync {
    /// Returns the enumerated local addresses, or `None` when enumeration is
    /// unavailable/uncertain (caller treats non-loopback as Remote).
    fn local_ips(&self) -> Option<Vec<IpAddr>>;
}

/// Probe checking whether an iceoryx2 service endpoint is reachable.
pub trait IpcAvailabilityProbe: Send + Sync {
    /// Return true if the IPC service at `addr` (namespace derived from
    /// `namespace_prefix` and the endpoint port) is available.
    fn is_available(&self, addr: SocketAddr, namespace_prefix: &str) -> bool;
}

/// Local address provider backed by a fixed list (tests / `local_ips` config).
#[derive(Debug, Clone)]
pub struct FixedLocalAddresses {
    pub ips: Option<Vec<IpAddr>>,
}

impl FixedLocalAddresses {
    pub fn new(ips: Vec<IpAddr>) -> Self {
        FixedLocalAddresses { ips: Some(ips) }
    }

    pub fn none() -> Self {
        FixedLocalAddresses { ips: None }
    }
}

impl LocalAddressProvider for FixedLocalAddresses {
    fn local_ips(&self) -> Option<Vec<IpAddr>> {
        self.ips.clone()
    }
}

/// Probe with a fixed availability answer.
#[derive(Debug, Clone, Copy, Default)]
pub struct FixedLocalAddressProbe {
    pub available: bool,
}

impl FixedLocalAddressProbe {
    pub fn new(available: bool) -> Self {
        FixedLocalAddressProbe { available }
    }
}

impl IpcAvailabilityProbe for FixedLocalAddressProbe {
    fn is_available(&self, _addr: SocketAddr, _namespace_prefix: &str) -> bool {
        self.available
    }
}

/// System local-address provider.
///
/// With the `ipc` feature this enumerates interfaces via `if-addrs`; if the
/// enumeration fails it yields `None` (conservative Remote). Without the
/// feature it only contributes loopback (handled separately by scope logic),
/// returning an empty list.
#[derive(Debug, Clone, Default)]
pub struct SystemLocalAddressProvider;

impl LocalAddressProvider for SystemLocalAddressProvider {
    fn local_ips(&self) -> Option<Vec<IpAddr>> {
        #[cfg(feature = "ipc")]
        {
            match if_addrs::get_if_addrs() {
                Ok(ifaces) => Some(
                    ifaces
                        .into_iter()
                        .filter(|i| !i.is_loopback())
                        .map(|i| i.ip())
                        .collect(),
                ),
                Err(_) => None,
            }
        }
        #[cfg(not(feature = "ipc"))]
        {
            None
        }
    }
}

/// Determine whether an endpoint address is local according to DESIGN 8.5.
pub fn endpoint_scope(addr: SocketAddr, local_ips: Option<&[IpAddr]>) -> EndpointScope {
    let ip = addr.ip().to_canonical();
    if ip.is_loopback() {
        return EndpointScope::Local;
    }
    if let Some(list) = local_ips {
        if list.iter().any(|candidate| ip_matches(ip, *candidate)) {
            return EndpointScope::Local;
        }
        // Explicit configuration is authoritative for non-loopback addresses.
        return EndpointScope::Remote;
    }
    EndpointScope::Remote
}

/// IPv4-mapped IPv6 addresses should compare equal to their IPv4 form for
/// local-address matching.
fn ip_matches(ip: IpAddr, candidate: IpAddr) -> bool {
    ip.to_canonical() == candidate.to_canonical()
}

/// Error returned when no suitable transport can be selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectError {
    /// `Ipc` forced or Auto local but IPC feature/platform unavailable.
    IpcUnsupported,
    /// `Ipc` requested/probed but service discovery failed.
    IpcUnavailable,
    /// `Ipc` requested for a remote (cross-host) endpoint.
    IpcRequiresLocal,
    /// Auto local with IPC unavailable and fallback disabled.
    IpcFallbackDisallowed,
}

impl SelectError {
    pub fn message(self) -> &'static str {
        match self {
            SelectError::IpcUnsupported => "IPC transport is unavailable on this build/platform",
            SelectError::IpcUnavailable => "IPC service discovery failed",
            SelectError::IpcRequiresLocal => "IPC only supports same-host targets",
            SelectError::IpcFallbackDisallowed => "IPC unavailable and TCP fallback is disabled",
        }
    }

    pub fn to_rpc_error(self) -> crate::error::RpcError {
        use crate::error::Origin;
        match self {
            SelectError::IpcUnavailable => crate::error::RpcError::new(
                crate::error::StatusCode::Unavailable,
                Origin::Transport,
            )
            .with_message(self.message())
            .mark_pre_send(),
            // Deterministic configuration/platform mismatches are not
            // endpoint failures and must not trigger passive health/outlier
            // ejection or wait_for_ready retry loops.
            SelectError::IpcUnsupported
            | SelectError::IpcRequiresLocal
            | SelectError::IpcFallbackDisallowed => {
                crate::error::RpcError::new(crate::error::StatusCode::Unavailable, Origin::Local)
                    .with_message(self.message())
                    .mark_pre_send()
            }
        }
    }
}

/// Pure transport selector.
pub struct TransportSelector {
    local: Arc<dyn LocalAddressProvider>,
    probe: Arc<dyn IpcAvailabilityProbe>,
    ipc_supported: bool,
}

impl TransportSelector {
    pub fn new(
        local: Arc<dyn LocalAddressProvider>,
        probe: Arc<dyn IpcAvailabilityProbe>,
        ipc_supported: bool,
    ) -> Self {
        TransportSelector {
            local,
            probe,
            ipc_supported,
        }
    }

    pub fn scope(&self, addr: SocketAddr) -> EndpointScope {
        let ips = self.local.local_ips();
        endpoint_scope(addr, ips.as_deref())
    }

    /// Apply the DESIGN 8.5 decision table.
    pub fn select(
        &self,
        mode: TransportMode,
        addr: SocketAddr,
        allow_fallback: bool,
        namespace_prefix: &str,
    ) -> Result<TransportKind, SelectError> {
        let scope = self.scope(addr);
        match mode {
            TransportMode::Tcp => Ok(TransportKind::Tcp),
            TransportMode::Ipc => {
                if scope == EndpointScope::Remote {
                    return Err(SelectError::IpcRequiresLocal);
                }
                if !self.ipc_supported {
                    return Err(SelectError::IpcUnsupported);
                }
                if self.probe.is_available(addr, namespace_prefix) {
                    Ok(TransportKind::Ipc)
                } else {
                    Err(SelectError::IpcUnavailable)
                }
            }
            TransportMode::Auto => match scope {
                EndpointScope::Remote => Ok(TransportKind::Tcp),
                EndpointScope::Local => {
                    if self.ipc_supported && self.probe.is_available(addr, namespace_prefix) {
                        Ok(TransportKind::Ipc)
                    } else if allow_fallback {
                        Ok(TransportKind::Tcp)
                    } else {
                        Err(SelectError::IpcFallbackDisallowed)
                    }
                }
            },
        }
    }
}

/// Standalone decision function matching the selector.
pub fn select_transport(
    mode: TransportMode,
    scope: EndpointScope,
    ipc_available: bool,
    ipc_supported: bool,
    allow_fallback: bool,
) -> Result<TransportKind, SelectError> {
    match mode {
        TransportMode::Tcp => Ok(TransportKind::Tcp),
        TransportMode::Ipc => {
            if scope == EndpointScope::Remote {
                return Err(SelectError::IpcRequiresLocal);
            }
            if !ipc_supported {
                return Err(SelectError::IpcUnsupported);
            }
            if ipc_available {
                Ok(TransportKind::Ipc)
            } else {
                Err(SelectError::IpcUnavailable)
            }
        }
        TransportMode::Auto => match scope {
            EndpointScope::Remote => Ok(TransportKind::Tcp),
            EndpointScope::Local => {
                if ipc_supported && ipc_available {
                    Ok(TransportKind::Ipc)
                } else if allow_fallback {
                    Ok(TransportKind::Tcp)
                } else {
                    Err(SelectError::IpcFallbackDisallowed)
                }
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TransportMode;
    use std::net::Ipv4Addr;

    fn addr(ip: &str, port: u16) -> SocketAddr {
        if ip.contains(':') {
            format!("[{ip}]:{port}").parse().unwrap()
        } else {
            format!("{ip}:{port}").parse().unwrap()
        }
    }

    #[derive(Clone)]
    struct Probe(bool);
    impl IpcAvailabilityProbe for Probe {
        fn is_available(&self, _: SocketAddr, _: &str) -> bool {
            self.0
        }
    }

    #[test]
    fn scope_local_for_loopback_and_configured() {
        let local = [IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))];
        assert_eq!(
            endpoint_scope(addr("127.0.0.1", 1), None),
            EndpointScope::Local
        );
        assert_eq!(endpoint_scope(addr("::1", 1), None), EndpointScope::Local);
        assert_eq!(
            endpoint_scope(addr("10.0.0.5", 1), Some(&local)),
            EndpointScope::Local
        );
        assert_eq!(
            endpoint_scope(addr("10.0.0.6", 1), Some(&local)),
            EndpointScope::Remote
        );
        // uncertain (no local list) -> conservative Remote
        assert_eq!(
            endpoint_scope(addr("192.168.1.10", 1), None),
            EndpointScope::Remote
        );
        // IPv4-mapped IPv6 matches IPv4 local list
        assert_eq!(
            endpoint_scope(addr("::ffff:10.0.0.5", 1), Some(&local)),
            EndpointScope::Local
        );
    }

    #[test]
    fn ipv4_mapped_ipv6_loopback_is_local() {
        let addr: SocketAddr = "[::ffff:127.0.0.1]:5000".parse().unwrap();
        assert_eq!(endpoint_scope(addr, None), EndpointScope::Local);
    }

    #[test]
    fn full_decision_matrix() {
        let local = Arc::new(FixedLocalAddresses::new(vec![IpAddr::V4(Ipv4Addr::new(
            10, 0, 0, 5,
        ))]));
        let local_addr = addr("10.0.0.5", 9000);
        let remote_addr = addr("203.0.113.9", 9000);

        for (mode, scope, avail, supported, fallback, expected) in [
            // Auto + Local
            (
                TransportMode::Auto,
                EndpointScope::Local,
                true,
                true,
                true,
                Ok(TransportKind::Ipc),
            ),
            (
                TransportMode::Auto,
                EndpointScope::Local,
                false,
                true,
                true,
                Ok(TransportKind::Tcp),
            ),
            (
                TransportMode::Auto,
                EndpointScope::Local,
                true,
                false,
                true,
                Ok(TransportKind::Tcp),
            ),
            (
                TransportMode::Auto,
                EndpointScope::Local,
                false,
                true,
                false,
                Err(SelectError::IpcFallbackDisallowed),
            ),
            (
                TransportMode::Auto,
                EndpointScope::Local,
                false,
                false,
                false,
                Err(SelectError::IpcFallbackDisallowed),
            ),
            // Auto + Remote always TCP
            (
                TransportMode::Auto,
                EndpointScope::Remote,
                true,
                true,
                false,
                Ok(TransportKind::Tcp),
            ),
            (
                TransportMode::Auto,
                EndpointScope::Remote,
                false,
                false,
                false,
                Ok(TransportKind::Tcp),
            ),
            // Tcp explicit
            (
                TransportMode::Tcp,
                EndpointScope::Local,
                true,
                true,
                true,
                Ok(TransportKind::Tcp),
            ),
            (
                TransportMode::Tcp,
                EndpointScope::Remote,
                true,
                true,
                true,
                Ok(TransportKind::Tcp),
            ),
            // Ipc explicit
            (
                TransportMode::Ipc,
                EndpointScope::Local,
                true,
                true,
                true,
                Ok(TransportKind::Ipc),
            ),
            (
                TransportMode::Ipc,
                EndpointScope::Local,
                false,
                true,
                true,
                Err(SelectError::IpcUnavailable),
            ),
            (
                TransportMode::Ipc,
                EndpointScope::Local,
                true,
                false,
                true,
                Err(SelectError::IpcUnsupported),
            ),
            (
                TransportMode::Ipc,
                EndpointScope::Remote,
                true,
                true,
                true,
                Err(SelectError::IpcRequiresLocal),
            ),
            (
                TransportMode::Ipc,
                EndpointScope::Remote,
                false,
                false,
                true,
                Err(SelectError::IpcRequiresLocal),
            ),
        ] {
            assert_eq!(
                select_transport(mode, scope, avail, supported, fallback),
                expected,
                "mode={mode:?} scope={scope:?} avail={avail} supported={supported} fallback={fallback}"
            );
        }

        // Trait-based selector honours local_ips and probe
        let sel = TransportSelector::new(local.clone(), Arc::new(Probe(true)), true);
        assert_eq!(
            sel.select(TransportMode::Auto, local_addr, true, "ns"),
            Ok(TransportKind::Ipc)
        );
        assert_eq!(
            sel.select(TransportMode::Auto, remote_addr, false, "ns"),
            Ok(TransportKind::Tcp)
        );
        assert_eq!(
            sel.select(TransportMode::Ipc, remote_addr, true, "ns"),
            Err(SelectError::IpcRequiresLocal)
        );
        let sel = TransportSelector::new(local, Arc::new(Probe(false)), true);
        assert_eq!(
            sel.select(TransportMode::Auto, local_addr, true, "ns"),
            Ok(TransportKind::Tcp)
        );
        assert_eq!(
            sel.select(TransportMode::Auto, local_addr, false, "ns"),
            Err(SelectError::IpcFallbackDisallowed)
        );
        let sel = TransportSelector::new(
            Arc::new(FixedLocalAddresses::none()),
            Arc::new(Probe(true)),
            true,
        );
        assert_eq!(
            sel.select(TransportMode::Auto, local_addr, true, "ns"),
            Ok(TransportKind::Tcp)
        );
    }

    #[test]
    fn local_ips_override_influences_scope() {
        let p = FixedLocalAddresses::new(vec![IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2))]);
        assert_eq!(
            p.local_ips(),
            Some(vec![IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2))])
        );
        assert_eq!(
            endpoint_scope(addr("192.168.1.2", 1), p.local_ips().as_deref()),
            EndpointScope::Local
        );
    }
}
