//! Transport abstraction, selector, TCP and iceoryx2 IPC backends.

#[cfg(feature = "ipc")]
pub mod ipc;
pub mod selector;
pub mod tcp;

pub use selector::{
    select_transport, EndpointScope, FixedLocalAddressProbe, FixedLocalAddresses,
    IpcAvailabilityProbe, LocalAddressProvider, SelectError, SystemLocalAddressProvider,
    TransportSelector,
};

use std::net::SocketAddr;

/// Resolved endpoint address.
pub type EndpointAddr = SocketAddr;

/// Concrete transport used by a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportKind {
    Tcp,
    Ipc,
}

impl TransportKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            TransportKind::Tcp => "tcp",
            TransportKind::Ipc => "ipc",
        }
    }
}

impl std::fmt::Display for TransportKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Whether the `ipc` feature is compiled in and supported on this target.
pub fn ipc_feature_enabled() -> bool {
    cfg!(all(
        feature = "ipc",
        any(
            target_os = "linux",
            target_os = "macos",
            target_os = "windows",
            target_os = "freebsd"
        )
    ))
}

/// Alias matching the design terminology.
pub fn ipc_supported() -> bool {
    ipc_feature_enabled()
}
