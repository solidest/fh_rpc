//! Read-only introspection snapshots for operators and debug tooling.
//!
//! These snapshots expose only registration metadata and endpoint diagnostics.
//! They never expose connection internals, preambles or trace context, and
//! there is no wire-level metadata channel.

use std::net::SocketAddr;

use crate::proto::CallMode;
use crate::server::ServingStatus;
use crate::transport::{EndpointScope, TransportKind};

/// One registered method (read-only snapshot).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MethodInfo {
    pub service: String,
    pub name: String,
    pub route: String,
    pub mode: CallMode,
}

/// One registered service and its methods (read-only snapshot).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceInfo {
    pub name: String,
    pub status: ServingStatus,
    pub methods: Vec<MethodInfo>,
}

/// Server-side read-only diagnostics snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerDiagnostics {
    pub services: Vec<ServiceInfo>,
    pub active_connections: usize,
    pub active_calls: usize,
    pub shutdown: bool,
}

/// Client-side endpoint diagnostics snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointDiagnostics {
    pub address: SocketAddr,
    pub transport: Option<TransportKind>,
    pub scope: EndpointScope,
    pub healthy: bool,
    pub service_status: Vec<(String, ServingStatus)>,
}
