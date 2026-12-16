//! Service method registry and registration errors (DESIGN 4.2–4.3).

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::proto::CallMode;

use super::ServerCall;

/// Type-erased server dispatch function.
pub type DispatchFn = fn(
    Arc<dyn Any + Send + Sync>,
    ServerCall,
) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Single method in a service descriptor.
#[derive(Clone)]
pub struct MethodDef {
    pub name: String,
    pub mode: CallMode,
    pub dispatch: DispatchFn,
}

impl std::fmt::Debug for MethodDef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MethodDef")
            .field("name", &self.name)
            .field("mode", &self.mode)
            .finish()
    }
}

/// Descriptor of a service implementation, produced by the macro or by hand.
#[derive(Clone)]
pub struct ServiceDescriptor {
    pub service_name: String,
    pub service: Arc<dyn Any + Send + Sync>,
    pub methods: Vec<MethodDef>,
}

impl std::fmt::Debug for ServiceDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceDescriptor")
            .field("service_name", &self.service_name)
            .field("methods", &self.methods)
            .finish()
    }
}

impl ServiceDescriptor {
    pub fn new(service_name: impl Into<String>, service: Arc<dyn Any + Send + Sync>) -> Self {
        ServiceDescriptor {
            service_name: service_name.into(),
            service,
            methods: Vec::new(),
        }
    }

    pub fn method(mut self, name: impl Into<String>, mode: CallMode, dispatch: DispatchFn) -> Self {
        self.methods.push(MethodDef {
            name: name.into(),
            mode,
            dispatch,
        });
        self
    }

    pub fn push_method(&mut self, name: impl Into<String>, mode: CallMode, dispatch: DispatchFn) {
        self.methods.push(MethodDef {
            name: name.into(),
            mode,
            dispatch,
        });
    }
}

/// Registered method entry stored in the registry.
#[derive(Clone)]
pub struct MethodEntry {
    pub route: String,
    pub mode: CallMode,
    pub dispatch: DispatchFn,
    pub service: Arc<dyn Any + Send + Sync>,
}

/// Trait implemented by generated service sets for `Server::register`.
pub trait ServiceSet: Send + Sync + 'static {
    fn register_into(self, server: &mut super::Server) -> Result<(), RegisterError>;
}

/// Method registration error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegisterError {
    AlreadyRegistered(String),
    ReservedName,
    EmptyRoute,
    InvalidService(String),
}

impl std::fmt::Display for RegisterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegisterError::AlreadyRegistered(r) => write!(f, "route already registered: {r}"),
            RegisterError::ReservedName => f.write_str("route uses reserved prefix __fh_rpc/"),
            RegisterError::EmptyRoute => f.write_str("empty route name"),
            RegisterError::InvalidService(msg) => write!(f, "invalid service: {msg}"),
        }
    }
}

impl std::error::Error for RegisterError {}

pub const RESERVED_PREFIX: &str = "__fh_rpc/";

pub(crate) fn route_is_reserved(route: &str) -> bool {
    route.starts_with(RESERVED_PREFIX)
}
