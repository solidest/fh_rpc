#![forbid(unsafe_code)]
//! fh_rpc — pure-Rust, IDL-free RPC with adaptive iceoryx2 IPC / TCP transport.
//!
//! **Security note:** fh_rpc does not implement TLS, authentication or
//! encryption. Cross-host calls use plaintext TCP; same-host IPC data lives in
//! OS shared memory protected only by OS permissions and iceoryx2 access
//! control. See the README for deployment guidance.
//!
//! # Public API boundary
//!
//! The following items deliberately do not exist in the public API:
//!
//! ```compile_fail
//! use fh_rpc::Metadata;
//! ```
//! ```compile_fail
//! use fh_rpc::Interceptor;
//! ```
//! ```compile_fail
//! use fh_rpc::CryptoConfig;
//! ```
//! ```compile_fail
//! use fh_rpc::TlsConfig;
//! ```
//!
//! Framework-private trace context and stream preamble types are not exposed:
//!
//! ```compile_fail
//! use fh_rpc::proto::Preamble;
//! ```
//! ```compile_fail
//! use fh_rpc::proto::TraceContext;
//! ```
//!
//! Service macro compile-time validation (receiver and stream generic):
//!
//! ```compile_fail
//! #[fh_rpc::service]
//! pub trait BadReceiver {
//!     async fn m(&mut self, req: i64) -> Result<i64, fh_rpc::RpcError>;
//! }
//! ```
//! ```compile_fail
//! #[fh_rpc::service]
//! pub trait BadStreamType {
//!     async fn up(&self, req: fh_rpc::RequestStream) -> Result<i64, fh_rpc::RpcError>;
//! }
//! ```

#[cfg(target_endian = "big")]
compile_error!("fh_rpc only supports little-endian targets");

pub mod cancel;
pub mod client;
pub mod config;
pub mod error;
pub mod message;
pub mod mux;
pub mod proto;
pub mod server;
pub mod trace;
pub mod transport;

pub use cancel::{CancelHandle, CancelToken};
#[cfg(feature = "dns-resolver")]
pub use client::DnsResolver;
pub use client::{
    CallOptions, CallOutcome, Client, ClientError, ClientHandle, ConsistentHash, EndpointEntry,
    LoadBalancer, LocalityAware, OutlierEjection, OutlierEjectionConfig, PickFirst, Random,
    Resolver, RoundRobin, StaticResolver,
};
pub use config::{
    BackoffConfig, ClientConfig, CompressionAlgorithm, CompressionConfig, ConfigError, EventLevel,
    HealthCheckConfig, IpcConfig, MuxConfig, RateLimit, RetryPolicy, ServerConfig, TcpConfig,
    TransportMode,
};
pub use error::{Origin, RpcError, StatusCode};
#[cfg(feature = "serde-adapter")]
pub use message::Serde;
pub use message::{
    BidiCall, ClientStreamCall, Decode, DecodeError, DecodeOwned, DocBuf, Encode, EncodeError,
    Message, RequestSink, RequestStream, ResponseSink, ResponseStream, ServerMessage,
};
pub use proto::{CallMode, Frame, FrameLimits, Status};
pub use server::{
    BindError, DispatchFn, MethodDef, MethodEntry, RegisterError, Server, ServerCall,
    ServiceDescriptor, ServiceSet, ServingStatus,
};
pub use transport::EndpointScope;
pub use transport::{TransportKind, TransportSelector};

#[cfg(feature = "macros")]
pub use fh_rpc_macros::service;
