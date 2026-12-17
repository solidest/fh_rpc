//! Address resolution extension point (DESIGN 10.1).

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::RwLock;

use crate::error::RpcError;

/// Resolves a logical service name into endpoint addresses.
pub trait Resolver: Send + Sync {
    fn resolve<'a>(
        &'a self,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, RpcError>> + Send + 'a>>;
}

/// Static table-backed resolver.
#[derive(Debug, Default)]
pub struct StaticResolver {
    entries: RwLock<HashMap<String, Vec<SocketAddr>>>,
}

impl StaticResolver {
    /// Create an empty resolver.
    pub fn new() -> Self {
        StaticResolver {
            entries: RwLock::new(HashMap::new()),
        }
    }

    /// Create a resolver from a map of name → addresses.
    pub fn from_map(map: HashMap<String, Vec<SocketAddr>>) -> Self {
        StaticResolver {
            entries: RwLock::new(map),
        }
    }

    /// Create a resolver from an iterator of `(name, addresses)` pairs.
    pub fn from_entries<I, S>(entries: I) -> Self
    where
        I: IntoIterator<Item = (S, Vec<SocketAddr>)>,
        S: Into<String>,
    {
        let mut map = HashMap::new();
        for (name, addrs) in entries {
            map.insert(name.into(), addrs);
        }
        StaticResolver {
            entries: RwLock::new(map),
        }
    }

    /// Insert/update an entry.
    pub fn insert(&self, name: impl Into<String>, addrs: Vec<SocketAddr>) {
        if let Ok(mut guard) = self.entries.write() {
            guard.insert(name.into(), addrs);
        }
    }

    /// Builder-style insertion.
    pub fn with(self, name: impl Into<String>, addrs: Vec<SocketAddr>) -> Self {
        self.insert(name, addrs);
        self
    }

    /// Synchronous lookup helper.
    pub fn lookup(&self, name: &str) -> Option<Vec<SocketAddr>> {
        self.entries.read().ok().and_then(|m| m.get(name).cloned())
    }
}

impl Resolver for StaticResolver {
    fn resolve<'a>(
        &'a self,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, RpcError>> + Send + 'a>> {
        Box::pin(async move {
            match self.lookup(name) {
                Some(addrs) if !addrs.is_empty() => Ok(addrs),
                _ => Err(RpcError::unavailable()
                    .with_message(format!("no endpoints resolved for '{name}'"))),
            }
        })
    }
}

/// Optional DNS resolver backed by Tokio's built-in `lookup_host` (no extra
/// runtime dependency). Service names may be `host:port` or bare hostnames;
/// bare names use `default_port`.
#[cfg(feature = "dns-resolver")]
#[derive(Debug, Clone, Copy)]
pub struct DnsResolver {
    pub default_port: u16,
}

#[cfg(feature = "dns-resolver")]
impl DnsResolver {
    pub fn new(default_port: u16) -> Self {
        DnsResolver { default_port }
    }
}

#[cfg(feature = "dns-resolver")]
impl Resolver for DnsResolver {
    fn resolve<'a>(
        &'a self,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, RpcError>> + Send + 'a>> {
        Box::pin(async move {
            if let Ok(addr) = name.parse::<SocketAddr>() {
                return Ok(vec![addr]);
            }
            let query = if let Ok(ip) = name.parse::<std::net::IpAddr>() {
                format!("{ip}:{}", self.default_port)
            } else if name.rsplit_once(':').is_some_and(|(_, port)| {
                !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
            }) {
                name.to_owned()
            } else {
                format!("{name}:{}", self.default_port)
            };
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host(query)
                .await
                .map_err(|e| {
                    RpcError::unavailable()
                        .with_message(format!("DNS resolve '{name}' failed: {e}"))
                })?
                .collect();
            if addrs.is_empty() {
                return Err(
                    RpcError::unavailable().with_message(format!("no DNS addresses for '{name}'"))
                );
            }
            Ok(addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn static_resolver_lookup() {
        let addr: SocketAddr = "127.0.0.1:5000".parse().unwrap();
        let r = StaticResolver::new().with("svc", vec![addr]);
        assert_eq!(r.resolve("svc").await.unwrap(), vec![addr]);
        let err = r.resolve("missing").await.unwrap_err();
        assert_eq!(err.code(), crate::error::StatusCode::Unavailable);
    }

    #[cfg(feature = "dns-resolver")]
    #[tokio::test]
    async fn dns_resolver_handles_socket_addr_and_localhost() {
        let r = DnsResolver::new(5051);
        assert_eq!(
            r.resolve("127.0.0.1:9000").await.unwrap(),
            vec!["127.0.0.1:9000".parse::<SocketAddr>().unwrap()]
        );
        let resolved = r.resolve("localhost").await.unwrap();
        assert!(!resolved.is_empty());
        assert!(resolved.iter().all(|a| a.port() == 5051));
        assert!(r.resolve("bad host name with spaces").await.is_err());
    }
}
