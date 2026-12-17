//! Strongly-typed service example using `fh_rpc_typed::Typed<T>`.
//!
//! Run with: `cargo run --manifest-path fh_rpc_typed/Cargo.toml --example typed_echo`
#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use fh_rpc::{Client, ClientConfig, RpcError, Server, ServerConfig, TransportMode};
use fh_rpc_typed::{Deserialize, Serialize, Typed};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Order {
    id: u64,
    items: Vec<Item>,
    coupon: Option<String>,
    status: Status,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Item {
    sku: String,
    qty: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Status {
    New,
    Paid(u64),
    Cancelled { reason: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OrderAck {
    id: u64,
    status: Status,
}

#[fh_rpc::service]
pub trait Orders {
    async fn submit(&self, order: Typed<Order>) -> Result<Typed<OrderAck>, RpcError>;
}

struct OrdersImpl;

impl Orders for OrdersImpl {
    async fn submit(&self, order: Typed<Order>) -> Result<Typed<OrderAck>, RpcError> {
        let order = order.0;
        Ok(Typed(OrderAck {
            id: order.id,
            status: if order.coupon.is_some() {
                Status::Paid(100)
            } else {
                order.status
            },
        }))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut server = Server::bind("127.0.0.1:0".parse()?, ServerConfig::default()).await?;
    let addr = server.local_addr();
    register_orders(&mut server, OrdersImpl)?;
    let resolver = Arc::new(fh_rpc::StaticResolver::new());
    resolver.insert("Orders", vec![addr]);
    let mut cfg = ClientConfig::default();
    cfg.transport_mode = TransportMode::Tcp;
    cfg.resolver = resolver;
    let client = Client::new(cfg).await?;
    let stub: OrdersClient = client.stub();
    let order = Order {
        id: 1,
        items: vec![Item {
            sku: "A-1".into(),
            qty: 2,
        }],
        coupon: Some("SAVE".into()),
        status: Status::New,
    };
    // Interop: the strongly typed value is encoded to FhBin bytes and wrapped
    // in a validated DocBuf (a copy/validation boundary, not zero-copy).
    let doc = Typed(&order).to_docbuf()?;
    let round: Typed<Order> = Typed::from_docbuf(&doc)?;
    assert_eq!(round.0.id, order.id);
    let ack = stub
        .submit_with(
            fh_rpc::CallOptions::deadline(Duration::from_secs(3)),
            Typed(order),
        )
        .await?;
    println!("ack id={} status={:?}", ack.0.id, ack.0.status);
    client.close().await;
    server.shutdown().await;
    Ok(())
}
