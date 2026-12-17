#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait BadAttributeValue {
    #[fh_rpc(idempotent = true)]
    async fn m(&self, x: i64) -> Result<i64, RpcError>;
}

fn main() {}
