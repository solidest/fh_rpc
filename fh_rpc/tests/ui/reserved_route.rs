#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service(name = "__fh_rpc")]
pub trait ReservedRoute {
    async fn ping(&self, req: i64) -> Result<i64, RpcError>;
}

fn main() {}
