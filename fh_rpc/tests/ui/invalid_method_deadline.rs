#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait BadDeadline {
    #[fh_rpc(default_deadline_ms = 0)]
    async fn m(&self, x: i64) -> Result<i64, RpcError>;
}

fn main() {}
