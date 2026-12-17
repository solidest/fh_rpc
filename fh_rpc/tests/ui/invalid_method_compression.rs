#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait BadCompression {
    #[fh_rpc(compression = "lz4")]
    async fn m(&self, x: i64) -> Result<i64, RpcError>;
}

fn main() {}
