#![allow(unused_imports)]
use fh_rpc::{ResponseSink, RpcError};

#[fh_rpc::service]
pub trait BadIdempotentServerStream {
    #[fh_rpc(idempotent)]
    async fn m(&self, x: i64, tx: ResponseSink<i64>) -> Result<(), RpcError>;
}

fn main() {}
