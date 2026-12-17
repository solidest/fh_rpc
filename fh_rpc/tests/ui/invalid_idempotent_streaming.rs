#![allow(unused_imports)]
use fh_rpc::{RequestStream, RpcError};

#[fh_rpc::service]
pub trait BadIdempotent {
    #[fh_rpc(idempotent)]
    async fn m(&self, req: RequestStream<i64>) -> Result<i64, RpcError>;
}

fn main() {}
