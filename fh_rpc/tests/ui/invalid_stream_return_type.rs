#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait InvalidStreamReturnType {
    async fn bad_stream(&self, req: i64, tx: fh_rpc::ResponseSink<i64>) -> Result<i64, RpcError>;
}

fn main() {}
