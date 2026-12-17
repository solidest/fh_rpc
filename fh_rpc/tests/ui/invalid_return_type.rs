#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait InvalidReturnType {
    async fn bad(&self, req: i64) -> String;
    async fn bad_stream(&self, tx: fh_rpc::ResponseSink<i64>) -> Result<i64, RpcError>;
}

fn main() {}
