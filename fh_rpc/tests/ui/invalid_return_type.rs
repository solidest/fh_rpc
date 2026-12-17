#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait InvalidReturnType {
    async fn bad(&self, req: i64) -> String;
}

fn main() {}
