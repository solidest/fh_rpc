#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait LifetimeTrait<'a> {
    async fn echo(&self, req: String) -> Result<String, RpcError>;
}

fn main() {}
