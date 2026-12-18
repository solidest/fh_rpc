#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait ConstGenericTrait<const N: usize> {
    async fn echo(&self, req: String) -> Result<String, RpcError>;
}

fn main() {}
