#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait ImplTraitReturn {
    async fn echo(&self, req: String) -> Result<impl Into<String>, RpcError>;
}

fn main() {}
