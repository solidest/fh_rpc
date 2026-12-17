#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait ImplTraitArg {
    async fn echo<'a>(&self, req: impl Into<String> + 'a) -> Result<String, RpcError>;
}

fn main() {}
