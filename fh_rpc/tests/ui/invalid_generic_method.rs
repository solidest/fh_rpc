#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait GenericMethod {
    async fn m<T>(&self, req: String) -> Result<String, RpcError>;
}

fn main() {}
