#![allow(unused_imports)]
use fh_rpc::RpcError;

#[fh_rpc::service(name = "InvalidAttribute", unknown = "value")]
pub trait InvalidAttribute {
    async fn ping(&self, req: i64) -> Result<i64, RpcError>;
}

fn main() {}
