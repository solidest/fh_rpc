#![allow(unused_imports)]
use fh_rpc::{ResponseSink, RpcError};

#[fh_rpc::service]
pub trait MissingResponseSinkGeneric {
    async fn stream(&self, tx: ResponseSink) -> Result<(), RpcError>;
}

fn main() {}
