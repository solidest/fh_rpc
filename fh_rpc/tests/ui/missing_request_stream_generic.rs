#![allow(unused_imports)]
use fh_rpc::{RequestStream, RpcError};

#[fh_rpc::service]
pub trait MissingRequestStreamGeneric {
    async fn upload(&self, req: RequestStream) -> Result<String, RpcError>;
}

fn main() {}
