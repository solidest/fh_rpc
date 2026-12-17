use fh_data::Doc;
use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait LifetimeCases {
    // Unused declared lifetimes must not affect output elision: the sole
    // lifetime occurring in the input type is reused for the output.
    async fn unused_explicit<'a, 'b>(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
}

fn main() {}
