use fh_rpc::RpcError;

#[fh_rpc::service]
pub trait ValidAttrs {
    #[fh_rpc(idempotent, default_deadline_ms = 500, compression = "gzip")]
    async fn unary(&self, req: i64) -> Result<i64, RpcError>;

    #[fh_rpc(default_deadline_ms = 250)]
    async fn stream(&self, req: i64, tx: fh_rpc::ResponseSink<i64>) -> Result<(), RpcError>;

    #[fh_rpc(compression = "none")]
    async fn plain(&self, req: i64) -> Result<i64, RpcError>;
}

fn main() {}
