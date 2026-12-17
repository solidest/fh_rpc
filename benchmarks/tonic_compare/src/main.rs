//! Minimal tonic (gRPC Rust) loopback comparison harness (Stage C WP-C1).
use std::time::Instant;

use tonic::{transport::Server, Request, Response, Status};

pub mod echo {
    tonic::include_proto!("echo");
}
use echo::echo_server::{Echo, EchoServer};
use echo::Payload;

struct EchoSvc;
#[tonic::async_trait]
impl Echo for EchoSvc {
    async fn ping(&self, request: Request<Payload>) -> Result<Response<Payload>, Status> {
        Ok(Response::new(request.into_inner()))
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    tokio::spawn(async move {
        Server::builder()
            .add_service(EchoServer::new(EchoSvc))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let mut client = echo::echo_client::EchoClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    // warmup
    for _ in 0..20 {
        client
            .ping(Payload { data: vec![0u8; 0] })
            .await
            .unwrap();
    }
    let n = 1000usize;
    let start = Instant::now();
    for _ in 0..n {
        client
            .ping(Payload { data: vec![0u8; 0] })
            .await
            .unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "tonic unary sequential: {:.2} us/call, {:.0} calls/s",
        elapsed.as_secs_f64() * 1e6 / n as f64,
        n as f64 / elapsed.as_secs_f64()
    );
    // 32 concurrent calls in flight on cloned tonic clients sharing the channel
    let start = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..32 {
        let mut client = client.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..100 {
                client
                    .ping(Payload { data: vec![0u8; 0] })
                    .await
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "tonic unary 32 concurrent: {:.0} calls/s",
        3200.0 / elapsed.as_secs_f64()
    );
}
