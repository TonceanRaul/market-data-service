//! Low-latency market data service.
//!
//! ```text
//! WebSocket (tokio) -> ring -> C++ engine thread -> ring -> dispatcher thread -> gRPC streams (tokio)
//!                                                               |
//!                                                               +-> latest (seqlock) -> Redis, snapshots
//! ```
//! The full order books ([`books`]) take a separate path with their own connections.
//!
//! Everything between the socket and the gRPC streams is lock-free. Redis and metrics are read off to
//! the side: if they are slow or down, ticks keep flowing.

pub mod app;
pub mod books;
pub mod config;
pub mod dispatcher;
pub mod feeds;
pub mod grpc;
pub mod http;
pub mod hub;
pub mod instruments;
pub mod latest;
pub mod metrics;
pub mod redis_state;
pub mod sim;
mod sim_book;
pub mod site;

pub mod proto {
    tonic::include_proto!("marketdata.v1");
    pub const DESCRIPTOR: &[u8] = tonic::include_file_descriptor_set!("market_data");
}

/// Installs the log subscriber (`RUST_LOG`, `LOG_FORMAT=json`).
pub fn init_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    if std::env::var("LOG_FORMAT").is_ok_and(|f| f == "json") {
        builder.json().init();
    } else {
        builder.init();
    }
}

/// Resolves on Ctrl-C or SIGTERM (what Docker and ECS send).
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
