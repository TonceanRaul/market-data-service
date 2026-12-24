use std::net::SocketAddr;

use clap::{Parser, ValueEnum};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum WaitStrategy {
    /// Spin briefly, then sleep for `IDLE_SLEEP_US` at a time. For shared or fractional CPUs.
    Backoff,
    /// Never sleep: lowest latency, but uses two full cores (engine + dispatcher).
    Spin,
}

/// Every option can also be set with the environment variable of the same name.
#[derive(Debug, Clone, Parser)]
#[command(name = "market-data", about = "Low-latency market data service")]
pub struct Config {
    #[arg(long, env, default_value = "0.0.0.0:50051")]
    pub grpc_addr: SocketAddr,
    /// Prometheus metrics and health checks.
    #[arg(long, env, default_value = "0.0.0.0:9100")]
    pub http_addr: SocketAddr,

    #[arg(long, env, default_value = "wss://stream.binance.com:9443")]
    pub binance_url: String,
    /// Binance's request API, for order book snapshots. Empty turns the order books off.
    #[arg(long, env, default_value = "wss://ws-api.binance.com:443/ws-api/v3")]
    pub binance_api_url: String,
    /// Comma-separated BASE-QUOTE symbols; empty turns the exchange off.
    #[arg(
        long,
        env,
        value_delimiter = ',',
        default_value = "BTC-USDT,ETH-USDT,SOL-USDT"
    )]
    pub binance_symbols: Vec<String>,
    #[arg(long, env, default_value = "wss://ws-feed.exchange.coinbase.com")]
    pub coinbase_url: String,
    #[arg(long, env, value_delimiter = ',', default_value = "BTC-USD,ETH-USD,SOL-USD")]
    pub coinbase_symbols: Vec<String>,
    /// Reconnect when a feed has been silent for this long.
    #[arg(long, env, default_value_t = 30)]
    pub feed_idle_secs: u64,

    /// e.g. redis://localhost:6379. Without it, the hot state lives only in memory.
    #[arg(long, env)]
    pub redis_url: Option<String>,
    /// How often changed instruments are written to Redis (only the latest state, never a backlog).
    #[arg(long, env, default_value_t = 20)]
    pub redis_flush_ms: u64,
    /// Redis entries of an instrument that stops updating disappear after this long.
    #[arg(long, env, default_value_t = 3600)]
    pub redis_ttl_secs: u64,

    #[arg(long, env, value_enum, default_value = "backoff")]
    pub wait_strategy: WaitStrategy,
    /// With `backoff`: how long an idle thread sleeps before it looks for work again. Shorter means lower
    /// latency and more CPU use.
    #[arg(long, env, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..=10_000))]
    pub idle_sleep_us: u32,
    /// Pin the engine thread to this core (Linux). Useful together with `spin`.
    #[arg(long, env)]
    pub engine_cpu: Option<u16>,
    /// Ticks buffered per gRPC subscriber before it starts losing them.
    #[arg(long, env, default_value_t = 4096)]
    pub subscriber_queue: usize,
    #[arg(long, env, default_value_t = 256)]
    pub max_subscribers: usize,
}
