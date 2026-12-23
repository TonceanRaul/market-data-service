//! Fake Binance and Coinbase WebSocket server.

use clap::Parser;
use market_data::sim::{serve, SimConfig};

#[derive(Parser)]
struct Args {
    #[arg(long, env = "SIM_ADDR", default_value = "0.0.0.0:9000")]
    addr: std::net::SocketAddr,
    /// Messages per second for each exchange.
    #[arg(long, env = "SIM_RATE", default_value_t = 2000)]
    rate: u32,
    /// Percentage of trades that are skipped, to show gap detection.
    #[arg(long, env = "SIM_GAP_PCT", default_value_t = 0.0)]
    gap_pct: f64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    market_data::init_logging();
    let args = Args::parse();
    let listener = tokio::net::TcpListener::bind(args.addr).await?;
    tracing::info!(addr = %args.addr, rate = args.rate, "simulated exchanges ready");
    tokio::select! {
        r = serve(listener, SimConfig { rate: args.rate, gap_pct: args.gap_pct }) => r,
        _ = market_data::shutdown_signal() => Ok(()),
    }
}
