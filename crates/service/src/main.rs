use clap::Parser;
use market_data::{app::App, config::Config, http, init_logging, shutdown_signal};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        let addr = std::env::var("HTTP_ADDR")
            .ok()
            .and_then(|a| a.parse::<std::net::SocketAddr>().ok());
        return http::healthcheck(addr.map_or(9100, |a| a.port())).await;
    }
    init_logging();
    let app = App::start(Config::parse()).await?;
    shutdown_signal().await;
    app.shutdown().await;
    Ok(())
}
