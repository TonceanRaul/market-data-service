//! Metrics, health checks and the data of the website ([`crate::site`]), on their own port.
//!
//! - `/metrics`: Prometheus
//! - `/healthz`: the process is alive (used by Docker and ECS to restart it)
//! - `/readyz`: every feed is connected. Not used for restarts: restarting cannot fix an exchange.

use std::sync::Arc;

use anyhow::{bail, Result};
use axum::{extract::State, http::StatusCode, response::IntoResponse, routing::get, Router};
use engine::{EngineStats, Exchange};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::instruments::{exchange_name, Instruments};
use crate::latest::LatestReader;
use crate::metrics::Metrics;

#[derive(Clone)]
pub struct HttpState {
    pub metrics: Arc<Metrics>,
    pub stats: EngineStats,
    pub latest: LatestReader,
    pub instruments: Arc<Instruments>,
    pub feeds: Vec<Exchange>,
}

pub fn router(state: HttpState) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .with_state(state)
}

async fn ready(State(s): State<HttpState>) -> impl IntoResponse {
    let down: Vec<&str> = s
        .feeds
        .iter()
        .map(|e| exchange_name(*e))
        .filter(|e| s.metrics.feed_connected.with_label_values(&[*e]).get() == 0)
        .collect();
    if down.is_empty() {
        (StatusCode::OK, "ready".to_string())
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("feeds down: {}", down.join(", ")),
        )
    }
}

async fn metrics(State(s): State<HttpState>) -> impl IntoResponse {
    s.metrics.update_prices(&s.latest, &s.instruments);
    match s.metrics.render(&s.stats) {
        Ok(body) => ([("content-type", "text/plain; version=0.0.4")], body).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// `market-data healthcheck`: lets the container check itself without having curl in the image.
pub async fn healthcheck(port: u16) -> Result<()> {
    let check = async {
        let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        s.write_all(b"GET /healthz HTTP/1.0\r\n\r\n").await?;
        let mut reply = String::new();
        s.read_to_string(&mut reply).await?;
        if !reply.contains(" 200 ") {
            bail!("unhealthy: {reply}");
        }
        Ok(())
    };
    tokio::time::timeout(std::time::Duration::from_secs(3), check).await?
}
