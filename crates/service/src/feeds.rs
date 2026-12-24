//! WebSocket connections to the exchanges: connect, subscribe, stamp each frame with its arrival time
//! and push it into the engine. Reconnects forever, with backoff.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use engine::{now_ns, Exchange, FeedProducer, PushError};
use futures_util::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::instruments::exchange_name;
use crate::metrics::Metrics;

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// A connection that lasted this long was healthy: the next retry starts from the shortest delay.
const HEALTHY_AFTER: Duration = Duration::from_secs(60);

/// Delay before the next attempt: doubles after each failure, up to 30 seconds.
pub struct Backoff {
    first: Duration,
    next: Duration,
}

impl Backoff {
    pub fn new(first: Duration) -> Self {
        Self { first, next: first }
    }
    /// `lasted`: how long the attempt that just failed had worked.
    pub fn delay(&mut self, lasted: Duration) -> Duration {
        if lasted > HEALTHY_AFTER {
            self.next = self.first;
        }
        let delay = self.next;
        self.next = (self.next * 2).min(MAX_BACKOFF);
        // Up to 25% extra, so many servers don't all reconnect in the same instant.
        delay + delay.mul_f64((now_ns() % 1000) as f64 / 4000.0)
    }
}

pub struct Feed {
    pub exchange: Exchange,
    pub url: String,
    /// Exchange-native symbols.
    pub symbols: Vec<String>,
    pub idle_timeout: Duration,
    pub producer: FeedProducer,
    pub metrics: Arc<Metrics>,
}

/// rustls needs one process-wide crypto implementation, chosen before the first `wss://` connection.
pub fn install_tls() {
    // An error only means that it is already installed.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

pub fn wall_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i64)
}

/// The URL to open and the message to send after connecting, if any.
pub fn endpoint(exchange: Exchange, base: &str, symbols: &[String]) -> (String, Option<String>) {
    let base = base.trim_end_matches('/');
    match exchange {
        Exchange::Binance => {
            let streams: Vec<String> = symbols
                .iter()
                .map(|s| s.to_ascii_lowercase())
                .flat_map(|s| [format!("{s}@trade"), format!("{s}@bookTicker")])
                .collect();
            (format!("{base}/stream?streams={}", streams.join("/")), None)
        }
        Exchange::Coinbase => {
            let subscribe = serde_json::json!({
                "type": "subscribe", "product_ids": symbols, "channels": ["ticker", "matches"],
            });
            (base.to_string(), Some(subscribe.to_string()))
        }
    }
}

impl Feed {
    pub async fn run(mut self, stop: CancellationToken) {
        let name = exchange_name(self.exchange);
        let mut backoff = Backoff::new(Duration::from_millis(250));
        loop {
            let started = tokio::time::Instant::now();
            let result = tokio::select! {
                _ = stop.cancelled() => break,
                r = self.session(name) => r,
            };
            self.metrics.feed_connected.with_label_values(&[name]).set(0);
            let delay = backoff.delay(started.elapsed());
            if let Err(e) = result {
                warn!(exchange = name, error = %format!("{e:#}"), retry_ms = delay.as_millis() as u64, "feed down");
            }
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = tokio::time::sleep(delay) => {}
            }
        }
        self.metrics.feed_connected.with_label_values(&[name]).set(0);
    }

    /// One connection, from connect to failure.
    async fn session(&mut self, name: &str) -> Result<()> {
        let (url, subscribe) = endpoint(self.exchange, &self.url, &self.symbols);
        // `true` disables Nagle's algorithm (TCP_NODELAY).
        let connect = tokio_tungstenite::connect_async_with_config(&url, None, true);
        let (mut ws, _) = timeout(CONNECT_TIMEOUT, connect)
            .await
            .context("connect timed out")?
            .context("connect")?;
        if let Some(msg) = subscribe {
            ws.send(Message::text(msg)).await.context("subscribe")?;
        }
        while self.producer.resync().is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await; // ring full: the engine is catching up
        }
        info!(exchange = name, symbols = self.symbols.len(), "feed connected");
        self.metrics.feed_connected.with_label_values(&[name]).set(1);
        self.metrics.feed_connects.with_label_values(&[name]).inc();
        let dropped = |reason| {
            self.metrics
                .feed_frames_dropped
                .with_label_values(&[name, reason])
        };
        let (full, oversize) = (dropped("full"), dropped("oversize"));

        let mut first_frames = 5;
        loop {
            // Pings are answered inside next(). Silence usually means a dead connection.
            let msg = match timeout(self.idle_timeout, ws.next()).await {
                Err(_) => bail!("no data for {:?}", self.idle_timeout),
                Ok(None) => bail!("closed by the exchange"),
                Ok(Some(msg)) => msg.context("read")?,
            };
            let mono = now_ns();
            let wall = wall_ns();
            match msg {
                Message::Text(text) => {
                    match self.producer.push(text.as_bytes(), wall, mono) {
                        Ok(()) => {}
                        Err(PushError::Full) => full.inc(),
                        Err(PushError::Oversize) => oversize.inc(),
                    }
                    if first_frames > 0 {
                        // A rejected subscription (e.g. an unknown symbol) is answered right away.
                        first_frames -= 1;
                        if text.contains(r#""type":"error""#) || text.contains(r#""error":{"#) {
                            bail!("the exchange refused the subscription: {}", text.as_str());
                        }
                    }
                }
                Message::Close(frame) => bail!("closed by the exchange: {frame:?}"),
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without a crypto provider, this panics instead of returning an error.
    #[tokio::test]
    async fn tls_is_set_up() {
        install_tls();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("wss://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { drop(listener.accept().await) }); // hangs up during the handshake
        assert!(tokio_tungstenite::connect_async(url).await.is_err());
    }

    #[test]
    fn delays_grow_and_start_over() {
        let mut b = Backoff::new(Duration::from_secs(1));
        let secs = |d: Duration| d.as_secs_f64();
        let short = Duration::from_secs(1);
        for want in [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0] {
            let got = secs(b.delay(short));
            assert!((want..=want * 1.25).contains(&got), "{got}");
        }
        assert!(secs(b.delay(Duration::from_secs(61))) <= 1.25);
    }

    #[test]
    fn endpoints() {
        let (url, sub) = endpoint(
            Exchange::Binance,
            "wss://x:9443/",
            &["BTCUSDT".into(), "ETHUSDT".into()],
        );
        assert_eq!(
            url,
            "wss://x:9443/stream?streams=btcusdt@trade/btcusdt@bookTicker/ethusdt@trade/ethusdt@bookTicker"
        );
        assert!(sub.is_none());
        let (url, sub) = endpoint(Exchange::Coinbase, "wss://y", &["BTC-USD".into()]);
        assert_eq!(url, "wss://y");
        assert!(sub.unwrap().contains(r#""product_ids":["BTC-USD"]"#));
    }
}
