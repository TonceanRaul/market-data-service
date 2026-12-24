//! A fake exchange for local runs, load tests and CI. It speaks the real Binance and Coinbase wire
//! formats, so the service runs the same code as in production.
//!
//! The market moves whether or not anyone is connected, as on a real exchange: a client that
//! disconnects misses trades and sees a gap in the ids when it comes back.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tokio_tungstenite::WebSocketStream;
use tracing::info;

use crate::feeds::wall_ns;
use crate::sim_book::SimBook;

#[derive(Debug, Clone)]
pub struct SimConfig {
    /// Messages per second, for each exchange.
    pub rate: u32,
    /// Percentage of trades and order book changes that are never sent, to exercise gap detection.
    pub gap_pct: f64,
}

const COINS: [(&str, f64); 3] = [("BTC", 98_000.0), ("ETH", 3_400.0), ("SOL", 190.0)];

/// Current prices in cents, in the order of `COINS`.
type Prices = [Arc<AtomicI64>; 3];

struct Market {
    base: &'static str,
    price: f64,
    trade_id: u64,
    book_id: u64,
}

/// xorshift64*: enough randomness for a price walk.
pub(crate) struct Rng(pub(crate) u64);
impl Rng {
    pub(crate) fn next(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// "2026-12-23T09:40:00.123456Z", the way Coinbase writes times.
fn iso(wall_ns: i64) -> String {
    let (secs, micros) = (wall_ns / 1_000_000_000, wall_ns / 1000 % 1_000_000);
    let (days, s) = (secs / 86400, secs % 86400);
    // Inverse of days_from_civil in normalize.cpp.
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (
        doy - (153 * mp + 2) / 5 + 1,
        if mp < 10 { mp + 3 } else { mp - 9 },
    );
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{micros:06}Z",
        s / 3600,
        s / 60 % 60,
        s % 60
    )
}

/// The next message of one market, or `None` for a trade that is "lost".
fn next_message(m: &mut Market, binance: bool, gap_pct: f64, rng: &mut Rng) -> Option<String> {
    m.price *= 1.0 + (rng.next() - 0.5) * 2e-5;
    let (bid, ask) = (m.price * 0.99999, m.price * 1.00001);
    let (q1, q2) = (rng.next() * 3.0 + 0.0001, rng.next() * 3.0 + 0.0001);
    let base = m.base;
    let now = wall_ns();
    // One trade for every four quotes.
    if rng.next() < 0.2 {
        m.trade_id += 1;
        if rng.next() * 100.0 < gap_pct {
            return None;
        }
        let (id, px, sell) = (m.trade_id, m.price, rng.next() < 0.5);
        return Some(if binance {
            let (lower, ms) = (base.to_lowercase(), now / 1_000_000);
            format!(
                r#"{{"stream":"{lower}usdt@trade","data":{{"e":"trade","E":{ms},"s":"{base}USDT","t":{id},"p":"{px:.2}","q":"{q1:.5}","T":{ms},"m":{sell},"M":true}}}}"#
            )
        } else {
            let (time, maker) = (iso(now), if sell { "buy" } else { "sell" });
            format!(
                r#"{{"type":"match","trade_id":{id},"maker_order_id":"ac928c66-ca53-498f-9c13-a110027a60e8","taker_order_id":"132fb6ae-456b-4654-b4e0-d681ac05cea1","side":"{maker}","size":"{q1:.8}","price":"{px:.2}","product_id":"{base}-USD","sequence":{},"time":"{time}"}}"#,
                m.book_id
            )
        });
    }
    m.book_id += 1 + (rng.next() * 3.0) as u64;
    let u = m.book_id;
    Some(if binance {
        let lower = base.to_lowercase();
        format!(
            r#"{{"stream":"{lower}usdt@bookTicker","data":{{"u":{u},"s":"{base}USDT","b":"{bid:.2}","B":"{q1:.5}","a":"{ask:.2}","A":"{q2:.5}"}}}}"#
        )
    } else {
        let (id, time) = (m.trade_id, iso(now));
        format!(
            r#"{{"type":"ticker","sequence":{u},"product_id":"{base}-USD","price":"{:.2}","open_24h":"1310.79","volume_24h":"245532.79269678","best_bid":"{bid:.2}","best_bid_size":"{q1:.8}","best_ask":"{ask:.2}","best_ask_size":"{q2:.8}","side":"buy","time":"{time}","trade_id":{id},"last_size":"0.1"}}"#,
            m.price
        )
    })
}

async fn generate(prices: Option<Prices>, cfg: SimConfig, tx: broadcast::Sender<Utf8Bytes>) {
    let binance = prices.is_some();
    // Ids start from the clock, so they keep growing if the simulator restarts.
    let first_id = (wall_ns() / 1_000_000) as u64;
    let mut markets = COINS.map(|(base, price)| Market {
        base,
        price,
        trade_id: first_id,
        book_id: first_id,
    });
    let mut rng = Rng(wall_ns() as u64 | 1);
    let mut every = tokio::time::interval(Duration::from_millis(1));
    every.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let started = tokio::time::Instant::now();
    let mut sent = 0u64;
    loop {
        every.tick().await;
        // Catch up with the target rate; a late timer sends a slightly larger burst.
        let due = (started.elapsed().as_secs_f64() * f64::from(cfg.rate)) as u64;
        while sent < due {
            let i = (rng.next() * markets.len() as f64) as usize;
            if let Some(msg) = next_message(&mut markets[i], binance, cfg.gap_pct, &mut rng) {
                let _ = tx.send(msg.into()); // an error only means that nobody is connected
            }
            if let Some(prices) = &prices {
                prices[i].store((markets[i].price * 100.0) as i64, Relaxed);
            }
            sent += 1;
        }
    }
}

struct Exchanges {
    binance: broadcast::Sender<Utf8Bytes>,
    coinbase: broadcast::Sender<Utf8Bytes>,
    books: Vec<Arc<SimBook>>,
}

/// Serves until dropped. The path decides what a client gets:
/// `/stream?streams=...` Binance trades and quotes, `/ws/btcusdt@depth@100ms` Binance book changes,
/// `/ws-api/v3` Binance book snapshots, anything else Coinbase.
pub async fn serve(listener: TcpListener, cfg: SimConfig) -> Result<()> {
    let binance = broadcast::channel(65_536).0;
    let coinbase = broadcast::channel(65_536).0;
    let mut tasks = tokio::task::JoinSet::new();
    let prices = COINS.map(|(_, price)| Arc::new(AtomicI64::new((price * 100.0) as i64)));
    let mut books = Vec::new();
    for ((base, _), price) in COINS.iter().zip(&prices) {
        let first_id = (wall_ns() / 1_000_000) as u64;
        let book = Arc::new(SimBook::new(format!("{base}USDT"), price.clone(), first_id));
        tasks.spawn(book.clone().run(cfg.gap_pct));
        books.push(book);
    }
    tasks.spawn(generate(Some(prices), cfg.clone(), binance.clone()));
    tasks.spawn(generate(None, cfg, coinbase.clone()));
    let exchanges = Arc::new(Exchanges {
        binance,
        coinbase,
        books,
    });
    loop {
        let (stream, peer) = listener.accept().await?;
        let exchanges = exchanges.clone();
        tasks.spawn(async move {
            let result = client(stream, peer, &exchanges).await;
            info!(%peer, ?result, "client left");
        });
        while tasks.try_join_next().is_some() {} // forget finished connections
    }
}

async fn client(stream: TcpStream, peer: SocketAddr, exchanges: &Exchanges) -> Result<()> {
    stream.set_nodelay(true)?;
    let mut path = String::new();
    #[allow(clippy::result_large_err)] // the signature is given by tungstenite
    let callback = |req: &Request, res: Response| {
        path = req.uri().path().to_owned();
        Ok(res)
    };
    let mut ws = tokio_tungstenite::accept_hdr_async(stream, callback).await?;
    if path == "/ws-api/v3" {
        return answer_requests(ws, &exchanges.books).await;
    }
    let mut rx = if path == "/stream" {
        exchanges.binance.subscribe()
    } else if let Some(stream) = path.strip_prefix("/ws/") {
        let native = stream.trim_end_matches("@depth@100ms").to_ascii_uppercase();
        let book = exchanges.books.iter().find(|b| b.native == native);
        book.context("unknown symbol")?.changes.subscribe()
    } else {
        // Coinbase sends nothing until the client subscribes.
        let request = ws.next().await;
        if !matches!(&request, Some(Ok(Message::Text(t))) if t.contains("subscribe")) {
            ws.send(Message::text(
                r#"{"type":"error","message":"expected subscribe"}"#,
            ))
            .await?;
            return Ok(());
        }
        ws.send(Message::text(r#"{"type":"subscriptions","channels":[]}"#))
            .await?;
        exchanges.coinbase.subscribe()
    };
    info!(%peer, path, "client connected");
    loop {
        tokio::select! {
            incoming = ws.next() => match incoming {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return Ok(()),
                Some(Ok(_)) => {}
            },
            msg = rx.recv() => match msg {
                Ok(m) => ws.send(Message::Text(m)).await?,
                Err(broadcast::error::RecvError::Lagged(_)) => {} // shows up as a gap, as it should
                Err(broadcast::error::RecvError::Closed) => return Ok(()),
            },
        }
    }
}

/// Binance's request API, as far as it is needed: `{"id":1,"method":"depth","params":{...}}`.
async fn answer_requests(mut ws: WebSocketStream<TcpStream>, books: &[Arc<SimBook>]) -> Result<()> {
    while let Some(msg) = ws.next().await {
        let Message::Text(text) = msg? else { continue };
        let request: serde_json::Value = serde_json::from_str(&text)?;
        let params = &request["params"];
        let book = books
            .iter()
            .find(|b| request["method"] == "depth" && params["symbol"] == b.native.as_str());
        let reply = match book {
            Some(book) => book.snapshot(params["limit"].as_u64().unwrap_or(100) as usize),
            None => r#"{"id":1,"status":400,"error":{"code":-1121,"msg":"Invalid symbol."}}"#.into(),
        };
        ws.send(Message::text(reply)).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn iso_time() {
        assert_eq!(
            super::iso(1_666_222_102_061_769_000),
            "2022-10-19T23:28:22.061769Z"
        );
        assert_eq!(
            super::iso(1_709_208_000_500_000_000),
            "2024-02-29T12:00:00.500000Z"
        );
    }
}
