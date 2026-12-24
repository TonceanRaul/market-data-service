//! The simulated Binance order book: numbered changes ten times per second, and snapshots on request.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Utf8Bytes;

use crate::feeds::wall_ns;
use crate::sim::Rng;

/// Levels per side.
const LEVELS: i64 = 1000;

/// Price in cents -> quantity in units of 0.00001.
type Levels = BTreeMap<i64, u64>;

struct State {
    bids: Levels,
    asks: Levels,
    last_id: u64,
    rng: Rng,
}

pub struct SimBook {
    /// "BTCUSDT"
    pub native: String,
    /// The market's price in cents, moved by the trades and quotes.
    price: Arc<AtomicI64>,
    state: Mutex<State>,
    pub changes: broadcast::Sender<Utf8Bytes>,
}

impl SimBook {
    pub fn new(native: String, price: Arc<AtomicI64>, first_id: u64) -> Self {
        let book = Self {
            native,
            price,
            state: Mutex::new(State {
                bids: Levels::new(),
                asks: Levels::new(),
                last_id: first_id,
                rng: Rng(first_id | 1),
            }),
            changes: broadcast::channel(1024).0,
        };
        book.step(0.0);
        book
    }

    pub async fn run(self: Arc<Self>, gap_pct: f64) {
        let mut every = tokio::time::interval(Duration::from_millis(100));
        loop {
            every.tick().await;
            self.step(gap_pct);
        }
    }

    /// Moves the book to the current price and sends the difference (or "loses" it).
    fn step(&self, gap_pct: f64) {
        let mut guard = self.lock();
        let s = &mut *guard;
        let price = self.price.load(Relaxed);
        let spacing = (price / 100_000).max(1);
        let mid = price / spacing;
        let mut changed = 0;
        let mut side = |levels: &mut Levels, from: i64, direction: i64| {
            let wanted = |px: i64| (0..LEVELS).contains(&((px / spacing - from) * direction));
            let mut change: Levels = levels
                .keys()
                .filter(|px| !wanted(**px))
                .map(|px| (*px, 0))
                .collect();
            for i in 0..LEVELS {
                let px = (from + i * direction) * spacing;
                // New levels, and new quantities for some of those near the price.
                if !levels.contains_key(&px) || (i < 40 && s.rng.next() < 0.3) {
                    change.insert(px, 1 + (s.rng.next() * 300_000.0) as u64);
                }
            }
            for (px, qty) in &change {
                match qty {
                    0 => levels.remove(px),
                    _ => levels.insert(*px, *qty),
                };
            }
            changed += change.len() as u64;
            json(change.iter())
        };
        let bids = side(&mut s.bids, mid - 1, -1);
        let asks = side(&mut s.asks, mid + 1, 1);
        if changed == 0 {
            return;
        }
        let first = s.last_id + 1;
        s.last_id += changed;
        let message = format!(
            r#"{{"e":"depthUpdate","E":{},"s":"{}","U":{first},"u":{},"b":{bids},"a":{asks}}}"#,
            wall_ns() / 1_000_000,
            self.native,
            s.last_id
        );
        if s.rng.next() * 100.0 >= gap_pct {
            // Sent under the lock, so the order is that of the ids. An error means nobody listens.
            let _ = self.changes.send(message.into());
        }
    }

    pub fn snapshot(&self, limit: usize) -> String {
        let s = self.lock();
        let (bids, asks) = (
            json(s.bids.iter().rev().take(limit)),
            json(s.asks.iter().take(limit)),
        );
        format!(
            r#"{{"id":1,"status":200,"result":{{"lastUpdateId":{},"bids":{bids},"asks":{asks}}},"rateLimits":[]}}"#,
            s.last_id
        )
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn json<'a>(levels: impl Iterator<Item = (&'a i64, &'a u64)>) -> String {
    let mut out = String::from("[");
    for (px, qty) in levels {
        if out.len() > 1 {
            out.push(',');
        }
        let (whole, cents) = (px / 100, px % 100);
        let (units, rest) = (qty / 100_000, qty % 100_000);
        let _ = write!(out, r#"["{whole}.{cents:02}","{units}.{rest:05}"]"#);
    }
    out.push(']');
    out
}
