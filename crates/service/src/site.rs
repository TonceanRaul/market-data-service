//! Data for the public website: `/api/live` and `/api/history`.
//!
//! A recorder samples the latest prices and the metrics once per second. It only reads what already exists
//! (the seqlocks and the Prometheus registry), so the hot path does no extra work for the website. The live
//! answer is rendered once per second, not per visitor.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use engine::{
    BookError, EngineStats, Exchange, FeedStats, Level, Tick, KIND_QUOTE, SCALE, SIDE_BUY, SIDE_SELL,
};
use prometheus::core::Metric;
use prometheus::Histogram;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::books::Books;
use crate::feeds::wall_ns;
use crate::instruments::{exchange_name, Instruments};
use crate::latest::LatestReader;
use crate::metrics::Metrics;
use crate::redis_state::FLAG_FROM_CACHE;

/// Price history: 15 minutes, one point per second.
const HISTORY: usize = 900;
/// Points repeated in every live answer, so a page that misses a few answers has no holes.
const RECENT: usize = 20;
/// Latencies and rates are computed over the last minute.
const WINDOW: usize = 60;
/// Order book levels per side.
const BOOK_LEVELS: usize = 10;
const STAGES: [&str; 4] = ["queue", "normalize", "dispatch", "total"];

/// A histogram's cumulative bucket counts at one moment, without the implicit +Inf bucket.
#[derive(Clone, Default)]
struct Buckets {
    counts: Vec<u64>,
    total: u64,
}

impl Buckets {
    fn read(h: &Histogram) -> Self {
        let m = h.metric();
        let h = m.get_histogram();
        Self {
            counts: h.get_bucket().iter().map(|b| b.cumulative_count()).collect(),
            total: h.get_sample_count(),
        }
    }

    fn since(&self, old: &Self) -> Self {
        Self {
            counts: self
                .counts
                .iter()
                .zip(&old.counts)
                .map(|(new, old)| new.saturating_sub(*old))
                .collect(),
            total: self.total.saturating_sub(old.total),
        }
    }

    /// Linear interpolation inside the bucket, as Prometheus does. `None` without samples.
    fn quantile(&self, q: f64, bounds: &[f64]) -> Option<f64> {
        if self.total == 0 {
            return None;
        }
        let rank = q * self.total as f64;
        let (mut low, mut below) = (0.0, 0u64);
        for (&high, &count) in bounds.iter().zip(&self.counts) {
            if count as f64 >= rank && count > below {
                return Some(low + (high - low) * (rank - below as f64) / (count - below) as f64);
            }
            (low, below) = (high, count);
        }
        bounds.last().copied() // slower than the last bucket
    }

    /// Samples per bucket instead of cumulative; the last one is everything above the last bound.
    fn per_bucket(&self) -> Vec<u64> {
        let mut below = 0;
        let all = self.counts.iter().chain(std::iter::once(&self.total));
        all.map(|&count| {
            let n = count.saturating_sub(below);
            below = count;
            n
        })
        .collect()
    }
}

/// All counters at one moment. Subtracting two of them gives the activity in between.
struct Counters {
    at: Instant,
    stages: [Buckets; 4],
    /// Per feed.
    network: Vec<Buckets>,
    feeds: Vec<FeedStats>,
    /// Per instrument: value and number of trades, buyers first.
    traded: Vec<[(f64, u64); 2]>,
}

#[derive(Default)]
struct Samples {
    /// Unix seconds and the mid price per instrument (`None` while its exchange is not connected).
    prices: VecDeque<(i64, Vec<Option<f64>>)>,
    counters: VecDeque<Counters>,
}

pub struct Site {
    pub metrics: Arc<Metrics>,
    pub stats: EngineStats,
    pub latest: LatestReader,
    pub instruments: Arc<Instruments>,
    pub feeds: Vec<Exchange>,
    pub books: Books,
    samples: Mutex<Samples>,
    live: ArcSwap<Bytes>,
    started: Instant,
}

impl Site {
    pub fn new(
        metrics: Arc<Metrics>,
        stats: EngineStats,
        latest: LatestReader,
        instruments: Arc<Instruments>,
        feeds: Vec<Exchange>,
        books: Books,
    ) -> Arc<Self> {
        let site = Arc::new(Self {
            metrics,
            stats,
            latest,
            instruments,
            feeds,
            books,
            samples: Mutex::default(),
            live: ArcSwap::default(),
            started: Instant::now(),
        });
        site.record(); // so there is an answer from the first request on
        site
    }

    pub async fn run(self: Arc<Self>, stop: CancellationToken) {
        let mut every = tokio::time::interval(Duration::from_secs(1));
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = every.tick() => self.record(),
            }
        }
    }

    fn record(&self) {
        let prices = self.instruments.iter().map(|(id, i)| {
            let quote = self.quote(id).filter(|_| self.connected(i.exchange))?;
            Some(decimal((quote.px + quote.ask_px) / 2))
        });
        let prices = (wall_ns() / 1_000_000_000, prices.collect());
        let counters = self.counters();
        let mut s = self.lock();
        push(&mut s.prices, prices, HISTORY);
        push(&mut s.counters, counters, WINDOW + 1);
        let live = self.render_live(&s);
        drop(s);
        self.live.store(Arc::new(live.to_string().into()));
    }

    fn counters(&self) -> Counters {
        let m = &self.metrics;
        Counters {
            at: Instant::now(),
            stages: STAGES.map(|s| Buckets::read(&m.stage_latency.with_label_values(&[s]))),
            network: self
                .feeds
                .iter()
                .map(|e| Buckets::read(&m.exchange_latency.with_label_values(&[exchange_name(*e)])))
                .collect(),
            feeds: (0..self.feeds.len())
                .map(|i| self.stats.feed(i).unwrap_or_default())
                .collect(),
            traded: self
                .instruments
                .iter()
                .map(|(_, i)| {
                    ["buy", "sell"].map(|side| {
                        let labels = [exchange_name(i.exchange), i.symbol.as_str(), i.coin(), side];
                        let value = m.traded_value.with_label_values(&labels).get();
                        (value, m.trades.with_label_values(&labels).get())
                    })
                })
                .collect(),
        }
    }

    fn render_live(&self, s: &Samples) -> Value {
        let (Some(old), Some(new)) = (s.counters.front(), s.counters.back()) else {
            return Value::Null;
        };
        let secs = new.at.duration_since(old.at).as_secs_f64();
        let now = wall_ns();
        let age_ms = |t: &Tick| ((now - t.recv_wall_ns) / 1_000_000).max(0);

        let instruments: Vec<Value> = self
            .instruments
            .iter()
            .map(|(id, i)| {
                let quote = self.quote(id).map(|t| {
                    json!({
                        "bid": decimal(t.px), "bid_qty": decimal(t.qty),
                        "ask": decimal(t.ask_px), "ask_qty": decimal(t.ask_qty),
                        "age_ms": age_ms(&t),
                    })
                });
                let trade = self.trade(id).map(|t| {
                    let side = match t.side {
                        SIDE_BUY => Some("buy"),
                        SIDE_SELL => Some("sell"),
                        _ => None,
                    };
                    json!({ "price": decimal(t.px), "qty": decimal(t.qty), "side": side, "age_ms": age_ms(&t) })
                });
                let (was, is) = (&old.traded[id as usize], &new.traded[id as usize]);
                json!({
                    "exchange": exchange_name(i.exchange), "symbol": i.symbol, "coin": i.coin(),
                    "quote": quote, "trade": trade,
                    "bought": is[0].0 - was[0].0, "sold": is[1].0 - was[1].0,
                    "trades": is[0].1 + is[1].1 - was[0].1 - was[1].1,
                })
            })
            .collect();

        let us = |v: Option<f64>| v.map(|v| v * 1e6);
        let bounds = self.metrics.latency_bounds;
        let stages: Vec<Value> = STAGES
            .iter()
            .zip(new.stages.iter().zip(&old.stages))
            .map(|(name, (new, old))| {
                let b = new.since(old);
                json!({
                    "stage": name,
                    "p50_us": us(b.quantile(0.5, bounds)),
                    "p99_us": us(b.quantile(0.99, bounds)),
                })
            })
            .collect();
        let total = new.stages[3].since(&old.stages[3]);

        let feeds: Vec<Value> = self
            .feeds
            .iter()
            .enumerate()
            .map(|(i, e)| {
                let (was, is) = (&old.feeds[i], &new.feeds[i]);
                let name = exchange_name(*e);
                let network = new.network[i].since(&old.network[i]);
                let dropped = |r| {
                    self.metrics
                        .feed_frames_dropped
                        .with_label_values(&[name, r])
                        .get()
                };
                json!({
                    "exchange": name,
                    "connected": self.connected(*e),
                    "ticks_per_s": if secs > 0.0 { (is.ticks - was.ticks) as f64 / secs } else { 0.0 },
                    "network_p50_ms": network.quantile(0.5, self.metrics.exchange_bounds).map(|v| v * 1e3),
                    // Since the start of the service:
                    "ticks": is.ticks, "missed_trades": is.missed, "parse_errors": is.parse_errors,
                    "dropped_frames": dropped("full") + dropped("oversize"),
                })
            })
            .collect();

        json!({
            "now_ms": now / 1_000_000,
            "uptime_s": self.started.elapsed().as_secs(),
            "window_s": secs.round(),
            "instruments": instruments,
            "recent": self.render_prices(s, RECENT),
            "latency": {
                "stages": stages,
                "bounds_us": bounds.iter().map(|b| b * 1e6).collect::<Vec<_>>(),
                "counts": total.per_bucket(),
            },
            "feeds": feeds,
            "books": self.render_books(now),
            "redis_up": self.metrics.redis_up.get() == 1,
        })
    }

    /// Prices and quantities as pairs, best first. Without levels while a book is not in sync.
    fn render_books(&self, now: i64) -> Vec<Value> {
        let pairs = |side: &[Level]| -> Vec<[f64; 2]> {
            let best = side.iter().take(BOOK_LEVELS);
            best.map(|l| [decimal(l.px), decimal(l.qty)]).collect()
        };
        let books = self.books.iter().map(|(id, state)| {
            let ins = self.instruments.get(id);
            let symbol = ins.symbol.as_str();
            let resyncs = |e: BookError| {
                let counter = &self.metrics.book_resyncs;
                counter.with_label_values(&[symbol, e.name()]).get()
            };
            let top = state.top.unwrap_or_default();
            json!({
                "exchange": exchange_name(ins.exchange), "symbol": symbol, "coin": ins.coin(),
                "synced": state.top.is_some(),
                "bids": pairs(top.bids()), "asks": pairs(top.asks()),
                "age_ms": ((now - state.recv_wall_ns) / 1_000_000).max(0),
                "updates": self.metrics.book_updates.with_label_values(&[symbol]).get(),
                "gaps": resyncs(BookError::Gap),
            })
        });
        books.collect()
    }

    /// The newest `points` samples: `t` in Unix seconds, and one list of mid prices per instrument.
    fn render_prices(&self, s: &Samples, points: usize) -> Value {
        let from = s.prices.len().saturating_sub(points);
        let mids: Vec<Vec<Option<f64>>> = (0..self.instruments.len())
            .map(|i| s.prices.range(from..).map(|(_, mids)| mids[i]).collect())
            .collect();
        json!({ "t": s.prices.range(from..).map(|(t, _)| *t).collect::<Vec<_>>(), "mid": mids })
    }

    /// Without values loaded from Redis: the page would show an old price as if it were current.
    fn tick(&self, id: u32, kind: impl Fn(&Tick) -> bool) -> Option<Tick> {
        self.latest
            .instrument(id)
            .find(|t| kind(t) && t.flags & FLAG_FROM_CACHE == 0)
    }
    fn quote(&self, id: u32) -> Option<Tick> {
        self.tick(id, |t| t.kind == KIND_QUOTE)
    }
    fn trade(&self, id: u32) -> Option<Tick> {
        self.tick(id, |t| t.kind != KIND_QUOTE)
    }
    fn connected(&self, e: Exchange) -> bool {
        let gauge = &self.metrics.feed_connected;
        gauge.with_label_values(&[exchange_name(e)]).get() == 1
    }
    fn lock(&self) -> MutexGuard<'_, Samples> {
        self.samples.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn decimal(v: i64) -> f64 {
    v as f64 / SCALE as f64
}

fn push<T>(q: &mut VecDeque<T>, v: T, max: usize) {
    if q.len() == max {
        q.pop_front();
    }
    q.push_back(v);
}

pub fn router(site: Arc<Site>) -> Router {
    Router::new()
        .route("/api/live", get(live))
        .route("/api/history", get(history))
        .with_state(site)
}

async fn live(State(site): State<Arc<Site>>) -> Response {
    answer("public, max-age=1", Bytes::clone(&site.live.load()))
}

async fn history(State(site): State<Arc<Site>>) -> Response {
    let prices = site.render_prices(&site.lock(), HISTORY);
    answer("public, max-age=5", prices.to_string().into())
}

/// The CDN in front caches for as long as `cache` says, so visitors don't add load here.
fn answer(cache: &'static str, body: Bytes) -> Response {
    ([(CONTENT_TYPE, "application/json"), (CACHE_CONTROL, cache)], body).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOUNDS: &[f64] = &[1.0, 2.0, 4.0];

    fn buckets(counts: &[u64], total: u64) -> Buckets {
        Buckets {
            counts: counts.to_vec(),
            total,
        }
    }

    #[test]
    fn quantiles_interpolate_inside_a_bucket() {
        let b = buckets(&[0, 10, 20], 20);
        assert_eq!(b.quantile(0.5, BOUNDS), Some(2.0));
        assert_eq!(b.quantile(0.25, BOUNDS), Some(1.5));
        assert_eq!(b.quantile(0.75, BOUNDS), Some(3.0));
        assert_eq!(buckets(&[0, 0, 0], 0).quantile(0.5, BOUNDS), None);
        assert_eq!(buckets(&[0, 0, 0], 5).quantile(0.5, BOUNDS), Some(4.0)); // all above the last bound
    }

    #[test]
    fn a_window_counts_only_what_happened_in_it() {
        let window = buckets(&[5, 9, 12], 13).since(&buckets(&[5, 6, 7], 7));
        assert_eq!(window.per_bucket(), [0, 3, 2, 1]);
        assert_eq!(window.total, 6);
    }

    #[test]
    fn old_samples_make_room() {
        let mut q = VecDeque::new();
        (0..5).for_each(|i| push(&mut q, i, 3));
        assert_eq!(q, [2, 3, 4]);
    }
}
