//! Prometheus metrics. Latencies are histograms, so p50/p99/p99.9 are computed in Grafana, over any
//! time window and across several servers.

use std::sync::Mutex;

use engine::{EngineStats, FeedStats, KIND_QUOTE, SCALE};
use prometheus::{
    histogram_opts, opts, CounterVec, Encoder, GaugeVec, Histogram, HistogramVec, IntCounter, IntCounterVec,
    IntGauge, IntGaugeVec, Registry, TextEncoder,
};

use crate::feeds::wall_ns;
use crate::instruments::{exchange_name, Instruments};
use crate::latest::LatestReader;
use crate::redis_state::FLAG_FROM_CACHE;
use engine::Exchange;

/// 250 ns to 1 s. Dense at the bottom, where the in-process stages live.
const LATENCY_BUCKETS: &[f64] = &[
    250e-9, 500e-9, 1e-6, 2e-6, 3.5e-6, 5e-6, 7.5e-6, 10e-6, 15e-6, 25e-6, 35e-6, 50e-6, 75e-6, 100e-6,
    150e-6, 250e-6, 500e-6, 1e-3, 2.5e-3, 5e-3, 10e-3, 25e-3, 100e-3, 1.0,
];
/// 0.5 ms to 10 s: network distance to the exchange.
const EXCHANGE_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.5, 1.0, 2.5, 10.0,
];

pub struct Metrics {
    registry: Registry,
    /// Upper bounds of the buckets, in seconds.
    pub latency_bounds: &'static [f64],
    pub exchange_bounds: &'static [f64],
    /// Per tick, by stage; see the README for what each stage covers.
    pub stage_latency: HistogramVec,
    pub delivery_latency: Histogram,
    pub exchange_latency: HistogramVec,
    pub ticks: IntCounterVec,
    pub feed_connected: IntGaugeVec,
    pub feed_connects: IntCounterVec,
    pub feed_frames_dropped: IntCounterVec,
    feed_messages: IntCounterVec,
    feed_gaps: IntCounterVec,
    feed_missed: IntCounterVec,
    feed_queue: IntGaugeVec,
    /// For charts only: floating point, and sampled when Prometheus asks. Programs should use gRPC.
    price: GaugeVec,
    quote_quantity: GaugeVec,
    update_age: GaugeVec,
    pub traded_value: CounterVec,
    pub trades: IntCounterVec,
    /// Order books, by symbol.
    pub book_synced: IntGaugeVec,
    pub book_updates: IntCounterVec,
    pub book_resyncs: IntCounterVec,
    pub book_latency: Histogram,
    pub subscribers: IntGauge,
    pub subscriber_dropped: IntCounter,
    pub redis_flush: Histogram,
    pub redis_errors: IntCounter,
    pub redis_up: IntGauge,
    /// The engine counts by itself; this remembers what was already exported.
    engine: Mutex<Vec<(Exchange, FeedStats)>>,
}

impl Metrics {
    pub fn new(feeds: &[Exchange]) -> prometheus::Result<Self> {
        let registry = Registry::new();
        macro_rules! reg {
            ($m:expr) => {{
                let m = $m?;
                registry.register(Box::new(m.clone()))?;
                m
            }};
        }
        let ex = &["exchange"];
        let m = Self {
            stage_latency: reg!(HistogramVec::new(
                histogram_opts!(
                    "md_stage_latency_seconds",
                    "Time a tick spends per pipeline stage",
                    LATENCY_BUCKETS.to_vec()
                ),
                &["stage"]
            )),
            delivery_latency: reg!(Histogram::with_opts(histogram_opts!(
                "md_delivery_latency_seconds",
                "From WebSocket receive until the tick is handed to a gRPC stream",
                LATENCY_BUCKETS.to_vec()
            ))),
            exchange_latency: reg!(HistogramVec::new(
                histogram_opts!(
                    "md_exchange_latency_seconds",
                    "From the exchange's timestamp until receive (includes clock difference)",
                    EXCHANGE_BUCKETS.to_vec()
                ),
                ex
            )),
            ticks: reg!(IntCounterVec::new(
                opts!("md_ticks_total", "Normalized ticks published"),
                &["exchange", "kind"]
            )),
            feed_connected: reg!(IntGaugeVec::new(
                opts!("md_feed_connected", "1 while the WebSocket is up"),
                ex
            )),
            feed_connects: reg!(IntCounterVec::new(
                opts!("md_feed_connects_total", "Successful connections"),
                ex
            )),
            feed_frames_dropped: reg!(IntCounterVec::new(
                opts!(
                    "md_feed_frames_dropped_total",
                    "Frames lost before the engine: full = overload, oversize"
                ),
                &["exchange", "reason"]
            )),
            feed_messages: reg!(IntCounterVec::new(
                opts!(
                    "md_feed_messages_total",
                    "Frames processed by the engine, by outcome"
                ),
                &["exchange", "result"]
            )),
            feed_gaps: reg!(IntCounterVec::new(
                opts!("md_feed_gaps_total", "Jumps in trade ids"),
                ex
            )),
            feed_missed: reg!(IntCounterVec::new(
                opts!("md_feed_missed_trades_total", "Trades lost in those jumps"),
                ex
            )),
            feed_queue: reg!(IntGaugeVec::new(
                opts!("md_feed_queue_depth", "Frames waiting for the engine"),
                ex
            )),
            price: reg!(GaugeVec::new(
                opts!("md_price", "Latest price: best bid, best ask or last trade"),
                &["exchange", "symbol", "coin", "type"]
            )),
            quote_quantity: reg!(GaugeVec::new(
                opts!("md_quote_quantity", "Quantity offered at the best bid or ask"),
                &["exchange", "symbol", "coin", "type"]
            )),
            update_age: reg!(GaugeVec::new(
                opts!("md_update_age_seconds", "Time since the last quote or trade"),
                &["exchange", "symbol", "coin", "type"]
            )),
            traded_value: reg!(CounterVec::new(
                opts!(
                    "md_traded_value_total",
                    "Traded value in the quote currency, by the side that crossed the spread"
                ),
                &["exchange", "symbol", "coin", "aggressor"]
            )),
            trades: reg!(IntCounterVec::new(
                opts!(
                    "md_trades_total",
                    "Number of trades, by the side that crossed the spread"
                ),
                &["exchange", "symbol", "coin", "aggressor"]
            )),
            book_synced: reg!(IntGaugeVec::new(
                opts!("md_book_synced", "1 while the order book is correct"),
                &["symbol"]
            )),
            book_updates: reg!(IntCounterVec::new(
                opts!("md_book_updates_total", "Changes applied to the order book"),
                &["symbol"]
            )),
            book_resyncs: reg!(IntCounterVec::new(
                opts!(
                    "md_book_resyncs_total",
                    "Times the order book was discarded and loaded again, by reason"
                ),
                &["symbol", "reason"]
            )),
            book_latency: reg!(Histogram::with_opts(histogram_opts!(
                "md_book_latency_seconds",
                "From WebSocket receive until the changed order book is published",
                LATENCY_BUCKETS.to_vec()
            ))),
            subscribers: reg!(IntGauge::new("md_subscribers", "Active gRPC subscriptions")),
            subscriber_dropped: reg!(IntCounter::new(
                "md_subscriber_dropped_total",
                "Ticks lost by subscribers that read too slowly"
            )),
            redis_flush: reg!(Histogram::with_opts(histogram_opts!(
                "md_redis_flush_seconds",
                "Duration of one Redis write (all changed instruments)",
                LATENCY_BUCKETS.to_vec()
            ))),
            redis_errors: reg!(IntCounter::new(
                "md_redis_errors_total",
                "Failed Redis operations"
            )),
            redis_up: reg!(IntGauge::new(
                "md_redis_up",
                "1 if the last Redis operation succeeded"
            )),
            engine: Mutex::new(feeds.iter().map(|e| (*e, FeedStats::default())).collect()),
            registry,
            latency_bounds: LATENCY_BUCKETS,
            exchange_bounds: EXCHANGE_BUCKETS,
        };
        // Create every series now, so rates and alerts work before the first event.
        for e in feeds {
            let e = exchange_name(*e);
            m.feed_connected.with_label_values(&[e]).set(0);
            m.feed_connects.with_label_values(&[e]);
            for reason in ["full", "oversize"] {
                m.feed_frames_dropped.with_label_values(&[e, reason]);
            }
        }
        Ok(m)
    }

    /// So that rates and alerts work before the first event.
    pub fn create_book_series(&self, symbol: &str) {
        self.book_synced.with_label_values(&[symbol]).set(0);
        self.book_updates.with_label_values(&[symbol]);
        for reason in engine::BookError::ALL
            .map(|e| e.name())
            .iter()
            .chain(&["connection"])
        {
            self.book_resyncs.with_label_values(&[symbol, reason]);
        }
    }

    /// Copies the latest live prices into the gauges. Values loaded from Redis are left out: a chart
    /// would show an old price as if it were current.
    pub fn update_prices(&self, latest: &LatestReader, instruments: &Instruments) {
        let now = wall_ns();
        let decimal = |v: i64| v as f64 / SCALE as f64;
        for (id, ins) in instruments.iter() {
            let labels = |kind| [exchange_name(ins.exchange), ins.symbol.as_str(), ins.coin(), kind];
            for t in latest.instrument(id).filter(|t| t.flags & FLAG_FROM_CACHE == 0) {
                let kind = if t.kind == KIND_QUOTE {
                    for (side, px, qty) in [("bid", t.px, t.qty), ("ask", t.ask_px, t.ask_qty)] {
                        self.price.with_label_values(&labels(side)).set(decimal(px));
                        self.quote_quantity
                            .with_label_values(&labels(side))
                            .set(decimal(qty));
                    }
                    "quote"
                } else {
                    self.price.with_label_values(&labels("last")).set(decimal(t.px));
                    "trade"
                };
                let age = (now - t.recv_wall_ns).max(0) as f64 * 1e-9;
                self.update_age.with_label_values(&labels(kind)).set(age);
            }
        }
    }

    /// Copies the engine's counters over, then renders everything in the Prometheus text format.
    pub fn render(&self, stats: &EngineStats) -> prometheus::Result<Vec<u8>> {
        let mut feeds = self.engine.lock().unwrap_or_else(|e| e.into_inner());
        for (i, (exchange, prev)) in feeds.iter_mut().enumerate() {
            let Some(now) = stats.feed(i) else { continue };
            let e = exchange_name(*exchange);
            for (result, new, old) in [
                ("tick", now.ticks, prev.ticks),
                ("ignored", now.ignored, prev.ignored),
                ("parse_error", now.parse_errors, prev.parse_errors),
                ("unknown_symbol", now.unknown_symbol, prev.unknown_symbol),
                ("stale", now.stale, prev.stale),
            ] {
                self.feed_messages
                    .with_label_values(&[e, result])
                    .inc_by(new.saturating_sub(old));
            }
            self.feed_gaps
                .with_label_values(&[e])
                .inc_by(now.gaps.saturating_sub(prev.gaps));
            self.feed_missed
                .with_label_values(&[e])
                .inc_by(now.missed.saturating_sub(prev.missed));
            self.feed_queue
                .with_label_values(&[e])
                .set(now.queue_depth as i64);
            *prev = now;
        }
        let mut out = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut out)?;
        Ok(out)
    }
}
