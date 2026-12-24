//! The dispatcher thread: takes ticks from the engine, updates the latest state and fans out to the
//! subscribers. A plain thread rather than a tokio task, so nothing else can delay it.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use engine::{now_ns, Exchange, Tick, TickConsumer, KIND_QUOTE, KIND_TRADE, SCALE, SIDE_BUY};
use prometheus::local::{LocalCounter, LocalHistogram, LocalIntCounter};

use crate::hub::Hub;
use crate::instruments::{exchange_name, Instruments};
use crate::latest::LatestWriter;
use crate::metrics::Metrics;

const BATCH: usize = 256;
const FLUSH_EVERY: Duration = Duration::from_millis(250);

/// Thread-local copies of the metrics, merged into the shared ones a few times per second. Recording
/// a sample is then a plain memory write.
struct Local {
    queue: LocalHistogram,
    normalize: LocalHistogram,
    dispatch: LocalHistogram,
    total: LocalHistogram,
    /// Indexed by exchange, then by kind.
    exchange: [LocalHistogram; 3],
    ticks: [[LocalIntCounter; 3]; 3],
    /// Value and number of trades: per instrument, then buy and sell.
    traded: Vec<[(LocalCounter, LocalIntCounter); 2]>,
}

impl Local {
    fn new(m: &Metrics, instruments: &Instruments) -> Self {
        let stage = |s: &str| m.stage_latency.with_label_values(&[s]).local();
        let name = |i: usize| {
            exchange_name(if i == 2 {
                Exchange::Coinbase
            } else {
                Exchange::Binance
            })
        };
        Self {
            queue: stage("queue"),
            normalize: stage("normalize"),
            dispatch: stage("dispatch"),
            total: stage("total"),
            exchange: std::array::from_fn(|i| m.exchange_latency.with_label_values(&[name(i)]).local()),
            ticks: std::array::from_fn(|i| {
                std::array::from_fn(|k| {
                    let kind = if k == KIND_TRADE as usize {
                        "trade"
                    } else {
                        "quote"
                    };
                    m.ticks.with_label_values(&[name(i), kind]).local()
                })
            }),
            traded: instruments
                .iter()
                .map(|(_, i)| {
                    ["buy", "sell"].map(|side| {
                        let labels = [exchange_name(i.exchange), i.symbol.as_str(), i.coin(), side];
                        let value = m.traded_value.with_label_values(&labels).local();
                        (value, m.trades.with_label_values(&labels).local())
                    })
                })
                .collect(),
        }
    }

    fn record(&mut self, t: &Tick, exchange: usize) {
        let secs = |from: u64, to: u64| to.saturating_sub(from) as f64 * 1e-9;
        let done = now_ns();
        self.queue.observe(secs(t.recv_mono_ns, t.norm_start_ns));
        self.normalize.observe(secs(t.norm_start_ns, t.norm_end_ns));
        self.dispatch.observe(secs(t.norm_end_ns, done));
        self.total.observe(secs(t.recv_mono_ns, done));
        if t.exchange_ts_ns > 0 {
            // Can be slightly negative when the clocks differ: counted in the lowest bucket.
            self.exchange[exchange].observe((t.recv_wall_ns - t.exchange_ts_ns).max(0) as f64 * 1e-9);
        }
        self.ticks[exchange][usize::from(t.kind)].inc();
        if t.kind == KIND_TRADE {
            const TO_DECIMAL: f64 = 1.0 / SCALE as f64;
            let (value, count) = &mut self.traded[t.instrument as usize][usize::from(t.side != SIDE_BUY)];
            value.inc_by(t.px as f64 * TO_DECIMAL * (t.qty as f64 * TO_DECIMAL));
            count.inc();
        }
    }

    fn flush(&mut self) {
        for h in [&self.queue, &self.normalize, &self.dispatch, &self.total]
            .into_iter()
            .chain(&self.exchange)
        {
            h.flush();
        }
        for c in self.ticks.iter().flatten() {
            c.flush();
        }
        for (value, count) in self.traded.iter().flatten() {
            value.flush();
            count.flush();
        }
    }
}

pub struct Dispatcher {
    pub ticks: TickConsumer,
    pub latest: LatestWriter,
    pub hub: Arc<Hub>,
    pub instruments: Arc<Instruments>,
    pub metrics: Arc<Metrics>,
    /// Zero = never sleep.
    pub idle_sleep: Duration,
    pub stop: Arc<AtomicBool>,
}

impl Dispatcher {
    pub fn run(mut self) {
        engine::precise_sleep();
        let exchange_of: Vec<usize> = self
            .instruments
            .iter()
            .map(|(_, i)| i.exchange as usize)
            .collect();
        let mut local = Local::new(&self.metrics, &self.instruments);
        let mut buf = [Tick::default(); BATCH];
        let mut flushed = Instant::now();
        let mut idle = 0u32;
        while !self.stop.load(Relaxed) {
            let n = self.ticks.pop(&mut buf);
            for t in &buf[..n] {
                debug_assert!(t.kind == KIND_QUOTE || t.kind == KIND_TRADE);
                self.latest.store(*t);
                let lost = self.hub.publish(t);
                if lost > 0 {
                    self.metrics.subscriber_dropped.inc_by(lost);
                }
                local.record(t, exchange_of[t.instrument as usize]);
            }
            if n > 0 {
                idle = 0;
            } else {
                idle = idle.saturating_add(1);
                self.wait(idle);
            }
            // Reading the clock costs more than a spin, so an idle spinning loop does it less often.
            if (n > 0 || idle.is_multiple_of(1024) || idle > 2100) && flushed.elapsed() >= FLUSH_EVERY {
                local.flush();
                flushed = Instant::now();
            }
        }
        local.flush();
    }

    /// The same backoff as the engine thread (`Idle` in engine.cpp).
    fn wait(&self, idle: u32) {
        if self.idle_sleep.is_zero() || idle < 2000 {
            std::hint::spin_loop();
        } else if idle < 2100 {
            std::thread::yield_now();
        } else {
            std::thread::sleep(self.idle_sleep);
        }
    }
}
