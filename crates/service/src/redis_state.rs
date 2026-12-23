//! Hot state in Redis: the latest quote and trade per instrument, so that other programs can read it
//! and a restarted server has data immediately.
//!
//! Written by a background task that looks for changed instruments every few milliseconds and writes
//! only their newest value. If Redis is slow or down, there is no backlog and the live path does not
//! notice; the next successful write contains the current state.
//!
//! One hash per value, readable from any language:
//!   md:v1:binance:BTC-USDT:quote  -> seq, bid, bid_qty, ask, ask_qty, exchange_ts_ns, recv_ts_ns
//!   md:v1:binance:BTC-USDT:trade  -> seq, price, qty, side, exchange_ts_ns, recv_ts_ns

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use engine::{now_ns, Tick, KIND_QUOTE, KIND_TRADE, SCALE, SIDE_BUY, SIDE_SELL};
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use tokio::time::{interval, timeout, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::instruments::{exchange_name, Instruments};
use crate::latest::{LatestReader, LatestWriter, SLOTS_PER_INSTRUMENT};
use crate::metrics::Metrics;

/// Set in [`Tick::flags`] when the value came from Redis instead of a live feed.
pub const FLAG_FROM_CACHE: u16 = 1;
const TIMEOUT: Duration = Duration::from_secs(1);

fn key(instruments: &Instruments, instrument: u32, kind: u8) -> String {
    let i = instruments.get(instrument);
    let kind = if kind == KIND_QUOTE { "quote" } else { "trade" };
    format!("md:v1:{}:{}:{kind}", exchange_name(i.exchange), i.symbol)
}

/// 9812345000000 -> "98123.45"
pub fn format_fixed(v: i64) -> String {
    let (abs, scale) = (v.unsigned_abs(), SCALE.unsigned_abs());
    let sign = if v < 0 { "-" } else { "" };
    let frac = format!("{:08}", abs % scale);
    let frac = frac.trim_end_matches('0');
    let dot = if frac.is_empty() { "" } else { "." };
    format!("{sign}{}{dot}{frac}", abs / scale)
}

/// "98123.45" -> 9812345000000. Only for non-negative values written by [`format_fixed`].
fn parse_fixed(s: &str) -> Option<i64> {
    let (int, frac) = s.split_once('.').unwrap_or((s, ""));
    if frac.len() > 8 {
        return None;
    }
    let frac: i64 = format!("{frac:0<8}").parse().ok()?;
    int.parse::<i64>().ok()?.checked_mul(SCALE)?.checked_add(frac)
}

fn fields(t: &Tick) -> Vec<(&'static str, String)> {
    let mut f = vec![
        ("seq", t.seq.to_string()),
        ("exchange_ts_ns", t.exchange_ts_ns.to_string()),
        ("recv_ts_ns", t.recv_wall_ns.to_string()),
    ];
    if t.kind == KIND_QUOTE {
        f.extend([
            ("bid", format_fixed(t.px)),
            ("bid_qty", format_fixed(t.qty)),
            ("ask", format_fixed(t.ask_px)),
            ("ask_qty", format_fixed(t.ask_qty)),
        ]);
    } else {
        let side = if t.side == SIDE_BUY { "buy" } else { "sell" };
        f.extend([
            ("price", format_fixed(t.px)),
            ("qty", format_fixed(t.qty)),
            ("side", side.into()),
        ]);
    }
    f
}

fn from_fields(instrument: u32, kind: u8, f: &HashMap<String, String>) -> Option<Tick> {
    let get = |k: &str| f.get(k).map(String::as_str);
    let mut t = Tick {
        instrument,
        kind,
        flags: FLAG_FROM_CACHE,
        seq: get("seq")?.parse().ok()?,
        exchange_ts_ns: get("exchange_ts_ns")?.parse().ok()?,
        recv_wall_ns: get("recv_ts_ns")?.parse().ok()?,
        ..Default::default()
    };
    if kind == KIND_QUOTE {
        t.px = parse_fixed(get("bid")?)?;
        t.qty = parse_fixed(get("bid_qty")?)?;
        t.ask_px = parse_fixed(get("ask")?)?;
        t.ask_qty = parse_fixed(get("ask_qty")?)?;
    } else {
        t.px = parse_fixed(get("price")?)?;
        t.qty = parse_fixed(get("qty")?)?;
        t.side = if get("side")? == "buy" {
            SIDE_BUY
        } else {
            SIDE_SELL
        };
    }
    Some(t)
}

pub struct RedisState {
    client: redis::Client,
    conn: Option<ConnectionManager>,
    instruments: Arc<Instruments>,
    metrics: Arc<Metrics>,
}

impl RedisState {
    /// Fails only on a malformed URL; whether Redis is reachable is checked later, repeatedly.
    pub fn new(url: &str, instruments: Arc<Instruments>, metrics: Arc<Metrics>) -> Result<Self> {
        let client = redis::Client::open(url).context("REDIS_URL")?;
        Ok(Self {
            client,
            conn: None,
            instruments,
            metrics,
        })
    }

    async fn connection(&mut self) -> Result<ConnectionManager> {
        if self.conn.is_none() {
            // The manager reconnects by itself after a failure. No internal retries: this task's own
            // loop retries, with newer data.
            let cfg = ConnectionManagerConfig::new().set_number_of_retries(0);
            let connect = ConnectionManager::new_with_config(self.client.clone(), cfg);
            self.conn = Some(timeout(TIMEOUT, connect).await.context("connect timed out")??);
        }
        Ok(self.conn.clone().expect("just connected"))
    }

    fn report<T>(&self, result: &Result<T>) {
        self.metrics.redis_up.set(i64::from(result.is_ok()));
        if result.is_err() {
            self.metrics.redis_errors.inc();
        }
    }

    /// Fills the in-memory state from Redis, before the first live tick. Failure is not fatal.
    pub async fn warm_load(&mut self, latest: &mut LatestWriter) {
        let result = self.read_all().await;
        self.report(&result);
        match result {
            Ok(ticks) => {
                info!(values = ticks.len(), "loaded the last known state from Redis");
                ticks.into_iter().for_each(|t| latest.store(t));
            }
            Err(e) => warn!(error = %format!("{e:#}"), "no warm start: Redis is not available"),
        }
    }

    async fn read_all(&mut self) -> Result<Vec<Tick>> {
        let mut conn = self.connection().await?;
        let slots: Vec<(u32, u8)> = self
            .instruments
            .iter()
            .flat_map(|(id, _)| [(id, KIND_QUOTE), (id, KIND_TRADE)])
            .collect();
        let mut pipe = redis::pipe();
        for (id, kind) in &slots {
            pipe.hgetall(key(&self.instruments, *id, *kind));
        }
        let hashes: Vec<HashMap<String, String>> = timeout(TIMEOUT, pipe.query_async(&mut conn))
            .await
            .context("read timed out")??;
        Ok(slots
            .iter()
            .zip(&hashes)
            .filter_map(|((id, kind), h)| from_fields(*id, *kind, h))
            .collect())
    }

    /// Writes changes until stopped, then once more so the final state is saved.
    pub async fn run(
        mut self,
        latest: LatestReader,
        every: Duration,
        ttl: Duration,
        stop: CancellationToken,
    ) {
        // What Redis already has: values that came from there are not written back.
        let mut written: Vec<u64> = (0..latest.slots())
            .map(|s| {
                latest
                    .slot(s)
                    .filter(|(_, t)| t.flags & FLAG_FROM_CACHE != 0)
                    .map_or(0, |(v, _)| v)
            })
            .collect();
        let mut tick = interval(every.max(Duration::from_millis(1)));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut failing = false;
        loop {
            let stopping = tokio::select! {
                _ = stop.cancelled() => true,
                _ = tick.tick() => false,
            };
            let changed: Vec<(usize, u64, Tick)> = (0..latest.slots())
                .filter_map(|s| latest.slot(s).map(|(v, t)| (s, v, t)))
                .filter(|(s, v, _)| written[*s] != *v)
                .collect();
            if !changed.is_empty() {
                let started = now_ns();
                let result = self.write(&changed, ttl).await;
                self.report(&result);
                match result {
                    Ok(()) => {
                        self.metrics
                            .redis_flush
                            .observe((now_ns() - started) as f64 * 1e-9);
                        changed.iter().for_each(|(s, v, _)| written[*s] = *v);
                        if std::mem::take(&mut failing) {
                            info!("Redis is back");
                        }
                    }
                    Err(e) => {
                        if !std::mem::replace(&mut failing, true) {
                            warn!(error = %format!("{e:#}"), "Redis write failed; retrying with newer data");
                        }
                        if !stopping {
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                    }
                }
            }
            if stopping {
                return;
            }
        }
    }

    async fn write(&mut self, changed: &[(usize, u64, Tick)], ttl: Duration) -> Result<()> {
        let mut conn = self.connection().await?;
        let mut pipe = redis::pipe();
        for (slot, _, t) in changed {
            debug_assert_eq!(*slot / SLOTS_PER_INSTRUMENT, t.instrument as usize);
            let key = key(&self.instruments, t.instrument, t.kind);
            pipe.hset_multiple(&key, &fields(t)).ignore();
            pipe.expire(&key, ttl.as_secs().max(1) as i64).ignore();
        }
        timeout(TIMEOUT, pipe.query_async::<()>(&mut conn))
            .await
            .context("write timed out")??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_round_trip() {
        for (v, s) in [
            (0, "0"),
            (1, "0.00000001"),
            (9_812_345_000_000, "98123.45"),
            (SCALE, "1"),
        ] {
            assert_eq!(format_fixed(v), s);
            assert_eq!(parse_fixed(s), Some(v));
        }
        assert_eq!(format_fixed(-150_000_000), "-1.5");
        assert_eq!(parse_fixed(&format_fixed(i64::MAX)), Some(i64::MAX));
        assert_eq!(parse_fixed("junk"), None);
    }

    #[test]
    fn a_tick_survives_the_trip_through_redis_fields() {
        for kind in [KIND_QUOTE, KIND_TRADE] {
            let t = Tick {
                seq: 9,
                exchange_ts_ns: 5,
                recv_wall_ns: 6,
                px: 7,
                qty: 8,
                ask_px: if kind == KIND_QUOTE { 10 } else { 0 },
                ask_qty: if kind == KIND_QUOTE { 11 } else { 0 },
                side: if kind == KIND_TRADE { SIDE_SELL } else { 0 },
                instrument: 3,
                kind,
                flags: FLAG_FROM_CACHE,
                ..Default::default()
            };
            let map = fields(&t).into_iter().map(|(k, v)| (k.to_string(), v)).collect();
            assert_eq!(from_fields(3, kind, &map), Some(t));
        }
        assert_eq!(from_fields(3, KIND_QUOTE, &HashMap::new()), None);
    }
}
