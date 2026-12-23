use std::pin::Pin;
use std::sync::Arc;

use engine::{now_ns, Tick, KIND_QUOTE, SIDE_BUY, SIDE_SELL};
use futures_util::{stream, Stream};
use prometheus::Histogram;
use tonic::{Request, Response, Status};

use crate::hub::{Hub, SubscribeError, Subscription};
use crate::instruments::Instruments;
use crate::latest::LatestReader;
use crate::metrics::Metrics;
use crate::proto::{self, market_data_server::MarketData, tick::Body};
use crate::redis_state::FLAG_FROM_CACHE;

/// Most ticks sent in one message. A client that keeps up normally gets one tick per message.
const MAX_BATCH: usize = 256;

pub struct MarketDataService {
    pub instruments: Arc<Instruments>,
    pub latest: LatestReader,
    pub hub: Arc<Hub>,
    pub metrics: Arc<Metrics>,
}

pub fn to_proto(t: &Tick, instruments: &Instruments) -> proto::Tick {
    let ins = instruments.get(t.instrument);
    let body = if t.kind == KIND_QUOTE {
        Body::Quote(proto::Quote {
            bid_price_e8: t.px,
            bid_quantity_e8: t.qty,
            ask_price_e8: t.ask_px,
            ask_quantity_e8: t.ask_qty,
        })
    } else {
        let aggressor = match t.side {
            SIDE_BUY => proto::Side::Buy,
            SIDE_SELL => proto::Side::Sell,
            _ => proto::Side::Unspecified,
        };
        Body::Trade(proto::Trade {
            price_e8: t.px,
            quantity_e8: t.qty,
            aggressor: aggressor.into(),
        })
    };
    proto::Tick {
        exchange: ins.exchange as i32,
        symbol: ins.symbol.clone(),
        sequence: t.seq,
        exchange_time_ns: t.exchange_ts_ns,
        receive_time_ns: t.recv_wall_ns,
        missed_before: t.missed,
        from_cache: t.flags & FLAG_FROM_CACHE != 0,
        body: Some(body),
    }
}

type BatchStream = Pin<Box<dyn Stream<Item = Result<proto::TickBatch, Status>> + Send>>;

#[tonic::async_trait]
impl MarketData for MarketDataService {
    async fn list_instruments(
        &self,
        _: Request<proto::ListInstrumentsRequest>,
    ) -> Result<Response<proto::ListInstrumentsResponse>, Status> {
        let instruments = self
            .instruments
            .iter()
            .map(|(_, i)| proto::Instrument {
                exchange: i.exchange as i32,
                symbol: i.symbol.clone(),
            })
            .collect();
        Ok(Response::new(proto::ListInstrumentsResponse { instruments }))
    }

    async fn get_snapshot(
        &self,
        req: Request<proto::GetSnapshotRequest>,
    ) -> Result<Response<proto::GetSnapshotResponse>, Status> {
        let ids = self
            .instruments
            .select(req.get_ref().filter.as_ref())
            .map_err(Status::invalid_argument)?;
        let ticks = ids
            .iter()
            .flat_map(|id| self.latest.instrument(*id))
            .map(|t| to_proto(&t, &self.instruments))
            .collect();
        Ok(Response::new(proto::GetSnapshotResponse { ticks }))
    }

    type SubscribeStream = BatchStream;

    async fn subscribe(
        &self,
        req: Request<proto::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let req = req.into_inner();
        let ids = self
            .instruments
            .select(req.filter.as_ref())
            .map_err(Status::invalid_argument)?;
        let mut kinds = 0u8;
        for k in &req.kinds {
            match proto::TickKind::try_from(*k) {
                Ok(proto::TickKind::Unspecified) | Err(_) => {
                    return Err(Status::invalid_argument("unknown tick kind"));
                }
                Ok(k) => kinds |= 1 << (k as u8),
            }
        }
        if kinds == 0 {
            kinds = u8::MAX;
        }

        // Subscribe first, then read the snapshot: a tick in between arrives twice rather than never,
        // and the copy is filtered out below.
        let sub = self.hub.subscribe(&ids, kinds).map_err(|e| match e {
            SubscribeError::TooMany => Status::resource_exhausted("too many subscribers"),
            SubscribeError::ShuttingDown => Status::unavailable("shutting down"),
        })?;
        let mut snapshot = Vec::new();
        if req.snapshot_first {
            let all = ids.iter().flat_map(|id| self.latest.instrument(*id));
            snapshot.extend(all.filter(|t| kinds & (1 << t.kind) != 0));
        }
        let state = Streaming {
            sub,
            buf: Vec::with_capacity(MAX_BATCH),
            send_snapshot: !snapshot.is_empty(),
            snapshot,
            snapshot_at: now_ns(),
            instruments: self.instruments.clone(),
            delivery: self.metrics.delivery_latency.clone(),
        };
        let stream = stream::unfold(state, |mut s| async move {
            s.next().await.map(|batch| (Ok(batch), s))
        });
        Ok(Response::new(Box::pin(stream)))
    }
}

/// One client's stream.
struct Streaming {
    sub: Subscription,
    buf: Vec<Tick>,
    /// Sent first; then kept only while ticks that it already covers may still be queued.
    snapshot: Vec<Tick>,
    send_snapshot: bool,
    snapshot_at: u64,
    instruments: Arc<Instruments>,
    delivery: Histogram,
}

impl Streaming {
    /// `None` when the server shuts down.
    async fn next(&mut self) -> Option<proto::TickBatch> {
        if std::mem::take(&mut self.send_snapshot) {
            return Some(self.batch(&self.snapshot, 0));
        }
        loop {
            self.buf.clear();
            if self.sub.recv_many(&mut self.buf, MAX_BATCH).await == 0 {
                return None;
            }
            if !self.snapshot.is_empty() {
                let newest = self.buf.iter().map(|t| t.recv_mono_ns).max().unwrap_or(0);
                self.buf.retain(|t| !already_sent(&self.snapshot, t));
                if newest > self.snapshot_at {
                    self.snapshot = Vec::new();
                }
            }
            let dropped = self.sub.take_dropped();
            if self.buf.is_empty() && dropped == 0 {
                continue;
            }
            let now = now_ns();
            for t in &self.buf {
                self.delivery
                    .observe(now.saturating_sub(t.recv_mono_ns) as f64 * 1e-9);
            }
            return Some(self.batch(&self.buf, dropped));
        }
    }

    fn batch(&self, ticks: &[Tick], dropped: u64) -> proto::TickBatch {
        proto::TickBatch {
            ticks: ticks.iter().map(|t| to_proto(t, &self.instruments)).collect(),
            dropped,
        }
    }
}

/// True if the snapshot already contained this tick or a newer one of the same instrument and kind.
fn already_sent(snapshot: &[Tick], t: &Tick) -> bool {
    snapshot
        .iter()
        .any(|s| s.instrument == t.instrument && s.kind == t.kind && t.recv_mono_ns <= s.recv_mono_ns)
}
