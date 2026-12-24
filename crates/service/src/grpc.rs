use std::pin::Pin;
use std::sync::Arc;

use engine::{now_ns, Level, Tick, BOOK_TOP, KIND_QUOTE, SIDE_BUY, SIDE_SELL};
use futures_util::{stream, Stream, StreamExt};
use prometheus::Histogram;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

use crate::books::{BookState, Books};
use crate::hub::{Hub, SubscribeError, Subscription};
use crate::instruments::{Instrument, Instruments};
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
    pub books: Books,
    /// Limits the number of open book streams.
    pub book_streams: Arc<Semaphore>,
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

fn book_to_proto(state: &BookState, ins: &Instrument, depth: usize) -> proto::OrderBook {
    let top = state.top.unwrap_or_default();
    let levels = |side: &[Level]| {
        let best = side.iter().take(depth);
        best.map(|l| proto::BookLevel {
            price_e8: l.px,
            quantity_e8: l.qty,
        })
        .collect()
    };
    proto::OrderBook {
        exchange: ins.exchange as i32,
        symbol: ins.symbol.clone(),
        synced: state.top.is_some(),
        update_id: top.update_id,
        exchange_time_ns: top.exchange_ts_ns,
        receive_time_ns: state.recv_wall_ns,
        bids: levels(top.bids()),
        asks: levels(top.asks()),
    }
}

type BookStream = Pin<Box<dyn Stream<Item = Result<proto::OrderBook, Status>> + Send>>;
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

    type SubscribeBookStream = BookStream;

    async fn subscribe_book(
        &self,
        req: Request<proto::SubscribeBookRequest>,
    ) -> Result<Response<Self::SubscribeBookStream>, Status> {
        let req = req.into_inner();
        let ids = self
            .instruments
            .select(req.filter.as_ref())
            .map_err(Status::invalid_argument)?;
        let depth = match req.depth as usize {
            0 => BOOK_TOP,
            d if d <= BOOK_TOP => d,
            _ => return Err(Status::invalid_argument(format!("depth: at most {BOOK_TOP}"))),
        };
        let permit = self.book_streams.clone().try_acquire_owned();
        let permit = permit.map_err(|_| Status::resource_exhausted("too many subscribers"))?;

        let mut streams = Vec::new();
        for id in ids {
            let Some(mut state) = self.books.watch(id) else {
                continue;
            };
            state.mark_changed(); // the current book comes first
            let instruments = self.instruments.clone();
            streams.push(Box::pin(stream::unfold(state, move |mut state| {
                let instruments = instruments.clone();
                async move {
                    state.changed().await.ok()?; // an error means that the server shuts down
                    let book = state.borrow_and_update().clone();
                    let message = book_to_proto(&book, instruments.get(id), depth);
                    Some((Ok(message), state))
                }
            })));
        }
        if streams.is_empty() {
            return Err(Status::invalid_argument("these instruments have no order book"));
        }
        let all = stream::select_all(streams).map(move |message| {
            let _held = &permit; // returned when the client leaves and the stream is dropped
            message
        });
        Ok(Response::new(Box::pin(all)))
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
