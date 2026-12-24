//! Full order books of the Binance instruments, off the hot path.
//!
//! Each instrument has its own connection and its own task. To get a correct book:
//!
//! 1. Open the stream of numbered changes, and keep what arrives.
//! 2. Request a snapshot, load it, and apply the kept changes that are newer.
//! 3. Apply every further change. Each one must continue exactly where the previous one ended.
//!
//! There is one answer to everything that can go wrong (a missing number, a lost connection, a book that
//! makes no sense): publish "not synced" and start again from step 1.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use engine::{now_ns, Book, BookError, BookTop, Exchange};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{info, warn};

use crate::config::Config;
use crate::feeds::{wall_ns, Backoff, CONNECT_TIMEOUT};
use crate::instruments::Instruments;
use crate::metrics::Metrics;

/// Levels per side in a snapshot: the most that Binance gives.
const SNAPSHOT_LEVELS: usize = 5000;
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(10);
/// Changes kept while waiting for the snapshot. There are 10 per second, so this is never reached
/// before the timeout; it only bounds the memory.
const MAX_PENDING: usize = 1000;

/// What clients see: always complete, never a difference.
#[derive(Debug, Clone, Default)]
pub struct BookState {
    /// `None` while there is no correct book.
    pub top: Option<BookTop>,
    pub recv_wall_ns: i64,
}

/// The newest state of every book. A slow reader skips versions instead of building a queue.
#[derive(Clone, Default)]
pub struct Books(Vec<(u32, watch::Receiver<Arc<BookState>>)>);

impl Books {
    pub fn iter(&self) -> impl Iterator<Item = (u32, Arc<BookState>)> + '_ {
        self.0.iter().map(|(id, rx)| (*id, rx.borrow().clone()))
    }
    pub fn watch(&self, instrument: u32) -> Option<watch::Receiver<Arc<BookState>>> {
        let (_, rx) = self.0.iter().find(|(id, _)| *id == instrument)?;
        Some(rx.clone())
    }
}

/// Starts one task per Binance instrument.
pub fn start(
    cfg: &Config,
    instruments: &Instruments,
    metrics: &Arc<Metrics>,
    tasks: &TaskTracker,
    stop: &CancellationToken,
) -> Books {
    if cfg.binance_api_url.is_empty() {
        return Books::default();
    }
    let of_binance = instruments
        .iter()
        .filter(|(_, i)| i.exchange == Exchange::Binance);
    let books = of_binance.map(|(id, ins)| {
        let (publish, state) = watch::channel(Arc::default());
        let base = cfg.binance_url.trim_end_matches('/');
        metrics.create_book_series(&ins.symbol);
        let task = BookTask {
            stream_url: format!("{base}/ws/{}@depth@100ms", ins.native.to_ascii_lowercase()),
            api_url: cfg.binance_api_url.clone(),
            native: ins.native.clone(),
            symbol: ins.symbol.clone(),
            idle_timeout: Duration::from_secs(cfg.feed_idle_secs),
            publish,
            metrics: metrics.clone(),
        };
        tasks.spawn(task.run(stop.clone()));
        (id, state)
    });
    Books(books.collect())
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct BookTask {
    stream_url: String,
    api_url: String,
    native: String,
    symbol: String,
    idle_timeout: Duration,
    publish: watch::Sender<Arc<BookState>>,
    metrics: Arc<Metrics>,
}

/// One message with the times of its arrival.
struct Change {
    json: Utf8Bytes,
    mono_ns: u64,
    wall_ns: i64,
}

impl BookTask {
    async fn run(self, stop: CancellationToken) {
        // Not faster than once per second: a snapshot is an expensive request, and Binance limits them.
        let mut backoff = Backoff::new(Duration::from_secs(1));
        loop {
            let started = Instant::now();
            let result = tokio::select! {
                _ = stop.cancelled() => return,
                r = self.session() => r,
            };
            self.publish.send_replace(Arc::default());
            self.metrics.book_synced.with_label_values(&[&self.symbol]).set(0);
            let delay = backoff.delay(started.elapsed());
            if let Err(e) = result {
                let reason = e.downcast_ref::<BookError>().map_or("connection", |e| e.name());
                self.metrics
                    .book_resyncs
                    .with_label_values(&[self.symbol.as_str(), reason])
                    .inc();
                warn!(symbol = self.symbol, error = %format!("{e:#}"), retry_ms = delay.as_millis() as u64, "order book lost");
            }
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }

    /// From connecting until something goes wrong.
    async fn session(&self) -> Result<()> {
        let mut changes = connect(&self.stream_url).await?;
        // The first change comes before the request, so the snapshot cannot be older than the stream.
        let mut pending = vec![self.next(&mut changes).await?];
        let snapshot = timeout(SNAPSHOT_TIMEOUT, self.snapshot());
        tokio::pin!(snapshot);
        let snapshot = loop {
            tokio::select! {
                s = &mut snapshot => break s.context("snapshot timed out")??,
                c = self.next(&mut changes) => pending.push(c?),
            }
            if pending.len() > MAX_PENDING {
                bail!("too many changes before the snapshot");
            }
        };

        let mut book = Book::new();
        // Parsing 300 KB takes a millisecond or more: tell tokio, so that the feeds move to another thread.
        tokio::task::block_in_place(|| book.load(snapshot.as_str(), SNAPSHOT_LEVELS))?;
        drop(snapshot);
        for change in pending {
            book.apply(change.json.as_str())?;
        }
        self.publish(&book, wall_ns());
        self.metrics.book_synced.with_label_values(&[&self.symbol]).set(1);
        info!(symbol = self.symbol, "order book synced");

        let (updates, latency) = (
            self.metrics.book_updates.with_label_values(&[&self.symbol]),
            &self.metrics.book_latency,
        );
        loop {
            let change = self.next(&mut changes).await?;
            if book.apply(change.json.as_str())? {
                self.publish(&book, change.wall_ns);
                latency.observe(now_ns().saturating_sub(change.mono_ns) as f64 * 1e-9);
                updates.inc();
            }
        }
    }

    fn publish(&self, book: &Book, recv_wall_ns: i64) {
        self.publish.send_replace(Arc::new(BookState {
            top: book.top(),
            recv_wall_ns,
        }));
    }

    async fn next(&self, ws: &mut Socket) -> Result<Change> {
        let json = timeout(self.idle_timeout, next_text(ws))
            .await
            .with_context(|| format!("no data for {:?}", self.idle_timeout))??;
        Ok(Change {
            json,
            mono_ns: now_ns(),
            wall_ns: wall_ns(),
        })
    }

    async fn snapshot(&self) -> Result<Utf8Bytes> {
        let mut api = connect(&self.api_url).await?;
        let request = serde_json::json!({
            "id": 1, "method": "depth", "params": { "symbol": self.native, "limit": SNAPSHOT_LEVELS },
        });
        api.send(Message::text(request.to_string())).await?;
        let reply = next_text(&mut api).await?;
        if reply.contains(r#""error":{"#) {
            bail!("the exchange refused the snapshot: {}", reply.as_str());
        }
        Ok(reply)
    }
}

async fn connect(url: &str) -> Result<Socket> {
    let connecting = tokio_tungstenite::connect_async_with_config(url, None, true);
    let (ws, _) = timeout(CONNECT_TIMEOUT, connecting)
        .await
        .context("connect timed out")?
        .context("connect")?;
    Ok(ws)
}

/// The next text message. Safe to cancel: nothing is lost.
async fn next_text(ws: &mut Socket) -> Result<Utf8Bytes> {
    loop {
        match ws
            .next()
            .await
            .context("closed by the exchange")?
            .context("read")?
        {
            Message::Text(text) => return Ok(text),
            Message::Close(frame) => bail!("closed by the exchange: {frame:?}"),
            _ => {} // pings are answered by the library
        }
    }
}
