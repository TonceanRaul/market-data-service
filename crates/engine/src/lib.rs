//! Safe Rust API over the C++ engine.
//!
//! The C++ rings allow exactly one producer and one consumer. The types enforce that at compile time:
//! [`FeedProducer`] and [`TickConsumer`] cannot be cloned, and their methods take `&mut self`. The
//! engine stops and is freed when the last handle is dropped.

mod book;
mod ffi;

use std::ffi::{c_char, c_int};
use std::sync::Arc;

pub use book::{Book, BookError, BookTop, Level, BOOK_TOP};
pub use ffi::{FeedStats, Tick, TICK_WORDS};

/// Prices and quantities are integers in units of 1/SCALE.
pub const SCALE: i64 = 100_000_000;
pub const KIND_QUOTE: u8 = 1;
pub const KIND_TRADE: u8 = 2;
pub const SIDE_BUY: u8 = 1;
pub const SIDE_SELL: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Exchange {
    Binance = 1,
    Coinbase = 2,
}

/// The engine's monotonic clock, in nanoseconds.
pub fn now_ns() -> u64 {
    // SAFETY: no arguments, no state.
    unsafe { ffi::md_now_ns() }
}

/// Makes short sleeps of the calling thread accurate (Linux: no timer slack).
pub fn precise_sleep() {
    // SAFETY: only changes a scheduling attribute of this thread.
    unsafe { ffi::md_precise_sleep() }
}

#[derive(Debug, Clone, Copy)]
pub struct EngineConfig {
    /// Frames buffered per feed (power of two; 2 KiB each).
    pub input_capacity: usize,
    /// Ticks buffered towards the consumer (power of two).
    pub output_capacity: usize,
    /// How long the idle thread sleeps before it looks for work again, in microseconds.
    /// 0 = never sleep: lowest latency, but the thread uses a whole core.
    pub idle_sleep_us: u32,
    /// Pin the engine thread to this core (Linux only).
    pub cpu: Option<u16>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            input_capacity: 4096,
            output_capacity: 16384,
            idle_sleep_us: 10,
            cpu: None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct EngineError(&'static str);
impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "engine: {}", self.0)
    }
}
impl std::error::Error for EngineError {}

struct Handle(*mut ffi::MdEngine);
// SAFETY: after start, the C++ side allows push/resync (one thread per feed), pop (one thread) and
// stats (any thread) concurrently. The wrapper types below guarantee "one thread" each.
unsafe impl Send for Handle {}
unsafe impl Sync for Handle {}
impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: the last Arc is gone, so nothing else can be using the engine.
        unsafe { ffi::md_engine_free(self.0) }
    }
}

/// Feeds and instruments are added before [`EngineBuilder::start`]; after that they are fixed.
pub struct EngineBuilder {
    handle: Handle,
    feeds: c_int,
}

impl EngineBuilder {
    pub fn new(cfg: EngineConfig) -> Result<Self, EngineError> {
        let cpu = cfg.cpu.map_or(-1, c_int::from);
        // SAFETY: plain values; a null result is handled.
        let e =
            unsafe { ffi::md_engine_new(cfg.input_capacity, cfg.output_capacity, cfg.idle_sleep_us, cpu) };
        if e.is_null() {
            return Err(EngineError("could not create (capacities must be powers of two)"));
        }
        Ok(Self {
            handle: Handle(e),
            feeds: 0,
        })
    }

    /// Adds a feed and its instruments, as (exchange-native symbol, instrument id). Returns its index.
    pub fn add_feed(
        &mut self,
        exchange: Exchange,
        instruments: &[(&str, u32)],
    ) -> Result<usize, EngineError> {
        // SAFETY: the engine is not started and this is the only reference to it.
        let feed = unsafe { ffi::md_engine_add_feed(self.handle.0, exchange as c_int) };
        if feed < 0 {
            return Err(EngineError("could not add the feed"));
        }
        for (native, id) in instruments {
            // SAFETY: pointer and length describe `native`; the engine copies it.
            let rc = unsafe {
                let ptr = native.as_ptr().cast::<c_char>();
                ffi::md_engine_add_instrument(self.handle.0, feed, ptr, native.len(), *id)
            };
            if rc != 0 {
                return Err(EngineError("could not add an instrument (duplicate symbol?)"));
            }
        }
        self.feeds = feed + 1;
        Ok(feed as usize)
    }

    /// Starts the engine thread. Returns one producer per feed, in the order they were added.
    pub fn start(self) -> Result<(Vec<FeedProducer>, TickConsumer, EngineStats), EngineError> {
        // SAFETY: called once, since it consumes self.
        if unsafe { ffi::md_engine_start(self.handle.0) } != 0 {
            return Err(EngineError("could not start the thread"));
        }
        let engine = Arc::new(self.handle);
        let producers = (0..self.feeds)
            .map(|feed| FeedProducer {
                engine: engine.clone(),
                feed,
            })
            .collect();
        Ok((
            producers,
            TickConsumer {
                engine: engine.clone(),
            },
            EngineStats { engine },
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushError {
    /// The engine is behind and the ring is full.
    Full,
    /// Larger than a ring slot (about 2 KiB).
    Oversize,
}

/// Writes raw frames of one feed. Never blocks.
pub struct FeedProducer {
    engine: Arc<Handle>,
    feed: c_int,
}

impl FeedProducer {
    pub fn push(&mut self, frame: &[u8], wall_ns: i64, mono_ns: u64) -> Result<(), PushError> {
        // SAFETY: &mut self on a non-Clone type means one producer; the engine copies the bytes.
        let rc = unsafe {
            ffi::md_feed_push(
                self.engine.0,
                self.feed,
                frame.as_ptr(),
                frame.len(),
                wall_ns,
                mono_ns,
            )
        };
        match rc {
            ffi::PUSH_OK => Ok(()),
            ffi::PUSH_FULL => Err(PushError::Full),
            _ => Err(PushError::Oversize),
        }
    }

    /// Marks the start of a new connection: a sequence number that went backwards is then accepted.
    pub fn resync(&mut self) -> Result<(), PushError> {
        // SAFETY: as in push.
        match unsafe { ffi::md_feed_resync(self.engine.0, self.feed) } {
            ffi::PUSH_OK => Ok(()),
            _ => Err(PushError::Full),
        }
    }
}

/// Reads normalized ticks.
pub struct TickConsumer {
    engine: Arc<Handle>,
}

impl TickConsumer {
    /// Copies up to `out.len()` ticks and returns how many. Never blocks.
    pub fn pop(&mut self, out: &mut [Tick]) -> usize {
        // SAFETY: &mut self on a non-Clone type means one consumer; out is valid for its length.
        unsafe { ffi::md_engine_pop(self.engine.0, out.as_mut_ptr(), out.len()) }
    }
}

#[derive(Clone)]
pub struct EngineStats {
    engine: Arc<Handle>,
}

impl EngineStats {
    /// Counters since start. `None` if there is no such feed.
    pub fn feed(&self, feed: usize) -> Option<FeedStats> {
        let mut s = FeedStats::default();
        let feed = c_int::try_from(feed).ok()?;
        // SAFETY: the counters are atomics; s is a valid out-pointer.
        (unsafe { ffi::md_engine_stats(self.engine.0, feed, &mut s) } == 0).then_some(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_become_ticks_through_the_ffi() {
        let mut b = EngineBuilder::new(EngineConfig::default()).unwrap();
        b.add_feed(Exchange::Binance, &[("BTCUSDT", 7)]).unwrap();
        let (mut feeds, mut ticks, stats) = b.start().unwrap();
        let msg = r#"{"stream":"btcusdt@bookTicker","data":{"u":5,"s":"BTCUSDT","b":"1.5","B":"2","a":"1.6","A":"3"}}"#;
        feeds[0].push(msg.as_bytes(), 123, now_ns()).unwrap();

        let mut buf = [Tick::default(); 4];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while ticks.pop(&mut buf) == 0 {
            assert!(std::time::Instant::now() < deadline, "no tick arrived");
            std::thread::yield_now();
        }
        let t = buf[0];
        // Every field lands where it should: this catches a layout mismatch with engine.h.
        assert_eq!(
            (t.seq, t.instrument, t.kind, t.side, t.missed),
            (5, 7, KIND_QUOTE, 0, 0)
        );
        assert_eq!(
            (t.px, t.qty, t.ask_px, t.ask_qty),
            (150_000_000, 2 * SCALE, 160_000_000, 3 * SCALE)
        );
        assert_eq!((t.recv_wall_ns, t.exchange_ts_ns), (123, 0));
        assert!(t.recv_mono_ns <= t.norm_start_ns && t.norm_start_ns <= t.norm_end_ns);
        assert_eq!(Tick::from_words(t.to_words()), t);
        assert_eq!(stats.feed(0).unwrap().frames, 1);
        assert_eq!(stats.feed(1), None);
        assert_eq!(feeds[0].push(&[b'x'; 4096], 0, 0), Err(PushError::Oversize));
    }

    #[test]
    fn bad_configuration_is_an_error() {
        assert!(EngineBuilder::new(EngineConfig {
            input_capacity: 1000,
            ..Default::default()
        })
        .is_err());
        let mut b = EngineBuilder::new(EngineConfig::default()).unwrap();
        assert!(b.add_feed(Exchange::Binance, &[("A", 0), ("A", 1)]).is_err());
    }
}
