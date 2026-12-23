//! The latest quote and trade of every instrument, in one seqlock per value.
//!
//! The writer (dispatcher thread) never waits: it bumps a version to odd, writes, and bumps it to
//! even. A reader that sees the version change while it copies simply retries. The payload words are
//! relaxed atomics rather than plain memory, so a torn read is a retry and never undefined behaviour.

use std::sync::atomic::{fence, AtomicU64, Ordering::*};
use std::sync::Arc;

use engine::{Tick, KIND_TRADE, TICK_WORDS};

#[derive(Default)]
#[repr(align(128))] // one value per cache-line pair: readers of one don't slow down writes to another
struct Cell {
    version: AtomicU64,
    words: [AtomicU64; TICK_WORDS],
}

impl Cell {
    fn store(&self, tick: Tick) {
        let v = self.version.load(Relaxed);
        self.version.store(v + 1, Relaxed);
        fence(Release); // the odd version is visible before any new word
        for (slot, word) in self.words.iter().zip(tick.to_words()) {
            slot.store(word, Relaxed);
        }
        self.version.store(v + 2, Release);
    }

    fn load(&self) -> Option<(u64, Tick)> {
        loop {
            let before = self.version.load(Acquire);
            if before == 0 {
                return None;
            }
            if before.is_multiple_of(2) {
                let words = std::array::from_fn(|i| self.words[i].load(Relaxed));
                fence(Acquire); // the words are read before the version is checked again
                if self.version.load(Relaxed) == before {
                    return Some((before, Tick::from_words(words)));
                }
            }
            std::hint::spin_loop();
        }
    }
}

pub const SLOTS_PER_INSTRUMENT: usize = 2;

pub fn new(instruments: usize) -> (LatestWriter, LatestReader) {
    let cells: Arc<[Cell]> = (0..instruments * SLOTS_PER_INSTRUMENT)
        .map(|_| Cell::default())
        .collect();
    (LatestWriter(cells.clone()), LatestReader(cells))
}

/// The single writer: not `Clone`, and storing needs `&mut`.
pub struct LatestWriter(Arc<[Cell]>);

impl LatestWriter {
    pub fn store(&mut self, tick: Tick) {
        let slot = tick.instrument as usize * SLOTS_PER_INSTRUMENT + usize::from(tick.kind == KIND_TRADE);
        self.0[slot].store(tick);
    }
}

#[derive(Clone)]
pub struct LatestReader(Arc<[Cell]>);

impl LatestReader {
    /// Number of slots; instrument `i` has its quote in slot `2i` and its trade in slot `2i + 1`.
    pub fn slots(&self) -> usize {
        self.0.len()
    }
    /// The value in a slot and its version, which changes with every store.
    pub fn slot(&self, slot: usize) -> Option<(u64, Tick)> {
        self.0[slot].load()
    }
    /// The latest quote, then the latest trade; whichever exist.
    pub fn instrument(&self, id: u32) -> impl Iterator<Item = Tick> + '_ {
        let first = id as usize * SLOTS_PER_INSTRUMENT;
        (first..first + SLOTS_PER_INSTRUMENT)
            .filter_map(|s| self.slot(s))
            .map(|(_, t)| t)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine::KIND_QUOTE;

    #[test]
    fn readers_never_see_a_torn_tick() {
        let (mut w, r) = new(1);
        assert!(r.instrument(0).next().is_none());
        const N: u64 = 300_000;
        std::thread::scope(|s| {
            for _ in 0..3 {
                let r = r.clone();
                s.spawn(move || {
                    let mut last = 0;
                    while last < N {
                        let Some((_, t)) = r.slot(0) else { continue };
                        assert_eq!(
                            (t.px as u64, t.ask_qty as u64, t.norm_end_ns),
                            (t.seq, t.seq, t.seq)
                        );
                        assert!(t.seq >= last, "went back in time");
                        last = t.seq;
                    }
                });
            }
            for i in 1..=N {
                let v = i as i64;
                w.store(Tick {
                    seq: i,
                    px: v,
                    ask_qty: v,
                    norm_end_ns: i,
                    kind: KIND_QUOTE,
                    ..Default::default()
                });
            }
        });
    }
}
