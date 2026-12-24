//! Raw bindings to cpp/engine.h. Written by hand (the interface is small): change both together.

use std::ffi::{c_char, c_int};

#[repr(C)]
pub struct MdEngine {
    _opaque: [u8; 0],
}

/// One normalized market data event, exactly as the C++ engine writes it. See `md_tick` in engine.h
/// for what each field means. Prices and quantities are scaled by [`crate::SCALE`].
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tick {
    pub seq: u64,
    pub exchange_ts_ns: i64,
    pub recv_wall_ns: i64,
    pub recv_mono_ns: u64,
    pub norm_start_ns: u64,
    pub norm_end_ns: u64,
    pub px: i64,
    pub qty: i64,
    pub ask_px: i64,
    pub ask_qty: i64,
    pub instrument: u32,
    pub kind: u8,
    pub side: u8,
    pub flags: u16,
    pub missed: u32,
    pub reserved: u32,
}

pub const TICK_WORDS: usize = 12;
const _: () = assert!(std::mem::size_of::<Tick>() == TICK_WORDS * 8 && std::mem::align_of::<Tick>() == 8);

impl Tick {
    pub fn to_words(self) -> [u64; TICK_WORDS] {
        // SAFETY: same size (checked above), no padding, and any bytes are a valid u64.
        unsafe { std::mem::transmute(self) }
    }
    pub fn from_words(words: [u64; TICK_WORDS]) -> Self {
        // SAFETY: same size, and every field is a plain integer, so any bytes are a valid Tick.
        unsafe { std::mem::transmute(words) }
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FeedStats {
    pub frames: u64,
    pub ticks: u64,
    pub ignored: u64,
    pub parse_errors: u64,
    pub unknown_symbol: u64,
    pub stale: u64,
    pub gaps: u64,
    pub missed: u64,
    pub queue_depth: u64,
}

pub const BOOK_TOP: usize = 20;
pub const BOOK_OK: c_int = 0;
pub const BOOK_OLD: c_int = 1;
pub const BOOK_NOT_LOADED: c_int = 2;
pub const BOOK_GAP: c_int = 3;
pub const BOOK_CROSSED: c_int = 5;
pub const BOOK_OUT_OF_RANGE: c_int = 6;

#[repr(C)]
pub struct MdBook {
    _opaque: [u8; 0],
}

/// One price level, scaled by [`crate::SCALE`].
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Level {
    pub px: i64,
    pub qty: i64,
}

/// The best levels of a book. See `md_book_top` in engine.h.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BookTop {
    pub update_id: u64,
    pub exchange_ts_ns: i64,
    bids: [Level; BOOK_TOP],
    asks: [Level; BOOK_TOP],
    bid_count: u32,
    ask_count: u32,
}

impl BookTop {
    /// Best first.
    pub fn bids(&self) -> &[Level] {
        &self.bids[..self.bid_count as usize]
    }
    pub fn asks(&self) -> &[Level] {
        &self.asks[..self.ask_count as usize]
    }
}

pub const PUSH_OK: c_int = 0;
pub const PUSH_FULL: c_int = 1;

extern "C" {
    pub fn md_book_new() -> *mut MdBook;
    pub fn md_book_free(b: *mut MdBook);
    pub fn md_book_load(b: *mut MdBook, json: *const u8, len: usize, limit: usize) -> c_int;
    pub fn md_book_apply(b: *mut MdBook, json: *const u8, len: usize) -> c_int;
    pub fn md_book_get(b: *const MdBook, out: *mut BookTop) -> c_int;

    pub fn md_now_ns() -> u64;
    pub fn md_precise_sleep();
    pub fn md_engine_new(in_cap: usize, out_cap: usize, idle_sleep_us: u32, cpu: c_int) -> *mut MdEngine;
    pub fn md_engine_add_feed(e: *mut MdEngine, exchange: c_int) -> c_int;
    pub fn md_engine_add_instrument(
        e: *mut MdEngine,
        feed: c_int,
        native: *const c_char,
        len: usize,
        id: u32,
    ) -> c_int;
    pub fn md_engine_start(e: *mut MdEngine) -> c_int;
    pub fn md_feed_push(
        e: *mut MdEngine,
        feed: c_int,
        data: *const u8,
        len: usize,
        wall_ns: i64,
        mono_ns: u64,
    ) -> c_int;
    pub fn md_feed_resync(e: *mut MdEngine, feed: c_int) -> c_int;
    pub fn md_engine_pop(e: *mut MdEngine, out: *mut Tick, max: usize) -> usize;
    pub fn md_engine_stats(e: *const MdEngine, feed: c_int, out: *mut FeedStats) -> c_int;
    pub fn md_engine_free(e: *mut MdEngine);
}
