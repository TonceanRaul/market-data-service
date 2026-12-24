// C ABI between the C++ engine and Rust. Mirrored by hand in ../src/ffi.rs: change both together.
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

enum { MD_EXCHANGE_BINANCE = 1, MD_EXCHANGE_COINBASE = 2 };
enum { MD_KIND_QUOTE = 1, MD_KIND_TRADE = 2 };
enum { MD_SIDE_NONE = 0, MD_SIDE_BUY = 1, MD_SIDE_SELL = 2 };  // aggressor (taker) side
enum { MD_PUSH_OK = 0, MD_PUSH_FULL = 1, MD_PUSH_OVERSIZE = 2 };

// One normalized market data event. Prices and quantities are integers scaled by 1e8.
// 96 bytes with no padding, so Rust can treat it as twelve 64-bit words.
typedef struct md_tick {
    uint64_t seq;            // exchange sequence (book update id, or trade id)
    int64_t exchange_ts_ns;  // Unix time at the exchange; 0 = the message carries none
    int64_t recv_wall_ns;    // Unix time when the frame left the socket
    uint64_t recv_mono_ns;   // md_now_ns() at the same moment
    uint64_t norm_start_ns;  // md_now_ns() when the engine picked the frame up
    uint64_t norm_end_ns;    // md_now_ns() when the tick was complete
    int64_t px;              // trade price, or best bid price
    int64_t qty;             // trade quantity, or best bid quantity
    int64_t ask_px;          // quotes only
    int64_t ask_qty;         // quotes only
    uint32_t instrument;
    uint8_t kind;
    uint8_t side;            // trades only
    uint16_t flags;          // unused by the engine
    uint32_t missed;         // trades lost right before this one (gap in trade ids)
    uint32_t reserved;
} md_tick;

typedef struct md_feed_stats {
    uint64_t frames;          // frames taken from the input ring
    uint64_t ticks;           // ticks produced
    uint64_t ignored;         // valid messages that carry no tick (acks, heartbeats)
    uint64_t parse_errors;    // malformed or unrepresentable messages
    uint64_t unknown_symbol;
    uint64_t stale;           // duplicates and out-of-order messages, dropped
    uint64_t gaps;            // jumps in trade ids
    uint64_t missed;          // trades lost in those jumps
    uint64_t queue_depth;     // frames waiting now
} md_feed_stats;

typedef struct md_engine md_engine;

// Monotonic clock used for all internal latency stamps.
uint64_t md_now_ns(void);

// Call on a thread that polls with short sleeps: turns off Linux' timer slack, which would otherwise
// add about 50 us to every sleep. No effect elsewhere.
void md_precise_sleep(void);

// Capacities are powers of two. idle_sleep_us: how long the idle thread sleeps before it looks again;
// 0 = never sleep (lowest latency, burns a core).
// cpu >= 0 pins the engine thread to that core (Linux). Returns NULL on failure.
md_engine* md_engine_new(size_t in_capacity, size_t out_capacity, uint32_t idle_sleep_us, int cpu);

// Setup, before md_engine_start. add_feed returns the feed index; both return < 0 on error.
int md_engine_add_feed(md_engine*, int exchange);
int md_engine_add_instrument(md_engine*, int feed, const char* native, size_t len, uint32_t id);
int md_engine_start(md_engine*);

// Producer side: one caller at a time per feed. Never blocks.
int md_feed_push(md_engine*, int feed, const uint8_t* data, size_t len, int64_t wall_ns, uint64_t mono_ns);
// Tells the engine a new connection starts here, so a sequence that went backwards is accepted.
int md_feed_resync(md_engine*, int feed);

// Consumer side: one caller at a time. Returns the number of ticks copied to out.
size_t md_engine_pop(md_engine*, md_tick* out, size_t max);

// Any thread.
int md_engine_stats(const md_engine*, int feed, md_feed_stats* out);

// Stops the thread and frees everything. No other call may be running.
void md_engine_free(md_engine*);

// ---------- Order book (independent of the engine thread; one caller at a time per book) ----------

enum { MD_BOOK_TOP = 20 };  // levels per side that md_book_get returns
enum {
    MD_BOOK_OK = 0,
    MD_BOOK_OLD = 1,           // the change is already part of the snapshot: nothing to do
    MD_BOOK_NOT_LOADED = 2,    // no valid book: load a snapshot first
    // All of these leave the book invalid, so that it is never used while wrong:
    MD_BOOK_GAP = 3,           // at least one change is missing
    MD_BOOK_MALFORMED = 4,
    MD_BOOK_CROSSED = 5,       // the best bid is not below the best ask
    MD_BOOK_OUT_OF_RANGE = 6,  // the price moved beyond the levels in the snapshot
};

typedef struct md_level {
    int64_t px;
    int64_t qty;
} md_level;

typedef struct md_book_top {
    uint64_t update_id;      // of the last change in the book
    int64_t exchange_ts_ns;  // when the exchange sent it; 0 right after a snapshot
    md_level bids[MD_BOOK_TOP];  // best first
    md_level asks[MD_BOOK_TOP];
    uint32_t bid_count;
    uint32_t ask_count;
} md_book_top;

typedef struct md_book md_book;

md_book* md_book_new(void);  // NULL on failure
void md_book_free(md_book*);
// A Binance `depth` snapshot, requested with this `limit` of levels per side.
int md_book_load(md_book*, const uint8_t* json, size_t len, size_t limit);
// A Binance `depthUpdate` message.
int md_book_apply(md_book*, const uint8_t* json, size_t len);
// MD_BOOK_OK or MD_BOOK_NOT_LOADED (then `out` is empty).
int md_book_get(const md_book*, md_book_top* out);

#ifdef __cplusplus
}
#endif
