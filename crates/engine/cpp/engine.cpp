// The engine thread: takes raw frames from one lock-free ring per feed, normalizes them, checks
// sequence numbers and writes ticks to one output ring.
//
//   feed 0 (Rust) --> ring --+
//                            +--> engine thread --> ring --> dispatcher (Rust)
//   feed 1 (Rust) --> ring --+
//
// Every ring has one producer and one consumer, so no step takes a lock. If the consumer falls
// behind, the engine waits on the output ring and the input rings fill up; there, md_feed_push
// refuses new frames. That is the only place where data can be lost, it is counted, and lost trades
// also show up as gaps in the trade ids.
#include "engine.h"

#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#include <sys/prctl.h>
#endif
#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#endif

#include "normalize.hpp"
#include "spsc_ring.hpp"

static_assert(sizeof(md_tick) == 96, "md_tick must have no padding (mirrored in ffi.rs)");
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

namespace {

constexpr std::size_t kFrameBytes = 2048 - 24;

struct Frame {
    std::uint64_t mono_ns;
    std::int64_t wall_ns;
    std::uint32_t len;
    std::uint32_t resync;  // 1: no data, a new connection starts here
    char data[kFrameBytes];
};
static_assert(sizeof(Frame) == 2048);

void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
    _mm_pause();
#elif defined(__aarch64__) && defined(__GNUC__)
    __asm__ __volatile__("yield");
#endif
}

// What to do while a ring is empty (or full). Spin briefly, then yield, then sleep for
// sleep_us at a time; 0 means spin forever.
class Idle {
public:
    explicit Idle(std::uint32_t sleep_us) noexcept : sleep_us_(sleep_us) {}
    void reset() noexcept { n_ = 0; }
    void wait() noexcept {
        if (sleep_us_ == 0 || n_ < 2000) {
            cpu_relax();
            ++n_;
        } else if (n_ < 2100) {
            std::this_thread::yield();
            ++n_;
        } else {
            std::this_thread::sleep_for(std::chrono::microseconds(sleep_us_));
        }
    }

private:
    const std::uint32_t sleep_us_;
    unsigned n_ = 0;
};

// Written only by the engine thread, read by the metrics thread: load + store is enough, and
// cheaper than an atomic add.
struct Counter {
    std::atomic<std::uint64_t> v{0};
    void add(std::uint64_t n = 1) noexcept {
        v.store(v.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
    }
    std::uint64_t get() const noexcept { return v.load(std::memory_order_relaxed); }
};

struct SeqState {
    std::uint64_t last = 0;
    bool seen = false;
    bool resync = false;
};

struct Instrument {
    std::uint32_t id;
    SeqState quote;
    SeqState trade;
};

// Lets the map be searched with a string_view, without building a std::string.
struct SvHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
};

struct Feed {
    Feed(int ex, std::size_t capacity) : exchange(ex), in(capacity) {}
    const int exchange;
    md::SpscRing<Frame> in;
    std::unordered_map<std::string, Instrument, SvHash, std::equal_to<>> instruments;
    alignas(md::kCacheLine) Counter frames;
    Counter ticks, ignored, parse_errors, unknown_symbol, stale, gaps, missed;
};

}  // namespace

struct md_engine {
    md_engine(std::size_t in_capacity, std::size_t out_capacity, std::uint32_t sleep_us, int cpu_)
        : in_cap(in_capacity), out(out_capacity), idle_sleep_us(sleep_us), cpu(cpu_) {
        md::SpscRing<char> check(in_capacity);  // throws now rather than in add_feed
    }
    ~md_engine() {
        stop.store(true, std::memory_order_relaxed);
        if (thread.joinable()) thread.join();
    }

    void run() noexcept {
        md_precise_sleep();
        pin();
        Idle idle(idle_sleep_us);
        while (!stop.load(std::memory_order_relaxed)) {
            bool worked = false;
            for (auto& feed : feeds) {
                // At most 64 frames per turn, so one busy feed cannot starve the others.
                for (int i = 0; i < 64; ++i) {
                    const Frame* frame = feed->in.front();
                    if (!frame) break;
                    handle(*feed, *frame);
                    feed->in.pop();
                    worked = true;
                }
            }
            if (worked) idle.reset();
            else idle.wait();
        }
    }

    void handle(Feed& feed, const Frame& frame) noexcept {
        if (frame.resync) {
            for (auto& [_, ins] : feed.instruments) ins.quote.resync = ins.trade.resync = true;
            return;
        }
        const std::uint64_t start = md_now_ns();
        feed.frames.add();

        md::ParseResult r;
        const std::string_view json(frame.data, frame.len);
        const md::Parsed parsed =
            feed.exchange == MD_EXCHANGE_BINANCE ? md::parse_binance(json, r) : md::parse_coinbase(json, r);
        if (parsed == md::Parsed::Ignored) return feed.ignored.add();
        if (parsed == md::Parsed::Error) return feed.parse_errors.add();

        const auto it = feed.instruments.find(r.symbol);
        if (it == feed.instruments.end()) return feed.unknown_symbol.add();
        Instrument& ins = it->second;
        md_tick& t = r.tick;
        if (!check_sequence(feed, t.kind == MD_KIND_TRADE ? ins.trade : ins.quote, t)) {
            return feed.stale.add();
        }

        t.instrument = ins.id;
        t.recv_mono_ns = frame.mono_ns;
        t.recv_wall_ns = frame.wall_ns;
        t.norm_start_ns = start;
        t.norm_end_ns = md_now_ns();

        Idle idle(idle_sleep_us);
        md_tick* slot;
        while (!(slot = out.claim())) {
            if (stop.load(std::memory_order_relaxed)) return;
            idle.wait();
        }
        *slot = t;
        out.publish();
        feed.ticks.add();
    }

    // False: a duplicate or out-of-order message. Trade ids are consecutive, so a jump means lost
    // trades. Book update ids only increase, so a jump there is normal.
    static bool check_sequence(Feed& feed, SeqState& s, md_tick& t) noexcept {
        const bool resync = s.resync;
        s.resync = false;
        if (s.seen && t.seq <= s.last) {
            if (!resync) return false;
            // First message of a new connection and the ids went back: the exchange restarted them.
        } else if (s.seen && t.kind == MD_KIND_TRADE && t.seq != s.last + 1) {
            const std::uint64_t lost = t.seq - s.last - 1;
            t.missed = lost > UINT32_MAX ? UINT32_MAX : static_cast<std::uint32_t>(lost);
            feed.gaps.add();
            feed.missed.add(lost);
        }
        s.last = t.seq;
        s.seen = true;
        return true;
    }

    void pin() noexcept {
#if defined(__linux__)
        pthread_setname_np(pthread_self(), "md-engine");
        if (cpu >= 0 && cpu < CPU_SETSIZE) {
            cpu_set_t set;
            CPU_ZERO(&set);
            CPU_SET(cpu, &set);
            // Best effort: a container may not be allowed on that core.
            (void)pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
        }
#endif
    }

    bool valid_feed(int i) const noexcept { return i >= 0 && static_cast<std::size_t>(i) < feeds.size(); }

    const std::size_t in_cap;
    std::vector<std::unique_ptr<Feed>> feeds;
    md::SpscRing<md_tick> out;
    const std::uint32_t idle_sleep_us;
    const int cpu;
    std::atomic<bool> stop{false};
    std::thread thread;
};

// C++ exceptions must not cross into Rust: everything that can throw is caught here.
extern "C" {

uint64_t md_now_ns(void) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                     std::chrono::steady_clock::now().time_since_epoch())
                                     .count());
}

void md_precise_sleep(void) {
#if defined(__linux__)
    (void)prctl(PR_SET_TIMERSLACK, 1UL, 0UL, 0UL, 0UL);
#endif
}

md_engine* md_engine_new(size_t in_capacity, size_t out_capacity, uint32_t idle_sleep_us, int cpu) {
    try {
        return new md_engine(in_capacity, out_capacity, idle_sleep_us, cpu);
    } catch (...) {
        return nullptr;
    }
}

int md_engine_add_feed(md_engine* e, int exchange) {
    if (e->thread.joinable() || (exchange != MD_EXCHANGE_BINANCE && exchange != MD_EXCHANGE_COINBASE)) return -1;
    try {
        e->feeds.push_back(std::make_unique<Feed>(exchange, e->in_cap));
        return static_cast<int>(e->feeds.size()) - 1;
    } catch (...) {
        return -1;
    }
}

int md_engine_add_instrument(md_engine* e, int feed, const char* native, size_t len, uint32_t id) {
    if (e->thread.joinable() || !e->valid_feed(feed)) return -1;
    try {
        const bool added =
            e->feeds[static_cast<size_t>(feed)]->instruments.emplace(std::string(native, len), Instrument{id, {}, {}}).second;
        return added ? 0 : -1;
    } catch (...) {
        return -1;
    }
}

int md_engine_start(md_engine* e) {
    if (e->thread.joinable()) return -1;
    try {
        e->thread = std::thread([e] { e->run(); });
        return 0;
    } catch (...) {
        return -1;
    }
}

int md_feed_push(md_engine* e, int feed, const uint8_t* data, size_t len, int64_t wall_ns, uint64_t mono_ns) {
    if (len > kFrameBytes) return MD_PUSH_OVERSIZE;
    auto& in = e->feeds[static_cast<size_t>(feed)]->in;
    Frame* f = in.claim();
    if (!f) return MD_PUSH_FULL;
    f->mono_ns = mono_ns;
    f->wall_ns = wall_ns;
    f->len = static_cast<uint32_t>(len);
    f->resync = 0;
    if (len) std::memcpy(f->data, data, len);
    in.publish();
    return MD_PUSH_OK;
}

int md_feed_resync(md_engine* e, int feed) {
    auto& in = e->feeds[static_cast<size_t>(feed)]->in;
    Frame* f = in.claim();
    if (!f) return MD_PUSH_FULL;
    f->len = 0;
    f->resync = 1;
    in.publish();
    return MD_PUSH_OK;
}

size_t md_engine_pop(md_engine* e, md_tick* out, size_t max) {
    size_t n = 0;
    while (n < max) {
        const md_tick* t = e->out.front();
        if (!t) break;
        out[n++] = *t;
        e->out.pop();
    }
    return n;
}

int md_engine_stats(const md_engine* e, int feed, md_feed_stats* out) {
    if (!e->valid_feed(feed)) return -1;
    const Feed& f = *e->feeds[static_cast<size_t>(feed)];
    *out = md_feed_stats{f.frames.get(), f.ticks.get(),  f.ignored.get(), f.parse_errors.get(), f.unknown_symbol.get(),
                         f.stale.get(),  f.gaps.get(),   f.missed.get(),  f.in.size()};
    return 0;
}

void md_engine_free(md_engine* e) { delete e; }

}  // extern "C"
