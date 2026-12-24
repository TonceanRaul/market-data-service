// C++ tests, no framework. Run with sanitizers: see run-tests.sh.
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "book.hpp"
#include "engine.h"
#include "normalize.hpp"
#include "spsc_ring.hpp"

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            std::exit(1);                                                    \
        }                                                                    \
    } while (0)

using namespace md;

namespace {

const std::string kBinanceTrade =
    R"({"stream":"btcusdt@trade","data":{"e":"trade","E":1766480400123,"s":"BTCUSDT","t":101,"p":"98123.45000000","q":"0.00100000","T":1766480400122,"m":true,"M":true}})";
const std::string kBinanceBook =
    R"({"stream":"btcusdt@bookTicker","data":{"u":400900217,"s":"BTCUSDT","b":"98123.44000000","B":"3.10000000","a":"98123.45000000","A":"0.66000000"}})";
const std::string kCoinbaseTicker =
    R"({"type":"ticker","sequence":37475248783,"product_id":"ETH-USD","price":"1285.22","open_24h":"1310.79","best_bid":"1285.04","best_bid_size":"0.46688654","best_ask":"1285.27","best_ask_size":"1.56637040","side":"buy","time":"2022-10-19T23:28:22.061769Z","trade_id":370843401,"last_size":"11.4396987"})";
const std::string kCoinbaseMatch =
    R"({"type":"match","trade_id":10,"sequence":50,"maker_order_id":"ac928c66","taker_order_id":"132fb6ae","time":"2014-11-07T08:19:27.028459Z","product_id":"BTC-USD","size":"5.23512","price":"400.23","side":"sell"})";

std::string trade(std::uint64_t id) {
    return R"({"stream":"btcusdt@trade","data":{"s":"BTCUSDT","t":)" + std::to_string(id) +
           R"(,"p":"1.5","q":"2","T":1766480400122,"m":false}})";
}

void ring_keeps_order_across_threads() {
    constexpr std::uint64_t kItems = 2'000'000;
    SpscRing<std::uint64_t> ring(1024);
    std::thread producer([&] {
        for (std::uint64_t i = 0; i < kItems;) {
            if (auto* slot = ring.claim()) {
                *slot = i++;
                ring.publish();
            } else {
                std::this_thread::yield();
            }
        }
    });
    for (std::uint64_t expected = 0; expected < kItems;) {
        if (const auto* v = ring.front()) {
            CHECK(*v == expected);
            ring.pop();
            ++expected;
        } else {
            std::this_thread::yield();
        }
    }
    producer.join();
    CHECK(ring.front() == nullptr);
    CHECK(ring.size() == 0);
}

void ring_reports_full() {
    SpscRing<int> ring(4);
    for (int i = 0; i < 4; ++i) {
        int* s = ring.claim();
        CHECK(s);
        *s = i;
        ring.publish();
    }
    CHECK(!ring.claim());
    CHECK(*ring.front() == 0);
    ring.pop();
    CHECK(ring.claim());
    bool threw = false;
    try {
        SpscRing<int> bad(3);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    CHECK(threw);
}

void fixed_point() {
    std::int64_t v = 0;
    CHECK(parse_fixed("98123.45", v) && v == 9812345000000);
    CHECK(parse_fixed("0.00000001", v) && v == 1);
    CHECK(parse_fixed("-1.5", v) && v == -150000000);
    CHECK(parse_fixed("7", v) && v == 700000000);
    CHECK(parse_fixed("1.1000000000", v) && v == 110000000);  // extra zeros lose nothing
    CHECK(parse_fixed("92233720368.54775807", v) && v == INT64_MAX);
    for (const char* bad : {"", "-", ".", "1.", ".5", "1e5", "1.2.3", " 1", "1 ", "abc", "0.000000001",
                            "92233720368.54775808", "99999999999999999999"}) {
        CHECK(!parse_fixed(bad, v));
    }
}

void iso_time() {
    std::int64_t v = 0;
    CHECK(parse_iso_utc("1970-01-01T00:00:00Z", v) && v == 0);
    CHECK(parse_iso_utc("2022-10-19T23:28:22.061769Z", v) && v == 1666222102061769000);
    CHECK(parse_iso_utc("2024-02-29T12:00:00.5Z", v) && v == 1709208000500000000);
    for (const char* bad : {"", "2022-10-19", "2022-13-19T23:28:22Z", "2022-10-19T23:28:22", "2022-10-19T23:28:22.Z",
                            "2022-10-19T23:28:22+02:00", "9999-10-19T23:28:22Z"}) {
        CHECK(!parse_iso_utc(bad, v));
    }
}

void binance_messages() {
    ParseResult t;
    CHECK(parse_binance(kBinanceTrade, t) == Parsed::Tick);
    CHECK(t.symbol == "BTCUSDT" && t.tick.kind == MD_KIND_TRADE && t.tick.seq == 101);
    CHECK(t.tick.px == 9812345000000 && t.tick.qty == 100000);
    CHECK(t.tick.side == MD_SIDE_SELL);  // the buyer was the maker, so the seller was the aggressor
    CHECK(t.tick.exchange_ts_ns == 1766480400122000000);

    ParseResult q;
    CHECK(parse_binance(kBinanceBook, q) == Parsed::Tick);
    CHECK(q.tick.kind == MD_KIND_QUOTE && q.tick.seq == 400900217 && q.tick.exchange_ts_ns == 0);
    CHECK(q.tick.px == 9812344000000 && q.tick.qty == 310000000);
    CHECK(q.tick.ask_px == 9812345000000 && q.tick.ask_qty == 66000000);

    ParseResult r;
    CHECK(parse_binance(R"({"result":null,"id":1})", r) == Parsed::Ignored);
    CHECK(parse_binance(R"({"stream":"btcusdt@trade","data":{"s":"BTCUSDT"}})", r) == Parsed::Error);
    CHECK(parse_binance("not json", r) == Parsed::Error);
    CHECK(parse_binance("", r) == Parsed::Error);
}

void coinbase_messages() {
    ParseResult q;
    CHECK(parse_coinbase(kCoinbaseTicker, q) == Parsed::Tick);
    CHECK(q.symbol == "ETH-USD" && q.tick.kind == MD_KIND_QUOTE && q.tick.seq == 37475248783);
    CHECK(q.tick.px == 128504000000 && q.tick.ask_px == 128527000000 && q.tick.ask_qty == 156637040);
    CHECK(q.tick.exchange_ts_ns == 1666222102061769000);

    ParseResult t;
    CHECK(parse_coinbase(kCoinbaseMatch, t) == Parsed::Tick);
    CHECK(t.tick.kind == MD_KIND_TRADE && t.tick.seq == 10 && t.tick.px == 40023000000 && t.tick.qty == 523512000);
    CHECK(t.tick.side == MD_SIDE_BUY);  // the maker sold, so the aggressor bought

    ParseResult r;
    CHECK(parse_coinbase(R"({"type":"subscriptions","channels":[{"name":"ticker","product_ids":["BTC-USD"]}]})", r) ==
          Parsed::Ignored);
    CHECK(parse_coinbase(R"({"type":"last_match","trade_id":9})", r) == Parsed::Ignored);
}

// No prefix or corruption of a valid message may crash or read out of bounds (ASan checks that; each
// input is copied to a heap block of its exact size). A truncated message must never yield a tick.
void hostile_input() {
    std::uint64_t rng = 88172645463325252ull;
    const auto next = [&] {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        return rng;
    };
    for (const auto& msg : {kBinanceTrade, kBinanceBook, kCoinbaseTicker, kCoinbaseMatch}) {
        const bool binance = msg.find("stream") != std::string::npos;
        const auto parse = [&](const std::vector<char>& b) {
            ParseResult r;
            const std::string_view s(b.data(), b.size());
            return binance ? parse_binance(s, r) : parse_coinbase(s, r);
        };
        for (std::size_t n = 0; n < msg.size(); ++n) {
            CHECK(parse(std::vector<char>(msg.begin(), msg.begin() + static_cast<std::ptrdiff_t>(n))) != Parsed::Tick);
        }
        for (int i = 0; i < 50'000; ++i) {
            std::vector<char> b(msg.begin(), msg.end());
            for (int k = 0; k < 3; ++k) b[next() % b.size()] = static_cast<char>(next());
            (void)parse(b);
        }
    }
}

std::vector<md_tick> drain(md_engine* e, std::size_t want) {
    std::vector<md_tick> got;
    md_tick buf[16];
    for (int spins = 0; got.size() < want && spins < 5000; ++spins) {
        const std::size_t n = md_engine_pop(e, buf, 16);
        got.insert(got.end(), buf, buf + n);
        if (!n) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    CHECK(got.size() == want);
    return got;
}

void push(md_engine* e, const std::string& s) {
    CHECK(md_feed_push(e, 0, reinterpret_cast<const std::uint8_t*>(s.data()), s.size(), 7, md_now_ns()) == MD_PUSH_OK);
}

void engine_sequences_and_gaps() {
    md_engine* e = md_engine_new(64, 64, 0, -1);
    CHECK(e);
    CHECK(md_engine_add_feed(e, 99) < 0);
    CHECK(md_engine_add_feed(e, MD_EXCHANGE_BINANCE) == 0);
    CHECK(md_engine_add_instrument(e, 0, "BTCUSDT", 7, 42) == 0);
    CHECK(md_engine_add_instrument(e, 0, "BTCUSDT", 7, 43) < 0);
    CHECK(md_engine_start(e) == 0);

    push(e, trade(10));
    push(e, trade(11));
    push(e, trade(11));  // duplicate: dropped
    push(e, trade(15));  // 12, 13 and 14 are missing
    push(e, "garbage");
    push(e, R"({"stream":"x@trade","data":{"s":"XRP","t":1,"p":"1","q":"1","T":1,"m":true}})");
    CHECK(md_feed_resync(e, 0) == MD_PUSH_OK);
    push(e, trade(3));  // ids restarted with the new connection: accepted
    push(e, trade(4));

    const auto t = drain(e, 5);
    const std::uint64_t seqs[] = {10, 11, 15, 3, 4};
    const std::uint32_t missed[] = {0, 0, 3, 0, 0};
    for (std::size_t i = 0; i < 5; ++i) {
        CHECK(t[i].seq == seqs[i] && t[i].missed == missed[i] && t[i].instrument == 42 && t[i].recv_wall_ns == 7);
        CHECK(t[i].recv_mono_ns <= t[i].norm_start_ns && t[i].norm_start_ns <= t[i].norm_end_ns);
    }
    // A tick is visible just before its counter: give the engine a moment.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    md_feed_stats s;
    CHECK(md_engine_stats(e, 0, &s) == 0);
    CHECK(s.frames == 8 && s.ticks == 5 && s.stale == 1 && s.gaps == 1 && s.missed == 3);
    CHECK(s.parse_errors == 1 && s.unknown_symbol == 1 && s.queue_depth == 0);
    CHECK(md_engine_stats(e, 1, &s) < 0);
    md_engine_free(e);
}

// Nobody reads the output: pushes are refused (never block), and the engine can still be stopped.
void engine_overload_is_bounded() {
    md_engine* e = md_engine_new(8, 8, 0, -1);
    CHECK(md_engine_add_feed(e, MD_EXCHANGE_BINANCE) == 0);
    CHECK(md_engine_add_instrument(e, 0, "BTCUSDT", 7, 1) == 0);
    CHECK(md_engine_start(e) == 0);
    int refused = 0;
    for (std::uint64_t i = 1; i <= 1000; ++i) {
        const auto s = trade(i);
        refused += md_feed_push(e, 0, reinterpret_cast<const std::uint8_t*>(s.data()), s.size(), 0, 0) == MD_PUSH_FULL;
    }
    CHECK(refused >= 1000 - 17);
    const std::string big(5000, 'x');
    CHECK(md_feed_push(e, 0, reinterpret_cast<const std::uint8_t*>(big.data()), big.size(), 0, 0) == MD_PUSH_OVERSIZE);
    md_engine_free(e);
}

// ---------- Order book ----------

using Levels = std::map<std::int64_t, std::int64_t>;  // whole numbers: price -> quantity

std::string levels_json(const Levels& levels) {
    std::string s = "[";
    for (const auto& [px, qty] : levels) {
        s += (s.size() > 1 ? ",[\"" : "[\"") + std::to_string(px) + ".00\",\"" + std::to_string(qty) + "\"]";
    }
    return s + "]";
}
std::string snapshot(std::uint64_t id, const Levels& bids, const Levels& asks) {
    return R"({"id":1,"status":200,"result":{"lastUpdateId":)" + std::to_string(id) + R"(,"bids":)" +
           levels_json(bids) + R"(,"asks":)" + levels_json(asks) + R"(},"rateLimits":[{"limit":6000}]})";
}
std::string change(std::uint64_t first, std::uint64_t last, const Levels& bids, const Levels& asks) {
    return R"({"e":"depthUpdate","E":1766480400122,"s":"BTCUSDT","U":)" + std::to_string(first) + R"(,"u":)" +
           std::to_string(last) + R"(,"b":)" + levels_json(bids) + R"(,"a":)" + levels_json(asks) + "}";
}
bool same(const BookSide& side, const Levels& want) {
    Levels got;
    for (const auto& l : side.levels()) got[l.px / kScale] = l.qty / kScale;
    return got == want && got.size() == side.levels().size();
}

void book_follows_the_sequence() {
    OrderBook b;
    const Levels bids{{99, 1}, {98, 2}}, asks{{101, 3}, {102, 4}};
    CHECK(b.apply(change(1, 2, {}, {})) == MD_BOOK_NOT_LOADED);
    CHECK(b.load(snapshot(100, bids, asks), 5000) == MD_BOOK_OK);
    CHECK(b.apply(change(90, 100, {{99, 9}}, {})) == MD_BOOK_OLD);  // before the snapshot: must change nothing
    CHECK(same(b.bids(), bids) && same(b.asks(), asks));
    CHECK(b.apply(change(98, 103, {{99, 0}, {97, 5}}, {{101, 7}})) == MD_BOOK_OK);  // the snapshot falls inside it
    CHECK(same(b.bids(), {{98, 2}, {97, 5}}) && same(b.asks(), {{101, 7}, {102, 4}}));
    CHECK(b.update_id() == 103 && b.exchange_ts_ns() == 1766480400122000000);
    CHECK(b.apply(change(104, 104, {{50, 0}}, {})) == MD_BOOK_OK);  // removing an unknown level is fine

    CHECK(b.apply(change(106, 107, {}, {})) == MD_BOOK_GAP);  // 105 is missing
    CHECK(!b.valid());
    CHECK(b.apply(change(105, 105, {}, {})) == MD_BOOK_NOT_LOADED);  // stays unusable until the next snapshot
    CHECK(b.load(snapshot(110, bids, asks), 5000) == MD_BOOK_OK);
    CHECK(b.apply(change(112, 113, {}, {})) == MD_BOOK_GAP);  // the snapshot is too old for this message

    CHECK(b.load(snapshot(1, bids, asks), 5000) == MD_BOOK_OK);
    CHECK(b.apply(change(2, 2, {{101, 1}}, {})) == MD_BOOK_CROSSED && !b.valid());
    CHECK(b.load(snapshot(1, bids, asks), 5000) == MD_BOOK_OK);
    CHECK(b.apply(change(2, 2, {}, {})) == MD_BOOK_OK);
    CHECK(b.apply(change(2, 2, {}, {})) == MD_BOOK_GAP);  // ids went back
    for (const char* bad : {"", "{}", R"({"id":1,"status":400,"error":{"code":-1121,"msg":"Invalid symbol."}})",
                            R"({"lastUpdateId":1,"bids":[["1","1"],["1.0","2"]],"asks":[]})",
                            R"({"lastUpdateId":1,"bids":[["1","-1"]],"asks":[]})",
                            R"({"lastUpdateId":1,"bids":[["1"]],"asks":[]})"}) {
        CHECK(b.load(bad, 5000) == MD_BOOK_MALFORMED && !b.valid());
    }
}

// A snapshot has a limited number of levels. When the price leaves them, the book must say so instead of
// showing the few levels it happens to know.
void book_knows_its_range() {
    Levels bids, asks;
    for (std::int64_t i = 0; i < 30; ++i) bids[1000 - i] = asks[1001 + i] = 1;
    OrderBook b;
    CHECK(b.load(snapshot(1, bids, asks), 30) == MD_BOOK_OK);
    CHECK(b.apply(change(2, 2, {{900, 5}}, {})) == MD_BOOK_OK);  // behind the last known level: ignored
    CHECK(same(b.bids(), bids));
    Levels gone;
    for (std::int64_t i = 0; i < 10; ++i) gone[1000 - i] = 0;
    CHECK(b.apply(change(3, 3, gone, {})) == MD_BOOK_OK);  // exactly 20 left
    CHECK(b.apply(change(4, 4, {{990, 0}}, {})) == MD_BOOK_OUT_OF_RANGE && !b.valid());
    // The same, but the snapshot had every level that exists: nothing is hidden.
    CHECK(b.load(snapshot(1, {{5, 1}}, {{6, 1}}), 30) == MD_BOOK_OK);
    CHECK(b.apply(change(2, 2, {{5, 0}, {1, 3}}, {})) == MD_BOOK_OK && same(b.bids(), {{1, 3}}));
}

// Random changes, compared with a simple reference implementation after each one.
void book_matches_a_reference() {
    std::uint64_t rng = 88172645463325252ull;
    const auto next = [&](std::uint64_t n) {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        return static_cast<std::int64_t>(rng % n);
    };
    Levels bids, asks;
    for (std::int64_t i = 0; i < 100; ++i) bids[4999 - i] = asks[5001 + i] = 1 + next(9);
    md_book* b = md_book_new();
    const auto bytes = [](const std::string& s) { return reinterpret_cast<const std::uint8_t*>(s.data()); };
    std::string msg = snapshot(1, bids, asks);
    CHECK(md_book_load(b, bytes(msg), msg.size(), 5000) == MD_BOOK_OK);
    std::int64_t mid = 5000;
    std::uint64_t id = 1;
    for (int round = 0; round < 5000; ++round) {
        mid += next(5) - 2;
        Levels change_bids, change_asks;
        for (const auto& [px, _] : bids) if (px >= mid) change_bids[px] = 0;
        for (const auto& [px, _] : asks) if (px <= mid) change_asks[px] = 0;
        for (int i = 0; i < 10; ++i) {
            change_bids[mid - 1 - next(60)] = next(4);  // 0 one time in four
            change_asks[mid + 1 + next(60)] = next(4);
        }
        for (const auto& [change, side] : {std::pair{&change_bids, &bids}, std::pair{&change_asks, &asks}}) {
            for (const auto& [px, qty] : *change) {
                if (qty) (*side)[px] = qty;
                else side->erase(px);
            }
        }
        const std::uint64_t last = id + 1 + static_cast<std::uint64_t>(next(5));
        msg = change(id + 1, last, change_bids, change_asks);
        id = last;
        CHECK(md_book_apply(b, bytes(msg), msg.size()) == MD_BOOK_OK);
        md_book_top top;
        CHECK(md_book_get(b, &top) == MD_BOOK_OK && top.update_id == id);
        CHECK(top.bid_count == std::min<std::size_t>(bids.size(), 20) && top.ask_count == std::min<std::size_t>(asks.size(), 20));
        auto bid = bids.rbegin();
        for (std::uint32_t i = 0; i < top.bid_count; ++i, ++bid) {
            CHECK(top.bids[i].px == bid->first * kScale && top.bids[i].qty == bid->second * kScale);
        }
        auto ask = asks.begin();
        for (std::uint32_t i = 0; i < top.ask_count; ++i, ++ask) {
            CHECK(top.asks[i].px == ask->first * kScale && top.asks[i].qty == ask->second * kScale);
        }
    }
    md_book_free(b);
}

void book_survives_hostile_input() {
    std::uint64_t rng = 424242;
    const auto next = [&] { return rng = rng * 6364136223846793005ull + 1442695040888963407ull, rng >> 33; };
    const std::string snap = snapshot(1, {{99, 1}, {98, 2}}, {{101, 3}}), msg = change(2, 3, {{97, 5}}, {{101, 0}, {102, 1}});
    for (std::size_t n = 0; n < msg.size(); ++n) {
        OrderBook b;
        CHECK(b.load(snap, 5000) == MD_BOOK_OK);
        const std::vector<char> cut(msg.begin(), msg.begin() + static_cast<std::ptrdiff_t>(n));
        CHECK(b.apply({cut.data(), cut.size()}) == MD_BOOK_MALFORMED && !b.valid());
    }
    for (int i = 0; i < 50'000; ++i) {
        std::vector<char> s(snap.begin(), snap.end()), m(msg.begin(), msg.end());
        OrderBook b;
        if (i % 2) s[next() % s.size()] = static_cast<char>(next());
        else m[next() % m.size()] = static_cast<char>(next());
        (void)b.load({s.data(), s.size()}, 5000);
        (void)b.apply({m.data(), m.size()});
        const auto &bids = b.bids().levels(), &asks = b.asks().levels();
        if (b.valid() && !bids.empty() && !asks.empty()) CHECK(bids.back().px < asks.back().px);
    }
}

}  // namespace

int main() {
    ring_reports_full();
    ring_keeps_order_across_threads();
    fixed_point();
    iso_time();
    binance_messages();
    coinbase_messages();
    hostile_input();
    engine_sequences_and_gaps();
    engine_overload_is_bounded();
    book_follows_the_sequence();
    book_knows_its_range();
    book_matches_a_reference();
    book_survives_hostile_input();
    std::puts("all C++ tests passed");
}
