// C++ tests, no framework. Run with sanitizers: see run-tests.sh.
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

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
    std::puts("all C++ tests passed");
}
