// Micro-benchmark of the parsers: ./run-tests.sh bench
#include <chrono>
#include <cstdio>
#include <string_view>

#include "normalize.hpp"

int main() {
    constexpr std::string_view trade =
        R"({"stream":"btcusdt@trade","data":{"e":"trade","E":1766480400123,"s":"BTCUSDT","t":101,"p":"98123.45000000","q":"0.00100000","T":1766480400122,"m":true,"M":true}})";
    constexpr std::string_view ticker =
        R"({"type":"ticker","sequence":37475248783,"product_id":"ETH-USD","price":"1285.22","open_24h":"1310.79","volume_24h":"245532.79269678","low_24h":"1280.52","high_24h":"1313.8","volume_30d":"9788783.60117027","best_bid":"1285.04","best_bid_size":"0.46688654","best_ask":"1285.27","best_ask_size":"1.56637040","side":"buy","time":"2022-10-19T23:28:22.061769Z","trade_id":370843401,"last_size":"11.4396987"})";
    const auto run = [](const char* name, std::string_view msg, auto parse) {
        constexpr int kIters = 5'000'000;
        std::uint64_t sum = 0;
        const auto t0 = std::chrono::steady_clock::now();
        for (int i = 0; i < kIters; ++i) {
            md::ParseResult r;
            parse(msg, r);
            sum += r.tick.seq + static_cast<std::uint64_t>(r.tick.px);
        }
        const std::chrono::duration<double, std::nano> d = std::chrono::steady_clock::now() - t0;
        std::printf("%-16s %4zu bytes  %6.1f ns/message  (checksum %llu)\n", name, msg.size(), d.count() / kIters,
                    static_cast<unsigned long long>(sum));
    };
    run("binance trade", trade, md::parse_binance);
    run("coinbase ticker", ticker, md::parse_coinbase);
}
