#include "normalize.hpp"

#include <limits>

namespace md {
namespace {

bool is_digit(char c) noexcept { return c >= '0' && c <= '9'; }
bool is_ws(char c) noexcept { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }

enum class Type { String, Number, Object, Other };

struct Value {
    Type type = Type::Other;
    std::string_view text;  // strings: without the quotes, escapes left as they are
};

// Walks the members of one JSON object. It finds value boundaries and checks structure; it does not
// decode escapes, because no field used here can legally contain any.
class Scanner {
public:
    explicit Scanner(std::string_view s) noexcept : p_(s.data()), end_(s.data() + s.size()) {}

    // Calls on_member(key, value) for each member. False if the text is not one well-formed object.
    template <typename F>
    bool object(F&& on_member) noexcept {
        ws();
        if (!eat('{')) return false;
        ws();
        if (eat('}')) return at_end();
        for (;;) {
            std::string_view key;
            Value v;
            ws();
            if (!string(key)) return false;
            ws();
            if (!eat(':')) return false;
            ws();
            if (!value(v)) return false;
            on_member(key, v);
            ws();
            if (eat(',')) continue;
            return eat('}') && at_end();
        }
    }

private:
    void ws() noexcept {
        while (p_ != end_ && is_ws(*p_)) ++p_;
    }
    bool eat(char c) noexcept {
        if (p_ == end_ || *p_ != c) return false;
        ++p_;
        return true;
    }
    bool at_end() noexcept {
        ws();
        return p_ == end_;
    }
    static std::string_view view(const char* from, const char* to) noexcept {
        return {from, static_cast<std::size_t>(to - from)};
    }
    bool string(std::string_view& out) noexcept {
        if (!eat('"')) return false;
        const char* start = p_;
        while (p_ != end_) {
            if (*p_ == '"') {
                out = view(start, p_);
                ++p_;
                return true;
            }
            if (*p_ == '\\' && ++p_ == end_) return false;
            ++p_;
        }
        return false;
    }
    // Skips a nested object or array. Depth is a counter, not recursion: no stack to overflow.
    bool nested(std::string_view& out) noexcept {
        const char* start = p_;
        std::size_t depth = 0;
        while (p_ != end_) {
            const char c = *p_;
            if (c == '"') {
                std::string_view ignored;
                if (!string(ignored)) return false;
                continue;
            }
            ++p_;
            if (c == '{' || c == '[') ++depth;
            if ((c == '}' || c == ']') && --depth == 0) {
                out = view(start, p_);
                return true;
            }
        }
        return false;
    }
    bool value(Value& v) noexcept {
        if (p_ == end_) return false;
        const char c = *p_;
        if (c == '"') {
            v.type = Type::String;
            return string(v.text);
        }
        if (c == '{' || c == '[') {
            v.type = c == '{' ? Type::Object : Type::Other;
            return nested(v.text);
        }
        v.type = (is_digit(c) || c == '-') ? Type::Number : Type::Other;
        const char* start = p_;
        while (p_ != end_ && *p_ != ',' && *p_ != '}' && *p_ != ']' && !is_ws(*p_)) ++p_;
        v.text = view(start, p_);
        return p_ != start;
    }

    const char* p_;
    const char* end_;
};

bool parse_u64(std::string_view s, std::uint64_t& out) noexcept {
    if (s.empty() || s.size() > 19) return false;  // 19 digits always fit
    std::uint64_t v = 0;
    for (char c : s) {
        if (!is_digit(c)) return false;
        v = v * 10 + static_cast<std::uint64_t>(c - '0');
    }
    out = v;
    return true;
}

// Exactly n digits at the start of s, which is then advanced.
bool take_digits(std::string_view& s, std::size_t n, int& out) noexcept {
    if (s.size() < n) return false;
    int v = 0;
    for (std::size_t i = 0; i < n; ++i) {
        if (!is_digit(s[i])) return false;
        v = v * 10 + (s[i] - '0');
    }
    s.remove_prefix(n);
    out = v;
    return true;
}
bool take_char(std::string_view& s, char c) noexcept {
    if (s.empty() || s.front() != c) return false;
    s.remove_prefix(1);
    return true;
}

// Days since 1970-01-01 (proleptic Gregorian; Howard Hinnant's algorithm).
std::int64_t days_from_civil(int y, int m, int d) noexcept {
    y -= m <= 2;
    const int era = (y >= 0 ? y : y - 399) / 400;
    const int yoe = y - era * 400;
    const int doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const int doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return static_cast<std::int64_t>(era) * 146097 + doe - 719468;
}

bool number_string(const Value& v, std::int64_t& out) noexcept {
    return v.type == Type::String && parse_fixed(v.text, out);
}
bool number_u64(const Value& v, std::uint64_t& out) noexcept {
    return v.type == Type::Number && parse_u64(v.text, out);
}

// The payload of a Binance @trade or @bookTicker stream. Field names are case-sensitive: "b" is the
// bid price and "B" the bid quantity.
Parsed parse_binance_payload(std::string_view json, bool is_trade, ParseResult& out) noexcept {
    std::string_view symbol;
    std::uint64_t id = 0, ts_ms = 0;
    std::int64_t px = 0, qty = 0, ask_px = 0, ask_qty = 0;
    bool ok = true, buyer_is_maker = false;
    unsigned seen = 0;

    const bool well_formed = Scanner(json).object([&](std::string_view key, const Value& v) {
        if (key.size() != 1) return;
        const auto need = [&](unsigned bit, bool good) {
            ok = ok && good;
            seen |= bit;
        };
        if (key[0] == 's') {
            symbol = v.text;
            need(1, v.type == Type::String);
        } else if (is_trade) {
            switch (key[0]) {
                case 't': need(2, number_u64(v, id)); break;
                case 'p': need(4, number_string(v, px)); break;
                case 'q': need(8, number_string(v, qty)); break;
                case 'T': need(16, number_u64(v, ts_ms)); break;
                case 'm':
                    buyer_is_maker = v.text == "true";
                    need(32, buyer_is_maker || v.text == "false");
                    break;
                default: break;
            }
        } else {
            switch (key[0]) {
                case 'u': need(2, number_u64(v, id)); break;
                case 'b': need(4, number_string(v, px)); break;
                case 'B': need(8, number_string(v, qty)); break;
                case 'a': need(16, number_string(v, ask_px)); break;
                case 'A': need(32, number_string(v, ask_qty)); break;
                default: break;
            }
        }
    });
    constexpr std::uint64_t kMaxMs = std::numeric_limits<std::int64_t>::max() / 1'000'000;
    if (!well_formed || !ok || seen != 63 || ts_ms > kMaxMs) return Parsed::Error;

    out.symbol = symbol;
    out.tick.seq = id;
    out.tick.px = px;
    out.tick.qty = qty;
    out.tick.exchange_ts_ns = static_cast<std::int64_t>(ts_ms) * 1'000'000;
    if (is_trade) {
        out.tick.kind = MD_KIND_TRADE;
        out.tick.side = buyer_is_maker ? MD_SIDE_SELL : MD_SIDE_BUY;
    } else {
        out.tick.kind = MD_KIND_QUOTE;
        out.tick.ask_px = ask_px;
        out.tick.ask_qty = ask_qty;
    }
    return Parsed::Tick;
}

}  // namespace

bool parse_fixed(std::string_view s, std::int64_t& out) noexcept {
    const bool negative = take_char(s, '-');
    constexpr std::int64_t kMax = std::numeric_limits<std::int64_t>::max();
    std::int64_t v = 0;
    std::size_t i = 0;
    const auto push = [&](int digit) noexcept {
        if (v > (kMax - digit) / 10) return false;
        v = v * 10 + digit;
        return true;
    };
    for (; i < s.size() && is_digit(s[i]); ++i) {
        if (!push(s[i] - '0')) return false;
    }
    if (i == 0) return false;
    int decimals = 0;
    if (i < s.size() && s[i] == '.') {
        const std::size_t first = ++i;
        for (; i < s.size() && is_digit(s[i]); ++i) {
            if (decimals == 8) {
                if (s[i] != '0') return false;  // would lose precision
                continue;
            }
            if (!push(s[i] - '0')) return false;
            ++decimals;
        }
        if (i == first) return false;
    }
    if (i != s.size()) return false;
    for (; decimals < 8; ++decimals) {
        if (!push(0)) return false;
    }
    out = negative ? -v : v;
    return true;
}

bool parse_iso_utc(std::string_view s, std::int64_t& out) noexcept {
    int y, mo, d, h, mi, sec;
    if (!take_digits(s, 4, y) || !take_char(s, '-') || !take_digits(s, 2, mo) || !take_char(s, '-') ||
        !take_digits(s, 2, d) || !take_char(s, 'T') || !take_digits(s, 2, h) || !take_char(s, ':') ||
        !take_digits(s, 2, mi) || !take_char(s, ':') || !take_digits(s, 2, sec)) {
        return false;
    }
    // Years whose nanoseconds fit in an int64.
    if (y < 1970 || y > 2261 || mo < 1 || mo > 12 || d < 1 || d > 31 || h > 23 || mi > 59 || sec > 60) {
        return false;
    }
    std::int64_t nanos = 0;
    if (take_char(s, '.')) {
        int digits = 0;
        while (!s.empty() && is_digit(s.front())) {
            if (digits < 9) {
                nanos = nanos * 10 + (s.front() - '0');
                ++digits;
            }
            s.remove_prefix(1);
        }
        if (digits == 0) return false;
        for (; digits < 9; ++digits) nanos *= 10;
    }
    if (s != "Z") return false;
    const std::int64_t secs = days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + sec;
    out = secs * 1'000'000'000 + nanos;
    return true;
}

// Combined stream: {"stream":"btcusdt@trade","data":{...}}
Parsed parse_binance(std::string_view json, ParseResult& out) noexcept {
    std::string_view stream, data;
    const bool well_formed = Scanner(json).object([&](std::string_view key, const Value& v) {
        if (key == "stream" && v.type == Type::String) stream = v.text;
        if (key == "data" && v.type == Type::Object) data = v.text;
    });
    if (!well_formed) return Parsed::Error;
    if (stream.empty() || data.empty()) return Parsed::Ignored;  // e.g. a subscription reply
    if (stream.ends_with("@trade")) return parse_binance_payload(data, true, out);
    if (stream.ends_with("@bookTicker")) return parse_binance_payload(data, false, out);
    return Parsed::Ignored;
}

// "ticker" gives the best bid/ask, "match" gives trades. The ticker repeats the last trade, which is
// not used, so no trade is reported twice. "last_match" (sent once on subscribe) is history: ignored.
Parsed parse_coinbase(std::string_view json, ParseResult& out) noexcept {
    std::string_view type, symbol, side;
    Value price, size, bid, bid_size, ask, ask_size, time, sequence, trade_id;
    const bool well_formed = Scanner(json).object([&](std::string_view key, const Value& v) {
        if (key == "type") type = v.text;
        else if (key == "product_id") symbol = v.text;
        else if (key == "price") price = v;
        else if (key == "size") size = v;
        else if (key == "side") side = v.text;
        else if (key == "time") time = v;
        else if (key == "sequence") sequence = v;
        else if (key == "trade_id") trade_id = v;
        else if (key == "best_bid") bid = v;
        else if (key == "best_bid_size") bid_size = v;
        else if (key == "best_ask") ask = v;
        else if (key == "best_ask_size") ask_size = v;
    });
    if (!well_formed || type.empty()) return Parsed::Error;

    md_tick& t = out.tick;
    out.symbol = symbol;
    if (type == "ticker") {
        t.kind = MD_KIND_QUOTE;
        if (!number_u64(sequence, t.seq) || !number_string(bid, t.px) || !number_string(bid_size, t.qty) ||
            !number_string(ask, t.ask_px) || !number_string(ask_size, t.ask_qty)) {
            return Parsed::Error;
        }
    } else if (type == "match") {
        t.kind = MD_KIND_TRADE;
        if (!number_u64(trade_id, t.seq) || !number_string(price, t.px) || !number_string(size, t.qty)) {
            return Parsed::Error;
        }
        // Coinbase reports the maker's side; ticks carry the aggressor's, which is the opposite.
        if (side == "sell") t.side = MD_SIDE_BUY;
        else if (side == "buy") t.side = MD_SIDE_SELL;
        else return Parsed::Error;
    } else {
        return Parsed::Ignored;
    }
    if (symbol.empty() || !parse_iso_utc(time.text, t.exchange_ts_ns)) return Parsed::Error;
    return Parsed::Tick;
}

}  // namespace md
