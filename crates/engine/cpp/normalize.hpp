// Exchange JSON -> md_tick, without allocating. Every function is safe on arbitrary input.
#pragma once

#include <cstdint>
#include <string_view>

#include "engine.h"

namespace md {

inline constexpr std::int64_t kScale = 100'000'000;  // 1e8

enum class Parsed {
    Tick,     // out.tick and out.symbol are filled in
    Ignored,  // a valid message without market data
    Error,
};

struct ParseResult {
    md_tick tick{};
    std::string_view symbol;  // exchange-native, points into the input
};

// "123.45" -> 12345000000. Fails on anything that does not fit exactly: exponents, overflow, or
// more than 8 significant decimals (rounding a price silently would be worse than rejecting it).
bool parse_fixed(std::string_view s, std::int64_t& out) noexcept;
// "2026-12-23T09:40:00.123456Z" -> Unix nanoseconds.
bool parse_iso_utc(std::string_view s, std::int64_t& out) noexcept;

Parsed parse_binance(std::string_view json, ParseResult& out) noexcept;
Parsed parse_coinbase(std::string_view json, ParseResult& out) noexcept;

}  // namespace md
