// A full order book, kept up to date from an exchange's snapshot and its numbered changes.
//
// The rule that matters: a book is either exactly what the exchange has, or it says that it is not
// usable. After any error (a skipped update, a malformed message, a crossed book) it stays invalid
// until a new snapshot is loaded.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

#include "engine.h"

namespace md {

// One side, sorted with the best price LAST. Nearly all changes are close to the best price, so an
// insertion there moves only a few levels, and the levels lie next to each other in memory. That makes
// a sorted vector faster here than a tree.
class BookSide {
public:
    explicit BookSide(bool is_bid) noexcept : is_bid_(is_bid) {}

    void clear() noexcept;
    // Snapshot levels in any order. False if a price appears twice. `complete`: these are all the
    // levels that exist, so nothing is hidden behind the worst one.
    bool load(std::vector<md_level>&& levels, bool complete);
    // Quantity 0 removes the level. Removing a level that is not there is normal.
    void set(md_level level);

    const std::vector<md_level>& levels() const noexcept { return levels_; }
    // False if the exchange may have better levels than some of the best `n` here.
    bool knows_best(std::size_t n) const noexcept { return complete_ || levels_.size() >= n; }

private:
    bool worse(std::int64_t a, std::int64_t b) const noexcept { return is_bid_ ? a < b : a > b; }

    const bool is_bid_;
    bool complete_ = false;
    // Without `complete_`: levels worse than this price are unknown, and changes to them are ignored.
    std::int64_t edge_ = 0;
    std::vector<md_level> levels_;
};

class OrderBook {
public:
    // Both take the exchange's JSON and return an MD_BOOK_* code.
    int load(std::string_view json, std::size_t limit);
    int apply(std::string_view json);

    bool valid() const noexcept { return valid_; }
    std::uint64_t update_id() const noexcept { return update_id_; }
    std::int64_t exchange_ts_ns() const noexcept { return exchange_ts_ns_; }
    const BookSide& bids() const noexcept { return bids_; }
    const BookSide& asks() const noexcept { return asks_; }

private:
    int check() noexcept;

    BookSide bids_{true};
    BookSide asks_{false};
    std::uint64_t update_id_ = 0;
    std::int64_t exchange_ts_ns_ = 0;
    bool valid_ = false;
    bool first_ = false;  // no change applied since the snapshot
};

}  // namespace md
