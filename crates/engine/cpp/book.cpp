#include "book.hpp"

#include <algorithm>
#include <limits>
#include <new>
#include <utility>

#include "json.hpp"
#include "normalize.hpp"

namespace md {
namespace {

using namespace json;

// Far more than a snapshot has. Only a book that nobody reloads for a very long time gets here.
constexpr std::size_t kMaxLevels = 20'000;

// [["98123.45","0.5"],["98123.46","0"],...]: calls on_level for each. False if anything else is found.
template <typename F>
bool each_level(std::string_view s, F&& on_level) {
    std::size_t i = 0;
    const auto eat = [&](char c) {
        while (i < s.size() && is_ws(s[i])) ++i;
        if (i == s.size() || s[i] != c) return false;
        ++i;
        return true;
    };
    const auto number = [&](std::int64_t& out) {
        if (!eat('"')) return false;
        const std::size_t end = s.find('"', i);
        if (end == std::string_view::npos || !parse_fixed(s.substr(i, end - i), out)) return false;
        i = end + 1;
        return true;
    };
    if (!eat('[')) return false;
    if (eat(']')) return true;
    do {
        md_level level{};
        if (!eat('[') || !number(level.px) || !eat(',') || !number(level.qty) || !eat(']')) return false;
        if (level.px <= 0 || level.qty < 0) return false;
        on_level(level);
    } while (eat(','));
    return eat(']');
}

}  // namespace

void BookSide::clear() noexcept {
    levels_.clear();
    complete_ = false;
}

bool BookSide::load(std::vector<md_level>&& levels, bool complete) {
    levels_ = std::move(levels);
    std::erase_if(levels_, [](const md_level& l) { return l.qty == 0; });
    std::sort(levels_.begin(), levels_.end(), [&](const auto& a, const auto& b) { return worse(a.px, b.px); });
    complete_ = complete;
    edge_ = levels_.empty() ? 0 : levels_.front().px;
    return std::adjacent_find(levels_.begin(), levels_.end(),
                              [](const auto& a, const auto& b) { return a.px == b.px; }) == levels_.end();
}

void BookSide::set(md_level level) {
    if (!complete_ && worse(level.px, edge_)) return;
    const auto it = std::lower_bound(levels_.begin(), levels_.end(), level.px,
                                     [&](const md_level& l, std::int64_t px) { return worse(l.px, px); });
    const bool found = it != levels_.end() && it->px == level.px;
    if (level.qty == 0) {
        if (found) levels_.erase(it);
    } else if (found) {
        it->qty = level.qty;
    } else {
        levels_.insert(it, level);
        if (levels_.size() > kMaxLevels) {
            // Forget the worst half. From now on, what lies behind it is unknown.
            levels_.erase(levels_.begin(), levels_.begin() + kMaxLevels / 2);
            complete_ = false;
            edge_ = levels_.front().px;
        }
    }
}

// The reply to a `depth` request, or the bare snapshot inside it.
int OrderBook::load(std::string_view text, std::size_t limit) {
    valid_ = false;
    std::string_view snapshot = text, bids_text, asks_text;
    Scanner(text).object([&](std::string_view key, const Value& v) {
        if (key == "result" && v.type == Type::Object) snapshot = v.text;
    });
    Value id;
    const bool well_formed = Scanner(snapshot).object([&](std::string_view key, const Value& v) {
        if (key == "lastUpdateId") id = v;
        else if (key == "bids") bids_text = v.text;
        else if (key == "asks") asks_text = v.text;
    });
    std::vector<md_level> bids, asks;
    bids.reserve(limit);
    asks.reserve(limit);
    if (!well_formed || !number_u64(id, update_id_) ||
        !each_level(bids_text, [&](md_level l) { bids.push_back(l); }) ||
        !each_level(asks_text, [&](md_level l) { asks.push_back(l); })) {
        return MD_BOOK_MALFORMED;
    }
    // Fewer levels than asked for: the exchange has no more.
    const bool all_bids = bids.size() < limit, all_asks = asks.size() < limit;
    if (!bids_.load(std::move(bids), all_bids) || !asks_.load(std::move(asks), all_asks)) return MD_BOOK_MALFORMED;
    exchange_ts_ns_ = 0;
    first_ = true;
    valid_ = true;
    return check();
}

// {"e":"depthUpdate","E":ms,"s":"BTCUSDT","U":first id,"u":last id,"b":[...],"a":[...]}
int OrderBook::apply(std::string_view text) {
    if (!valid_) return MD_BOOK_NOT_LOADED;
    std::string_view bids_text, asks_text;
    Value event_ms, first_id, last_id;
    const bool well_formed = Scanner(text).object([&](std::string_view key, const Value& v) {
        if (key == "E") event_ms = v;
        else if (key == "U") first_id = v;
        else if (key == "u") last_id = v;
        else if (key == "b") bids_text = v.text;
        else if (key == "a") asks_text = v.text;
    });
    std::uint64_t ms = 0, first = 0, last = 0;
    constexpr std::uint64_t kMaxMs = std::numeric_limits<std::int64_t>::max() / 1'000'000;
    valid_ = false;  // until everything below has worked
    if (!well_formed || !number_u64(event_ms, ms) || !number_u64(first_id, first) || !number_u64(last_id, last) ||
        first > last || ms > kMaxMs) {
        return MD_BOOK_MALFORMED;
    }
    if (last <= update_id_) {
        // Already part of the snapshot. Once changes are being applied, ids must not go back.
        valid_ = first_;
        return first_ ? MD_BOOK_OLD : MD_BOOK_GAP;
    }
    // Each message continues exactly where the previous one ended. Only the first one after a snapshot
    // may start earlier, because a snapshot can fall in the middle of a message.
    if (first_ ? first > update_id_ + 1 : first != update_id_ + 1) return MD_BOOK_GAP;

    if (!each_level(bids_text, [&](md_level l) { bids_.set(l); }) ||
        !each_level(asks_text, [&](md_level l) { asks_.set(l); })) {
        return MD_BOOK_MALFORMED;
    }
    update_id_ = last;
    exchange_ts_ns_ = static_cast<std::int64_t>(ms) * 1'000'000;
    first_ = false;
    valid_ = true;
    return check();
}

int OrderBook::check() noexcept {
    int result = MD_BOOK_OK;
    if (!bids_.knows_best(MD_BOOK_TOP) || !asks_.knows_best(MD_BOOK_TOP)) result = MD_BOOK_OUT_OF_RANGE;
    const auto &b = bids_.levels(), &a = asks_.levels();
    if (!b.empty() && !a.empty() && b.back().px >= a.back().px) result = MD_BOOK_CROSSED;
    valid_ = result == MD_BOOK_OK;
    return result;
}

}  // namespace md

struct md_book {
    md::OrderBook book;
};

namespace {
template <typename F>
int guarded(F&& f) noexcept {
    try {
        return f();
    } catch (...) {
        return MD_BOOK_MALFORMED;  // out of memory; the book is already marked invalid
    }
}
}  // namespace

extern "C" {

md_book* md_book_new(void) { return new (std::nothrow) md_book; }
void md_book_free(md_book* b) { delete b; }

int md_book_load(md_book* b, const uint8_t* json, size_t len, size_t limit) {
    return guarded([&] { return b->book.load({reinterpret_cast<const char*>(json), len}, limit); });
}

int md_book_apply(md_book* b, const uint8_t* json, size_t len) {
    return guarded([&] { return b->book.apply({reinterpret_cast<const char*>(json), len}); });
}

int md_book_get(const md_book* b, md_book_top* out) {
    *out = {};
    if (!b->book.valid()) return MD_BOOK_NOT_LOADED;
    out->update_id = b->book.update_id();
    out->exchange_ts_ns = b->book.exchange_ts_ns();
    const auto copy = [](const md::BookSide& side, md_level* to) {
        const auto& levels = side.levels();
        const std::size_t n = std::min<std::size_t>(levels.size(), MD_BOOK_TOP);
        std::copy_n(levels.rbegin(), n, to);
        return static_cast<std::uint32_t>(n);
    };
    out->bid_count = copy(b->book.bids(), out->bids);
    out->ask_count = copy(b->book.asks(), out->asks);
    return MD_BOOK_OK;
}

}  // extern "C"
