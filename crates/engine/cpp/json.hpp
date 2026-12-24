// A small JSON scanner for exchange messages: no allocation, no recursion, safe on arbitrary input.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace md::json {

inline bool is_digit(char c) noexcept { return c >= '0' && c <= '9'; }
inline bool is_ws(char c) noexcept { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }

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

inline bool parse_u64(std::string_view s, std::uint64_t& out) noexcept {
    if (s.empty() || s.size() > 19) return false;  // 19 digits always fit
    std::uint64_t v = 0;
    for (char c : s) {
        if (!is_digit(c)) return false;
        v = v * 10 + static_cast<std::uint64_t>(c - '0');
    }
    out = v;
    return true;
}

inline bool number_u64(const Value& v, std::uint64_t& out) noexcept {
    return v.type == Type::Number && parse_u64(v.text, out);
}

}  // namespace md::json
