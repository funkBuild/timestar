#include "doc_raw.hpp"

#include "doc_scan_simd.hpp"
#include "doc_short_simd.hpp"

#include <array>
#include <bit>
#include <charconv>
#include <cstring>

namespace timestar::docstore::raw {

const char* skipString(const char* p, const char* end) {
    // Inline 16-byte SIMD handles keys and short string values without a libc
    // call; longer strings hand off to memchr.
    const char* q = p + 1;
    int inlineChunks = 0;
    while (inlineChunks < 4 && q + 16 <= end) {
        const uint32_t stop = simd::stringBits16(q).stop;
        if (stop == 0) {
            q += 16;
            ++inlineChunks;
            continue;
        }
        const char* hit = q + std::countr_zero(stop);
        const char ch = *hit;
        if (ch == '"') {
            return hit + 1;
        }
        if (ch == '\\') {
            q = hit + 2;
            if (q > end) {
                return nullptr;
            }
        } else {
            q = hit + 1;
        }
    }
    // memchr finds each candidate quote; it is the closing one when an even
    // number of backslashes precede it.
    while (q < end) {
        q = static_cast<const char*>(std::memchr(q, '"', static_cast<size_t>(end - q)));
        if (!q) {
            return nullptr;
        }
        const char* b = q;
        while (b > p + 1 && b[-1] == '\\') {
            --b;
        }
        if (((q - b) & 1) == 0) {
            return q + 1;
        }
        ++q;
    }
    return nullptr;
}

namespace {

constexpr std::array<uint8_t, 256> makeScalarTokenTable() {
    std::array<uint8_t, 256> t{};
    for (int c = '0'; c <= '9'; ++c) {
        t[static_cast<size_t>(c)] = 1;
    }
    for (char c : std::string_view("-+.eEtrufalsn")) {
        t[static_cast<unsigned char>(c)] = 1;
    }
    return t;
}
constexpr auto kScalarTokenTable = makeScalarTokenTable();

// number / true / false / null: only the characters such a token can hold, so
// that text which is not JSON stops the walk instead of being swallowed up to
// the next delimiter.
const char* skipScalarToken(const char* p, const char* end) {
    while (p < end && kScalarTokenTable[static_cast<unsigned char>(*p)]) {
        ++p;
    }
    return p;
}

template <bool UseSimd>
const char* skipValueImpl(const char* p, const char* end) {
    if (p >= end) {
        return nullptr;
    }
    if (*p == '"') {
        return skipString(p, end);
    }
    if (*p != '{' && *p != '[') {
        return skipScalarToken(p, end);
    }
    const size_t remaining = static_cast<size_t>(end - p);
    if (remaining >= 2 && (p[1] == '}' || p[1] == ']')) {
        return p + 2;  // empty: not worth a call
    }
    const size_t length = (UseSimd && remaining >= 64) ? simd::skipJsonContainer(p, remaining)
                                                       : simd::skipJsonContainerScalar(p, remaining);
    return length == 0 ? nullptr : p + length;
}

}  // namespace

const char* skipValue(const char* p, const char* end) {
    return skipValueImpl<true>(p, end);
}

const char* skipValueScalar(const char* p, const char* end) {
    return skipValueImpl<false>(p, end);
}

Value lookup(std::string_view json, const std::vector<std::string>& quotedSegments) {
    const char* p = json.data();
    const char* const end = p + json.size();
    for (size_t s = 0; s < quotedSegments.size(); ++s) {
        // Here p is at the value the remaining path indexes into.
        if (p >= end) {
            return {Kind::Unsupported, {}};
        }
        if (*p == '[') {
            return {Kind::Unsupported, {}};  // index / "length" semantics: leave to the DOM
        }
        if (*p != '{') {
            return {Kind::Missing, {}};  // a scalar has no fields, truthy or not
        }
        const std::string& want = quotedSegments[s];
        ++p;
        bool found = false;
        if (p < end && *p == '}') {
            return {Kind::Missing, {}};
        }
        while (p < end) {
            if (*p != '"') {
                return {Kind::Unsupported, {}};
            }
            if (static_cast<size_t>(end - p) > want.size() && p[want.size()] == ':' &&
                std::memcmp(p, want.data(), want.size()) == 0) {
                p += want.size() + 1;
                found = true;
                break;
            }
            const char* keyEnd = skipString(p, end);
            if (!keyEnd || keyEnd >= end || *keyEnd != ':') {
                return {Kind::Unsupported, {}};
            }
            p = keyEnd + 1;
            p = skipValue(p, end);
            if (!p || p >= end) {
                return {Kind::Unsupported, {}};
            }
            if (*p == '}') {
                return {Kind::Missing, {}};
            }
            if (*p != ',') {
                return {Kind::Unsupported, {}};
            }
            ++p;
        }
        if (!found) {
            return {Kind::Unsupported, {}};
        }
    }
    if (p >= end) {
        return {Kind::Unsupported, {}};
    }
    switch (*p) {
        case 'n':
            return {Kind::Null, {}};
        case 't':
            return {Kind::True, {}};
        case 'f':
            return {Kind::False, {}};
        case '{':
        case '[': {
            const char* e = skipValue(p, end);
            if (!e) {
                return {Kind::Unsupported, {}};
            }
            return {Kind::Container, std::string_view(p, static_cast<size_t>(e - p))};
        }
        case '"': {
            const char* e = skipString(p, end);
            if (!e) {
                return {Kind::Unsupported, {}};
            }
            return {Kind::String, std::string_view(p + 1, static_cast<size_t>(e - p - 2))};
        }
        default: {
            const char* e = skipScalarToken(p, end);
            if (e == p) {
                return {Kind::Unsupported, {}};
            }
            return {Kind::Number, std::string_view(p, static_cast<size_t>(e - p))};
        }
    }
}

bool unescapeCanonical(std::string_view in, std::string& out) {
    out.clear();
    out.reserve(in.size());
    for (size_t i = 0; i < in.size(); ++i) {
        const char ch = in[i];
        if (ch != '\\') {
            out.push_back(ch);
            continue;
        }
        if (++i >= in.size()) {
            return false;
        }
        switch (in[i]) {
            case '"':
                out.push_back('"');
                break;
            case '\\':
                out.push_back('\\');
                break;
            case 'b':
                out.push_back('\b');
                break;
            case 'f':
                out.push_back('\f');
                break;
            case 'n':
                out.push_back('\n');
                break;
            case 'r':
                out.push_back('\r');
                break;
            case 't':
                out.push_back('\t');
                break;
            case 'u': {
                // Only \u00XX (a control character) is ever written.
                if (i + 4 >= in.size() || in[i + 1] != '0' || in[i + 2] != '0') {
                    return false;
                }
                auto hex = [](char h) -> int {
                    if (h >= '0' && h <= '9')
                        return h - '0';
                    if (h >= 'a' && h <= 'f')
                        return h - 'a' + 10;
                    return -1;
                };
                const int hi = hex(in[i + 3]), lo = hex(in[i + 4]);
                if (hi < 0 || lo < 0) {
                    return false;
                }
                out.push_back(static_cast<char>(hi * 16 + lo));
                i += 4;
                break;
            }
            default:
                return false;
        }
    }
    return true;
}

std::optional<std::string_view> stringBytes(const Value& value, std::string& scratch) {
    if (value.kind != Kind::String) {
        return std::nullopt;
    }
    if (std::memchr(value.text.data(), '\\', value.text.size()) == nullptr) {
        return value.text;
    }
    if (!unescapeCanonical(value.text, scratch)) {
        return std::nullopt;
    }
    return std::string_view(scratch);
}

std::optional<double> numberValue(const Value& value) {
    if (value.kind != Kind::Number || value.text.empty()) {
        return std::nullopt;
    }
    // Plain decimals of at most 15 digits are exactly mantissa / 10^k in
    // IEEE-754 double (both operands are exact doubles), matching from_chars
    // bit-for-bit without its general search.
    static constexpr double kPow10[] = {1e0, 1e1, 1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
                                        1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15};
    const char* q = value.text.data();
    const char* const end = q + value.text.size();
    const bool negative = *q == '-';
    if (negative) {
        ++q;
    }
    uint64_t mantissa = 0;
    int digits = 0;
    while (q < end && *q >= '0' && *q <= '9' && digits < 16) {
        mantissa = mantissa * 10 + static_cast<uint64_t>(*q - '0');
        ++q;
        ++digits;
    }
    int places = 0;
    bool simple = digits > 0;
    if (simple && q < end && *q == '.') {
        ++q;
        while (q < end && *q >= '0' && *q <= '9' && digits < 16) {
            mantissa = mantissa * 10 + static_cast<uint64_t>(*q - '0');
            ++q;
            ++digits;
            ++places;
        }
        simple = places > 0;
    }
    if (simple && digits <= 15 && q == end) {
        const double magnitude =
            places ? static_cast<double>(mantissa) / kPow10[places] : static_cast<double>(mantissa);
        return negative ? -magnitude : magnitude;
    }
    double out = 0;
    const auto res = std::from_chars(value.text.data(), end, out);
    if (res.ec != std::errc{} || res.ptr != end) {
        return std::nullopt;
    }
    return out;
}

}  // namespace timestar::docstore::raw
