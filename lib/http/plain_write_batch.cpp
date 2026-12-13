#include "plain_write_batch.hpp"

#include <array>
#include <charconv>
#include <limits>
#include <system_error>

namespace timestar::http {

namespace {

inline bool isDigit(char c) noexcept {
    return static_cast<unsigned char>(c - '0') <= 9u;
}

inline void skipWs(const char*& p, const char* end) noexcept {
    while (p < end && (*p == ' ' || *p == '\n' || *p == '\r' || *p == '\t')) {
        ++p;
    }
}

// Whitespace, then exactly `c`.
inline bool expect(const char*& p, const char* end, char c) noexcept {
    skipWs(p, end);
    if (p < end && *p == c) {
        ++p;
        return true;
    }
    return false;
}

// Lookup table for readPlainString: 0 = plain printable ASCII (no quote/backslash),
// 1 = closing '"', 2 = disallowed (control / non-ASCII / '\\').
inline constexpr std::array<uint8_t, 256> kPlainStrLut = []() {
    std::array<uint8_t, 256> t{};
    for (int i = 0; i < 256; ++i) {
        if (i == '"') {
            t[i] = 1;
        } else if (i < 0x20 || i > 0x7E || i == '\\') {
            t[i] = 2;
        } else {
            t[i] = 0;
        }
    }
    return t;
}();

// Exact IEEE-754 powers of ten up to 10^22 (every entry is exact in double).
inline constexpr double kPow10[16] = {
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
};

// A string of printable ASCII with no escapes. Anything else — an escape, a
// control character, a non-ASCII byte — is left to the DOM parser, which owns
// unescaping and UTF-8 validation.
inline bool readPlainString(const char*& p, const char* end, std::string_view& out) noexcept {
    skipWs(p, end);
    if (p >= end || *p != '"') {
        return false;
    }
    const char* const start = ++p;
    while (p < end) {
        const uint8_t cls = kPlainStrLut[static_cast<unsigned char>(*p)];
        if (cls != 0) {
            if (cls == 1) {
                out = std::string_view(start, static_cast<size_t>(p - start));
                ++p;
                return true;
            }
            return false;
        }
        ++p;
    }
    return false;
}

// A field value: number, true/false, or plain string.
inline bool readScalar(const char*& p, const char* end, PlainField& field) noexcept {
    skipWs(p, end);
    if (p >= end) {
        return false;
    }
    const char c = *p;
    if (c == '"') {
        field.kind = PlainField::Kind::String;
        field.integer = 0;
        return readPlainString(p, end, field.text);
    }
    if (c == 't') {
        if (end - p < 4 || std::string_view(p, 4) != "true") {
            return false;
        }
        p += 4;
        field.kind = PlainField::Kind::Boolean;
        field.integer = 0;
        field.boolean = true;
        return true;
    }
    if (c == 'f') {
        if (end - p < 5 || std::string_view(p, 5) != "false") {
            return false;
        }
        p += 5;
        field.kind = PlainField::Kind::Boolean;
        field.integer = 0;
        field.boolean = false;
        return true;
    }
    if (c != '-' && !isDigit(c)) {
        return false;  // null, array, object, or not JSON at all
    }

    const char* const start = p;
    const bool neg = (*p == '-');
    if (neg) {
        ++p;
    }
    if (p >= end) {
        return false;
    }
    uint64_t mantissa = 0;
    size_t sigDigits = 0;
    bool overflow = false;
    if (*p == '0') {
        ++p;
    } else if (*p >= '1' && *p <= '9') {
        do {
            const uint64_t d = static_cast<uint64_t>(*p - '0');
            if (sigDigits < 18) {
                mantissa = mantissa * 10 + d;
                ++sigDigits;
            } else {
                overflow = true;
            }
            ++p;
        } while (p < end && isDigit(*p));
    } else {
        return false;
    }
    bool hasFraction = false;
    size_t fracDigits = 0;
    if (p < end && *p == '.') {
        ++p;
        if (p >= end || !isDigit(*p)) {
            return false;
        }
        do {
            const uint64_t d = static_cast<uint64_t>(*p - '0');
            if (sigDigits < 15 && fracDigits < 15) {
                mantissa = mantissa * 10 + d;
                if (mantissa != 0) {
                    ++sigDigits;
                }
            } else {
                overflow = true;
            }
            ++fracDigits;
            ++p;
        } while (p < end && isDigit(*p));
        hasFraction = true;
    }
    bool hasExponent = false;
    if (p < end && (*p == 'e' || *p == 'E')) {
        ++p;
        if (p < end && (*p == '+' || *p == '-')) {
            ++p;
        }
        if (p >= end || !isDigit(*p)) {
            return false;
        }
        do {
            ++p;
        } while (p < end && isDigit(*p));
        hasExponent = true;
    }

    if (!hasFraction) {
        if (hasExponent) {
            return false;  // "1e5": integer or double is the DOM's call
        }
        if (!overflow) {
            if (mantissa == 0 && neg) {
                return false;  // "-0" left to DOM
            }
            field.kind = PlainField::Kind::Integer;
            field.integer = neg ? -static_cast<int64_t>(mantissa) : static_cast<int64_t>(mantissa);
            return true;
        }
        // 19+ digits: verify exact int64 range via from_chars.
        int64_t value = 0;
        const auto [ptr, ec] = std::from_chars(start, p, value);
        if (ec != std::errc() || ptr != p || (value == 0 && neg)) {
            return false;
        }
        field.kind = PlainField::Kind::Integer;
        field.integer = value;
        return true;
    }
    // Clinger fast path: mantissa < 2^53 (<= 15 digits) and fracDigits <= 15
    // with no exponent -> exact IEEE-754 double via single division by kPow10.
    if (!hasExponent && !overflow && sigDigits <= 15 && fracDigits <= 15) {
        double v = static_cast<double>(mantissa) / kPow10[fracDigits];
        if (neg) {
            v = -v;
        }
        field.kind = PlainField::Kind::Float;
        field.real = v;
        return true;
    }
    double value = 0.0;
    const auto [ptr, ec] = std::from_chars(start, p, value, std::chars_format::general);
    if (ec != std::errc() || ptr != p) {
        return false;  // overflow / underflow: let the DOM parser decide
    }
    field.kind = PlainField::Kind::Float;
    field.real = value;
    return true;
}

// A timestamp: a non-negative integer that fits uint64.
// Single-pass accumulation avoids scanning 19 digits twice.
inline bool readTimestamp(const char*& p, const char* end, uint64_t& out) noexcept {
    skipWs(p, end);
    if (p >= end || !isDigit(*p)) {
        return false;
    }
    if (*p == '0') {
        ++p;
        if (p < end && (isDigit(*p) || *p == '.' || *p == 'e' || *p == 'E')) {
            return false;
        }
        out = 0;
        return true;
    }
    uint64_t acc = static_cast<uint64_t>(*p - '0');
    ++p;
    size_t digits = 1;
    while (p < end && isDigit(*p)) {
        const uint64_t d = static_cast<uint64_t>(*p - '0');
        if (digits < 19) [[likely]] {
            acc = acc * 10 + d;
        } else if (digits == 19) {
            if (acc > (std::numeric_limits<uint64_t>::max() - d) / 10) {
                return false;
            }
            acc = acc * 10 + d;
        } else {
            return false;
        }
        ++digits;
        ++p;
    }
    if (p < end && (*p == '.' || *p == 'e' || *p == 'E')) {
        return false;
    }
    out = acc;
    return true;
}

// {"k":"v",...} with distinct keys; may be empty.
inline bool readTags(const char*& p, const char* end, PlainWriteBatch& out) {
    if (!expect(p, end, '{')) {
        return false;
    }
    const size_t first = out.tags.size();
    skipWs(p, end);
    if (p < end && *p == '}') {
        ++p;
        return true;
    }
    for (;;) {
        PlainTag tag;
        if (!readPlainString(p, end, tag.key) || !expect(p, end, ':') || !readPlainString(p, end, tag.value)) {
            return false;
        }
        for (size_t i = first; i < out.tags.size(); ++i) {
            if (out.tags[i].key == tag.key) {
                return false;  // repeated key: which one wins is the DOM's call
            }
        }
        out.tags.push_back(tag);
        skipWs(p, end);
        if (p >= end) {
            return false;
        }
        if (*p == ',') {
            ++p;
            continue;
        }
        if (*p == '}') {
            ++p;
            return true;
        }
        return false;
    }
}

// {"name":scalar,...} with distinct names; at least one.
inline bool readFields(const char*& p, const char* end, PlainWriteBatch& out) {
    if (!expect(p, end, '{')) {
        return false;
    }
    const size_t first = out.fields.size();
    for (;;) {
        PlainField field;
        if (!readPlainString(p, end, field.name) || !expect(p, end, ':') || !readScalar(p, end, field)) {
            return false;
        }
        for (size_t i = first; i < out.fields.size(); ++i) {
            if (out.fields[i].name == field.name) {
                return false;
            }
        }
        out.fields.push_back(field);
        skipWs(p, end);
        if (p >= end) {
            return false;
        }
        if (*p == ',') {
            ++p;
            continue;
        }
        if (*p == '}') {
            ++p;
            return true;
        }
        return false;
    }
}

// One write object: measurement and fields required, tags and timestamp
// optional, each key at most once, nothing else.
inline bool readWrite(const char*& p, const char* end, PlainWriteBatch& out) {
    if (!expect(p, end, '{')) {
        return false;
    }
    PlainWrite write{};
    write.tagsBegin = write.tagsEnd = static_cast<uint32_t>(out.tags.size());
    write.fieldsBegin = write.fieldsEnd = static_cast<uint32_t>(out.fields.size());
    bool haveMeasurement = false;
    bool haveTags = false;
    bool haveFields = false;

    for (;;) {
        std::string_view key;
        if (!readPlainString(p, end, key) || !expect(p, end, ':')) {
            return false;
        }
        if (key == "measurement") {
            if (haveMeasurement || !readPlainString(p, end, write.measurement)) {
                return false;
            }
            haveMeasurement = true;
        } else if (key == "tags") {
            if (haveTags || !readTags(p, end, out)) {
                return false;
            }
            haveTags = true;
            write.tagsEnd = static_cast<uint32_t>(out.tags.size());
        } else if (key == "fields") {
            // Tags and fields are stored as contiguous runs, so a write's
            // fields must not interleave with another key's entries — they
            // cannot: each object is read to its end before the next key.
            if (haveFields || !readFields(p, end, out)) {
                return false;
            }
            haveFields = true;
            write.fieldsEnd = static_cast<uint32_t>(out.fields.size());
        } else if (key == "timestamp") {
            if (write.hasTimestamp || !readTimestamp(p, end, write.timestamp)) {
                return false;
            }
            write.hasTimestamp = true;
        } else {
            return false;  // timestamps, field_types, anything unknown
        }

        skipWs(p, end);
        if (p >= end) {
            return false;
        }
        if (*p == ',') {
            ++p;
            continue;
        }
        if (*p == '}') {
            ++p;
            break;
        }
        return false;
    }

    if (!haveMeasurement || !haveFields) {
        return false;
    }
    out.writes.push_back(write);
    return true;
}

}  // namespace

bool scanPlainWriteBatch(std::string_view body, PlainWriteBatch& out, size_t maxWrites) {
    out.clear();
    // Offsets into the flat arrays are 32-bit.
    if (body.size() >= (size_t{1} << 32)) {
        return false;
    }
    const char* p = body.data();
    const char* const end = p + body.size();

    std::string_view key;
    if (!expect(p, end, '{') || !readPlainString(p, end, key) || key != "writes" || !expect(p, end, ':') ||
        !expect(p, end, '[')) {
        return false;
    }
    // It is a batch: size the arrays once from the body (a scalar write runs
    // ~100-140 bytes; undershooting just grows).
    out.writes.reserve(body.size() / 96 + 1);
    out.tags.reserve(body.size() / 64 + 1);
    out.fields.reserve(body.size() / 96 + 1);
    for (;;) {
        if (out.writes.size() >= maxWrites || !readWrite(p, end, out)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end) {
            return false;
        }
        if (*p == ',') {
            ++p;
            continue;
        }
        if (*p == ']') {
            ++p;
            break;
        }
        return false;
    }
    if (!expect(p, end, '}')) {
        return false;
    }
    skipWs(p, end);
    return p == end;
}

}  // namespace timestar::http
