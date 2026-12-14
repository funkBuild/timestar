#include "table_value.hpp"

#include "doc_scan_simd.hpp"
#include "doc_short_simd.hpp"
#include "text_out.hpp"

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>

namespace timestar::docstore::table {

// ============================================================== AttrValue

const AttrValue* AttrValue::find(std::string_view name) const {
    for (const auto& [k, v] : map) {
        if (k == name) {
            return &v;
        }
    }
    return nullptr;
}

AttrValue* AttrValue::find(std::string_view name) {
    for (auto& [k, v] : map) {
        if (k == name) {
            return &v;
        }
    }
    return nullptr;
}

AttrValue& AttrValue::set(std::string_view name, AttrValue value) {
    if (auto* existing = find(name)) {
        *existing = std::move(value);
        return *existing;
    }
    map.emplace_back(std::string(name), std::move(value));
    return map.back().second;
}

bool AttrValue::erase(std::string_view name) {
    for (auto it = map.begin(); it != map.end(); ++it) {
        if (it->first == name) {
            map.erase(it);
            return true;
        }
    }
    return false;
}

std::string_view typeName(AttrType type) {
    switch (type) {
        case AttrType::Null:
            return "NULL";
        case AttrType::Bool:
            return "BOOL";
        case AttrType::Number:
            return "N";
        case AttrType::String:
            return "S";
        case AttrType::Binary:
            return "B";
        case AttrType::List:
            return "L";
        case AttrType::Map:
            return "M";
        case AttrType::StringSet:
            return "SS";
        case AttrType::NumberSet:
            return "NS";
        case AttrType::BinarySet:
            return "BS";
    }
    return "";
}

// ================================================================ numbers

namespace {

// value = 0.DIGITS x 10^pointPos; digits carry no leading or trailing zero and
// are empty for zero.
struct Decimal {
    bool negative = false;
    std::string digits;
    int pointPos = 0;

    bool isZero() const { return digits.empty(); }
    bool operator==(const Decimal&) const = default;
};

void trimDecimal(Decimal& d) {
    size_t lead = 0;
    while (lead < d.digits.size() && d.digits[lead] == '0') {
        ++lead;
    }
    d.digits.erase(0, lead);
    d.pointPos -= static_cast<int>(lead);
    while (!d.digits.empty() && d.digits.back() == '0') {
        d.digits.pop_back();
    }
    if (d.digits.empty()) {
        d.pointPos = 0;
        d.negative = false;
    }
}

// [+-]? ( digits [. digits?] | . digits ) ( [eE] [+-]? digits )?
bool textToDecimal(std::string_view text, Decimal& out) {
    size_t i = 0;
    out = {};
    if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
        out.negative = text[i] == '-';
        ++i;
    }
    size_t intDigits = 0;
    while (i < text.size() && text[i] >= '0' && text[i] <= '9') {
        out.digits.push_back(text[i++]);
        ++intDigits;
    }
    size_t fracDigits = 0;
    if (i < text.size() && text[i] == '.') {
        ++i;
        while (i < text.size() && text[i] >= '0' && text[i] <= '9') {
            out.digits.push_back(text[i++]);
            ++fracDigits;
        }
    }
    if (intDigits + fracDigits == 0) {
        return false;
    }
    long exp10 = 0;
    if (i < text.size() && (text[i] == 'e' || text[i] == 'E')) {
        ++i;
        bool expNegative = false;
        if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
            expNegative = text[i] == '-';
            ++i;
        }
        const size_t expStart = i;
        while (i < text.size() && text[i] >= '0' && text[i] <= '9') {
            if (exp10 < 100000) {
                exp10 = exp10 * 10 + (text[i] - '0');
            }
            ++i;
        }
        if (i == expStart) {
            return false;
        }
        if (expNegative) {
            exp10 = -exp10;
        }
    }
    if (i != text.size()) {
        return false;
    }
    out.pointPos = static_cast<int>(static_cast<long>(intDigits) + exp10);
    trimDecimal(out);
    return true;
}

Decimal doubleToDecimal(double value) {
    Decimal d;
    if (value == 0) {
        return d;
    }
    d.negative = value < 0;
    char buf[40];
    const auto res = std::to_chars(buf, buf + sizeof(buf), std::fabs(value), std::chars_format::scientific);
    const std::string_view sci(buf, static_cast<size_t>(res.ptr - buf));
    const size_t ePos = sci.find('e');
    for (size_t i = 0; i < ePos; ++i) {
        if (sci[i] != '.') {
            d.digits.push_back(sci[i]);
        }
    }
    int exp10 = 0;
    const char* p = sci.data() + ePos + 1;
    bool expNegative = false;
    if (*p == '+' || *p == '-') {
        expNegative = *p == '-';
        ++p;
    }
    std::from_chars(p, sci.data() + sci.size(), exp10);
    d.pointPos = (expNegative ? -exp10 : exp10) + 1;
    trimDecimal(d);
    return d;
}

// The double nearest to `d`, or nullopt when it does not print back as `d`.
std::optional<double> decimalToExactDouble(const Decimal& d) {
    if (d.isZero()) {
        return 0.0;
    }
    std::string text;
    text.reserve(d.digits.size() + 12);
    if (d.negative) {
        text.push_back('-');
    }
    text.append("0.");
    text.append(d.digits);
    text.push_back('e');
    text.append(std::to_string(d.pointPos));
    double value = 0;
    const auto res = std::from_chars(text.data(), text.data() + text.size(), value);
    if (res.ec != std::errc() || !std::isfinite(value)) {
        return std::nullopt;
    }
    // Fifteen significant digits always survive a double; past that the
    // digits have to be checked.
    if (d.digits.size() > 15 && doubleToDecimal(value) != d) {
        return std::nullopt;
    }
    return value;
}

void appendDecimalPlain(std::string& out, const Decimal& d) {
    if (d.isZero()) {
        out.push_back('0');
        return;
    }
    if (d.negative) {
        out.push_back('-');
    }
    const int len = static_cast<int>(d.digits.size());
    if (d.pointPos <= 0) {
        out.append("0.");
        out.append(static_cast<size_t>(-d.pointPos), '0');
        out.append(d.digits);
    } else if (d.pointPos >= len) {
        out.append(d.digits);
        out.append(static_cast<size_t>(d.pointPos - len), '0');
    } else {
        out.append(d.digits, 0, static_cast<size_t>(d.pointPos));
        out.push_back('.');
        out.append(d.digits, static_cast<size_t>(d.pointPos), std::string::npos);
    }
}

}  // namespace

std::optional<std::string> parseWireNumber(std::string_view text, double& out) {
    // Fast path for plain decimals of at most 15 significant digits (no
    // exponent, no leading/trailing spaces): avoids 3 temporary std::strings,
    // Decimal normalization, and std::from_chars. Every <=15-digit decimal
    // round-trips through IEEE double with exact precision (DBL_DIG = 15), and
    // mantissa / 10^frac is exact (10^k <= 10^15 < 2^53) for mantissa < 2^53.
    if (!text.empty() && text.size() <= 17) {
        const char* p = text.data();
        const char* const end = p + text.size();
        bool neg = false;
        if (*p == '-') {
            neg = true;
            ++p;
        }
        if (p < end && *p >= '0' && *p <= '9') {
            uint64_t mantissa = 0;
            size_t totalDigits = 0;
            size_t sigDigits = 0;
            bool sawDot = false;
            size_t fracDigits = 0;
            bool fastOk = true;
            while (p < end) {
                const char c = *p++;
                if (c >= '0' && c <= '9') {
                    const uint64_t d = static_cast<uint64_t>(c - '0');
                    ++totalDigits;
                    if (sawDot) {
                        ++fracDigits;
                    }
                    if (sigDigits > 0 || d != 0) {
                        ++sigDigits;
                        if (sigDigits > 15) {
                            fastOk = false;
                            break;
                        }
                        mantissa = mantissa * 10 + d;
                    }
                } else if (c == '.' && !sawDot) {
                    sawDot = true;
                } else {
                    fastOk = false;
                    break;
                }
            }
            if (fastOk && totalDigits > 0 && fracDigits <= 15) {
                if (mantissa == 0) {
                    out = 0.0;
                    return std::nullopt;
                }
                static constexpr double kPow10[16] = {
                    1.0,    1e1,    1e2,    1e3,    1e4,    1e5,    1e6,    1e7,
                    1e8,    1e9,    1e10,   1e11,   1e12,   1e13,   1e14,   1e15,
                };
                double v = static_cast<double>(mantissa);
                if (fracDigits > 0) {
                    v /= kPow10[fracDigits];
                }
                out = neg ? -v : v;
                return std::nullopt;
            }
        }
    }

    Decimal d;
    if (!textToDecimal(text, d)) {
        return "The parameter cannot be converted to a numeric value: " + std::string(text);
    }
    if (d.isZero()) {
        out = 0;
        return std::nullopt;
    }
    if (d.digits.size() > 38) {
        return "Attempting to store more than 38 significant digits in a Number";
    }
    // DynamoDB's range: 1E-130 up to 9.99...E+125.
    if (d.pointPos > 126) {
        return "Number overflow. Attempting to store a number with magnitude larger than supported range";
    }
    if (d.pointPos < -129) {
        return "Number underflow. Attempting to store a number with magnitude smaller than supported range";
    }
    const auto value = decimalToExactDouble(d);
    if (!value) {
        return "Number " + std::string(text) +
               " cannot be stored exactly: this server holds numbers as IEEE doubles (15 to 17 significant digits) "
               "and refuses a value it would have to round";
    }
    out = *value;
    return std::nullopt;
}

void appendPlainNumber(std::string& out, double value) {
    appendDecimalPlain(out, doubleToDecimal(value));
}

std::optional<double> decimalAdd(double a, double b, bool subtract) {
    // Whole numbers below 2^52 add exactly as doubles: every counter.
    constexpr double kWhole = 4503599627370496.0;
    if (std::fabs(a) < kWhole && std::fabs(b) < kWhole && std::trunc(a) == a && std::trunc(b) == b) {
        const double sum = subtract ? a - b : a + b;
        return sum == 0 ? 0.0 : sum;  // never -0
    }
    Decimal da = doubleToDecimal(a);
    Decimal db = doubleToDecimal(b);
    if (subtract && !db.isZero()) {
        db.negative = !db.negative;
    }
    if (db.isZero()) {
        return a;
    }
    if (da.isZero()) {
        return decimalToExactDouble(db);
    }
    // As integers: mantissa x 10^exp.
    const int ea = da.pointPos - static_cast<int>(da.digits.size());
    const int eb = db.pointPos - static_cast<int>(db.digits.size());
    const int e = std::min(ea, eb);
    // Each mantissa has at most 17 digits; 10^38 fits in 127 bits.
    if (ea - e > 20 || eb - e > 20) {
        return std::nullopt;
    }
    auto toInt = [](const Decimal& d, int shift) {
        __int128_t m = 0;
        for (char c : d.digits) {
            m = m * 10 + (c - '0');
        }
        for (int i = 0; i < shift; ++i) {
            m *= 10;
        }
        return d.negative ? -m : m;
    };
    __int128_t sum = toInt(da, ea - e) + toInt(db, eb - e);
    Decimal result;
    if (sum == 0) {
        return 0.0;
    }
    result.negative = sum < 0;
    if (sum < 0) {
        sum = -sum;
    }
    while (sum > 0) {
        result.digits.push_back(static_cast<char>('0' + static_cast<int>(sum % 10)));
        sum /= 10;
    }
    std::reverse(result.digits.begin(), result.digits.end());
    result.pointPos = static_cast<int>(result.digits.size()) + e;
    trimDecimal(result);
    if (result.digits.size() > 38 || result.pointPos > 126 || result.pointPos < -129) {
        return std::nullopt;
    }
    return decimalToExactDouble(result);
}

// ================================================================= binary

namespace {

constexpr char kB64[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

struct B64Table {
    int8_t v[256];
    constexpr B64Table() : v() {
        for (auto& x : v) {
            x = -1;
        }
        for (int i = 0; i < 64; ++i) {
            v[static_cast<unsigned char>(kB64[i])] = static_cast<int8_t>(i);
        }
    }
};
constexpr B64Table kB64Decode;

}  // namespace

bool isCanonicalBase64(std::string_view text) {
    if (text.size() % 4 != 0) {
        return false;
    }
    if (text.empty()) {
        return true;
    }
    size_t body = text.size();
    size_t pad = 0;
    if (text[body - 1] == '=') {
        ++pad;
        if (text[body - 2] == '=') {
            ++pad;
        }
    }
    body -= pad;
    const auto* p = reinterpret_cast<const unsigned char*>(text.data());
    if (body >= 64) {
        if (!simd::isBase64Body(text.data(), body)) {
            return false;
        }
    } else {
        size_t i = 0;
        for (; i + 8 <= body; i += 8) {
            const int8_t acc = static_cast<int8_t>(kB64Decode.v[p[i]] | kB64Decode.v[p[i + 1]] |
                                                   kB64Decode.v[p[i + 2]] | kB64Decode.v[p[i + 3]] |
                                                   kB64Decode.v[p[i + 4]] | kB64Decode.v[p[i + 5]] |
                                                   kB64Decode.v[p[i + 6]] | kB64Decode.v[p[i + 7]]);
            if (acc < 0) [[unlikely]] {
                return false;
            }
        }
        for (; i < body; ++i) {
            if (kB64Decode.v[p[i]] < 0) [[unlikely]] {
                return false;
            }
        }
    }
    // The bits that do not belong to a byte must be zero.
    if (pad == 1) {
        return (kB64Decode.v[p[body - 1]] & 0x03) == 0;
    }
    if (pad == 2) {
        return (kB64Decode.v[p[body - 1]] & 0x0F) == 0;
    }
    return true;
}

std::optional<std::string> base64Decode(std::string_view text) {
    while (!text.empty() && text.back() == '=') {
        text.remove_suffix(1);
    }
    const size_t n = text.size();
    const size_t rem = n & 3;
    if (rem == 1) {
        return std::nullopt;
    }
    const size_t outLen = (n >> 2) * 3 + (rem == 0 ? 0 : rem - 1);
    std::string out;
    bool ok = true;
    const auto decodeInto = [&](char* dst, size_t) -> size_t {
        const auto* src = reinterpret_cast<const unsigned char*>(text.data());
        const size_t full4 = n & ~size_t{3};
        size_t i = 0;
        char* d = dst;
        for (; i + 8 <= full4; i += 8, d += 6) {
            const int8_t a0 = kB64Decode.v[src[i]];
            const int8_t b0 = kB64Decode.v[src[i + 1]];
            const int8_t c0 = kB64Decode.v[src[i + 2]];
            const int8_t d0 = kB64Decode.v[src[i + 3]];
            const int8_t a1 = kB64Decode.v[src[i + 4]];
            const int8_t b1 = kB64Decode.v[src[i + 5]];
            const int8_t c1 = kB64Decode.v[src[i + 6]];
            const int8_t d1 = kB64Decode.v[src[i + 7]];
            if (static_cast<int8_t>(a0 | b0 | c0 | d0 | a1 | b1 | c1 | d1) < 0) [[unlikely]] {
                ok = false;
                return 0;
            }
            const uint32_t w0 = (static_cast<uint32_t>(a0) << 18) | (static_cast<uint32_t>(b0) << 12) |
                                (static_cast<uint32_t>(c0) << 6) | static_cast<uint32_t>(d0);
            const uint32_t w1 = (static_cast<uint32_t>(a1) << 18) | (static_cast<uint32_t>(b1) << 12) |
                                (static_cast<uint32_t>(c1) << 6) | static_cast<uint32_t>(d1);
            d[0] = static_cast<char>((w0 >> 16) & 0xFF);
            d[1] = static_cast<char>((w0 >> 8) & 0xFF);
            d[2] = static_cast<char>(w0 & 0xFF);
            d[3] = static_cast<char>((w1 >> 16) & 0xFF);
            d[4] = static_cast<char>((w1 >> 8) & 0xFF);
            d[5] = static_cast<char>(w1 & 0xFF);
        }
        if (i < full4) {
            const int8_t a0 = kB64Decode.v[src[i]];
            const int8_t b0 = kB64Decode.v[src[i + 1]];
            const int8_t c0 = kB64Decode.v[src[i + 2]];
            const int8_t d0 = kB64Decode.v[src[i + 3]];
            if (static_cast<int8_t>(a0 | b0 | c0 | d0) < 0) [[unlikely]] {
                ok = false;
                return 0;
            }
            const uint32_t w0 = (static_cast<uint32_t>(a0) << 18) | (static_cast<uint32_t>(b0) << 12) |
                                (static_cast<uint32_t>(c0) << 6) | static_cast<uint32_t>(d0);
            d[0] = static_cast<char>((w0 >> 16) & 0xFF);
            d[1] = static_cast<char>((w0 >> 8) & 0xFF);
            d[2] = static_cast<char>(w0 & 0xFF);
            i += 4;
            d += 3;
        }
        if (rem == 2) {
            const int8_t a0 = kB64Decode.v[src[i]];
            const int8_t b0 = kB64Decode.v[src[i + 1]];
            if (static_cast<int8_t>(a0 | b0) < 0) [[unlikely]] {
                ok = false;
                return 0;
            }
            d[0] = static_cast<char>((static_cast<uint32_t>(a0) << 2) | (static_cast<uint32_t>(b0) >> 4));
        } else if (rem == 3) {
            const int8_t a0 = kB64Decode.v[src[i]];
            const int8_t b0 = kB64Decode.v[src[i + 1]];
            const int8_t c0 = kB64Decode.v[src[i + 2]];
            if (static_cast<int8_t>(a0 | b0 | c0) < 0) [[unlikely]] {
                ok = false;
                return 0;
            }
            const uint32_t w0 =
                (static_cast<uint32_t>(a0) << 12) | (static_cast<uint32_t>(b0) << 6) | static_cast<uint32_t>(c0);
            d[0] = static_cast<char>((w0 >> 10) & 0xFF);
            d[1] = static_cast<char>((w0 >> 2) & 0xFF);
        }
        return outLen;
    };
#ifdef __cpp_lib_string_resize_and_overwrite
    out.resize_and_overwrite(outLen, decodeInto);
#else
    out.resize(outLen);
    decodeInto(out.data(), outLen);
#endif
    if (!ok) {
        return std::nullopt;
    }
    return out;
}

std::string base64EncodeCanonical(std::string_view bytes) {
    const size_t n = bytes.size();
    const size_t outLen = (n + 2) / 3 * 4;
    std::string out;
    const auto encodeInto = [&](char* dst, size_t) -> size_t {
        const auto* p = reinterpret_cast<const unsigned char*>(bytes.data());
        size_t i = 0;
        char* d = dst;
        for (; i + 6 <= n; i += 6, d += 8) {
            const uint32_t w0 = (static_cast<uint32_t>(p[i]) << 16) | (static_cast<uint32_t>(p[i + 1]) << 8) | p[i + 2];
            const uint32_t w1 =
                (static_cast<uint32_t>(p[i + 3]) << 16) | (static_cast<uint32_t>(p[i + 4]) << 8) | p[i + 5];
            d[0] = kB64[(w0 >> 18) & 63];
            d[1] = kB64[(w0 >> 12) & 63];
            d[2] = kB64[(w0 >> 6) & 63];
            d[3] = kB64[w0 & 63];
            d[4] = kB64[(w1 >> 18) & 63];
            d[5] = kB64[(w1 >> 12) & 63];
            d[6] = kB64[(w1 >> 6) & 63];
            d[7] = kB64[w1 & 63];
        }
        for (; i + 3 <= n; i += 3, d += 4) {
            const uint32_t w0 = (static_cast<uint32_t>(p[i]) << 16) | (static_cast<uint32_t>(p[i + 1]) << 8) | p[i + 2];
            d[0] = kB64[(w0 >> 18) & 63];
            d[1] = kB64[(w0 >> 12) & 63];
            d[2] = kB64[(w0 >> 6) & 63];
            d[3] = kB64[w0 & 63];
        }
        if (n - i == 1) {
            const uint32_t w0 = static_cast<uint32_t>(p[i]) << 16;
            d[0] = kB64[(w0 >> 18) & 63];
            d[1] = kB64[(w0 >> 12) & 63];
            d[2] = '=';
            d[3] = '=';
        } else if (n - i == 2) {
            const uint32_t w0 = (static_cast<uint32_t>(p[i]) << 16) | (static_cast<uint32_t>(p[i + 1]) << 8);
            d[0] = kB64[(w0 >> 18) & 63];
            d[1] = kB64[(w0 >> 12) & 63];
            d[2] = kB64[(w0 >> 6) & 63];
            d[3] = '=';
        }
        return outLen;
    };
#ifdef __cpp_lib_string_resize_and_overwrite
    out.resize_and_overwrite(outLen, encodeInto);
#else
    out.resize(outLen);
    encodeInto(out.data(), outLen);
#endif
    return out;
}

size_t base64DecodedSize(std::string_view canonical) {
    if (canonical.empty()) {
        return 0;
    }
    size_t n = canonical.size() / 4 * 3;
    if (canonical.back() == '=') {
        --n;
        if (canonical.size() >= 2 && canonical[canonical.size() - 2] == '=') {
            --n;
        }
    }
    return n;
}

// =================================================================== wire

// A BOOL or NULL attribute's value. DynamoDB also takes the word as a string,
// in any case, and clients rely on it (iot-core writes {"BOOL": "true"}).
static std::optional<bool> wireBool(const Json& value) {
    if (const auto* b = value.get_if<bool>()) {
        return *b;
    }
    if (const auto* s = value.get_if<std::string>()) {
        const auto is = [&](std::string_view word) {
            return std::equal(s->begin(), s->end(), word.begin(), word.end(),
                              [](char a, char b) { return (a >= 'A' && a <= 'Z' ? a + 32 : a) == b; });
        };
        if (is("true")) {
            return true;
        }
        if (is("false")) {
            return false;
        }
    }
    return std::nullopt;
}

std::optional<std::string> wireToAttr(const Json& typed, AttrValue& out, int depth) {
    const auto* obj = typed.get_if<JsonObject>();
    if (!obj || obj->empty()) {
        return "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes";
    }
    if (obj->size() != 1) {
        return "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported "
               "datatypes";
    }
    const auto& [tag, value] = *obj->begin();
    out = {};
    if (tag == "S") {
        const auto* s = value.get_if<std::string>();
        if (!s) {
            return "The S attribute value must be a string";
        }
        out.type = AttrType::String;
        out.text = *s;
        return std::nullopt;
    }
    if (tag == "N") {
        const auto* s = value.get_if<std::string>();
        if (!s) {
            return "The N attribute value must be a string holding a number";
        }
        out.type = AttrType::Number;
        return parseWireNumber(*s, out.number);
    }
    if (tag == "B") {
        const auto* s = value.get_if<std::string>();
        if (!s) {
            return "The B attribute value must be a base64 string";
        }
        out.type = AttrType::Binary;
        if (isCanonicalBase64(*s)) {
            out.text = *s;
        } else {
            auto bytes = base64Decode(*s);
            if (!bytes) {
                return "The B attribute value is not valid base64";
            }
            out.text = base64EncodeCanonical(*bytes);
        }
        return std::nullopt;
    }
    if (tag == "BOOL") {
        const auto b = wireBool(value);
        if (!b) {
            return "The BOOL attribute value must be true or false";
        }
        out.type = AttrType::Bool;
        out.boolean = *b;
        return std::nullopt;
    }
    if (tag == "NULL") {
        const auto b = wireBool(value);
        if (!b || !*b) {
            return "One or more parameter values were invalid: Null attribute value types must have the value of true";
        }
        out.type = AttrType::Null;
        return std::nullopt;
    }
    if (tag == "M" || tag == "L") {
        if (depth >= kMaxNesting) {
            return "Nesting Levels have exceeded supported limits";
        }
        if (tag == "M") {
            const auto* m = value.get_if<JsonObject>();
            if (!m) {
                return "The M attribute value must be an object";
            }
            out.type = AttrType::Map;
            out.map.reserve(m->size());
            for (const auto& [name, child] : *m) {
                if (name.empty()) {
                    return "Empty attribute name";
                }
                out.map.emplace_back(name, AttrValue{});
                if (auto err = wireToAttr(child, out.map.back().second, depth + 1)) {
                    return err;
                }
            }
            return std::nullopt;
        }
        const auto* l = value.get_if<JsonArray>();
        if (!l) {
            return "The L attribute value must be an array";
        }
        out.type = AttrType::List;
        out.list.resize(l->size());
        for (size_t i = 0; i < l->size(); ++i) {
            if (auto err = wireToAttr((*l)[i], out.list[i], depth + 1)) {
                return err;
            }
        }
        return std::nullopt;
    }
    if (tag == "SS" || tag == "NS" || tag == "BS") {
        const auto* members = value.get_if<JsonArray>();
        if (!members) {
            return "The " + std::string(tag) + " attribute value must be an array";
        }
        if (members->empty()) {
            return tag == "BS"
                       ? std::string("One or more parameter values were invalid: Binary sets should not be empty")
                       : "One or more parameter values were invalid: An " +
                             std::string(tag == "SS" ? "string" : "number") + " set  may not be empty";
        }
        out.type = tag == "SS" ? AttrType::StringSet : tag == "NS" ? AttrType::NumberSet : AttrType::BinarySet;
        out.list.reserve(members->size());
        for (const auto& member : *members) {
            const auto* text = member.get_if<std::string>();
            if (!text) {
                return "The elements of a " + std::string(tag) + " attribute value must be strings";
            }
            if (tag == "SS") {
                out.list.push_back(AttrValue::ofString(*text));
            } else if (tag == "NS") {
                out.list.push_back(AttrValue::ofNumber(0));
                if (auto err = parseWireNumber(*text, out.list.back().number)) {
                    return err;
                }
            } else {
                auto bytes = base64Decode(*text);
                if (!bytes) {
                    return "The B attribute value is not valid base64";
                }
                out.list.push_back(AttrValue::ofBinary(base64EncodeCanonical(*bytes)));
            }
        }
        if (!normalizeSet(out)) {
            if (tag == "NS") {
                return "Input collection contains duplicates";
            }
            if (tag == "BS") {
                return "One or more parameter values were invalid: Input collection of type BS contains duplicates.";
            }
            std::string listed;
            for (const auto& member : *members) {
                listed += (listed.empty() ? "" : ", ") + *member.get_if<std::string>();
            }
            return "One or more parameter values were invalid: Input collection [" + listed + "] contains duplicates";
        }
        return std::nullopt;
    }
    return "Supplied AttributeValue has an unknown datatype: " + std::string(tag);
}

std::optional<std::string> wireToAttrMap(const Json& object, AttrValue& out) {
    const auto* obj = object.get_if<JsonObject>();
    if (!obj) {
        return "Expected a map of attribute names to attribute values";
    }
    out = AttrValue::ofMap();
    out.map.reserve(obj->size());
    for (const auto& [name, child] : *obj) {
        if (name.empty()) {
            return "Empty attribute name";
        }
        out.map.emplace_back(name, AttrValue{});
        if (auto err = wireToAttr(child, out.map.back().second, 1)) {
            return err;
        }
    }
    return std::nullopt;
}

void appendWire(std::string& out, const AttrValue& value) {
    switch (value.type) {
        case AttrType::Null:
            out.append("{\"NULL\":true}");
            break;
        case AttrType::Bool:
            out.append(value.boolean ? "{\"BOOL\":true}" : "{\"BOOL\":false}");
            break;
        case AttrType::Number:
            out.append("{\"N\":\"");
            appendPlainNumber(out, value.number);
            out.append("\"}");
            break;
        case AttrType::String:
            out.append("{\"S\":");
            appendJsonString(out, value.text);
            out.push_back('}');
            break;
        case AttrType::Binary:
            out.append("{\"B\":\"");
            out.append(value.text);
            out.append("\"}");
            break;
        case AttrType::List: {
            out.append("{\"L\":[");
            bool first = true;
            for (const auto& child : value.list) {
                if (!first) {
                    out.push_back(',');
                }
                first = false;
                appendWire(out, child);
            }
            out.append("]}");
            break;
        }
        case AttrType::Map:
            out.append("{\"M\":");
            appendWireMap(out, value);
            out.push_back('}');
            break;
        case AttrType::StringSet:
        case AttrType::NumberSet:
        case AttrType::BinarySet: {
            out.append("{\"").append(typeName(value.type)).append("\":[");
            bool first = true;
            for (const auto& member : value.list) {
                if (!first) {
                    out.push_back(',');
                }
                first = false;
                if (value.type == AttrType::StringSet) {
                    appendJsonString(out, member.text);
                } else {
                    out.push_back('"');
                    if (value.type == AttrType::NumberSet) {
                        appendPlainNumber(out, member.number);
                    } else {
                        out.append(member.text);
                    }
                    out.push_back('"');
                }
            }
            out.append("]}");
            break;
        }
    }
}

void appendWireMap(std::string& out, const AttrValue& map) {
    out.push_back('{');
    bool first = true;
    for (const auto& [name, child] : map.map) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        appendJsonString(out, name);
        out.push_back(':');
        appendWire(out, child);
    }
    out.push_back('}');
}

// ================================================================= stored

namespace {

void appendStored(std::string& out, const AttrValue& value, bool root) {
    switch (value.type) {
        case AttrType::Null:
            out.append("null");
            break;
        case AttrType::Bool:
            out.append(value.boolean ? "true" : "false");
            break;
        case AttrType::Number:
            appendJsNumber(out, value.number);
            break;
        case AttrType::String:
            appendJsonString(out, value.text);
            break;
        case AttrType::Binary:
            out.append("{\"$b\":\"");
            out.append(value.text);
            out.append("\"}");
            break;
        case AttrType::List: {
            out.push_back('[');
            bool first = true;
            for (const auto& child : value.list) {
                if (!first) {
                    out.push_back(',');
                }
                first = false;
                appendStored(out, child, false);
            }
            out.push_back(']');
            break;
        }
        case AttrType::Map: {
            out.push_back('{');
            if (!root && value.map.size() == 1 && isTypeMarker(value.map.front().first)) {
                // Would read back as a binary or a set: one more '$'.
                std::string escaped = "$" + value.map.front().first;
                appendJsonString(out, escaped);
                out.push_back(':');
                appendStored(out, value.map.front().second, false);
            } else {
                bool first = true;
                for (const auto& [name, child] : value.map) {
                    if (!first) {
                        out.push_back(',');
                    }
                    first = false;
                    appendJsonString(out, name);
                    out.push_back(':');
                    appendStored(out, child, false);
                }
            }
            out.push_back('}');
            break;
        }
        case AttrType::StringSet:
        case AttrType::NumberSet:
        case AttrType::BinarySet: {
            out.append(value.type == AttrType::StringSet   ? "{\"$ss\":["
                       : value.type == AttrType::NumberSet ? "{\"$ns\":["
                                                           : "{\"$bs\":[");
            bool first = true;
            for (const auto& member : value.list) {
                if (!first) {
                    out.push_back(',');
                }
                first = false;
                if (value.type == AttrType::NumberSet) {
                    appendJsNumber(out, member.number);
                } else {
                    appendJsonString(out, member.text);  // base64 has nothing to escape
                }
            }
            out.append("]}");
            break;
        }
    }
}

// A reader for stored text. It accepts exactly what appendStored writes
// (compact, the writer's escapes); anything else is "not a stored item".
class StoredReader {
public:
    explicit StoredReader(std::string_view text) : p_(text.data()), end_(text.data() + text.size()) {}

    bool atEnd() const { return p_ == end_; }

    bool value(AttrValue& out, bool root, int depth) {
        if (p_ == end_ || depth > kMaxNesting + 4) {
            return false;
        }
        out = {};
        switch (*p_) {
            case 'n':
                return literal("null");
            case 't':
                out.type = AttrType::Bool;
                out.boolean = true;
                return literal("true");
            case 'f':
                out.type = AttrType::Bool;
                return literal("false");
            case '"':
                out.type = AttrType::String;
                return string(out.text);
            case '[': {
                ++p_;
                out.type = AttrType::List;
                if (p_ != end_ && *p_ == ']') {
                    ++p_;
                    return true;
                }
                while (true) {
                    out.list.emplace_back();
                    if (!value(out.list.back(), false, depth + 1) || p_ == end_) {
                        return false;
                    }
                    if (*p_ == ',') {
                        ++p_;
                        continue;
                    }
                    if (*p_ == ']') {
                        ++p_;
                        return true;
                    }
                    return false;
                }
            }
            case '{': {
                ++p_;
                out.type = AttrType::Map;
                if (p_ != end_ && *p_ == '}') {
                    ++p_;
                    return true;
                }
                while (true) {
                    out.map.emplace_back();
                    if (!string(out.map.back().first) || p_ == end_ || *p_ != ':') {
                        return false;
                    }
                    ++p_;
                    if (!value(out.map.back().second, false, depth + 1) || p_ == end_) {
                        return false;
                    }
                    if (*p_ == ',') {
                        ++p_;
                        continue;
                    }
                    if (*p_ == '}') {
                        ++p_;
                        break;
                    }
                    return false;
                }
                if (!root && out.map.size() == 1 && isTypeMarker(out.map.front().first)) {
                    auto& [key, inner] = out.map.front();
                    if (key[1] == '$') {
                        key.erase(0, 1);
                        return true;
                    }
                    if (key == "$b") {
                        if (inner.type != AttrType::String) {
                            return false;
                        }
                        std::string base64 = std::move(inner.text);
                        out = AttrValue::ofBinary(std::move(base64));
                        return true;
                    }
                    const AttrType member = key == "$ns" ? AttrType::Number : AttrType::String;
                    if (inner.type != AttrType::List || inner.list.empty()) {
                        return false;
                    }
                    for (auto& element : inner.list) {
                        if (element.type != member) {
                            return false;
                        }
                        if (key == "$bs") {
                            element.type = AttrType::Binary;
                        }
                    }
                    AttrValue set;
                    set.type = key == "$ss"   ? AttrType::StringSet
                               : key == "$ns" ? AttrType::NumberSet
                                              : AttrType::BinarySet;
                    set.list = std::move(inner.list);
                    out = std::move(set);
                }
                return true;
            }
            default:
                out.type = AttrType::Number;
                return number(out.number);
        }
    }

    bool string(std::string& out) {
        if (p_ == end_ || *p_ != '"') {
            return false;
        }
        ++p_;
        while (true) {
            const char* run = p_;
            while (p_ != end_ && *p_ != '"' && *p_ != '\\') {
                ++p_;
            }
            out.append(run, static_cast<size_t>(p_ - run));
            if (p_ == end_) {
                return false;
            }
            if (*p_ == '"') {
                ++p_;
                return true;
            }
            ++p_;  // backslash
            if (p_ == end_) {
                return false;
            }
            switch (*p_++) {
                case '"':
                    out.push_back('"');
                    break;
                case '\\':
                    out.push_back('\\');
                    break;
                case '/':
                    out.push_back('/');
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
                    // The writer only escapes control characters this way.
                    if (end_ - p_ < 4) {
                        return false;
                    }
                    unsigned code = 0;
                    for (int i = 0; i < 4; ++i) {
                        const char c = *p_++;
                        code <<= 4;
                        if (c >= '0' && c <= '9') {
                            code |= static_cast<unsigned>(c - '0');
                        } else if (c >= 'a' && c <= 'f') {
                            code |= static_cast<unsigned>(c - 'a' + 10);
                        } else if (c >= 'A' && c <= 'F') {
                            code |= static_cast<unsigned>(c - 'A' + 10);
                        } else {
                            return false;
                        }
                    }
                    if (code >= 0x80) {
                        return false;
                    }
                    out.push_back(static_cast<char>(code));
                    break;
                }
                default:
                    return false;
            }
        }
    }

private:
    bool literal(std::string_view word) {
        if (static_cast<size_t>(end_ - p_) < word.size() || std::memcmp(p_, word.data(), word.size()) != 0) {
            return false;
        }
        p_ += word.size();
        return true;
    }

    // The numbers the writer produces are overwhelmingly plain decimals of at
    // most 15 significant digits. Such a number is exactly m / 10^k with both
    // m and 10^k doubles, so one division gives the correctly rounded result:
    // the same double from_chars finds, without its search. Everything else
    // (an exponent, more digits) goes to from_chars.
    bool number(double& out) {
        static constexpr double kPow10[] = {1e0, 1e1, 1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
                                            1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15};
        const char* q = p_;
        const bool negative = q != end_ && *q == '-';
        if (negative) {
            ++q;
        }
        uint64_t mantissa = 0;
        int digits = 0;
        while (q != end_ && *q >= '0' && *q <= '9' && digits < 16) {
            mantissa = mantissa * 10 + static_cast<uint64_t>(*q - '0');
            ++q;
            ++digits;
        }
        int places = 0;
        bool simple = digits > 0;
        if (simple && q != end_ && *q == '.') {
            ++q;
            while (q != end_ && *q >= '0' && *q <= '9' && digits < 16) {
                mantissa = mantissa * 10 + static_cast<uint64_t>(*q - '0');
                ++q;
                ++digits;
                ++places;
            }
            simple = places > 0;
        }
        if (simple && digits <= 15) {
            const char next = q != end_ ? *q : '\0';
            const bool continues = (next >= '0' && next <= '9') || next == '.' || (next >= 'a' && next <= 'z') ||
                                   (next >= 'A' && next <= 'Z');
            if (!continues) {
                const double magnitude =
                    places ? static_cast<double>(mantissa) / kPow10[places] : static_cast<double>(mantissa);
                out = negative ? -magnitude : magnitude;
                p_ = q;
                return true;
            }
        }
        const auto res = std::from_chars(p_, end_, out);
        if (res.ec != std::errc() || res.ptr == p_) {
            return false;
        }
        p_ = res.ptr;
        return true;
    }

    const char* p_;
    const char* end_;
};

// Stored text to wire text without building values. Mirrors StoredReader.
class WireTranscoder {
public:
    WireTranscoder(std::string_view text, TextOut& out) : p_(text.data()), end_(text.data() + text.size()), out_(out) {}

    bool atEnd() const { return p_ == end_; }

    // One value, as it stands inside an item.
    bool single() { return value(1); }

    // {"name":value,...} -> {"name":typed,...}
    bool members() {
        if (p_ == end_ || *p_ != '{') {
            return false;
        }
        ++p_;
        out_.put('{');
        if (p_ != end_ && *p_ == '}') {
            ++p_;
            out_.put('}');
            return true;
        }
        while (true) {
            if (!copyString() || p_ == end_ || *p_ != ':') {
                return false;
            }
            ++p_;
            out_.put(':');
            if (!value(1) || p_ == end_) {
                return false;
            }
            if (*p_ == ',') {
                ++p_;
                out_.put(',');
                continue;
            }
            if (*p_ == '}') {
                ++p_;
                out_.put('}');
                return true;
            }
            return false;
        }
    }

private:
    bool value(int depth) {
        if (p_ == end_ || depth > kMaxNesting + 4) {
            return false;
        }
        switch (*p_) {
            case 'n':
                out_.lit("{\"NULL\":true}");
                return literal("null");
            case 't':
                out_.lit("{\"BOOL\":true}");
                return literal("true");
            case 'f':
                out_.lit("{\"BOOL\":false}");
                return literal("false");
            case '"':
                out_.lit("{\"S\":");
                if (!copyString()) {
                    return false;
                }
                out_.put('}');
                return true;
            case '[': {
                ++p_;
                out_.lit("{\"L\":[");
                if (p_ != end_ && *p_ == ']') {
                    ++p_;
                    out_.lit("]}");
                    return true;
                }
                while (true) {
                    if (!value(depth + 1) || p_ == end_) {
                        return false;
                    }
                    if (*p_ == ',') {
                        ++p_;
                        out_.put(',');
                        continue;
                    }
                    if (*p_ == ']') {
                        ++p_;
                        out_.lit("]}");
                        return true;
                    }
                    return false;
                }
            }
            case '{':
                return object(depth);
            default:
                return number();
        }
    }

    // A number written without an exponent is already in DynamoDB's plain
    // form, so the usual one is recognised from its characters and copied:
    // -?(0|[1-9]digits)(.digits)? followed by something that cannot continue
    // a number. Anything else is read as the parsing route reads it.
    bool number() {
        if (end_ - p_ >= 24) {
            const uint32_t sign = *p_ == '-' ? 1U : 0U;
            const simd::NumberBits bits = simd::numberBits16(p_);
            const auto n = static_cast<size_t>(std::countr_one(bits.digits | bits.dots | sign));
            const uint32_t dots = bits.dots & ((1U << n) - 1);
            // sign, then a digit; no leading zero but "0" and "0."; at most
            // one point, not last; and then the end of the value.
            if (n < 16 && n > sign && ((bits.digits >> sign) & 1) != 0 && (dots & (dots - 1)) == 0 &&
                (dots >> (n - 1)) == 0 && (p_[sign] != '0' || n == sign + 1 || p_[sign + 1] == '.') &&
                (p_[n] == ',' || p_[n] == '}' || p_[n] == ']')) {
                out_.lit("{\"N\":\"");
                out_.writeToken(p_, n, end_);
                out_.lit("\"}");
                p_ += n;
                return true;
            }
        }
        return numberBytewise();
    }

    bool numberBytewise() {
        const char* q = p_;
        if (q != end_ && *q == '-') {
            ++q;
        }
        const char* const digits = q;
        while (q != end_ && *q >= '0' && *q <= '9') {
            ++q;
        }
        bool plain = q != digits && (q - digits == 1 || *digits != '0');
        if (plain && q != end_ && *q == '.') {
            const char* const fraction = ++q;
            while (q != end_ && *q >= '0' && *q <= '9') {
                ++q;
            }
            plain = q != fraction;
        }
        if (plain && q != end_) {
            const char c = *q;
            // What from_chars would go on to read, or what would make the
            // token something other than a number.
            plain = c != 'e' && c != 'E' && c != '.' && c != 'x' && c != 'X' && c != 'p' && c != 'P' &&
                    !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z');
        }
        if (plain) {
            out_.lit("{\"N\":\"");
            out_.write(p_, static_cast<size_t>(q - p_));
            out_.lit("\"}");
            p_ = q;
            return true;
        }
        double parsed = 0;
        const auto res = std::from_chars(p_, end_, parsed);
        if (res.ec != std::errc() || res.ptr == p_) {
            return false;
        }
        const std::string_view token(p_, static_cast<size_t>(res.ptr - p_));
        out_.lit("{\"N\":\"");
        if (token.find('e') == std::string_view::npos) {
            out_.write(token);
        } else {
            appendPlainNumber(out_.sync(), parsed);
            out_.resume();
        }
        out_.lit("\"}");
        p_ = res.ptr;
        return true;
    }

    // A nested object: a binary, an escaped one-key map, or an ordinary map.
    bool object(int depth) {
        // Fast check: binary ({"$b":"..."}) and sets ({"$ss":[...]}, ...) all
        // start with "{\"$". Ordinary maps skip both checks with 1 branch.
        if (end_ - p_ > 7 && p_[1] == '"' && p_[2] == '$') [[unlikely]] {
            static constexpr std::string_view kBinaryOpen = "{\"$b\":\"";
            if (std::memcmp(p_, kBinaryOpen.data(), kBinaryOpen.size()) == 0) {
                const char* start = p_ + kBinaryOpen.size();
                // base64 never needs an escape, so a backslash means this is an
                // ordinary map whose first member happens to be named "$b".
                const char* q = static_cast<const char*>(std::memchr(start, '"', static_cast<size_t>(end_ - start)));
                if (q && end_ - q >= 2 && q[1] == '}' &&
                    std::memchr(start, '\\', static_cast<size_t>(q - start)) == nullptr) {
                    out_.lit("{\"B\":\"");
                    out_.write(start, static_cast<size_t>(q - start));
                    out_.lit("\"}");
                    p_ = q + 2;
                    return true;
                }
                // {"$b":"x",...} cannot be written by appendStored (a one-key "$b"
                // map is escaped), but a map that merely STARTS with "$b" and has
                // more members is an ordinary map: fall through.
            }
            if (end_ - p_ > 8 && set()) {
                return true;
            }
        }
        ++p_;
        out_.lit("{\"M\":{");
        if (p_ != end_ && *p_ == '}') {
            ++p_;
            out_.lit("}}");
            return true;
        }
        // An escaped marker key ("$$b", ...) loses one '$' if it turns out to
        // be the map's only member; remember where it was written.
        size_t firstKeyAt = out_.offset();
        bool firstKeyIsEscapedMarker = false;
        bool firstKeyIsMarker = false;
        size_t members = 0;
        while (true) {
            const size_t keyAt = out_.offset();
            if (!copyString() || p_ == end_ || *p_ != ':') {
                return false;
            }
            if (members == 0) {
                // The key as written: "\"...\"" with no escapes if it is a marker.
                const std::string_view written(out_.data() + keyAt + 1, out_.offset() - keyAt - 2);
                firstKeyIsMarker = isTypeMarker(written);
                firstKeyIsEscapedMarker = firstKeyIsMarker && written[1] == '$';
                firstKeyAt = keyAt;
            }
            ++members;
            ++p_;
            out_.put(':');
            if (!value(depth + 1) || p_ == end_) {
                return false;
            }
            if (*p_ == ',') {
                ++p_;
                out_.put(',');
                continue;
            }
            if (*p_ == '}') {
                ++p_;
                break;
            }
            return false;
        }
        if (members == 1 && firstKeyIsMarker && !firstKeyIsEscapedMarker) {
            return false;  // neither a binary nor a set, and never written as a map
        }
        if (members == 1 && firstKeyIsEscapedMarker) {
            out_.sync().erase(firstKeyAt + 1, 1);
            out_.resume();
        }
        out_.lit("}}");
        return true;
    }

    // {"$ss":["a"]} -> {"SS":["a"]}, and the number and binary sets. False,
    // with nothing read or written, for anything else: a map that only starts
    // with such a name is an ordinary map.
    bool set() {
        const char* const start = p_;
        const size_t mark = out_.offset();
        const std::string_view open(p_, 8);  // the caller checked the length
        const bool numbers = open == "{\"$ns\":[";
        if (open == "{\"$ss\":[") {
            out_.lit("{\"SS\":[");
        } else if (numbers) {
            out_.lit("{\"NS\":[");
        } else if (open == "{\"$bs\":[") {
            out_.lit("{\"BS\":[");
        } else {
            return false;
        }
        p_ += 8;
        bool ok = true;
        while (ok) {
            if (!numbers) {
                ok = copyString();
            } else {
                double member = 0;
                const auto res = std::from_chars(p_, end_, member);
                ok = res.ec == std::errc() && res.ptr != p_;
                if (ok) {
                    p_ = res.ptr;
                    out_.put('"');
                    appendPlainNumber(out_.sync(), member);
                    out_.resume();
                    out_.put('"');
                }
            }
            if (ok && p_ != end_ && *p_ == ',') {
                ++p_;
                out_.put(',');
                continue;
            }
            break;
        }
        if (ok && end_ - p_ >= 2 && p_[0] == ']' && p_[1] == '}') {
            p_ += 2;
            out_.lit("]}");
            return true;
        }
        p_ = start;
        out_.rewind(mark);
        return false;
    }

    // Copies a JSON string token verbatim (the stored escapes are valid wire escapes).
    bool copyString() {
        if (p_ == end_ || *p_ != '"') {
            return false;
        }
        const char* start = p_;
        ++p_;
        // Inline 16-byte SIMD handles keys and typical values up to 64 bytes
        // (UUIDs, timestamps, URLs, short strings) without a libc memchr call.
        for (int chunks = 0; chunks < 4 && end_ - p_ >= 16; ++chunks) {
            const simd::StringBits bits = simd::stringBits16(p_);
            if (bits.stop == 0) {
                p_ += 16;
                continue;
            }
            const int n = std::countr_zero(bits.stop);
            if (p_[n] == '"') {
                p_ += n + 1;
                out_.writeToken(start, static_cast<size_t>(p_ - start), end_);
                return true;
            }
            if (p_[n] == '\\') {
                p_ += n + 2;
                if (p_ > end_) {
                    return false;
                }
                continue;
            }
            p_ += n + 1;
        }
        while (p_ != end_) {
            const void* hit = std::memchr(p_, '"', static_cast<size_t>(end_ - p_));
            if (!hit) {
                return false;
            }
            const char* quote = static_cast<const char*>(hit);
            // A quote preceded by an odd run of backslashes is escaped.
            size_t slashes = 0;
            for (const char* b = quote; b != start + 1 && b[-1] == '\\'; --b) {
                ++slashes;
            }
            p_ = quote + 1;
            if (slashes % 2 == 0) {
                out_.write(start, static_cast<size_t>(p_ - start));
                return true;
            }
        }
        return false;
    }

    bool literal(std::string_view word) {
        if (static_cast<size_t>(end_ - p_) < word.size() || std::memcmp(p_, word.data(), word.size()) != 0) {
            return false;
        }
        p_ += word.size();
        return true;
    }

    const char* p_;
    const char* end_;
    TextOut& out_;
};

}  // namespace

bool isTypeMarker(std::string_view key) {
    const size_t dollars = key.find_first_not_of('$');
    if (dollars == 0 || dollars == std::string_view::npos) {
        return false;
    }
    const std::string_view name = key.substr(dollars);
    return name == "b" || name == "ss" || name == "ns" || name == "bs";
}

namespace {

// Members of one set type: numbers by value, strings and binaries by byte.
bool memberLess(const AttrValue& a, const AttrValue& b) {
    return attrCompare(a, b).value_or(0) < 0;
}

// A binary set's order is that of the bytes, and decoding at every comparison
// would be wasteful: sort by them once.
void sortMembers(AttrValue& set) {
    if (set.type != AttrType::BinarySet) {
        std::sort(set.list.begin(), set.list.end(), memberLess);
        return;
    }
    std::vector<std::pair<std::string, size_t>> order(set.list.size());
    for (size_t i = 0; i < order.size(); ++i) {
        order[i] = {base64Decode(set.list[i].text).value_or(std::string()), i};
    }
    std::sort(order.begin(), order.end());
    AttrList sorted;
    sorted.reserve(order.size());
    for (const auto& [bytes, i] : order) {
        sorted.push_back(std::move(set.list[i]));
    }
    set.list = std::move(sorted);
}

}  // namespace

bool normalizeSet(AttrValue& set) {
    sortMembers(set);
    return std::adjacent_find(set.list.begin(), set.list.end(), attrEquals) == set.list.end();
}

void uniteSets(AttrValue& set, const AttrValue& other) {
    const size_t had = set.list.size();
    for (const auto& member : other.list) {
        const auto end = set.list.begin() + static_cast<std::ptrdiff_t>(had);
        const auto at = std::lower_bound(set.list.begin(), end, member, memberLess);
        if (at == end || !attrEquals(*at, member)) {
            set.list.push_back(member);
        }
    }
    // Both parts are in order.
    std::inplace_merge(set.list.begin(), set.list.begin() + static_cast<std::ptrdiff_t>(had), set.list.end(),
                       memberLess);
}

void subtractSet(AttrValue& set, const AttrValue& other) {
    std::erase_if(set.list, [&other](const AttrValue& member) {
        const auto at = std::lower_bound(other.list.begin(), other.list.end(), member, memberLess);
        return at != other.list.end() && attrEquals(*at, member);
    });
}

void appendStoredItem(std::string& out, const AttrValue& item) {
    appendStored(out, item, true);
}

void appendStoredValue(std::string& out, const AttrValue& value) {
    appendStored(out, value, false);
}

bool parseStoredItem(std::string_view text, AttrValue& out) {
    StoredReader reader(text);
    if (text.empty() || text.front() != '{') {
        return false;
    }
    return reader.value(out, true, 0) && reader.atEnd() && out.type == AttrType::Map;
}

bool storedItemToWire(std::string& out, std::string_view text) {
    const size_t mark = out.size();
    bool ok = false;
    {
        // The wire form is the stored form plus a type tag around each value.
        TextOut cursor(out, text.size() + text.size() / 2 + 64);
        WireTranscoder transcoder(text, cursor);
        ok = transcoder.members() && transcoder.atEnd();
    }
    if (!ok) {
        out.resize(mark);
    }
    return ok;
}

bool storedValueToWire(std::string& out, std::string_view text) {
    const size_t mark = out.size();
    bool ok = false;
    {
        TextOut cursor(out, text.size() + text.size() / 2 + 32);
        WireTranscoder transcoder(text, cursor);
        ok = transcoder.single() && transcoder.atEnd();
    }
    if (!ok) {
        out.resize(mark);
    }
    return ok;
}

// ============================================================= comparison

bool attrEquals(const AttrValue& a, const AttrValue& b) {
    if (a.type != b.type) {
        return false;
    }
    switch (a.type) {
        case AttrType::Null:
            return true;
        case AttrType::Bool:
            return a.boolean == b.boolean;
        case AttrType::Number:
            return a.number == b.number;
        case AttrType::String:
        case AttrType::Binary:
            return a.text == b.text;
        case AttrType::List:
        case AttrType::StringSet:
        case AttrType::NumberSet:
        case AttrType::BinarySet:  // in order on both sides
            if (a.list.size() != b.list.size()) {
                return false;
            }
            for (size_t i = 0; i < a.list.size(); ++i) {
                if (!attrEquals(a.list[i], b.list[i])) {
                    return false;
                }
            }
            return true;
        case AttrType::Map:
            if (a.map.size() != b.map.size()) {
                return false;
            }
            for (const auto& [name, value] : a.map) {
                const AttrValue* other = b.find(name);
                if (!other || !attrEquals(value, *other)) {
                    return false;
                }
            }
            return true;
    }
    return false;
}

std::optional<int> attrCompare(const AttrValue& a, const AttrValue& b) {
    if (a.type != b.type) {
        return std::nullopt;
    }
    if (a.type == AttrType::Number) {
        return a.number < b.number ? -1 : (a.number > b.number ? 1 : 0);
    }
    if (a.type == AttrType::String) {
        const int c = a.text.compare(b.text);  // char_traits<char>::compare is unsigned
        return c < 0 ? -1 : (c > 0 ? 1 : 0);
    }
    if (a.type == AttrType::Binary) {
        const auto da = base64Decode(a.text);
        const auto db = base64Decode(b.text);
        if (!da || !db) {
            return std::nullopt;
        }
        const int c = da->compare(*db);
        return c < 0 ? -1 : (c > 0 ? 1 : 0);
    }
    return std::nullopt;
}

// ============================================================== key bytes

void appendKeyNumber(std::string& out, double value) {
    if (value == 0) {
        value = 0;  // -0 and +0 are one key
    }
    uint64_t bits = std::bit_cast<uint64_t>(value);
    bits = (bits & (uint64_t{1} << 63)) ? ~bits : (bits | (uint64_t{1} << 63));
    char buf[8];
    for (int i = 0; i < 8; ++i) {
        buf[i] = static_cast<char>((bits >> (56 - 8 * i)) & 0xFF);
    }
    out.append(buf, 8);
}

double decodeKeyNumber(std::string_view eightBytes) {
    uint64_t bits = 0;
    for (int i = 0; i < 8; ++i) {
        bits = (bits << 8) | static_cast<unsigned char>(eightBytes[static_cast<size_t>(i)]);
    }
    bits = (bits & (uint64_t{1} << 63)) ? (bits & ~(uint64_t{1} << 63)) : ~bits;
    return std::bit_cast<double>(bits);
}

void appendKeyStringEscaped(std::string& out, std::string_view s) {
    size_t from = 0;
    while (true) {
        const size_t nul = s.find('\0', from);
        if (nul == std::string_view::npos) {
            out.append(s, from, std::string_view::npos);
            return;
        }
        out.append(s, from, nul - from);
        out.push_back('\0');
        out.push_back('\xFF');
        from = nul + 1;
    }
}

void appendKeyStringTerminated(std::string& out, std::string_view s) {
    appendKeyStringEscaped(out, s);
    out.push_back('\0');
    out.push_back('\0');
}

std::optional<std::string> takeKeyString(std::string_view& key) {
    std::string out;
    size_t i = 0;
    while (i < key.size()) {
        if (key[i] != '\0') {
            out.push_back(key[i++]);
            continue;
        }
        if (i + 1 >= key.size()) {
            return std::nullopt;
        }
        if (key[i + 1] == '\0') {
            key.remove_prefix(i + 2);
            return out;
        }
        if (key[i + 1] != '\xFF') {
            return std::nullopt;
        }
        out.push_back('\0');
        i += 2;
    }
    return std::nullopt;
}

}  // namespace timestar::docstore::table
