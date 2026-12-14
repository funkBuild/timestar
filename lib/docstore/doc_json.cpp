#include "doc_json.hpp"

#include "doc_json_simd.hpp"

#include <charconv>
#include <cmath>
#include <cstring>

namespace timestar::docstore {

std::optional<std::string> parseJson(std::string_view text, Json& out) {
    static constexpr glz::opts kOpts{.null_terminated = false};
    auto ec = glz::read<kOpts>(out, text);
    if (ec) {
        return glz::format_error(ec, text);
    }
    return std::nullopt;
}

void appendJsNumber(std::string& out, double value) {
    // Nearly every number in a document is a whole number or a decimal with a
    // few places. Both are written from integer digits, without the
    // shortest-digits search, when that is provably what the search would
    // find (appendJsNumberGeneral is the definition;
    // ShortNumbersAreWrittenAsTheGeneralWriterWritesThem compares them).
    const double magnitude = std::fabs(value);
    // Below 2^53 every whole number is a double and prints as its own digits.
    if (magnitude < 9007199254740992.0 && magnitude > 0) {
        char buf[24];
        const auto whole = static_cast<uint64_t>(magnitude);
        if (static_cast<double>(whole) == magnitude) {
            if (value < 0) {
                out.push_back('-');
            }
            const auto res = std::to_chars(buf, buf + sizeof(buf), whole);
            out.append(buf, static_cast<size_t>(res.ptr - buf));
            return;
        }
        // d / 10^k, for the smallest k that names this double. A decimal of at
        // most 15 significant digits names exactly one double and no other
        // such decimal names the same one, so when d / 10^k reads back as
        // `value` its digits are the shortest there are: any decimal with
        // fewer places was tried first and did not read back.
        static constexpr double kScale[] = {10.0, 100.0, 1000.0, 10000.0};
        for (size_t k = 0; k < std::size(kScale); ++k) {
            const double scaled = magnitude * kScale[k];
            if (scaled >= 1e15) {
                break;
            }
            const double rounded = std::nearbyint(scaled);
            if (rounded / kScale[k] != magnitude) {
                continue;
            }
            const auto digitsValue = static_cast<uint64_t>(rounded);
            if (digitsValue % 10 == 0) {
                break;  // cannot happen for the smallest k; leave it to the general writer
            }
            const auto res = std::to_chars(buf, buf + sizeof(buf), digitsValue);
            const size_t count = static_cast<size_t>(res.ptr - buf);
            const size_t places = k + 1;
            if (value < 0) {
                out.push_back('-');
            }
            if (count > places) {
                out.append(buf, count - places);
                out.push_back('.');
                out.append(buf + count - places, places);
            } else {
                out.append("0.");
                out.append(places - count, '0');
                out.append(buf, count);
            }
            return;
        }
    }
    appendJsNumberGeneral(out, value);
}

void appendJsNumberGeneral(std::string& out, double value) {
    if (std::isnan(value)) {
        out.append("NaN");
        return;
    }
    if (std::isinf(value)) {
        out.append(value < 0 ? "-Infinity" : "Infinity");
        return;
    }
    if (value == 0) {
        out.push_back('0');  // +0 and -0
        return;
    }
    if (value < 0) {
        out.push_back('-');
        value = -value;
    }

    // Shortest round-trip digits in scientific form: d[.ddd]e±XX
    char buf[40];
    const auto res = std::to_chars(buf, buf + sizeof(buf), value, std::chars_format::scientific);
    const std::string_view sci(buf, static_cast<size_t>(res.ptr - buf));
    const size_t ePos = sci.find('e');
    char digits[24];
    size_t k = 0;
    for (size_t i = 0; i < ePos; ++i) {
        if (sci[i] != '.') {
            digits[k++] = sci[i];
        }
    }
    int exp10 = 0;
    {
        const char* p = sci.data() + ePos + 1;
        bool neg = false;
        if (*p == '+' || *p == '-') {
            neg = *p == '-';
            ++p;
        }
        std::from_chars(p, sci.data() + sci.size(), exp10);
        if (neg) {
            exp10 = -exp10;
        }
    }
    const int n = exp10 + 1;  // position of the decimal point relative to the digit string
    const int ki = static_cast<int>(k);

    if (ki <= n && n <= 21) {
        out.append(digits, k);
        out.append(static_cast<size_t>(n - ki), '0');
    } else if (0 < n && n <= 21) {
        out.append(digits, static_cast<size_t>(n));
        out.push_back('.');
        out.append(digits + n, k - static_cast<size_t>(n));
    } else if (-6 < n && n <= 0) {
        out.append("0.");
        out.append(static_cast<size_t>(-n), '0');
        out.append(digits, k);
    } else {
        out.push_back(digits[0]);
        if (k > 1) {
            out.push_back('.');
            out.append(digits + 1, k - 1);
        }
        out.push_back('e');
        const int e = n - 1;
        out.push_back(e < 0 ? '-' : '+');
        char ebuf[8];
        const auto er = std::to_chars(ebuf, ebuf + sizeof(ebuf), e < 0 ? -e : e);
        out.append(ebuf, static_cast<size_t>(er.ptr - ebuf));
    }
}

void appendJsonString(std::string& out, std::string_view s) {
    static constexpr char kHex[] = "0123456789abcdef";
    // Below this the dispatch call costs more than the bytes it would scan
    // (object keys and short values are almost all under it).
    static constexpr size_t kSimdMinBytes = 32;
    out.push_back('"');
    const char* p = s.data();
    size_t remaining = s.size();
    while (remaining > 0) {
        // Copy the run that needs no escaping in one go.
        const size_t clean =
            remaining >= kSimdMinBytes ? simd::findJsonEscape(p, remaining) : simd::findJsonEscapeScalar(p, remaining);
        out.append(p, clean);
        p += clean;
        remaining -= clean;
        if (remaining == 0) {
            break;
        }
        const auto c = static_cast<unsigned char>(*p);
        switch (c) {
            case '"':
                out.append("\\\"");
                break;
            case '\\':
                out.append("\\\\");
                break;
            case '\b':
                out.append("\\b");
                break;
            case '\f':
                out.append("\\f");
                break;
            case '\n':
                out.append("\\n");
                break;
            case '\r':
                out.append("\\r");
                break;
            case '\t':
                out.append("\\t");
                break;
            default:
                out.append("\\u00");
                out.push_back(kHex[c >> 4]);
                out.push_back(kHex[c & 0xF]);
                break;
        }
        ++p;
        --remaining;
    }
    out.push_back('"');
}

void appendJson(std::string& out, const Json& value) {
    if (const auto* obj = value.get_if<JsonObject>()) {
        out.push_back('{');
        bool first = true;
        for (const auto& [k, v] : *obj) {
            if (!first) {
                out.push_back(',');
            }
            first = false;
            appendJsonString(out, k);
            out.push_back(':');
            appendJson(out, v);
        }
        out.push_back('}');
    } else if (const auto* arr = value.get_if<JsonArray>()) {
        out.push_back('[');
        bool first = true;
        for (const auto& v : *arr) {
            if (!first) {
                out.push_back(',');
            }
            first = false;
            appendJson(out, v);
        }
        out.push_back(']');
    } else if (const auto* str = value.get_if<std::string>()) {
        appendJsonString(out, *str);
    } else if (const auto* num = value.get_if<double>()) {
        if (std::isfinite(*num)) {
            appendJsNumber(out, *num);
        } else {
            out.append("null");
        }
    } else if (const auto* b = value.get_if<bool>()) {
        out.append(*b ? "true" : "false");
    } else {
        out.append("null");
    }
}

std::string writeJson(const Json& value) {
    std::string out;
    appendJson(out, value);
    return out;
}

bool truthy(const Json& v) {
    if (const auto* b = v.get_if<bool>()) {
        return *b;
    }
    if (const auto* n = v.get_if<double>()) {
        return *n != 0 && !std::isnan(*n);
    }
    if (const auto* s = v.get_if<std::string>()) {
        return !s->empty();
    }
    return v.holds<JsonObject>() || v.holds<JsonArray>();
}

bool strictEquals(const Json* a, const Json& b) {
    if (a == nullptr) {
        return false;  // undefined === <any JSON value> is false
    }
    if (a->data.index() != b.data.index()) {
        return false;
    }
    if (const auto* n = a->get_if<double>()) {
        return *n == *b.get_if<double>();
    }
    if (const auto* s = a->get_if<std::string>()) {
        return *s == *b.get_if<std::string>();
    }
    if (const auto* bo = a->get_if<bool>()) {
        return *bo == *b.get_if<bool>();
    }
    if (a->holds<Json::null_t>()) {
        return true;
    }
    return false;  // two objects / two arrays: distinct references in JavaScript
}

std::optional<int> compareLike(const Json* a, const Json& b) {
    if (a == nullptr) {
        return std::nullopt;
    }
    if (const auto* x = a->get_if<double>()) {
        if (const auto* y = b.get_if<double>()) {
            return *x < *y ? -1 : (*x > *y ? 1 : 0);
        }
        return std::nullopt;
    }
    if (const auto* x = a->get_if<std::string>()) {
        if (const auto* y = b.get_if<std::string>()) {
            const int c = x->compare(*y);
            return c < 0 ? -1 : (c > 0 ? 1 : 0);
        }
    }
    return std::nullopt;
}

std::vector<std::string> splitPath(std::string_view path) {
    std::vector<std::string> out;
    size_t start = 0;
    while (true) {
        const size_t dot = path.find('.', start);
        if (dot == std::string_view::npos) {
            out.emplace_back(path.substr(start));
            break;
        }
        out.emplace_back(path.substr(start, dot - start));
        start = dot + 1;
    }
    return out;
}

bool parseArrayIndex(std::string_view s, size_t& index) {
    if (s.empty() || s.size() > 10) {
        return false;
    }
    if (s.size() > 1 && s[0] == '0') {
        return false;
    }
    size_t v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') {
            return false;
        }
        v = v * 10 + static_cast<size_t>(c - '0');
    }
    index = v;
    return true;
}

const Json* getPath(const Json& root, const std::vector<std::string>& segments, Json& scratch) {
    const Json* cur = &root;
    for (const auto& seg : segments) {
        if (cur == nullptr || !truthy(*cur)) {
            return nullptr;
        }
        if (const auto* obj = cur->get_if<JsonObject>()) {
            auto it = obj->find(std::string_view(seg));
            cur = it == obj->end() ? nullptr : &it->second;
        } else if (const auto* arr = cur->get_if<JsonArray>()) {
            size_t idx = 0;
            if (seg == "length") {
                scratch = static_cast<double>(arr->size());
                cur = &scratch;
            } else if (parseArrayIndex(seg, idx) && idx < arr->size()) {
                cur = &(*arr)[idx];
            } else {
                cur = nullptr;
            }
        } else {
            // A property of a string, number or boolean. JavaScript would find
            // "length" and character indices on a string; the store does not
            // treat those as fields.
            cur = nullptr;
        }
    }
    return cur;
}

}  // namespace timestar::docstore
