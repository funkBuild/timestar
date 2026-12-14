#include "doc_matcher.hpp"

#include "doc_raw.hpp"
#include "doc_scan_simd.hpp"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstring>

namespace timestar::docstore {

namespace {

std::optional<MatchOp> parseOp(std::string_view name) {
    if (name == "$eq")
        return MatchOp::Eq;
    if (name == "$ne")
        return MatchOp::Ne;
    if (name == "$gt")
        return MatchOp::Gt;
    if (name == "$gte")
        return MatchOp::Gte;
    if (name == "$lt")
        return MatchOp::Lt;
    if (name == "$lte")
        return MatchOp::Lte;
    if (name == "$all")
        return MatchOp::All;
    return std::nullopt;
}

constexpr std::string_view kSupportedOps = "$eq, $ne, $gt, $gte, $lt, $lte, $all";

bool isPrimitiveForNeedle(const Json& v) {
    if (const auto* n = v.get_if<double>()) {
        return std::isfinite(*n);
    }
    return v.holds<std::string>() || v.holds<bool>() || v.holds<Json::null_t>();
}

// The stable, string-keyed ordering JavaScript's default sort applies.
std::vector<std::string> jsSortedKeys(const JsonArray& arr) {
    std::vector<std::string> keys;
    keys.reserve(arr.size());
    for (const auto& v : arr) {
        keys.push_back(jsSortKey(v));
    }
    return keys;
}

// Returns the permutation that sorts `arr` the way JavaScript's default sort
// does (by string form, stable).
std::vector<size_t> jsSortOrder(const std::vector<std::string>& keys) {
    std::vector<size_t> order(keys.size());
    for (size_t i = 0; i < order.size(); ++i) {
        order[i] = i;
    }
    std::stable_sort(order.begin(), order.end(), [&keys](size_t a, size_t b) { return keys[a] < keys[b]; });
    return order;
}

bool allScalars(const JsonArray& arr) {
    return std::all_of(arr.begin(), arr.end(), [](const Json& v) { return isScalar(v); });
}

// value: [..] equals condition: [..] — both sorted by JavaScript's default
// sort, then compared element by element with ===. An object or array element
// on either side can never be === to anything.
bool arraysEqualJs(const JsonArray& value, const JsonArray& condition) {
    if (value.size() != condition.size()) {
        return false;
    }
    if (value.empty()) {
        return true;
    }
    if (!allScalars(value) || !allScalars(condition)) {
        return false;
    }
    const auto vKeys = jsSortedKeys(value);
    const auto cKeys = jsSortedKeys(condition);
    const auto vOrder = jsSortOrder(vKeys);
    const auto cOrder = jsSortOrder(cKeys);
    for (size_t i = 0; i < vOrder.size(); ++i) {
        if (!strictEquals(&value[vOrder[i]], condition[cOrder[i]])) {
            return false;
        }
    }
    return true;
}

bool evalOp(MatchOp op, const Json* value, const Json& expected) {
    switch (op) {
        case MatchOp::Eq:
            return strictEquals(value, expected);
        case MatchOp::Ne:
            return !strictEquals(value, expected);
        case MatchOp::Gt: {
            auto c = compareLike(value, expected);
            return c && *c > 0;
        }
        case MatchOp::Gte: {
            auto c = compareLike(value, expected);
            return c && *c >= 0;
        }
        case MatchOp::Lt: {
            auto c = compareLike(value, expected);
            return c && *c < 0;
        }
        case MatchOp::Lte: {
            auto c = compareLike(value, expected);
            return c && *c <= 0;
        }
        case MatchOp::All: {
            if (value == nullptr) {
                return false;
            }
            const auto* arr = value->get_if<JsonArray>();
            if (!arr) {
                return false;
            }
            // expected.every(v => value.includes(v)); includes() is SameValueZero,
            // which for JSON values is === on scalars and never true for objects.
            const auto& wanted = *expected.get_if<JsonArray>();
            for (const auto& w : wanted) {
                bool found = false;
                for (const auto& have : *arr) {
                    if (strictEquals(&have, w)) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    return false;
                }
            }
            return true;
        }
    }
    return false;
}

}  // namespace

std::string jsSortKey(const Json& v) {
    if (const auto* s = v.get_if<std::string>()) {
        return *s;
    }
    if (const auto* n = v.get_if<double>()) {
        std::string out;
        appendJsNumber(out, *n);
        return out;
    }
    if (const auto* b = v.get_if<bool>()) {
        return *b ? "true" : "false";
    }
    if (v.holds<Json::null_t>()) {
        return "null";
    }
    return "[object Object]";
}

std::expected<Matcher, std::string> Matcher::compile(const Json& query) {
    const auto* obj = query.get_if<JsonObject>();
    if (!obj) {
        return std::unexpected("A query is an object");
    }
    Matcher m;
    // Fast path for single-key {"id": "<string>"} or {"id": {"$eq": "<string>"}}:
    // skips allocating conditions_, segments, quotedSegments, and duplicate strings.
    if (obj->size() == 1) {
        const auto& [key, cond] = *obj->begin();
        if (key == "id") {
            const std::string* idStr = cond.get_if<std::string>();
            if (!idStr) {
                if (const auto* ops = cond.get_if<JsonObject>(); ops && ops->size() == 1) {
                    const auto& [opName, operand] = *ops->begin();
                    if (opName == "$eq") {
                        idStr = operand.get_if<std::string>();
                    }
                }
            }
            if (idStr) {
                bool plain = true;
                for (unsigned char ch : *idStr) {
                    if (ch < 0x20 || ch == '"' || ch == '\\') {
                        plain = false;
                        break;
                    }
                }
                m.pinnedId_ = *idStr;
                m.pinnedIdOnly_ = true;
                m.pinnedIdPlain_ = plain;
                return m;
            }
        }
    }
    m.conditions_.reserve(obj->size());
    for (const auto& [key, cond] : *obj) {
        if (!key.empty() && key[0] == '$') {
            return std::unexpected("The query uses the top-level operator \"" + key +
                                   "\", which is not supported: top-level keys are field paths, combined with AND");
        }
        Condition c;
        c.path = key;
        c.segments = splitPath(key);
        if (const auto* ops = cond.get_if<JsonObject>()) {
            c.isOps = true;
            c.ops.reserve(ops->size());
            for (const auto& [opName, operand] : *ops) {
                auto op = parseOp(opName);
                if (!op) {
                    if (!opName.empty() && opName[0] == '$') {
                        return std::unexpected(
                            "The query uses the operator \"" + opName + "\" on field \"" + key +
                            "\", which is not supported. Supported operators: " + std::string(kSupportedOps));
                    }
                    return std::unexpected("The query gives field \"" + key +
                                           "\" an object value, and an object value is always read as a set of "
                                           "operators; \"" +
                                           opName + "\" is not one. To match a nested field use a dotted path: \"" +
                                           key + "." + opName + "\"");
                }
                if (*op == MatchOp::All && !operand.holds<JsonArray>()) {
                    return std::unexpected("$all on \"" + key + "\" takes an array");
                }
                c.ops.emplace_back(*op, operand);
            }
        } else {
            c.bare = cond;
            if (const auto* arr = cond.get_if<JsonArray>()) {
                c.bareArrayComparable = allScalars(*arr);
            }
        }

        // Pinned id (detect before needle building so single-key {"id": x}
        // point reads skip building an unused substring prefilter needle).
        if (key == "id") {
            if (!c.isOps) {
                if (const auto* s = c.bare.get_if<std::string>()) {
                    m.pinnedId_ = *s;
                }
            } else if (c.ops.size() == 1 && c.ops[0].first == MatchOp::Eq) {
                if (const auto* s = c.ops[0].second.get_if<std::string>()) {
                    m.pinnedId_ = *s;
                }
            }
        }

        // Byte needle: `"<last segment>":<value>` for equality with a
        // primitive. Sound because a matched value is a property of some
        // object, written exactly so by the canonical writer — except when the
        // last segment is not a property at all (an array index or "length").
        // Skip for single-key pinned-id queries: they take the direct point-read
        // route and verify "id" straight from the raw document header.
        if (!(obj->size() == 1 && m.pinnedId_.has_value())) {
            const std::string& last = c.segments.back();
            size_t idx = 0;
            const bool notAProperty = last == "length" || parseArrayIndex(last, idx) ||
                                      (!last.empty() && std::all_of(last.begin(), last.end(),
                                                                    [](char ch) { return ch >= '0' && ch <= '9'; }));
            const Json* eqValue = nullptr;
            if (!c.isOps) {
                if (isPrimitiveForNeedle(c.bare)) {
                    eqValue = &c.bare;
                }
            } else if (c.ops.size() == 1 && c.ops[0].first == MatchOp::Eq && isPrimitiveForNeedle(c.ops[0].second)) {
                eqValue = &c.ops[0].second;
            }
            if (eqValue && !notAProperty) {
                std::string needle;
                appendJsonString(needle, last);
                needle.push_back(':');
                appendJson(needle, *eqValue);
                m.needles_.push_back(std::move(needle));
            } else if (c.isOps && !notAProperty) {
                // Build SIMD key-prefix numeric prefilter when all ops require
                // a matching property (no $ne/$all) and at least one compares a
                // number. Sound because canonical JSON writes `"<last>":<num>`
                // with no whitespace around ':'.
                bool allPositive = !c.ops.empty();
                std::vector<std::pair<MatchOp, double>> numOps;
                for (const auto& [op, operand] : c.ops) {
                    if (op == MatchOp::Ne || op == MatchOp::All) {
                        allPositive = false;
                        break;
                    }
                    if (const auto* n = operand.get_if<double>()) {
                        numOps.emplace_back(op, *n);
                    }
                }
                if (allPositive && !numOps.empty()) {
                    c.keyColonNeedle.reserve(last.size() + 3);
                    appendJsonString(c.keyColonNeedle, last);
                    c.keyColonNeedle.push_back(':');
                    c.numericOps = std::move(numOps);
                    m.hasNumericPrefilter_ = true;
                }
            }
        }

        // Raw route: decidable from a scalar token when the condition is a
        // bare scalar, or only $eq/$ne/$gt/$gte/$lt/$lte (whatever the operand
        // — a non-scalar operand simply never equals / never compares).
        c.quotedSegments.reserve(c.segments.size());
        for (const auto& seg : c.segments) {
            std::string quoted;
            quoted.reserve(seg.size() + 2);
            appendJsonString(quoted, seg);
            c.quotedSegments.push_back(std::move(quoted));
        }
        if (!c.isOps) {
            c.rawSimple = isScalar(c.bare);
            if (const auto* s = c.bare.get_if<std::string>()) {
                bool needsEscape = false;
                for (unsigned char ch : *s) {
                    if (ch < 0x20 || ch == '"' || ch == '\\') {
                        needsEscape = true;
                        break;
                    }
                }
                if (!needsEscape) {
                    c.canonicalBareString.emplace(*s);
                } else {
                    std::string quoted;
                    quoted.reserve(s->size() + 4);
                    appendJsonString(quoted, *s);
                    c.canonicalBareString.emplace(quoted.data() + 1, quoted.size() - 2);
                }
            }
        } else {
            c.rawSimple =
                std::all_of(c.ops.begin(), c.ops.end(), [](const auto& op) { return op.first != MatchOp::All; });
        }
        if (!c.rawSimple) {
            m.rawCapable_ = false;
        }

        m.conditions_.push_back(std::move(c));
    }
    return m;
}

bool Matcher::evalCondition(const Condition& c, const Json& doc) {
    Json scratch;
    const Json* value = getPath(doc, c.segments, scratch);
    if (c.isOps) {
        for (const auto& [op, operand] : c.ops) {
            if (!evalOp(op, value, operand)) {
                return false;
            }
        }
        return true;
    }
    if (value != nullptr) {
        const auto* varr = value->get_if<JsonArray>();
        const auto* carr = c.bare.get_if<JsonArray>();
        if (varr && carr) {
            return arraysEqualJs(*varr, *carr);
        }
    }
    return strictEquals(value, c.bare);
}

bool Matcher::matches(const Json& doc) const {
    if (pinnedIdOnly_) {
        const auto* obj = doc.get_if<JsonObject>();
        if (!obj) {
            return false;
        }
        auto it = obj->find(std::string_view("id"));
        if (it == obj->end()) {
            return false;
        }
        const auto* s = it->second.get_if<std::string>();
        return s != nullptr && *s == *pinnedId_;
    }
    for (const auto& c : conditions_) {
        if (!evalCondition(c, doc)) {
            return false;
        }
    }
    return true;
}

bool Matcher::conditionMatches(size_t i, const Json& doc) const {
    if (pinnedIdOnly_) {
        return matches(doc);
    }
    return evalCondition(conditions_[i], doc);
}

bool Matcher::mayMatchRaw(std::string_view json) const {
    for (const auto& needle : needles_) {
        if (!simd::findSubstring(json.data(), json.size(), needle.data(), needle.size())) {
            return false;
        }
    }
    if (!hasNumericPrefilter_) {
        return true;
    }
    for (const auto& c : conditions_) {
        if (!c.keyColonNeedle.empty()) {
            const char* const data = json.data();
            const size_t len = json.size();
            const char* const needle = c.keyColonNeedle.data();
            const size_t nlen = c.keyColonNeedle.size();
            bool anyOk = false;
            size_t pos = 0;
            while (pos + nlen < len) {
                const size_t rel = simd::findSubstringPos(data + pos, len - pos, needle, nlen);
                if (rel == std::string_view::npos) {
                    break;
                }
                const size_t valStart = pos + rel + nlen;
                pos = pos + rel + 1;
                if (valStart >= len) {
                    break;
                }
                const unsigned char first = static_cast<unsigned char>(data[valStart]);
                if (first != '-' && (first < '0' || first > '9')) {
                    continue;
                }
                size_t valEnd = valStart + 1;
                while (valEnd < len) {
                    const char ch = data[valEnd];
                    if ((ch >= '0' && ch <= '9') || ch == '.' || ch == 'e' || ch == 'E' || ch == '+' || ch == '-') {
                        ++valEnd;
                    } else {
                        break;
                    }
                }
                const auto parsed = raw::numberValue(
                    raw::Value{raw::Kind::Number, std::string_view(data + valStart, valEnd - valStart)});
                if (!parsed) {
                    anyOk = true;
                    break;
                }
                const double v = *parsed;
                bool allOk = true;
                for (const auto& [op, bound] : c.numericOps) {
                    switch (op) {
                        case MatchOp::Eq:
                            allOk = (v == bound);
                            break;
                        case MatchOp::Gt:
                            allOk = (v > bound);
                            break;
                        case MatchOp::Gte:
                            allOk = (v >= bound);
                            break;
                        case MatchOp::Lt:
                            allOk = (v < bound);
                            break;
                        case MatchOp::Lte:
                            allOk = (v <= bound);
                            break;
                        default:
                            allOk = true;
                            break;
                    }
                    if (!allOk) {
                        break;
                    }
                }
                if (allOk) {
                    anyOk = true;
                    break;
                }
            }
            if (!anyOk) {
                return false;
            }
        }
    }
    return true;
}

// ============================================================================
// Raw route: conditions evaluated on canonical JSON text (see doc_raw.hpp for
// the walker itself)
// ============================================================================

namespace {

using RawKind = raw::Kind;

// One scalar read from the text, in the form the comparisons need.
struct RawScalar {
    RawKind kind;
    double number = 0;
    std::string_view str;
};

// strictEquals(value, operand) for a raw value.
bool rawEquals(const RawScalar& v, const Json& operand) {
    switch (v.kind) {
        case RawKind::Null:
            return operand.holds<Json::null_t>();
        case RawKind::True:
        case RawKind::False: {
            const auto* b = operand.get_if<bool>();
            return b && *b == (v.kind == RawKind::True);
        }
        case RawKind::Number: {
            const auto* n = operand.get_if<double>();
            return n && *n == v.number;
        }
        case RawKind::String: {
            const auto* s = operand.get_if<std::string>();
            return s && std::string_view(*s) == v.str;
        }
        default:
            return false;  // missing, or an object / array (never === anything)
    }
}

// compareLike(value, operand) for a raw value.
std::optional<int> rawCompare(const RawScalar& v, const Json& operand) {
    if (v.kind == RawKind::Number) {
        if (const auto* n = operand.get_if<double>()) {
            return v.number < *n ? -1 : (v.number > *n ? 1 : 0);
        }
    } else if (v.kind == RawKind::String) {
        if (const auto* s = operand.get_if<std::string>()) {
            const int c = v.str.compare(std::string_view(*s));
            return c < 0 ? -1 : (c > 0 ? 1 : 0);
        }
    }
    return std::nullopt;
}

}  // namespace

static bool numericKeyPrefilterPasses(const Matcher::Condition& c, std::string_view json) {
    if (c.keyColonNeedle.empty()) {
        return true;
    }
    const char* const data = json.data();
    const size_t len = json.size();
    const char* const needle = c.keyColonNeedle.data();
    const size_t nlen = c.keyColonNeedle.size();

    size_t pos = 0;
    while (pos + nlen < len) {
        const size_t rel = simd::findSubstringPos(data + pos, len - pos, needle, nlen);
        if (rel == std::string_view::npos) {
            return false;
        }
        const size_t valStart = pos + rel + nlen;
        pos = pos + rel + 1;
        if (valStart >= len) {
            return false;
        }
        const unsigned char first = static_cast<unsigned char>(data[valStart]);
        if (first != '-' && (first < '0' || first > '9')) {
            continue;
        }
        size_t valEnd = valStart + 1;
        while (valEnd < len) {
            const char ch = data[valEnd];
            if ((ch >= '0' && ch <= '9') || ch == '.' || ch == 'e' || ch == 'E' || ch == '+' || ch == '-') {
                ++valEnd;
            } else {
                break;
            }
        }
        const auto parsed =
            raw::numberValue(raw::Value{RawKind::Number, std::string_view(data + valStart, valEnd - valStart)});
        if (!parsed) {
            return true;  // Conservative: fall through to exact lookup/DOM.
        }
        const double v = *parsed;
        bool allOk = true;
        for (const auto& [op, bound] : c.numericOps) {
            switch (op) {
                case MatchOp::Eq:
                    allOk = (v == bound);
                    break;
                case MatchOp::Gt:
                    allOk = (v > bound);
                    break;
                case MatchOp::Gte:
                    allOk = (v >= bound);
                    break;
                case MatchOp::Lt:
                    allOk = (v < bound);
                    break;
                case MatchOp::Lte:
                    allOk = (v <= bound);
                    break;
                default:
                    allOk = true;
                    break;
            }
            if (!allOk) {
                break;
            }
        }
        if (allOk) {
            return true;
        }
    }
    return false;
}

std::optional<bool> Matcher::evalConditionRaw(const Condition& c, std::string_view json) {
    if (!c.rawSimple) {
        return std::nullopt;
    }
    if (!numericKeyPrefilterPasses(c, json)) {
        return false;
    }
    const raw::Value found = raw::lookup(json, c.quotedSegments);
    if (found.kind == RawKind::Unsupported) {
        return std::nullopt;
    }
    // Fast path for bare string equality: canonical JSON has a unique escaped
    // spelling, so comparing the raw inner bytes skips memchr('\\')/unescaping.
    if (!c.isOps && c.canonicalBareString) {
        return found.kind == RawKind::String && found.text == *c.canonicalBareString;
    }
    RawScalar v{found.kind, 0, {}};
    std::string unescaped;
    if (found.kind == RawKind::Number) {
        const auto number = raw::numberValue(found);
        if (!number) {
            return std::nullopt;
        }
        v.number = *number;
    } else if (found.kind == RawKind::String) {
        const auto bytes = raw::stringBytes(found, unescaped);
        if (!bytes) {
            return std::nullopt;
        }
        v.str = *bytes;
    }

    if (!c.isOps) {
        return rawEquals(v, c.bare);
    }
    for (const auto& [op, operand] : c.ops) {
        bool ok = false;
        switch (op) {
            case MatchOp::Eq:
                ok = rawEquals(v, operand);
                break;
            case MatchOp::Ne:
                ok = !rawEquals(v, operand);
                break;
            case MatchOp::Gt: {
                auto r = rawCompare(v, operand);
                ok = r && *r > 0;
                break;
            }
            case MatchOp::Gte: {
                auto r = rawCompare(v, operand);
                ok = r && *r >= 0;
                break;
            }
            case MatchOp::Lt: {
                auto r = rawCompare(v, operand);
                ok = r && *r < 0;
                break;
            }
            case MatchOp::Lte: {
                auto r = rawCompare(v, operand);
                ok = r && *r <= 0;
                break;
            }
            case MatchOp::All:
                return std::nullopt;
        }
        if (!ok) {
            return false;
        }
    }
    return true;
}

std::optional<bool> Matcher::matchesRaw(std::string_view json) const {
    if (pinnedIdOnly_) {
        static const std::vector<std::string> kQuotedId = {"\"id\""};
        const raw::Value found = raw::lookup(json, kQuotedId);
        if (found.kind == RawKind::Unsupported) {
            return std::nullopt;
        }
        if (found.kind != RawKind::String) {
            return false;
        }
        if (pinnedIdPlain_) {
            return found.text == *pinnedId_;
        }
        std::string unescaped;
        const auto bytes = raw::stringBytes(found, unescaped);
        if (!bytes) {
            return std::nullopt;
        }
        return *bytes == *pinnedId_;
    }
    if (!rawCapable_) {
        return std::nullopt;
    }
    for (const auto& c : conditions_) {
        const auto r = evalConditionRaw(c, json);
        if (!r) {
            return std::nullopt;
        }
        if (!*r) {
            return false;
        }
    }
    return true;
}

std::optional<bool> Matcher::conditionMatchesRaw(size_t i, std::string_view json) const {
    if (pinnedIdOnly_) {
        return matchesRaw(json);
    }
    return evalConditionRaw(conditions_[i], json);
}

}  // namespace timestar::docstore
