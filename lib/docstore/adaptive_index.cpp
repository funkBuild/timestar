#include "adaptive_index.hpp"

#include "doc_raw.hpp"
#include "docstore_keys.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>

namespace timestar::docstore {

namespace {

constexpr char kTagNull = 0x10;
constexpr char kTagFalse = 0x20;
constexpr char kTagTrue = 0x21;
constexpr char kTagNumber = 0x30;
constexpr char kTagString = 0x40;

void appendNumber(std::string& out, double v) {
    if (v == 0) {
        v = 0.0;  // -0 and +0 are === in the matcher; one encoding
    }
    uint64_t bits;
    std::memcpy(&bits, &v, sizeof(bits));
    if (bits & (uint64_t{1} << 63)) {
        bits = ~bits;  // negatives: flip everything so larger magnitude sorts first
    } else {
        bits |= uint64_t{1} << 63;  // non-negatives sort after negatives
    }
    for (int shift = 56; shift >= 0; shift -= 8) {
        out.push_back(static_cast<char>((bits >> shift) & 0xFF));
    }
}

// Escaped bytes of at most kIndexStringCap bytes of `s`, without a terminator.
// Returns true if the string was cut.
bool appendStringBody(std::string& out, std::string_view s) {
    const bool cut = s.size() > kIndexStringCap;
    const std::string_view body = cut ? s.substr(0, kIndexStringCap) : s;
    for (char c : body) {
        out.push_back(c);
        if (c == '\0') {
            out.push_back(static_cast<char>(0xFF));
        }
    }
    return cut;
}

void appendString(std::string& out, std::string_view s) {
    out.push_back(kTagString);
    const bool cut = appendStringBody(out, s);
    out.push_back('\0');
    out.push_back(cut ? 0x02 : 0x01);
}

bool isNumberOrString(const Json& v) {
    if (const auto* n = v.get_if<double>()) {
        return std::isfinite(*n);
    }
    return v.holds<std::string>();
}

}  // namespace

std::optional<std::string> encodeIndexValue(const Json& value) {
    std::string out;
    if (value.holds<Json::null_t>()) {
        out.push_back(kTagNull);
    } else if (const auto* b = value.get_if<bool>()) {
        out.push_back(*b ? kTagTrue : kTagFalse);
    } else if (const auto* n = value.get_if<double>()) {
        if (!std::isfinite(*n)) {
            return std::nullopt;
        }
        out.push_back(kTagNumber);
        appendNumber(out, *n);
    } else if (const auto* s = value.get_if<std::string>()) {
        appendString(out, *s);
    } else {
        return std::nullopt;
    }
    return out;
}

std::optional<std::optional<std::string>> encodeIndexValueAt(std::string_view json,
                                                             const std::vector<std::string>& quotedSegments) {
    const raw::Value found = raw::lookup(json, quotedSegments);
    std::string out;
    switch (found.kind) {
        case raw::Kind::Unsupported:
            return std::nullopt;
        case raw::Kind::Missing:
        case raw::Kind::Container:
            return std::optional<std::string>{};
        case raw::Kind::Null:
            out.push_back(kTagNull);
            break;
        case raw::Kind::False:
            out.push_back(kTagFalse);
            break;
        case raw::Kind::True:
            out.push_back(kTagTrue);
            break;
        case raw::Kind::Number: {
            const auto number = raw::numberValue(found);
            if (!number) {
                return std::nullopt;
            }
            out.push_back(kTagNumber);
            appendNumber(out, *number);
            break;
        }
        case raw::Kind::String: {
            std::string scratch;
            const auto bytes = raw::stringBytes(found, scratch);
            if (!bytes) {
                return std::nullopt;
            }
            appendString(out, *bytes);
            break;
        }
    }
    return std::optional<std::string>(std::move(out));
}

void IndexDef::setPath(std::string newPath) {
    path = std::move(newPath);
    segments = splitPath(path);
    quotedSegments.clear();
    quotedSegments.reserve(segments.size());
    for (const auto& seg : segments) {
        std::string quoted;
        appendJsonString(quoted, seg);
        quotedSegments.push_back(std::move(quoted));
    }
}

std::optional<std::pair<std::string_view, std::string_view>> splitIndexEntry(std::string_view s) {
    if (s.empty()) {
        return std::nullopt;
    }
    size_t valueLen = 0;
    switch (s[0]) {
        case kTagNull:
        case kTagFalse:
        case kTagTrue:
            valueLen = 1;
            break;
        case kTagNumber:
            valueLen = 9;
            break;
        case kTagString: {
            size_t i = 1;
            bool found = false;
            while (i + 1 < s.size()) {
                if (s[i] == '\0') {
                    const auto next = static_cast<unsigned char>(s[i + 1]);
                    if (next == 0x01 || next == 0x02) {
                        valueLen = i + 2;
                        found = true;
                        break;
                    }
                    i += 2;  // escaped NUL
                } else {
                    ++i;
                }
            }
            if (!found) {
                return std::nullopt;
            }
            break;
        }
        default:
            return std::nullopt;
    }
    if (s.size() < valueLen) {
        return std::nullopt;
    }
    return std::pair{s.substr(0, valueLen), s.substr(valueLen)};
}

bool isIndexableCondition(const Matcher::Condition& c) {
    if (!c.isOps) {
        return isScalar(c.bare) && encodeIndexValue(c.bare).has_value();
    }
    for (const auto& [op, operand] : c.ops) {
        switch (op) {
            case MatchOp::Eq:
                if (isScalar(operand) && encodeIndexValue(operand).has_value()) {
                    return true;
                }
                break;
            case MatchOp::Gt:
            case MatchOp::Gte:
            case MatchOp::Lt:
            case MatchOp::Lte:
                // Relational operators match only a value of the operand's own
                // type, so a number or string operand bounds a typed range.
                // Any other operand can never match; that is still "indexable"
                // (the answer is the empty range).
                return true;
            default:
                break;
        }
    }
    return false;
}

IndexRange indexRangeFor(const Matcher::Condition& c) {
    IndexRange r;
    auto pointRange = [&](const Json& v) {
        auto enc = encodeIndexValue(v);
        r.start = *enc;
        r.end = prefixEnd(r.start);
        r.pointLookup = true;
    };
    if (!c.isOps) {
        pointRange(c.bare);
        return r;
    }

    // An $eq pins the value outright; the other operators are left to the matcher.
    for (const auto& [op, operand] : c.ops) {
        if (op == MatchOp::Eq) {
            if (isScalar(operand) && encodeIndexValue(operand).has_value()) {
                pointRange(operand);
            } else {
                r.empty = true;  // === to an object / array is never true
            }
            return r;
        }
    }

    // Range operators. Every one must hold, and each holds only for values of
    // its operand's type — so the operands must agree on a type.
    const Json* lower = nullptr;
    const Json* upper = nullptr;
    bool wantNumber = false;
    bool wantString = false;
    for (const auto& [op, operand] : c.ops) {
        const bool isRange = op == MatchOp::Gt || op == MatchOp::Gte || op == MatchOp::Lt || op == MatchOp::Lte;
        if (!isRange) {
            continue;
        }
        if (!isNumberOrString(operand)) {
            r.empty = true;
            return r;
        }
        (operand.holds<double>() ? wantNumber : wantString) = true;
        if (op == MatchOp::Gt || op == MatchOp::Gte) {
            auto c2 = lower ? compareLike(&operand, *lower) : std::optional<int>(1);
            if (!lower || (c2 && *c2 > 0)) {
                lower = &operand;
            }
        } else {
            auto c2 = upper ? compareLike(&operand, *upper) : std::optional<int>(-1);
            if (!upper || (c2 && *c2 < 0)) {
                upper = &operand;
            }
        }
    }
    if (wantNumber && wantString) {
        r.empty = true;  // no value is both a number and a string
        return r;
    }
    if (wantNumber) {
        if (lower) {
            r.start.push_back(kTagNumber);
            appendNumber(r.start, *lower->get_if<double>());
        } else {
            r.start.push_back(kTagNumber);
        }
        if (upper) {
            std::string hi(1, kTagNumber);
            appendNumber(hi, *upper->get_if<double>());
            r.end = prefixEnd(hi);  // includes every id whose value equals the bound
        } else {
            r.end.push_back(static_cast<char>(kTagNumber + 1));
        }
    } else {
        r.start.push_back(kTagString);
        if (lower) {
            appendStringBody(r.start, *lower->get_if<std::string>());
        }
        if (upper) {
            r.end.push_back(kTagString);
            appendStringBody(r.end, *upper->get_if<std::string>());
            r.end.push_back('\0');
            r.end.push_back(0x03);  // just past both terminators of this exact body
        } else {
            r.end.push_back(static_cast<char>(kTagString + 1));
        }
    }
    if (!r.end.empty() && r.start >= r.end) {
        r.empty = true;
    }
    return r;
}

void PathStats::decayTo(int64_t nowMs, double halfLifeMs) {
    if (lastUpdateMs != 0 && nowMs > lastUpdateMs && halfLifeMs > 0) {
        const double factor = std::pow(0.5, static_cast<double>(nowMs - lastUpdateMs) / halfLifeMs);
        examined *= factor;
        matched *= factor;
        scans *= factor;
    }
    lastUpdateMs = nowMs;
}

IndexDef* CollectionState::findIndex(uint8_t id) {
    for (auto& d : indexes) {
        if (d.id == id) {
            return &d;
        }
    }
    return nullptr;
}

IndexDef* CollectionState::findByPath(std::string_view path) {
    for (auto& d : indexes) {
        if (d.state != IndexState::Dropping && d.path == path) {
            return &d;
        }
    }
    return nullptr;
}

bool CollectionState::hasMaintainedIndexes() const {
    return std::any_of(indexes.begin(), indexes.end(),
                       [](const IndexDef& d) { return d.state != IndexState::Dropping; });
}

size_t CollectionState::liveIndexCount() const {
    return static_cast<size_t>(std::count_if(indexes.begin(), indexes.end(),
                                             [](const IndexDef& d) { return d.state != IndexState::Dropping; }));
}

std::optional<uint8_t> CollectionState::allocateIndexId() const {
    for (unsigned candidate = 1; candidate < 255; ++candidate) {
        const bool used =
            std::any_of(indexes.begin(), indexes.end(), [candidate](const IndexDef& d) { return d.id == candidate; });
        if (!used) {
            return static_cast<uint8_t>(candidate);
        }
    }
    return std::nullopt;
}

std::string encodeCatalogue(const CollectionState& state) {
    JsonObject root;
    root["v"] = 1.0;
    root["ns"] = state.ns;
    root["collection"] = state.collection;
    root["approxDocs"] = static_cast<double>(state.approxDocs);
    root["approxBytes"] = static_cast<double>(state.approxBytes);
    JsonArray defs;
    for (const auto& d : state.indexes) {
        JsonObject o;
        o["id"] = static_cast<double>(d.id);
        o["path"] = d.path;
        o["state"] = static_cast<double>(static_cast<uint8_t>(d.state));
        o["auto"] = d.automatic;
        o["created"] = static_cast<double>(d.createdMs);
        o["lastUsed"] = static_cast<double>(d.lastUsedMs);
        o["cursor"] = d.backfillCursor;
        o["entries"] = static_cast<double>(d.entries);
        defs.emplace_back(std::move(o));
    }
    root["indexes"] = std::move(defs);
    return writeJson(Json(std::move(root)));
}

bool decodeCatalogue(std::string_view value, CollectionState& state) {
    Json root;
    if (parseJson(value, root)) {
        return false;
    }
    const auto* obj = root.get_if<JsonObject>();
    if (!obj) {
        return false;
    }
    auto str = [&](const JsonObject& o, std::string_view key, std::string& out) {
        auto it = o.find(key);
        if (it == o.end()) {
            return false;
        }
        const auto* s = it->second.get_if<std::string>();
        if (!s) {
            return false;
        }
        out = *s;
        return true;
    };
    auto num = [&](const JsonObject& o, std::string_view key, double fallback = 0) {
        auto it = o.find(key);
        if (it == o.end()) {
            return fallback;
        }
        const auto* n = it->second.get_if<double>();
        return n ? *n : fallback;
    };
    if (!str(*obj, "ns", state.ns) || !str(*obj, "collection", state.collection)) {
        return false;
    }
    state.approxDocs = static_cast<uint64_t>(num(*obj, "approxDocs"));
    state.approxBytes = static_cast<uint64_t>(num(*obj, "approxBytes"));
    state.indexes.clear();
    auto it = obj->find(std::string_view("indexes"));
    if (it == obj->end()) {
        return true;
    }
    const auto* defs = it->second.get_if<JsonArray>();
    if (!defs) {
        return false;
    }
    for (const auto& e : *defs) {
        const auto* o = e.get_if<JsonObject>();
        if (!o) {
            return false;
        }
        IndexDef d;
        d.id = static_cast<uint8_t>(num(*o, "id"));
        std::string path;
        if (!str(*o, "path", path)) {
            return false;
        }
        d.setPath(std::move(path));
        const auto st = static_cast<uint8_t>(num(*o, "state", 1));
        if (st < 1 || st > 3) {
            return false;
        }
        d.state = static_cast<IndexState>(st);
        if (auto a = o->find(std::string_view("auto")); a != o->end()) {
            if (const auto* b = a->second.get_if<bool>()) {
                d.automatic = *b;
            }
        }
        d.createdMs = static_cast<int64_t>(num(*o, "created"));
        d.lastUsedMs = static_cast<int64_t>(num(*o, "lastUsed"));
        d.persistedLastUsedMs = d.lastUsedMs;
        (void)str(*o, "cursor", d.backfillCursor);
        d.entries = static_cast<uint64_t>(num(*o, "entries"));
        state.indexes.push_back(std::move(d));
    }
    return true;
}

std::vector<std::string> recommendIndexes(const CollectionState& state, const IndexDecisionConfig& cfg, int64_t nowMs) {
    std::vector<std::pair<double, std::string>> ranked;
    for (auto it = state.stats.begin(); it != state.stats.end(); ++it) {
        const auto& path = it->first;
        const auto& s = it->second;
        if (s.wasted() < cfg.createWastedDocs) {
            continue;
        }
        if (s.selectivity() > cfg.maxSelectivity) {
            continue;
        }
        if (nowMs - s.firstSeenMs < cfg.minObservationMs) {
            continue;
        }
        const bool exists = std::any_of(state.indexes.begin(), state.indexes.end(), [&](const IndexDef& d) {
            return d.state != IndexState::Dropping && d.path == path;
        });
        if (exists) {
            continue;
        }
        ranked.emplace_back(s.wasted(), path);
    }
    std::sort(ranked.begin(), ranked.end(), [](const auto& a, const auto& b) { return a.first > b.first; });
    std::vector<std::string> out;
    size_t room = cfg.maxPerCollection > state.liveIndexCount() ? cfg.maxPerCollection - state.liveIndexCount() : 0;
    for (auto& [wasted, path] : ranked) {
        if (out.size() >= room) {
            break;
        }
        out.push_back(std::move(path));
    }
    return out;
}

}  // namespace timestar::docstore
