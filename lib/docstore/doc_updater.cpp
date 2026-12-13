#include "doc_updater.hpp"

#include "doc_raw.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <ctime>
#include <format>
#include <stdexcept>

namespace timestar::docstore {

namespace {

// Internal: converted to std::unexpected at the public boundary.
struct UpdateError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// Arrays may be grown by an index-addressed write, but not without bound: one
// update must not be able to make the store allocate an arbitrarily large array.
constexpr size_t kMaxArrayGrowth = 4096;

std::string joinPath(const std::vector<std::string>& path) {
    std::string out;
    for (size_t i = 0; i < path.size(); ++i) {
        if (i) {
            out.push_back('.');
        }
        out.append(path[i]);
    }
    return out;
}

void assertSafePath(const std::vector<std::string>& path) {
    for (const auto& key : path) {
        if (key == "__proto__" || key == "constructor" || key == "prototype") {
            throw UpdateError("Invalid document field path: \"" + joinPath(path) + "\"");
        }
    }
}

// path.reduce((o, k) => (o || {})[k], obj)
const Json* getNested(const Json& doc, const std::vector<std::string>& path, Json& scratch) {
    return getPath(doc, path, scratch);
}

// One step of `obj[key] = obj[key] || {}`: returns the (possibly created)
// child container that the walk continues into.
Json& descend(Json& container, const std::string& key, const std::vector<std::string>& fullPath) {
    if (auto* obj = container.get_if<JsonObject>()) {
        auto it = obj->find(std::string_view(key));
        if (it == obj->end()) {
            return (*obj)[key] = JsonObject{};
        }
        if (!truthy(it->second)) {
            it->second = JsonObject{};
        }
        return it->second;
    }
    if (auto* arr = container.get_if<JsonArray>()) {
        size_t idx = 0;
        if (!parseArrayIndex(key, idx)) {
            throw UpdateError("Path \"" + joinPath(fullPath) + "\" addresses an array with \"" + key +
                              "\", which is not an index");
        }
        if (idx >= arr->size()) {
            if (idx - arr->size() > kMaxArrayGrowth) {
                throw UpdateError("Path \"" + joinPath(fullPath) + "\" would grow an array by more than " +
                                  std::to_string(kMaxArrayGrowth) + " elements");
            }
            arr->resize(idx + 1);  // holes serialise as null, as in JavaScript
        }
        Json& slot = (*arr)[idx];
        if (!truthy(slot)) {
            slot = JsonObject{};
        }
        return slot;
    }
    throw UpdateError("Path \"" + joinPath(fullPath) + "\" walks through a value that is not an object or array");
}

// Walks every segment but the last, creating intermediates, and returns the
// container that holds the last segment.
Json& parentOf(Json& doc, const std::vector<std::string>& path) {
    Json* cur = &doc;
    for (size_t i = 0; i + 1 < path.size(); ++i) {
        cur = &descend(*cur, path[i], path);
    }
    if (!cur->holds<JsonObject>() && !cur->holds<JsonArray>()) {
        throw UpdateError("Path \"" + joinPath(path) + "\" walks through a value that is not an object or array");
    }
    return *cur;
}

void setNested(Json& doc, const std::vector<std::string>& path, Json value) {
    assertSafePath(path);
    Json& parent = parentOf(doc, path);
    const std::string& last = path.back();
    if (auto* obj = parent.get_if<JsonObject>()) {
        (*obj)[last] = std::move(value);
        return;
    }
    auto& arr = *parent.get_if<JsonArray>();
    size_t idx = 0;
    if (!parseArrayIndex(last, idx)) {
        throw UpdateError("Path \"" + joinPath(path) + "\" addresses an array with \"" + last +
                          "\", which is not an index");
    }
    if (idx >= arr.size()) {
        if (idx - arr.size() > kMaxArrayGrowth) {
            throw UpdateError("Path \"" + joinPath(path) + "\" would grow an array by more than " +
                              std::to_string(kMaxArrayGrowth) + " elements");
        }
        arr.resize(idx + 1);
    }
    arr[idx] = std::move(value);
}

// JavaScript's version walks the path creating intermediates before deleting,
// so unsetting "a.b" on a document with no "a" leaves "a": {} behind.
void unsetNested(Json& doc, const std::vector<std::string>& path) {
    assertSafePath(path);
    Json& parent = parentOf(doc, path);
    const std::string& last = path.back();
    if (auto* obj = parent.get_if<JsonObject>()) {
        obj->erase(std::string_view(last));
        return;
    }
    auto& arr = *parent.get_if<JsonArray>();
    size_t idx = 0;
    if (parseArrayIndex(last, idx) && idx < arr.size()) {
        arr[idx] = Json{};  // `delete arr[i]` leaves a hole, which serialises as null
    }
}

double requireNumber(const Json& v, const char* op, const std::vector<std::string>& path, const char* what) {
    const auto* n = v.get_if<double>();
    if (!n) {
        throw UpdateError(std::string(op) + " on \"" + joinPath(path) + "\": " + what + " is not a number");
    }
    return *n;
}

// `get(path) || fallback` for a numeric operator.
double numericOperand(const Json& doc, const std::vector<std::string>& path, double fallback, const char* op) {
    Json scratch;
    const Json* cur = getNested(doc, path, scratch);
    if (cur == nullptr || !truthy(*cur)) {
        return fallback;
    }
    return requireNumber(*cur, op, path, "the stored value");
}

// `get(path) || []`: nullptr when the stored value is truthy but not an array
// (the operator then does nothing at all).
bool currentArray(const Json& doc, const std::vector<std::string>& path, JsonArray& out) {
    Json scratch;
    const Json* cur = getNested(doc, path, scratch);
    if (cur == nullptr || !truthy(*cur)) {
        out.clear();
        return true;
    }
    if (const auto* arr = cur->get_if<JsonArray>()) {
        out = *arr;
        return true;
    }
    return false;
}

bool includes(const JsonArray& arr, const Json& v) {
    for (const auto& e : arr) {
        if (strictEquals(&e, v)) {
            return true;
        }
    }
    return false;
}

// DocumentUpdater._matchesCondition, for $pull.
bool pullMatches(const Json& item, const Json& condition) {
    if (const auto* ops = condition.get_if<JsonObject>()) {
        for (const auto& [op, value] : *ops) {
            bool ok = false;
            if (op == "$eq") {
                ok = strictEquals(&item, value);
            } else if (op == "$ne") {
                ok = !strictEquals(&item, value);
            } else {
                auto c = compareLike(&item, value);
                if (op == "$gt") {
                    ok = c && *c > 0;
                } else if (op == "$gte") {
                    ok = c && *c >= 0;
                } else if (op == "$lt") {
                    ok = c && *c < 0;
                } else if (op == "$lte") {
                    ok = c && *c <= 0;
                } else {
                    ok = false;  // unknown operator: matches nothing, as in JavaScript
                }
            }
            if (!ok) {
                return false;
            }
        }
        return true;
    }
    return strictEquals(&item, condition);
}

}  // namespace

std::string isoTimestamp(int64_t epochMs) {
    const std::time_t secs = static_cast<std::time_t>(epochMs / 1000);
    const int ms = static_cast<int>(epochMs % 1000);
    std::tm tm{};
    ::gmtime_r(&secs, &tm);
    return std::format("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                       tm.tm_hour, tm.tm_min, tm.tm_sec, ms < 0 ? 0 : ms);
}

std::expected<Updater, std::string> Updater::compile(const Json& update) {
    const auto* obj = update.get_if<JsonObject>();
    if (!obj) {
        return std::unexpected("An update is an object");
    }
    if (obj->empty()) {
        return std::unexpected("The update is empty: say what to change, e.g. {\"$set\":{\"status\":\"shipped\"}}");
    }
    static constexpr std::pair<std::string_view, Cmd> kCommands[] = {
        {"$set", Cmd::Set},           {"$unset", Cmd::Unset}, {"$inc", Cmd::Inc},   {"$mul", Cmd::Mul},
        {"$rename", Cmd::Rename},     {"$min", Cmd::Min},     {"$max", Cmd::Max},   {"$currentDate", Cmd::CurrentDate},
        {"$addToSet", Cmd::AddToSet}, {"$pop", Cmd::Pop},     {"$pull", Cmd::Pull}, {"$push", Cmd::Push},
        {"$pullAll", Cmd::PullAll},
    };
    Updater u;
    for (const auto& [command, operand] : *obj) {
        Step step;
        if (command.empty() || command[0] != '$') {
            if (command == "__proto__" || command == "constructor" || command == "prototype") {
                return std::unexpected("Invalid document field path: \"" + command + "\"");
            }
            step.cmd = Cmd::Bare;
            step.entries.push_back(Entry{{command}, operand, writeJson(operand)});
            u.steps_.push_back(std::move(step));
            continue;
        }
        bool known = false;
        for (const auto& [name, cmd] : kCommands) {
            if (command == name) {
                step.cmd = cmd;
                known = true;
                break;
            }
        }
        if (!known) {
            return std::unexpected("Unsupported update command: " + command);
        }
        const auto* fields = operand.get_if<JsonObject>();
        if (!fields) {
            return std::unexpected("The operand of " + command + " must be an object of field paths");
        }
        for (const auto& [path, value] : *fields) {
            Entry e{splitPath(path), value, step.cmd == Cmd::Set ? writeJson(value) : std::string()};
            for (const auto& seg : e.path) {
                if (seg == "__proto__" || seg == "constructor" || seg == "prototype") {
                    return std::unexpected("Invalid document field path: \"" + path + "\"");
                }
            }
            switch (step.cmd) {
                case Cmd::Inc:
                case Cmd::Mul:
                    if (!value.holds<double>()) {
                        return std::unexpected(command + " on \"" + path + "\" needs a number");
                    }
                    break;
                case Cmd::Rename:
                    if (!value.holds<std::string>()) {
                        return std::unexpected("$rename on \"" + path + "\" needs the new field name as a string");
                    }
                    for (const auto& seg : splitPath(*value.get_if<std::string>())) {
                        if (seg == "__proto__" || seg == "constructor" || seg == "prototype") {
                            return std::unexpected("Invalid document field path: \"" + *value.get_if<std::string>() +
                                                   "\"");
                        }
                    }
                    break;
                case Cmd::PullAll:
                    if (!value.holds<JsonArray>()) {
                        return std::unexpected("$pullAll on \"" + path + "\" takes an array");
                    }
                    break;
                case Cmd::CurrentDate:
                    if (value.holds<Json::null_t>()) {
                        return std::unexpected("$currentDate on \"" + path + "\" takes true or {\"type\":\"date\"}");
                    }
                    break;
                default:
                    break;
            }
            step.entries.push_back(std::move(e));
        }
        u.steps_.push_back(std::move(step));
    }

    // Decide whether this update can run on canonical JSON text without
    // building a DOM: only scalar/object field ops, distinct non-overlapping
    // plain paths, and never touching "id" (whose immutability is checked by
    // the DOM route).
    {
        auto isPlainSeg = [](std::string_view seg) {
            if (seg.empty()) {
                return false;
            }
            for (char ch : seg) {
                const auto c = static_cast<unsigned char>(ch);
                if (c < 0x20 || c == '"' || c == '\\') {
                    return false;
                }
            }
            return true;
        };
        std::vector<const std::vector<std::string>*> paths;
        bool ok = !u.steps_.empty();
        for (const auto& step : u.steps_) {
            if (step.cmd != Cmd::Set && step.cmd != Cmd::Unset && step.cmd != Cmd::Inc && step.cmd != Cmd::Mul &&
                step.cmd != Cmd::CurrentDate && step.cmd != Cmd::Bare) {
                ok = false;
                break;
            }
            for (const auto& e : step.entries) {
                if (e.path.empty() || e.path.front() == "id") {
                    ok = false;
                    break;
                }
                for (const auto& seg : e.path) {
                    if (!isPlainSeg(seg)) {
                        ok = false;
                        break;
                    }
                }
                if (!ok) {
                    break;
                }
                paths.push_back(&e.path);
            }
            if (!ok) {
                break;
            }
        }
        if (ok && paths.size() > 64) {
            ok = false;
        }
        // Reject duplicate or prefix-overlapping paths (e.g. "a" and "a.b"):
        // their interaction depends on step ordering, so leave them to the DOM.
        for (size_t i = 0; ok && i < paths.size(); ++i) {
            for (size_t j = i + 1; j < paths.size(); ++j) {
                const auto& a = *paths[i];
                const auto& b = *paths[j];
                const size_t n = std::min(a.size(), b.size());
                bool prefixMatch = true;
                for (size_t k = 0; k < n; ++k) {
                    if (a[k] != b[k]) {
                        prefixMatch = false;
                        break;
                    }
                }
                if (prefixMatch) {
                    ok = false;
                    break;
                }
            }
        }
        u.textCapable_ = ok && !paths.empty();
    }
    return u;
}

std::expected<void, std::string> Updater::apply(Json& doc, int64_t nowMs) const {
    try {
        if (!doc.holds<JsonObject>() && !doc.holds<JsonArray>()) {
            throw UpdateError("Only an object document can be updated");
        }
        for (const auto& step : steps_) {
            for (const auto& e : step.entries) {
                switch (step.cmd) {
                    case Cmd::Bare: {
                        auto* obj = doc.get_if<JsonObject>();
                        if (!obj) {
                            throw UpdateError("Only an object document can be updated");
                        }
                        (*obj)[e.path[0]] = e.value;
                        break;
                    }
                    case Cmd::Set:
                        setNested(doc, e.path, e.value);
                        break;
                    case Cmd::Unset:
                        unsetNested(doc, e.path);
                        break;
                    case Cmd::Inc: {
                        const double cur = numericOperand(doc, e.path, 0.0, "$inc");
                        setNested(doc, e.path, Json(cur + *e.value.get_if<double>()));
                        break;
                    }
                    case Cmd::Mul: {
                        // `|| 1`: a missing field AND a field holding 0 both start from 1.
                        const double cur = numericOperand(doc, e.path, 1.0, "$mul");
                        setNested(doc, e.path, Json(cur * *e.value.get_if<double>()));
                        break;
                    }
                    case Cmd::Rename: {
                        Json scratch;
                        const Json* cur = getNested(doc, e.path, scratch);
                        const bool had = cur != nullptr;
                        Json moved = had ? *cur : Json{};
                        unsetNested(doc, e.path);
                        const auto newPath = splitPath(*e.value.get_if<std::string>());
                        if (had) {
                            setNested(doc, newPath, std::move(moved));
                        } else {
                            // JavaScript does set(newPath, undefined): the
                            // path it walks is created, and the target
                            // property becomes `undefined` — which JSON drops
                            // from an object (so an existing field of that
                            // name DISAPPEARS) and writes as null in an array.
                            assertSafePath(newPath);
                            Json& parent = parentOf(doc, newPath);
                            if (auto* obj = parent.get_if<JsonObject>()) {
                                obj->erase(std::string_view(newPath.back()));
                            } else {
                                setNested(doc, newPath, Json{});
                            }
                        }
                        break;
                    }
                    case Cmd::Min:
                    case Cmd::Max: {
                        Json scratch;
                        const Json* cur = getNested(doc, e.path, scratch);
                        bool replace = cur == nullptr;
                        if (!replace) {
                            auto c = compareLike(&e.value, *cur);
                            replace = c && (step.cmd == Cmd::Min ? *c < 0 : *c > 0);
                        }
                        if (replace) {
                            setNested(doc, e.path, e.value);
                        }
                        break;
                    }
                    case Cmd::CurrentDate: {
                        bool asDate = false;
                        if (const auto* b = e.value.get_if<bool>()) {
                            asDate = *b;
                        } else if (const auto* o = e.value.get_if<JsonObject>()) {
                            auto it = o->find(std::string_view("type"));
                            if (it != o->end()) {
                                const auto* t = it->second.get_if<std::string>();
                                asDate = t && *t == "date";
                            }
                        }
                        setNested(doc, e.path, asDate ? Json(isoTimestamp(nowMs)) : Json(static_cast<double>(nowMs)));
                        break;
                    }
                    case Cmd::AddToSet: {
                        JsonArray arr;
                        if (!currentArray(doc, e.path, arr)) {
                            break;
                        }
                        if (const auto* many = e.value.get_if<JsonArray>()) {
                            for (const auto& v : *many) {
                                if (!includes(arr, v)) {
                                    arr.push_back(v);
                                }
                            }
                        } else if (!includes(arr, e.value)) {
                            arr.push_back(e.value);
                        }
                        setNested(doc, e.path, Json(std::move(arr)));
                        break;
                    }
                    case Cmd::Pop: {
                        JsonArray arr;
                        if (!currentArray(doc, e.path, arr)) {
                            break;
                        }
                        if (const auto* n = e.value.get_if<double>()) {
                            if (*n == 1 && !arr.empty()) {
                                arr.pop_back();
                            } else if (*n == -1 && !arr.empty()) {
                                arr.erase(arr.begin());
                            }
                        }
                        setNested(doc, e.path, Json(std::move(arr)));
                        break;
                    }
                    case Cmd::Pull: {
                        JsonArray arr;
                        if (!currentArray(doc, e.path, arr)) {
                            break;
                        }
                        // JavaScript reads a null condition as an operator
                        // object and throws on the first element it tests —
                        // so null is an error exactly when there is something
                        // to test, and a no-op on an empty or missing array.
                        if (e.value.holds<Json::null_t>() && !arr.empty()) {
                            throw UpdateError("$pull on \"" + joinPath(e.path) + "\" cannot take null");
                        }
                        std::erase_if(arr, [&](const Json& item) { return pullMatches(item, e.value); });
                        setNested(doc, e.path, Json(std::move(arr)));
                        break;
                    }
                    case Cmd::Push: {
                        JsonArray arr;
                        if (!currentArray(doc, e.path, arr)) {
                            break;
                        }
                        if (const auto* many = e.value.get_if<JsonArray>()) {
                            arr.insert(arr.end(), many->begin(), many->end());
                        } else {
                            arr.push_back(e.value);
                        }
                        setNested(doc, e.path, Json(std::move(arr)));
                        break;
                    }
                    case Cmd::PullAll: {
                        JsonArray arr;
                        if (!currentArray(doc, e.path, arr)) {
                            break;
                        }
                        const auto& values = *e.value.get_if<JsonArray>();
                        std::erase_if(arr, [&](const Json& item) { return includes(values, item); });
                        setNested(doc, e.path, Json(std::move(arr)));
                        break;
                    }
                }
            }
        }
    } catch (const UpdateError& err) {
        return std::unexpected(std::string(err.what()));
    }
    return {};
}

namespace {

struct TextEdit {
    enum class Kind : uint8_t { Set, Unset, Inc, Mul, CurrentDate };
    Kind kind;
    const std::vector<std::string>* path;
    std::string_view canonicalValue;  // Set / CurrentDate
    double operand = 0;               // Inc / Mul
};

// Reads a stored JSON token's numeric value for $inc / $mul (matching
// `numericOperand` in the DOM route). False when the token is a truthy
// non-number (DOM throws an error) or malformed.
bool readNumericOperandText(std::string_view token, double fallback, double& out) {
    if (token.empty()) {
        return false;
    }
    if (token == "null" || token == "false" || token == "\"\"") {
        out = fallback;
        return true;
    }
    const char c = token.front();
    if (c == '-' || (c >= '0' && c <= '9')) {
        const auto n = raw::numberValue({raw::Kind::Number, token});
        if (!n) {
            return false;
        }
        out = (*n == 0.0 || std::isnan(*n)) ? fallback : *n;
        return true;
    }
    return false;
}

bool rewriteDocObject(std::string_view object, const std::vector<const TextEdit*>& edits, size_t depth,
                      std::string& out) {
    const char* p = object.data();
    const char* const end = p + object.size();
    if (object.size() < 2 || *p != '{') {
        return false;
    }
    ++p;
    out.push_back('{');
    bool first = true;
    uint64_t used = 0;
    auto separate = [&] {
        if (!first) {
            out.push_back(',');
        }
        first = false;
    };

    std::vector<const TextEdit*> below;
    if (p < end && *p == '}') {
        ++p;
        if (p != end) {
            return false;
        }
    } else {
        while (p < end) {
            if (*p != '"') {
                return false;
            }
            const char* const memberBegin = p;
            const char* const keyEnd = raw::skipString(p, end);
            if (!keyEnd || keyEnd >= end || *keyEnd != ':') {
                return false;
            }
            const std::string_view key(p + 1, static_cast<size_t>(keyEnd - p - 2));
            const char* const valStart = keyEnd + 1;
            const char* const valEnd = raw::skipValue(valStart, end);
            if (!valEnd || valEnd == valStart || valEnd >= end) {
                return false;
            }
            const std::string_view val(valStart, static_cast<size_t>(valEnd - valStart));

            const TextEdit* here = nullptr;
            below.clear();
            for (size_t i = 0; i < edits.size(); ++i) {
                const auto& path = *edits[i]->path;
                if (path[depth] != key) {
                    continue;
                }
                used |= uint64_t{1} << i;
                if (path.size() == depth + 1) {
                    here = edits[i];
                } else {
                    below.push_back(edits[i]);
                }
            }

            if (!here && below.empty()) {
                separate();
                out.append(memberBegin, static_cast<size_t>(valEnd - memberBegin));
            } else if (!here) {
                if (val.front() != '{') {
                    return false;  // path descends through non-object (array, null, primitive) -> DOM
                }
                separate();
                out.append(memberBegin, static_cast<size_t>(valStart - memberBegin));
                if (!rewriteDocObject(val, below, depth + 1, out)) {
                    return false;
                }
            } else {
                const size_t keyColonLen = static_cast<size_t>(valStart - memberBegin);
                switch (here->kind) {
                    case TextEdit::Kind::Unset:
                        break;
                    case TextEdit::Kind::Set:
                    case TextEdit::Kind::CurrentDate:
                        separate();
                        out.append(memberBegin, keyColonLen);
                        out.append(here->canonicalValue);
                        break;
                    case TextEdit::Kind::Inc:
                    case TextEdit::Kind::Mul: {
                        const double fb = here->kind == TextEdit::Kind::Inc ? 0.0 : 1.0;
                        double cur = 0;
                        if (!readNumericOperandText(val, fb, cur)) {
                            return false;
                        }
                        const double next = here->kind == TextEdit::Kind::Inc ? (cur + here->operand)
                                                                              : (cur * here->operand);
                        separate();
                        out.append(memberBegin, keyColonLen);
                        if (std::isfinite(next)) {
                            appendJsNumber(out, next);
                        } else {
                            out.append("null");
                        }
                        break;
                    }
                }
            }

            if (*valEnd == ',') {
                p = valEnd + 1;
                continue;
            }
            if (*valEnd == '}') {
                p = valEnd + 1;
                if (p != end) {
                    return false;
                }
                break;
            }
            return false;
        }
    }

    // Append missing target fields in step order.
    for (size_t i = 0; i < edits.size(); ++i) {
        if (used & (uint64_t{1} << i)) {
            continue;
        }
        const TextEdit& e = *edits[i];
        if (e.path->size() != depth + 1) {
            return false;  // missing intermediate object (DOM creates intermediates) -> DOM
        }
        if (e.kind == TextEdit::Kind::Unset) {
            continue;
        }
        separate();
        out.push_back('"');
        out.append((*e.path)[depth]);
        out.append("\":");
        switch (e.kind) {
            case TextEdit::Kind::Set:
            case TextEdit::Kind::CurrentDate:
                out.append(e.canonicalValue);
                break;
            case TextEdit::Kind::Inc:
            case TextEdit::Kind::Mul: {
                const double next = e.kind == TextEdit::Kind::Inc ? e.operand : (1.0 * e.operand);
                if (std::isfinite(next)) {
                    appendJsNumber(out, next);
                } else {
                    out.append("null");
                }
                break;
            }
            case TextEdit::Kind::Unset:
                break;
        }
    }
    out.push_back('}');
    return true;
}

}  // namespace

bool Updater::applyToText(std::string_view canonicalJson, int64_t nowMs, std::string& out) const {
    if (!textCapable_) {
        return false;
    }
    std::string isoQuoted;
    std::string msText;
    std::vector<TextEdit> storage;
    storage.reserve(8);
    for (const auto& step : steps_) {
        for (const auto& e : step.entries) {
            switch (step.cmd) {
                case Cmd::Set:
                case Cmd::Bare:
                    storage.push_back({TextEdit::Kind::Set, &e.path, e.canonicalValue, 0});
                    break;
                case Cmd::Unset:
                    storage.push_back({TextEdit::Kind::Unset, &e.path, {}, 0});
                    break;
                case Cmd::Inc:
                    storage.push_back({TextEdit::Kind::Inc, &e.path, {}, *e.value.get_if<double>()});
                    break;
                case Cmd::Mul:
                    storage.push_back({TextEdit::Kind::Mul, &e.path, {}, *e.value.get_if<double>()});
                    break;
                case Cmd::CurrentDate: {
                    bool asDate = false;
                    if (const auto* b = e.value.get_if<bool>()) {
                        asDate = *b;
                    } else if (const auto* o = e.value.get_if<JsonObject>()) {
                        auto it = o->find(std::string_view("type"));
                        if (it != o->end()) {
                            const auto* t = it->second.get_if<std::string>();
                            asDate = t && *t == "date";
                        }
                    }
                    if (asDate) {
                        if (isoQuoted.empty()) {
                            appendJsonString(isoQuoted, isoTimestamp(nowMs));
                        }
                        storage.push_back({TextEdit::Kind::CurrentDate, &e.path, isoQuoted, 0});
                    } else {
                        if (msText.empty()) {
                            appendJsNumber(msText, static_cast<double>(nowMs));
                        }
                        storage.push_back({TextEdit::Kind::CurrentDate, &e.path, msText, 0});
                    }
                    break;
                }
                default:
                    return false;
            }
        }
    }
    std::vector<const TextEdit*> edits;
    edits.reserve(storage.size());
    for (const auto& item : storage) {
        edits.push_back(&item);
    }
    const size_t mark = out.size();
    out.reserve(mark + canonicalJson.size() + 64);
    if (!rewriteDocObject(canonicalJson, edits, 0, out)) {
        out.resize(mark);
        return false;
    }
    return true;
}

}  // namespace timestar::docstore
