// The table store's expressions evaluated on an item's STORED TEXT.
//
// Conditions, updates and projections are defined on attribute values
// (table_expr.cpp). Most of what is asked in practice touches one or two
// attributes of an item that has a hundred: `attribute_not_exists(pk)`,
// `version < :v`, `SET state.temp = :t ADD writes :one`, a projection of two
// attributes. Building the whole item for that — an allocation per value —
// was most of the cost of a conditional write, an update and a filtered read.
// Stored text is canonical JSON (one spelling for everything, table_value.hpp),
// so the same questions can be answered by walking it.
//
// The usual contract: these routes are only faster ways to the answer the
// value route gives. Each one handles a narrow, common shape and says "not
// sure" for everything else, including every case in which the value route
// would report an error; the caller then builds the item. The differential
// tests in table_expr_text_test.cpp hold them to it.
//
// Two things about stored text that every function here has to respect:
//   - A nested map with exactly one member whose name looks like the binary
//     marker ("$b", "$$b", ...) is stored with one more '$', and a binary is
//     stored as {"$b":"<base64>"}. So a name that starts with '$' is never
//     looked up or written here, and a nested object whose keys start with
//     '$' is never edited.
//   - Member names are compared as bytes, so a name that the writer would
//     escape is never handled here either.

#include "doc_raw.hpp"
#include "table_expr.hpp"

#include <array>
#include <charconv>
#include <cstring>

namespace timestar::docstore::table {

namespace {

// A name that appears in stored text exactly as its own bytes between quotes,
// and that no escaping rule can touch.
bool isPlainName(std::string_view name) {
    if (name.empty() || name.front() == '$') {
        return false;
    }
    for (const char ch : name) {
        const auto c = static_cast<unsigned char>(ch);
        if (c < 0x20 || c == '"' || c == '\\') {
            return false;
        }
    }
    return true;
}

// Name equality for the member loops. The names of one map are often the
// same length and differ at the end ("sensor07", "sensor08"), so the last
// byte is looked at before the bytes are compared.
inline bool sameName(std::string_view a, std::string_view b) {
    return a.size() == b.size() &&
           (a.empty() || (a.back() == b.back() && std::memcmp(a.data(), b.data(), a.size()) == 0));
}

bool isPlainPath(const Path& path) {
    if (path.empty()) {
        return false;
    }
    for (const auto& element : path) {
        if (element.isIndex || !isPlainName(element.name)) {
            return false;
        }
    }
    return true;
}

// The members of an object, one at a time.
class Members {
public:
    struct Member {
        std::string_view key;    // between the quotes, as stored
        std::string_view value;  // the value's text
        const char* begin;       // at the key's opening quote
    };

    explicit Members(std::string_view object) : p_(object.data()), end_(object.data() + object.size()) {
        if (object.size() < 2 || *p_ != '{') {
            ok_ = false;
            return;
        }
        ++p_;
        if (*p_ == '}') {
            ++p_;
            done_ = true;
        }
    }

    // False at the end of the object, or when the text stops being one (ok()).
    bool next(Member& m) {
        if (!ok_ || done_) {
            return false;
        }
        if (p_ >= end_ || *p_ != '"') {
            ok_ = false;
            return false;
        }
        const char* const keyEnd = raw::skipString(p_, end_);
        if (!keyEnd || keyEnd >= end_ || *keyEnd != ':') {
            ok_ = false;
            return false;
        }
        m.begin = p_;
        m.key = std::string_view(p_ + 1, static_cast<size_t>(keyEnd - p_ - 2));
        const char* const valueStart = keyEnd + 1;
        const char* const valueEnd = raw::skipValue(valueStart, end_);
        if (!valueEnd || valueEnd == valueStart || valueEnd >= end_) {
            ok_ = false;
            return false;
        }
        m.value = std::string_view(valueStart, static_cast<size_t>(valueEnd - valueStart));
        if (*valueEnd == ',') {
            p_ = valueEnd + 1;
        } else if (*valueEnd == '}') {
            p_ = valueEnd + 1;
            done_ = true;
        } else {
            ok_ = false;
            return false;
        }
        return true;
    }

    bool ok() const { return ok_; }
    // Once the last member has been read: true if the object's text ended there.
    bool endedCleanly() const { return ok_ && done_ && p_ == end_; }

private:
    const char* p_;
    const char* end_;
    bool ok_ = true;
    bool done_ = false;
};

enum class Found : uint8_t { Unsure, Missing, Present };

// The text of the value at `path` (plain names only).
Found findPath(std::string_view item, const Path& path, std::string_view& value) {
    std::string_view current = item;
    for (const auto& element : path) {
        if (current.empty() || current.front() != '{') {
            // Not a map (or a list, which a name cannot index): no such attribute.
            return Found::Missing;
        }
        Members members(current);
        Members::Member m;
        bool found = false;
        while (members.next(m)) {
            if (sameName(m.key, element.name)) {
                current = m.value;
                found = true;
                break;
            }
        }
        if (!members.ok()) {
            return Found::Unsure;
        }
        if (!found) {
            return Found::Missing;
        }
    }
    value = current;
    return Found::Present;
}

enum class Verdict : uint8_t { False, True, Unsure };

Verdict verdictOf(bool b) {
    return b ? Verdict::True : Verdict::False;
}

// How one stored value compares with a constant, as attrEquals / attrCompare
// would say of the values. `order` is filled only when both are numbers or
// both are strings.
struct Comparison {
    bool decided = false;
    bool equal = false;
    bool ordered = false;  // attrCompare has an answer
    int order = 0;
};

Comparison compareStored(std::string_view stored, const AttrValue& constant) {
    Comparison c;
    if (stored.empty()) {
        return c;
    }
    switch (stored.front()) {
        case '{':
        case '[':
            return c;  // a map, a binary or a list: the value route's
        case '"': {
            if (stored.size() < 2 || stored.back() != '"') {
                return c;
            }
            c.decided = true;
            if (constant.type != AttrType::String) {
                return c;  // different types: unequal, unordered
            }
            const std::string_view escaped = stored.substr(1, stored.size() - 2);
            std::string scratch;
            std::string_view bytes = escaped;
            if (escaped.find('\\') != std::string_view::npos) {
                if (!raw::unescapeCanonical(escaped, scratch)) {
                    c.decided = false;
                    return c;
                }
                bytes = scratch;
            }
            const int order = bytes.compare(constant.text);
            c.equal = order == 0;
            c.ordered = true;
            c.order = order < 0 ? -1 : (order > 0 ? 1 : 0);
            return c;
        }
        case 't':
        case 'f':
            if (stored != "true" && stored != "false") {
                return c;
            }
            c.decided = true;
            c.equal = constant.type == AttrType::Bool && constant.boolean == (stored.front() == 't');
            return c;
        case 'n':
            if (stored != "null") {
                return c;
            }
            c.decided = true;
            c.equal = constant.type == AttrType::Null;
            return c;
        default: {
            const auto parsed = raw::numberValue({raw::Kind::Number, stored});
            if (!parsed) {
                return c;
            }
            const double number = *parsed;
            c.decided = true;
            if (constant.type != AttrType::Number) {
                return c;
            }
            c.equal = number == constant.number;
            c.ordered = true;
            c.order = number < constant.number ? -1 : (number > constant.number ? 1 : 0);
            return c;
        }
    }
}

bool isScalarConstant(const AttrValue& value) {
    return value.type == AttrType::String || value.type == AttrType::Number || value.type == AttrType::Bool ||
           value.type == AttrType::Null;
}

// The text of the attribute that operand 0 names, for a function or range
// test of one attribute against scalar constants. Unsure for any other shape.
Found attributeAgainstConstants(const ConditionNode& node, std::string_view item, std::string_view& value) {
    const Operand& attr = node.operands[0];
    if (attr.kind != Operand::Kind::Attr || !isPlainPath(attr.path)) {
        return Found::Unsure;
    }
    for (size_t i = 1; i < node.operands.size(); ++i) {
        if (node.operands[i].kind != Operand::Kind::Value || !isScalarConstant(node.operands[i].value)) {
            return Found::Unsure;
        }
    }
    return findPath(item, attr.path, value);
}

Verdict evalText(const ConditionNode& node, std::string_view item) {
    using Op = ConditionNode::Op;
    switch (node.op) {
        case Op::And: {
            bool unsure = false;
            for (const auto& child : node.children) {
                const Verdict v = evalText(child, item);
                if (v == Verdict::False) {
                    return Verdict::False;
                }
                unsure = unsure || v == Verdict::Unsure;
            }
            return unsure ? Verdict::Unsure : Verdict::True;
        }
        case Op::Or: {
            bool unsure = false;
            for (const auto& child : node.children) {
                const Verdict v = evalText(child, item);
                if (v == Verdict::True) {
                    return Verdict::True;
                }
                unsure = unsure || v == Verdict::Unsure;
            }
            return unsure ? Verdict::Unsure : Verdict::False;
        }
        case Op::Not: {
            const Verdict v = evalText(node.children[0], item);
            return v == Verdict::Unsure ? v : verdictOf(v == Verdict::False);
        }
        case Op::Exists:
        case Op::NotExists: {
            if (!isPlainPath(node.operands[0].path)) {
                return Verdict::Unsure;
            }
            std::string_view value;
            const Found found = findPath(item, node.operands[0].path, value);
            if (found == Found::Unsure) {
                return Verdict::Unsure;
            }
            return verdictOf((found == Found::Present) == (node.op == Op::Exists));
        }
        case Op::Eq:
        case Op::Ne:
        case Op::Lt:
        case Op::Le:
        case Op::Gt:
        case Op::Ge: {
            // One attribute against one constant, either way round.
            const Operand& left = node.operands[0];
            const Operand& right = node.operands[1];
            const bool attrFirst = left.kind == Operand::Kind::Attr && right.kind == Operand::Kind::Value;
            const bool attrSecond = left.kind == Operand::Kind::Value && right.kind == Operand::Kind::Attr;
            if (!attrFirst && !attrSecond) {
                return Verdict::Unsure;
            }
            const Operand& attr = attrFirst ? left : right;
            const AttrValue& constant = attrFirst ? right.value : left.value;
            if (!isPlainPath(attr.path) || !isScalarConstant(constant)) {
                return Verdict::Unsure;
            }
            std::string_view value;
            const Found found = findPath(item, attr.path, value);
            if (found == Found::Unsure) {
                return Verdict::Unsure;
            }
            if (found == Found::Missing) {
                // A comparison with a missing attribute is false, except <>.
                return verdictOf(node.op == Op::Ne);
            }
            const Comparison c = compareStored(value, constant);
            if (!c.decided) {
                return Verdict::Unsure;
            }
            if (node.op == Op::Eq) {
                return verdictOf(c.equal);
            }
            if (node.op == Op::Ne) {
                return verdictOf(!c.equal);
            }
            if (!c.ordered) {
                return Verdict::False;
            }
            // `order` is attribute against constant; turn it round if the
            // constant was written first.
            const int order = attrFirst ? c.order : -c.order;
            switch (node.op) {
                case Op::Lt:
                    return verdictOf(order < 0);
                case Op::Le:
                    return verdictOf(order <= 0);
                case Op::Gt:
                    return verdictOf(order > 0);
                default:
                    return verdictOf(order >= 0);
            }
        }
        case Op::Between:
        case Op::In: {
            std::string_view value;
            const Found found = attributeAgainstConstants(node, item, value);
            if (found != Found::Present) {
                return found == Found::Unsure ? Verdict::Unsure : Verdict::False;
            }
            if (node.op == Op::Between) {
                const Comparison low = compareStored(value, node.operands[1].value);
                const Comparison high = compareStored(value, node.operands[2].value);
                if (!low.decided || !high.decided) {
                    return Verdict::Unsure;
                }
                return verdictOf(low.ordered && high.ordered && low.order >= 0 && high.order <= 0);
            }
            for (size_t i = 1; i < node.operands.size(); ++i) {
                const Comparison c = compareStored(value, node.operands[i].value);
                if (!c.decided) {
                    return Verdict::Unsure;
                }
                if (c.equal) {
                    return Verdict::True;
                }
            }
            return Verdict::False;
        }
        case Op::BeginsWith:
        case Op::Contains: {
            // Of a string. The stored string is unescaped first: an escape
            // sequence must not match, or hide, part of the constant.
            std::string_view value;
            const Found found = attributeAgainstConstants(node, item, value);
            if (found != Found::Present) {
                return found == Found::Unsure ? Verdict::Unsure : Verdict::False;
            }
            const AttrValue& constant = node.operands[1].value;
            if (constant.type != AttrType::String || value.empty() || value.front() == '{' || value.front() == '[') {
                return Verdict::Unsure;  // a binary, a list, a map
            }
            if (value.front() != '"') {
                return Verdict::False;  // a number, a boolean or null holds no string
            }
            std::string scratch;
            std::string_view bytes = value.substr(1, value.size() - 2);
            if (bytes.find('\\') != std::string_view::npos) {
                if (!raw::unescapeCanonical(bytes, scratch)) {
                    return Verdict::Unsure;
                }
                bytes = scratch;
            }
            return verdictOf(node.op == Op::BeginsWith ? bytes.starts_with(constant.text)
                                                       : bytes.find(constant.text) != std::string_view::npos);
        }
        default:
            return Verdict::Unsure;  // size(), attribute_type
    }
}

// ----------------------------------------------------------------- updates

// A constant, an attribute of maps, or if_not_exists() of those.
bool isTextOperand(const UpdateOperand& operand) {
    switch (operand.kind) {
        case UpdateOperand::Kind::Value:
            return true;
        case UpdateOperand::Kind::Attr:
            return isPlainPath(operand.path);
        case UpdateOperand::Kind::IfNotExists:
            return isPlainPath(operand.path) && isTextOperand(operand.args[0]);
        case UpdateOperand::Kind::ListAppend:
            return false;
    }
    return false;
}

std::optional<double> storedNumber(std::string_view text) {
    if (text.empty() || !(text.front() == '-' || (text.front() >= '0' && text.front() <= '9'))) {
        return std::nullopt;
    }
    return raw::numberValue({raw::Kind::Number, text});
}

// What an operand denotes: a constant, or the text of a value in the item.
struct TextOperand {
    bool ok = false;
    const AttrValue* constant = nullptr;
    std::string_view text;

    std::optional<double> number() const {
        if (constant) {
            return constant->type == AttrType::Number ? std::optional(constant->number) : std::nullopt;
        }
        return storedNumber(text);
    }
};

TextOperand evalTextOperand(const UpdateOperand& operand, std::string_view item) {
    if (operand.kind == UpdateOperand::Kind::Value) {
        return {true, &operand.value, {}};
    }
    std::string_view value;
    switch (findPath(item, operand.path, value)) {
        case Found::Present:
            return {true, nullptr, value};
        case Found::Missing:
            // A missing attribute is an error unless there is a fallback.
            return operand.kind == UpdateOperand::Kind::IfNotExists ? evalTextOperand(operand.args[0], item)
                                                                    : TextOperand{};
        case Found::Unsure:
            break;
    }
    return {};
}

// One action with, for a SET that reads the item, its new value's stored text.
struct TextAction {
    const UpdateAction* action = nullptr;
    bool computed = false;
    std::string text;

    void appendSet(std::string& out) const {
        if (computed) {
            out.append(text);
        } else {
            appendStoredValue(out, action->first.value);
        }
    }
};

bool isTextAction(const UpdateAction& action) {
    if (!isPlainPath(action.path)) {
        return false;
    }
    switch (action.kind) {
        case UpdateAction::Kind::Set:
            return isTextOperand(action.first) && (!action.hasSecond || isTextOperand(action.second));
        case UpdateAction::Kind::Add:
            return action.addend.type == AttrType::Number;
        case UpdateAction::Kind::Remove:
            return true;
        case UpdateAction::Kind::Delete:
            return false;  // sets
    }
    return false;
}

void appendMemberName(std::string& out, std::string_view name) {
    out.push_back('"');
    out.append(name);
    out.append("\":");
}

// Writes `object` to `out` with `actions` applied; every action's path has
// more than `depth` elements and agrees with the others up to there.
bool rewriteMap(std::string_view object, const TextAction* const* actions, size_t actionCount, size_t depth, bool root,
                std::string& out) {
    Members members(object);
    Members::Member m;
    out.push_back('{');
    bool first = true;
    uint64_t used = 0;  // actions whose member was found
    const auto separate = [&] {
        if (!first) {
            out.push_back(',');
        }
        first = false;
    };
    std::array<const TextAction*, 64> below;
    while (members.next(m)) {
        if (!root && !m.key.empty() && m.key.front() == '$') {
            return false;  // a binary, or a map whose escaping depends on its member count
        }
        const TextAction* here = nullptr;
        size_t belowCount = 0;
        for (size_t i = 0; i < actionCount; ++i) {
            const UpdateAction& action = *actions[i]->action;
            if (!sameName(action.path[depth].name, m.key)) {
                continue;
            }
            used |= uint64_t{1} << i;
            if (action.path.size() == depth + 1) {
                here = actions[i];
            } else {
                below[belowCount++] = actions[i];
            }
        }
        if (!here && belowCount == 0) {
            separate();
            out.append(m.begin, static_cast<size_t>(m.value.data() + m.value.size() - m.begin));
            continue;
        }
        if (here && belowCount > 0) {
            return false;  // overlapping paths: the parser refuses them, so this is not a shape to guess at
        }
        const size_t keyLength = static_cast<size_t>(m.value.data() - m.begin);  // "name":
        if (!here) {
            if (m.value.front() != '{') {
                return false;  // the path runs through something that is not a map
            }
            separate();
            out.append(m.begin, keyLength);
            if (!rewriteMap(m.value, below.data(), belowCount, depth + 1, false, out)) {
                return false;
            }
            continue;
        }
        switch (here->action->kind) {
            case UpdateAction::Kind::Delete:
                return false;
            case UpdateAction::Kind::Remove:
                break;
            case UpdateAction::Kind::Set:
                separate();
                out.append(m.begin, keyLength);
                here->appendSet(out);
                break;
            case UpdateAction::Kind::Add: {
                const auto existing = storedNumber(m.value);
                if (!existing) {
                    return false;  // not a number: the value route reports it
                }
                const auto sum = decimalAdd(*existing, here->action->addend.number, false);
                if (!sum) {
                    return false;
                }
                separate();
                out.append(m.begin, keyLength);
                appendStoredValue(out, AttrValue::ofNumber(*sum));
                break;
            }
        }
    }
    if (!members.endedCleanly()) {
        return false;
    }
    // Attributes that were not there are added at the end, in the order the
    // expression names them.
    for (size_t i = 0; i < actionCount; ++i) {
        if (used & (uint64_t{1} << i)) {
            continue;
        }
        const UpdateAction& action = *actions[i]->action;
        if (action.path.size() != depth + 1) {
            return false;  // a parent that does not exist
        }
        // The same name may be named twice only through overlapping paths.
        for (size_t j = 0; j < i; ++j) {
            if (!(used & (uint64_t{1} << j)) && actions[j]->action->path[depth].name == action.path[depth].name) {
                return false;
            }
        }
        if (action.kind == UpdateAction::Kind::Remove) {
            continue;
        }
        separate();
        appendMemberName(out, action.path[depth].name);
        if (action.kind == UpdateAction::Kind::Set) {
            actions[i]->appendSet(out);
        } else {
            appendStoredValue(out, action.addend);
        }
    }
    out.push_back('}');
    return true;
}

}  // namespace

std::optional<bool> Condition::matchesText(std::string_view stored) const {
    const Verdict v = evalText(root_, stored);
    if (v == Verdict::Unsure) {
        return std::nullopt;
    }
    return v == Verdict::True;
}

bool Update::applyToText(std::string_view stored, std::string& out) const {
    if (actions_.empty() || actions_.size() > 64) {
        return false;
    }
    for (const auto& action : actions_) {
        if (!isTextAction(action)) {
            return false;
        }
    }
    // Every right-hand side reads the item as it was, so all of them are
    // worked out before anything is written. Stack-allocate for the common
    // <= 16 action case to avoid per-update heap allocations.
    static constexpr size_t kInlineActions = 16;
    const size_t n = actions_.size();
    std::array<TextAction, kInlineActions> inlinePrepared;
    std::vector<TextAction> overflowPrepared;
    TextAction* prepared = inlinePrepared.data();
    if (n > kInlineActions) {
        overflowPrepared.resize(n);
        prepared = overflowPrepared.data();
    }
    std::array<const TextAction*, 64> actions;
    for (size_t i = 0; i < n; ++i) {
        const UpdateAction& action = actions_[i];
        prepared[i].action = &action;
        actions[i] = &prepared[i];
        if (action.kind != UpdateAction::Kind::Set ||
            (!action.hasSecond && action.first.kind == UpdateOperand::Kind::Value)) {
            continue;
        }
        prepared[i].computed = true;
        const TextOperand first = evalTextOperand(action.first, stored);
        if (!first.ok) {
            return false;
        }
        if (!action.hasSecond) {
            if (first.constant) {
                appendStoredValue(prepared[i].text, *first.constant);
            } else {
                prepared[i].text.assign(first.text);
            }
            continue;
        }
        const TextOperand second = evalTextOperand(action.second, stored);
        const auto a = first.number();
        const auto b = second.ok ? second.number() : std::nullopt;
        if (!a || !b) {
            return false;
        }
        const auto sum = decimalAdd(*a, *b, action.minus);
        if (!sum) {
            return false;
        }
        appendStoredValue(prepared[i].text, AttrValue::ofNumber(*sum));
    }
    const size_t mark = out.size();
    if (!rewriteMap(stored, actions.data(), n, 0, true, out)) {
        out.resize(mark);
        return false;
    }
    return true;
}

bool projectTextToWire(std::string& out, std::string_view stored, const std::vector<Path>& paths) {
    for (const auto& path : paths) {
        if (path.size() != 1 || path.front().isIndex || !isPlainName(path.front().name)) {
            return false;
        }
    }
    const size_t mark = out.size();
    Members members(stored);
    Members::Member m;
    out.push_back('{');
    bool first = true;
    while (members.next(m)) {
        bool selected = false;
        for (const auto& path : paths) {
            if (sameName(path.front().name, m.key)) {
                selected = true;
                break;
            }
        }
        if (!selected) {
            continue;
        }
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out.append(m.begin, static_cast<size_t>(m.value.data() - m.begin));  // "name":
        if (!storedValueToWire(out, m.value)) {
            out.resize(mark);
            return false;
        }
    }
    if (!members.endedCleanly()) {
        out.resize(mark);
        return false;
    }
    out.push_back('}');
    return true;
}

bool projectTopLevelTextToWire(std::string& out, std::string_view stored, const std::string_view* names, size_t count) {
    for (size_t i = 0; i < count; ++i) {
        if (!isPlainName(names[i])) {
            return false;
        }
    }
    const size_t mark = out.size();
    Members members(stored);
    Members::Member m;
    out.push_back('{');
    bool first = true;
    // Track which requested names have been found so we can stop scanning the
    // stored canonical object (unique top-level keys) as soon as every requested
    // attribute has been emitted.
    uint64_t remainingMask =
        (count > 0 && count <= 64) ? (count == 64 ? ~uint64_t{0} : ((uint64_t{1} << count) - 1)) : 0;
    const bool canEarlyStop = (count > 0 && count <= 64);
    while (members.next(m)) {
        bool selected = false;
        for (size_t i = 0; i < count; ++i) {
            if (sameName(names[i], m.key)) {
                selected = true;
                if (canEarlyStop) {
                    remainingMask &= ~(uint64_t{1} << i);
                }
            }
        }
        if (!selected) {
            continue;
        }
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out.append(m.begin, static_cast<size_t>(m.value.data() - m.begin));  // "name":
        if (!storedValueToWire(out, m.value)) {
            out.resize(mark);
            return false;
        }
        if (canEarlyStop && remainingMask == 0) {
            out.push_back('}');
            return true;
        }
    }
    if (!members.endedCleanly()) {
        out.resize(mark);
        return false;
    }
    out.push_back('}');
    return true;
}

}  // namespace timestar::docstore::table
