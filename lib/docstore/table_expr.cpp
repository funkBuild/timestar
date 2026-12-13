#include "table_expr.hpp"

#include "table_reserved_words.hpp"

#include <algorithm>
#include <cctype>

namespace timestar::docstore::table {

// ================================================================== paths

std::string describePath(const Path& path) {
    std::string out = "[";
    for (size_t i = 0; i < path.size(); ++i) {
        if (i > 0) {
            out.append(", ");
        }
        if (path[i].isIndex) {
            out.push_back('[');
            out.append(std::to_string(path[i].index));
            out.push_back(']');
        } else {
            out.append(path[i].name);
        }
    }
    out.push_back(']');
    return out;
}

const AttrValue* resolvePath(const AttrValue& item, const Path& path) {
    const AttrValue* cur = &item;
    for (const auto& element : path) {
        if (element.isIndex) {
            if (cur->type != AttrType::List || element.index >= cur->list.size()) {
                return nullptr;
            }
            cur = &cur->list[element.index];
        } else {
            if (cur->type != AttrType::Map) {
                return nullptr;
            }
            cur = cur->find(element.name);
            if (!cur) {
                return nullptr;
            }
        }
    }
    return cur;
}

namespace {

// True when one path is a prefix of the other (or they are equal).
bool pathsOverlap(const Path& a, const Path& b) {
    const size_t n = std::min(a.size(), b.size());
    for (size_t i = 0; i < n; ++i) {
        if (!(a[i] == b[i])) {
            return false;
        }
    }
    return true;
}

std::optional<std::string> overlapError(const std::vector<Path>& paths) {
    for (size_t i = 0; i < paths.size(); ++i) {
        for (size_t j = i + 1; j < paths.size(); ++j) {
            if (pathsOverlap(paths[i], paths[j])) {
                return "Two document paths overlap with each other; must remove or rewrite one of these paths; "
                       "path one: " +
                       describePath(paths[i]) + ", path two: " + describePath(paths[j]);
            }
        }
    }
    return std::nullopt;
}

}  // namespace

// =========================================================== placeholders

bool Placeholders::hasName(std::string_view placeholder) const {
    for (size_t i = 0; i < inlineNameCount; ++i) {
        if (inlineNames[i].placeholder == placeholder) {
            return true;
        }
    }
    for (const auto& entry : overflowNames) {
        if (entry.placeholder == placeholder) {
            return true;
        }
    }
    return false;
}

bool Placeholders::hasValue(std::string_view placeholder) const {
    for (size_t i = 0; i < inlineValueCount; ++i) {
        if (inlineValues[i].placeholder == placeholder) {
            return true;
        }
    }
    for (const auto& entry : overflowValues) {
        if (entry.placeholder == placeholder) {
            return true;
        }
    }
    return false;
}

void Placeholders::addName(std::string placeholder, std::string name) {
    if (inlineNameCount < kInlineCapacity) {
        auto& slot = inlineNames[inlineNameCount++];
        slot.placeholder = std::move(placeholder);
        slot.name = std::move(name);
        slot.used = false;
    } else {
        overflowNames.push_back(NameEntry{std::move(placeholder), std::move(name), false});
    }
}

void Placeholders::addValue(std::string placeholder, AttrValue value) {
    if (inlineValueCount < kInlineCapacity) {
        auto& slot = inlineValues[inlineValueCount++];
        slot.placeholder = std::move(placeholder);
        slot.value = std::move(value);
        slot.used = false;
    } else {
        overflowValues.push_back(ValueEntry{std::move(placeholder), std::move(value), false});
    }
}

const std::string* Placeholders::name(std::string_view placeholder) {
    for (size_t i = 0; i < inlineNameCount; ++i) {
        if (inlineNames[i].placeholder == placeholder) {
            inlineNames[i].used = true;
            return &inlineNames[i].name;
        }
    }
    for (auto& entry : overflowNames) {
        if (entry.placeholder == placeholder) {
            entry.used = true;
            return &entry.name;
        }
    }
    return nullptr;
}

const AttrValue* Placeholders::value(std::string_view placeholder) {
    for (size_t i = 0; i < inlineValueCount; ++i) {
        if (inlineValues[i].placeholder == placeholder) {
            inlineValues[i].used = true;
            return &inlineValues[i].value;
        }
    }
    for (auto& entry : overflowValues) {
        if (entry.placeholder == placeholder) {
            entry.used = true;
            return &entry.value;
        }
    }
    return nullptr;
}

std::optional<std::string> Placeholders::unusedError() const {
    std::string unused;
    for (size_t i = 0; i < inlineNameCount; ++i) {
        if (!inlineNames[i].used) {
            unused.append(unused.empty() ? "" : ", ").append(inlineNames[i].placeholder);
        }
    }
    for (const auto& entry : overflowNames) {
        if (!entry.used) {
            unused.append(unused.empty() ? "" : ", ").append(entry.placeholder);
        }
    }
    if (!unused.empty()) {
        return "Value provided in ExpressionAttributeNames unused in expressions: keys: {" + unused + "}";
    }
    for (size_t i = 0; i < inlineValueCount; ++i) {
        if (!inlineValues[i].used) {
            unused.append(unused.empty() ? "" : ", ").append(inlineValues[i].placeholder);
        }
    }
    for (const auto& entry : overflowValues) {
        if (!entry.used) {
            unused.append(unused.empty() ? "" : ", ").append(entry.placeholder);
        }
    }
    if (!unused.empty()) {
        return "Value provided in ExpressionAttributeValues unused in expressions: keys: {" + unused + "}";
    }
    return std::nullopt;
}

// ================================================================== lexer

namespace {

enum class Tok : uint8_t {
    End,
    Ident,
    NameRef,   // #name
    ValueRef,  // :value
    Number,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    Dot,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Plus,
    Minus,
    Bad
};

struct Token {
    Tok type = Tok::End;
    std::string_view text;
    size_t offset = 0;
};

bool isIdentStart(char c) {
    return std::isalpha(static_cast<unsigned char>(c)) || c == '_';
}
bool isIdentChar(char c) {
    return std::isalnum(static_cast<unsigned char>(c)) || c == '_';
}

bool equalsIgnoreCase(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) {
        return false;
    }
    for (size_t i = 0; i < a.size(); ++i) {
        if (std::toupper(static_cast<unsigned char>(a[i])) != std::toupper(static_cast<unsigned char>(b[i]))) {
            return false;
        }
    }
    return true;
}

class Parser {
public:
    Parser(std::string_view text, Placeholders& placeholders) : text_(text), placeholders_(placeholders) { advance(); }

    const std::string& error() const { return error_; }
    bool failed() const { return !error_.empty(); }

    // ------------------------------------------------------------ conditions
    bool conditionExpression(ConditionNode& out) {
        if (!orExpr(out, 0)) {
            return false;
        }
        if (tok_.type != Tok::End) {
            return syntaxError();
        }
        return true;
    }

    // --------------------------------------------------------------- updates
    bool updateExpression(std::vector<UpdateAction>& out) {
        bool seenSet = false, seenRemove = false, seenAdd = false, seenDelete = false;
        if (tok_.type == Tok::End) {
            return fail("The expression can not be empty;");
        }
        out.reserve(4);
        while (tok_.type != Tok::End) {
            if (tok_.type != Tok::Ident) {
                return syntaxError();
            }
            if (isKeyword("SET")) {
                if (!once(seenSet, "SET")) {
                    return false;
                }
                advance();
                do {
                    UpdateAction action;
                    action.kind = UpdateAction::Kind::Set;
                    if (!path(action.path)) {
                        return false;
                    }
                    if (tok_.type != Tok::Eq) {
                        return syntaxError();
                    }
                    advance();
                    if (!updateOperand(action.first, 0)) {
                        return false;
                    }
                    if (tok_.type == Tok::Plus || tok_.type == Tok::Minus) {
                        action.hasSecond = true;
                        action.minus = tok_.type == Tok::Minus;
                        advance();
                        if (!updateOperand(action.second, 0)) {
                            return false;
                        }
                        for (const UpdateOperand* side : {&action.first, &action.second}) {
                            if (side->kind == UpdateOperand::Kind::Value && side->value.type != AttrType::Number) {
                                return fail(std::string("Incorrect operand type for operator or function; operator or "
                                                        "function: ") +
                                            (action.minus ? "-" : "+") +
                                            ", operand type: " + std::string(typeName(side->value.type)));
                            }
                        }
                    }
                    out.push_back(std::move(action));
                } while (acceptComma());
            } else if (isKeyword("REMOVE")) {
                if (!once(seenRemove, "REMOVE")) {
                    return false;
                }
                advance();
                do {
                    UpdateAction action;
                    action.kind = UpdateAction::Kind::Remove;
                    if (!path(action.path)) {
                        return false;
                    }
                    out.push_back(std::move(action));
                } while (acceptComma());
            } else if (isKeyword("ADD") || isKeyword("DELETE")) {
                const bool add = isKeyword("ADD");
                if (!once(add ? seenAdd : seenDelete, add ? "ADD" : "DELETE")) {
                    return false;
                }
                advance();
                do {
                    UpdateAction action;
                    action.kind = add ? UpdateAction::Kind::Add : UpdateAction::Kind::Delete;
                    if (!path(action.path)) {
                        return false;
                    }
                    if (tok_.type != Tok::ValueRef) {
                        return syntaxError();
                    }
                    const AttrValue* v = valueRef();
                    if (!v) {
                        return false;
                    }
                    if (!v->isSet() && !(add && v->type == AttrType::Number)) {
                        static constexpr std::string_view kLongNames[] = {"NULL",   "BOOLEAN", "NUMBER", "STRING",
                                                                          "BINARY", "LIST",    "MAP"};
                        return fail("Incorrect operand type for operator or function; operator: " +
                                    std::string(add ? "ADD" : "DELETE") +
                                    ", operand type: " + std::string(kLongNames[static_cast<size_t>(v->type)]) +
                                    ", typeSet: ALLOWED_FOR_" + (add ? "ADD" : "DELETE") + "_OPERAND");
                    }
                    action.addend = *v;
                    out.push_back(std::move(action));
                } while (acceptComma());
            } else {
                return syntaxError();
            }
        }
        for (size_t i = 0; i < out.size(); ++i) {
            for (size_t j = i + 1; j < out.size(); ++j) {
                if (pathsOverlap(out[i].path, out[j].path)) {
                    return fail(
                        "Two document paths overlap with each other; must remove or rewrite one of these paths; "
                        "path one: " +
                        describePath(out[i].path) + ", path two: " + describePath(out[j].path));
                }
            }
        }
        return true;
    }

    // ------------------------------------------------------------ projection
    bool projectionExpression(std::vector<Path>& out) {
        if (tok_.type == Tok::End) {
            return fail("The expression can not be empty;");
        }
        do {
            Path p;
            if (!path(p)) {
                return false;
            }
            out.push_back(std::move(p));
        } while (acceptComma());
        if (tok_.type != Tok::End) {
            return syntaxError();
        }
        if (auto err = overlapError(out)) {
            return fail(*err);
        }
        return true;
    }

private:
    // Kept <= 64 (matching doc_canonical) so deeply nested expressions never
    // threaten Seastar's 128 KB fiber stacks.
    static constexpr int kMaxDepth = 64;

    bool fail(std::string message) {
        if (error_.empty()) {
            error_ = std::move(message);
        }
        return false;
    }

    bool syntaxError() {
        if (tok_.type == Tok::End) {
            return fail("Syntax error; token: <EOF>, near: \"" + std::string(near()) + "\"");
        }
        return fail("Syntax error; token: \"" + std::string(tok_.text) + "\", near: \"" + std::string(near()) + "\"");
    }

    std::string_view near() const {
        const size_t from = tok_.offset > 8 ? tok_.offset - 8 : 0;
        return text_.substr(from, std::min<size_t>(text_.size() - from, 24));
    }

    bool once(bool& seen, std::string_view clause) {
        if (seen) {
            return fail("The \"" + std::string(clause) + "\" section can only be used once in an update expression;");
        }
        seen = true;
        return true;
    }

    void advance() {
        while (pos_ < text_.size() && std::isspace(static_cast<unsigned char>(text_[pos_]))) {
            ++pos_;
        }
        tok_.offset = pos_;
        if (pos_ >= text_.size()) {
            tok_.type = Tok::End;
            tok_.text = {};
            return;
        }
        const char c = text_[pos_];
        auto single = [&](Tok type) {
            tok_.type = type;
            tok_.text = text_.substr(pos_, 1);
            ++pos_;
        };
        if (isIdentStart(c)) {
            size_t end = pos_ + 1;
            while (end < text_.size() && isIdentChar(text_[end])) {
                ++end;
            }
            tok_.type = Tok::Ident;
            tok_.text = text_.substr(pos_, end - pos_);
            pos_ = end;
            return;
        }
        if (c == '#' || c == ':') {
            size_t end = pos_ + 1;
            while (end < text_.size() && isIdentChar(text_[end])) {
                ++end;
            }
            tok_.type = end == pos_ + 1 ? Tok::Bad : (c == '#' ? Tok::NameRef : Tok::ValueRef);
            tok_.text = text_.substr(pos_, end - pos_);
            pos_ = end;
            return;
        }
        if (c >= '0' && c <= '9') {
            size_t end = pos_ + 1;
            while (end < text_.size() && text_[end] >= '0' && text_[end] <= '9') {
                ++end;
            }
            tok_.type = Tok::Number;
            tok_.text = text_.substr(pos_, end - pos_);
            pos_ = end;
            return;
        }
        switch (c) {
            case '(':
                return single(Tok::LParen);
            case ')':
                return single(Tok::RParen);
            case '[':
                return single(Tok::LBracket);
            case ']':
                return single(Tok::RBracket);
            case ',':
                return single(Tok::Comma);
            case '.':
                return single(Tok::Dot);
            case '=':
                return single(Tok::Eq);
            case '+':
                return single(Tok::Plus);
            case '-':
                return single(Tok::Minus);
            case '<':
                if (pos_ + 1 < text_.size() && (text_[pos_ + 1] == '>' || text_[pos_ + 1] == '=')) {
                    tok_.type = text_[pos_ + 1] == '>' ? Tok::Ne : Tok::Le;
                    tok_.text = text_.substr(pos_, 2);
                    pos_ += 2;
                    return;
                }
                return single(Tok::Lt);
            case '>':
                if (pos_ + 1 < text_.size() && text_[pos_ + 1] == '=') {
                    tok_.type = Tok::Ge;
                    tok_.text = text_.substr(pos_, 2);
                    pos_ += 2;
                    return;
                }
                return single(Tok::Gt);
            default:
                return single(Tok::Bad);
        }
    }

    // The token after the current one, without consuming anything.
    Tok peekType() {
        const size_t savedPos = pos_;
        const Token savedTok = tok_;
        advance();
        const Tok next = tok_.type;
        pos_ = savedPos;
        tok_ = savedTok;
        return next;
    }

    bool isKeyword(std::string_view word) const { return tok_.type == Tok::Ident && equalsIgnoreCase(tok_.text, word); }

    bool acceptComma() {
        if (tok_.type == Tok::Comma) {
            advance();
            return true;
        }
        return false;
    }

    bool isReservedHere() const {
        // SIZE is on the list, but it is also a function, and DynamoDB accepts
        // an attribute of that name where no call follows (checked against
        // DynamoDB Local).
        if (tok_.text.size() > 16 || equalsIgnoreCase(tok_.text, "size")) {
            return false;  // 16: longer than any reserved word
        }
        char upper[16];
        for (size_t i = 0; i < tok_.text.size(); ++i) {
            upper[i] = static_cast<char>(std::toupper(static_cast<unsigned char>(tok_.text[i])));
        }
        return std::binary_search(std::begin(kReservedWords), std::end(kReservedWords),
                                  std::string_view(upper, tok_.text.size()));
    }

    // "{N:6}", as DynamoDB prints a value in a message.
    static std::string describeValue(const AttrValue& value) {
        std::string out = "{" + std::string(typeName(value.type)) + ":";
        if (value.type == AttrType::Number) {
            appendPlainNumber(out, value.number);
        } else if (value.type == AttrType::String || value.type == AttrType::Binary) {
            out.append(value.text);
        } else if (value.type == AttrType::Bool) {
            out.append(value.boolean ? "true" : "false");
        }
        return out + "}";
    }

    static bool orderable(AttrType type) {
        return type == AttrType::String || type == AttrType::Number || type == AttrType::Binary;
    }

    // The checks DynamoDB makes on an operator's operands before it looks at
    // any item: the first operand may not appear again, and a constant given
    // to an ordering operator must be of a type that has an order.
    bool checkOperands(const ConditionNode& node, std::string_view opName, bool ordering) {
        const Operand& first = node.operands[0];
        for (size_t i = 1; i < node.operands.size(); ++i) {
            const Operand& other = node.operands[i];
            if (first.kind == Operand::Kind::Attr && other.kind == Operand::Kind::Attr && first.path == other.path) {
                return fail(
                    "The first operand must be distinct from the remaining operands for this operator or "
                    "function; operator: " +
                    std::string(opName) + ", first operand: " + describePath(first.path));
            }
        }
        if (ordering) {
            for (const Operand& operand : node.operands) {
                if (operand.kind == Operand::Kind::Value && !orderable(operand.value.type)) {
                    return fail("Incorrect operand type for operator or function; operator or function: " +
                                std::string(opName) + ", operand type: " + std::string(typeName(operand.value.type)));
                }
            }
        }
        return true;
    }

    // name | #name
    bool pathName(std::string& out) {
        if (tok_.type == Tok::Ident) {
            if (isReservedHere()) {
                return fail("Attribute name is a reserved keyword; reserved keyword: " + std::string(tok_.text));
            }
            out.assign(tok_.text);
            advance();
            return true;
        }
        if (tok_.type == Tok::NameRef) {
            const std::string* name = placeholders_.name(tok_.text);
            if (!name) {
                return fail("An expression attribute name used in the document path is not defined; attribute name: " +
                            std::string(tok_.text));
            }
            out = *name;
            advance();
            return true;
        }
        return syntaxError();
    }

    bool path(Path& out) {
        PathElement first;
        if (!pathName(first.name)) {
            return false;
        }
        if (tok_.type == Tok::Dot || tok_.type == Tok::LBracket) {
            out.reserve(2);
        }
        out.push_back(std::move(first));
        while (true) {
            if (tok_.type == Tok::Dot) {
                advance();
                PathElement element;
                if (!pathName(element.name)) {
                    return false;
                }
                out.push_back(std::move(element));
            } else if (tok_.type == Tok::LBracket) {
                advance();
                if (tok_.type != Tok::Number || tok_.text.size() > 9) {
                    return syntaxError();
                }
                PathElement element;
                element.isIndex = true;
                element.index = static_cast<uint32_t>(std::stoul(std::string(tok_.text)));
                advance();
                if (tok_.type != Tok::RBracket) {
                    return syntaxError();
                }
                advance();
                out.push_back(std::move(element));
            } else {
                return true;
            }
        }
    }

    // Consumes a :value token.
    const AttrValue* valueRef() {
        const AttrValue* v = placeholders_.value(tok_.text);
        if (!v) {
            fail("An expression attribute value used in expression is not defined; attribute value: " +
                 std::string(tok_.text));
            return nullptr;
        }
        advance();
        return v;
    }

    // path | :value | size(path)
    bool operand(Operand& out) {
        if (tok_.type == Tok::ValueRef) {
            const AttrValue* v = valueRef();
            if (!v) {
                return false;
            }
            out.kind = Operand::Kind::Value;
            out.value = *v;
            return true;
        }
        if (tok_.type == Tok::Ident && peekType() == Tok::LParen) {
            if (tok_.text != "size") {
                return fail("Invalid function name; function: " + std::string(tok_.text));
            }
            advance();
            advance();
            out.kind = Operand::Kind::Size;
            if (!path(out.path)) {
                return false;
            }
            if (tok_.type != Tok::RParen) {
                return syntaxError();
            }
            advance();
            return true;
        }
        out.kind = Operand::Kind::Attr;
        return path(out.path);
    }

    bool orExpr(ConditionNode& out, int depth) {
        if (depth > kMaxDepth) {
            return fail("The expression is nested too deeply");
        }
        ConditionNode left;
        if (!andExpr(left, depth)) {
            return false;
        }
        if (!isKeyword("OR")) {
            out = std::move(left);
            return true;
        }
        out.op = ConditionNode::Op::Or;
        out.children.push_back(std::move(left));
        while (isKeyword("OR")) {
            advance();
            ConditionNode next;
            if (!andExpr(next, depth)) {
                return false;
            }
            out.children.push_back(std::move(next));
        }
        return true;
    }

    bool andExpr(ConditionNode& out, int depth) {
        ConditionNode left;
        if (!notExpr(left, depth)) {
            return false;
        }
        if (!isKeyword("AND")) {
            out = std::move(left);
            return true;
        }
        out.op = ConditionNode::Op::And;
        out.children.push_back(std::move(left));
        while (isKeyword("AND")) {
            advance();
            ConditionNode next;
            if (!notExpr(next, depth)) {
                return false;
            }
            out.children.push_back(std::move(next));
        }
        return true;
    }

    bool notExpr(ConditionNode& out, int depth) {
        if (isKeyword("NOT")) {
            if (depth > kMaxDepth) {
                return fail("The expression is nested too deeply");
            }
            advance();
            out.op = ConditionNode::Op::Not;
            out.children.emplace_back();
            return notExpr(out.children.back(), depth + 1);
        }
        return primary(out, depth);
    }

    bool primary(ConditionNode& out, int depth) {
        if (tok_.type == Tok::LParen) {
            advance();
            if (!orExpr(out, depth + 1)) {
                return false;
            }
            if (tok_.type != Tok::RParen) {
                return syntaxError();
            }
            advance();
            // "((a = :v))": DynamoDB refuses a pair that encloses nothing but another pair.
            if (out.parenthesized) {
                return fail("The expression has redundant parentheses;");
            }
            out.parenthesized = true;
            return true;
        }
        return leafPrimary(out);
    }

    // Kept out-of-line so the recursive orExpr/andExpr/notExpr/primary chain
    // does not carry Operand / string temporaries on every nesting frame
    // (critical on Seastar's 128 KB fiber stacks).
    [[gnu::noinline]] bool leafPrimary(ConditionNode& out) {
        if (tok_.type == Tok::Ident && peekType() == Tok::LParen && tok_.text != "size") {
            return functionCondition(out);
        }
        Operand left;
        if (!operand(left)) {
            return false;
        }
        out.operands.push_back(std::move(left));
        bool ordering = true;
        switch (tok_.type) {
            case Tok::Eq:
                out.op = ConditionNode::Op::Eq;
                ordering = false;
                break;
            case Tok::Ne:
                out.op = ConditionNode::Op::Ne;
                ordering = false;
                break;
            case Tok::Lt:
                out.op = ConditionNode::Op::Lt;
                break;
            case Tok::Le:
                out.op = ConditionNode::Op::Le;
                break;
            case Tok::Gt:
                out.op = ConditionNode::Op::Gt;
                break;
            case Tok::Ge:
                out.op = ConditionNode::Op::Ge;
                break;
            default:
                if (isKeyword("BETWEEN")) {
                    advance();
                    out.op = ConditionNode::Op::Between;
                    out.operands.emplace_back();
                    if (!operand(out.operands.back())) {
                        return false;
                    }
                    if (!isKeyword("AND")) {
                        return syntaxError();
                    }
                    advance();
                    out.operands.emplace_back();
                    if (!operand(out.operands.back()) || !checkOperands(out, "BETWEEN", true)) {
                        return false;
                    }
                    const Operand& low = out.operands[1];
                    const Operand& high = out.operands[2];
                    if (low.kind == Operand::Kind::Value && high.kind == Operand::Kind::Value) {
                        const std::string bounds =
                            "lower bound operand: AttributeValue: " + describeValue(low.value) +
                            ", upper bound operand: AttributeValue: " + describeValue(high.value);
                        if (low.value.type != high.value.type) {
                            return fail("The BETWEEN operator requires same data type for lower and upper bounds; " +
                                        bounds);
                        }
                        if (attrCompare(low.value, high.value).value_or(0) > 0) {
                            return fail(
                                "The BETWEEN operator requires upper bound to be greater than or equal to "
                                "lower bound; " +
                                bounds);
                        }
                    }
                    return true;
                }
                if (isKeyword("IN")) {
                    advance();
                    out.op = ConditionNode::Op::In;
                    if (tok_.type != Tok::LParen) {
                        return syntaxError();
                    }
                    advance();
                    do {
                        out.operands.emplace_back();
                        if (!operand(out.operands.back())) {
                            return false;
                        }
                    } while (acceptComma());
                    if (tok_.type != Tok::RParen) {
                        return syntaxError();
                    }
                    advance();
                    return checkOperands(out, "IN", false);
                }
                return syntaxError();
        }
        const std::string opText(tok_.text);
        advance();
        out.operands.emplace_back();
        return operand(out.operands.back()) && checkOperands(out, opText, ordering);
    }

    bool functionCondition(ConditionNode& out) {
        const std::string_view name = tok_.text;
        size_t arity = 0;
        if (name == "attribute_exists") {
            out.op = ConditionNode::Op::Exists;
            arity = 1;
        } else if (name == "attribute_not_exists") {
            out.op = ConditionNode::Op::NotExists;
            arity = 1;
        } else if (name == "attribute_type") {
            out.op = ConditionNode::Op::AttributeType;
            arity = 2;
        } else if (name == "begins_with") {
            out.op = ConditionNode::Op::BeginsWith;
            arity = 2;
        } else if (name == "contains") {
            out.op = ConditionNode::Op::Contains;
            arity = 2;
        } else {
            return fail("Invalid function name; function: " + std::string(name));
        }
        advance();
        advance();  // (
        do {
            out.operands.emplace_back();
            if (!operand(out.operands.back())) {
                return false;
            }
        } while (acceptComma());
        if (tok_.type != Tok::RParen) {
            return syntaxError();
        }
        advance();
        if (out.operands.size() != arity) {
            return fail("Incorrect number of operands for operator or function; operator or function: " +
                        std::string(name) + ", number of operands: " + std::to_string(out.operands.size()));
        }
        if (out.op == ConditionNode::Op::Exists || out.op == ConditionNode::Op::NotExists ||
            out.op == ConditionNode::Op::AttributeType) {
            if (out.operands[0].kind != Operand::Kind::Attr) {
                return fail("Operator or function requires a document path; operator or function: " +
                            std::string(name));
            }
        }
        if (out.op == ConditionNode::Op::AttributeType) {
            static constexpr std::string_view kTypes[] = {"S", "N", "B", "BOOL", "NULL", "L", "M", "SS", "NS", "BS"};
            const auto& type = out.operands[1];
            if (type.kind != Operand::Kind::Value) {
                return fail("The second operand of attribute_type must be an expression attribute value");
            }
            if (type.value.type != AttrType::String) {
                return fail(
                    "Incorrect operand type for operator or function; operator or function: attribute_type, "
                    "operand type: " +
                    std::string(typeName(type.value.type)));
            }
            if (std::find(std::begin(kTypes), std::end(kTypes), type.value.text) == std::end(kTypes)) {
                return fail("Invalid attribute type name found; type: " + type.value.text +
                            ", valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}");
            }
        }
        if (out.op == ConditionNode::Op::BeginsWith || out.op == ConditionNode::Op::Contains) {
            if (!checkOperands(out, name, false)) {
                return false;
            }
        }
        if (out.op == ConditionNode::Op::BeginsWith) {
            const auto& prefix = out.operands[1];
            if (prefix.kind == Operand::Kind::Value && prefix.value.type != AttrType::String &&
                prefix.value.type != AttrType::Binary) {
                return fail(
                    "Incorrect operand type for operator or function; operator or function: begins_with, "
                    "operand type: " +
                    std::string(typeName(prefix.value.type)));
            }
        }
        return true;
    }

    bool updateOperand(UpdateOperand& out, int depth) {
        if (depth > kMaxDepth) {
            return fail("The expression is nested too deeply");
        }
        if (tok_.type == Tok::ValueRef) {
            const AttrValue* v = valueRef();
            if (!v) {
                return false;
            }
            out.kind = UpdateOperand::Kind::Value;
            out.value = *v;
            return true;
        }
        if (tok_.type == Tok::Ident && peekType() == Tok::LParen) {
            const std::string_view name = tok_.text;
            if (name == "if_not_exists") {
                advance();
                advance();
                out.kind = UpdateOperand::Kind::IfNotExists;
                if (!path(out.path)) {
                    return false;
                }
                if (tok_.type != Tok::Comma) {
                    return syntaxError();
                }
                advance();
                out.args.emplace_back();
                if (!updateOperand(out.args.back(), depth + 1)) {
                    return false;
                }
            } else if (name == "list_append") {
                advance();
                advance();
                out.kind = UpdateOperand::Kind::ListAppend;
                out.args.emplace_back();
                if (!updateOperand(out.args.back(), depth + 1)) {
                    return false;
                }
                if (tok_.type != Tok::Comma) {
                    return syntaxError();
                }
                advance();
                out.args.emplace_back();
                if (!updateOperand(out.args.back(), depth + 1)) {
                    return false;
                }
                for (const auto& arg : out.args) {
                    if (arg.kind == UpdateOperand::Kind::Value && arg.value.type != AttrType::List) {
                        return fail(
                            "Incorrect operand type for operator or function; operator or function: "
                            "list_append, operand type: " +
                            std::string(typeName(arg.value.type)));
                    }
                }
            } else {
                return fail("Invalid function name; function: " + std::string(name));
            }
            if (tok_.type != Tok::RParen) {
                return syntaxError();
            }
            advance();
            return true;
        }
        out.kind = UpdateOperand::Kind::Attr;
        return path(out.path);
    }

    std::string_view text_;
    Placeholders& placeholders_;
    size_t pos_ = 0;
    Token tok_;
    std::string error_;
};

// ============================================================= evaluation

size_t utf8Length(std::string_view s) {
    size_t n = 0;
    for (unsigned char c : s) {
        n += (c & 0xC0) != 0x80;
    }
    return n;
}

// The value an operand denotes for `item`, or nullptr. `scratch` holds a
// computed value (size()).
const AttrValue* evalOperand(const Operand& operand, const AttrValue& item, AttrValue& scratch) {
    switch (operand.kind) {
        case Operand::Kind::Value:
            return &operand.value;
        case Operand::Kind::Attr:
            return resolvePath(item, operand.path);
        case Operand::Kind::Size: {
            const AttrValue* v = resolvePath(item, operand.path);
            if (!v) {
                return nullptr;
            }
            size_t size = 0;
            switch (v->type) {
                case AttrType::String:
                    size = utf8Length(v->text);
                    break;
                case AttrType::Binary:
                    size = base64DecodedSize(v->text);
                    break;
                case AttrType::List:
                case AttrType::StringSet:
                case AttrType::NumberSet:
                case AttrType::BinarySet:
                    size = v->list.size();
                    break;
                case AttrType::Map:
                    size = v->map.size();
                    break;
                default:
                    return nullptr;
            }
            scratch = AttrValue::ofNumber(static_cast<double>(size));
            return &scratch;
        }
    }
    return nullptr;
}

bool evalNode(const ConditionNode& node, const AttrValue& item) {
    using Op = ConditionNode::Op;
    switch (node.op) {
        case Op::And:
            for (const auto& child : node.children) {
                if (!evalNode(child, item)) {
                    return false;
                }
            }
            return true;
        case Op::Or:
            for (const auto& child : node.children) {
                if (evalNode(child, item)) {
                    return true;
                }
            }
            return false;
        case Op::Not:
            return !evalNode(node.children[0], item);
        case Op::Exists:
            return resolvePath(item, node.operands[0].path) != nullptr;
        case Op::NotExists:
            return resolvePath(item, node.operands[0].path) == nullptr;
        case Op::AttributeType: {
            const AttrValue* v = resolvePath(item, node.operands[0].path);
            return v && typeName(v->type) == node.operands[1].value.text;
        }
        default:
            break;
    }

    AttrValue scratchA, scratchB, scratchC;
    const AttrValue* a = evalOperand(node.operands[0], item, scratchA);
    switch (node.op) {
        case Op::Eq:
        case Op::Ne: {
            const AttrValue* b = evalOperand(node.operands[1], item, scratchB);
            const bool equal = a && b && attrEquals(*a, *b);
            return node.op == Op::Eq ? equal : !equal;
        }
        case Op::Lt:
        case Op::Le:
        case Op::Gt:
        case Op::Ge: {
            const AttrValue* b = evalOperand(node.operands[1], item, scratchB);
            if (!a || !b) {
                return false;
            }
            const auto c = attrCompare(*a, *b);
            if (!c) {
                return false;
            }
            switch (node.op) {
                case Op::Lt:
                    return *c < 0;
                case Op::Le:
                    return *c <= 0;
                case Op::Gt:
                    return *c > 0;
                default:
                    return *c >= 0;
            }
        }
        case Op::Between: {
            const AttrValue* lo = evalOperand(node.operands[1], item, scratchB);
            const AttrValue* hi = evalOperand(node.operands[2], item, scratchC);
            if (!a || !lo || !hi) {
                return false;
            }
            const auto cLo = attrCompare(*a, *lo);
            const auto cHi = attrCompare(*a, *hi);
            return cLo && cHi && *cLo >= 0 && *cHi <= 0;
        }
        case Op::In: {
            if (!a) {
                return false;
            }
            for (size_t i = 1; i < node.operands.size(); ++i) {
                const AttrValue* b = evalOperand(node.operands[i], item, scratchB);
                if (b && attrEquals(*a, *b)) {
                    return true;
                }
            }
            return false;
        }
        case Op::BeginsWith: {
            const AttrValue* b = evalOperand(node.operands[1], item, scratchB);
            if (!a || !b || a->type != b->type) {
                return false;
            }
            if (a->type == AttrType::String) {
                return a->text.starts_with(b->text);
            }
            if (a->type == AttrType::Binary) {
                const auto da = base64Decode(a->text);
                const auto db = base64Decode(b->text);
                return da && db && da->starts_with(*db);
            }
            return false;
        }
        case Op::Contains: {
            const AttrValue* b = evalOperand(node.operands[1], item, scratchB);
            if (!a || !b) {
                return false;
            }
            if (a->type == AttrType::String) {
                return b->type == AttrType::String && a->text.find(b->text) != std::string::npos;
            }
            if (a->type == AttrType::Binary) {
                if (b->type != AttrType::Binary) {
                    return false;
                }
                const auto da = base64Decode(a->text);
                const auto db = base64Decode(b->text);
                return da && db && da->find(*db) != std::string::npos;
            }
            if (a->type == AttrType::List || a->isSet()) {
                for (const auto& element : a->list) {
                    if (attrEquals(element, *b)) {
                        return true;
                    }
                }
            }
            return false;
        }
        default:
            return false;
    }
}

// ANDed leaves of a key condition, parentheses flattened.
bool collectKeyLeaves(const ConditionNode& node, std::vector<const ConditionNode*>& out, std::string& badOperator) {
    using Op = ConditionNode::Op;
    if (node.op == Op::And) {
        for (const auto& child : node.children) {
            if (!collectKeyLeaves(child, out, badOperator)) {
                return false;
            }
        }
        return true;
    }
    switch (node.op) {
        case Op::Or:
            badOperator = "OR";
            return false;
        case Op::Not:
            badOperator = "NOT";
            return false;
        case Op::Ne:
            badOperator = "<>";
            return false;
        case Op::In:
            badOperator = "IN";
            return false;
        case Op::Exists:
            badOperator = "attribute_exists";
            return false;
        case Op::NotExists:
            badOperator = "attribute_not_exists";
            return false;
        case Op::AttributeType:
            badOperator = "attribute_type";
            return false;
        case Op::Contains:
            badOperator = "contains";
            return false;
        default:
            out.push_back(&node);
            return true;
    }
}

const AttrValue* resolveMutableConst(const AttrValue& item, const Path& path, size_t count) {
    const AttrValue* cur = &item;
    for (size_t i = 0; i < count && cur; ++i) {
        const auto& element = path[i];
        if (element.isIndex) {
            cur = cur->type == AttrType::List && element.index < cur->list.size() ? &cur->list[element.index] : nullptr;
        } else {
            cur = cur->type == AttrType::Map ? cur->find(element.name) : nullptr;
        }
    }
    return cur;
}

AttrValue* resolveMutable(AttrValue& item, const Path& path, size_t count) {
    return const_cast<AttrValue*>(resolveMutableConst(item, path, count));
}

constexpr std::string_view kInvalidPath = "The document path provided in the update expression is invalid for update";
constexpr std::string_view kBadOperandType = "An operand in the update expression has an incorrect data type";
constexpr std::string_view kMissingAttribute =
    "The provided expression refers to an attribute that does not exist in the item";

std::expected<AttrValue, std::string> evalUpdateOperand(const UpdateOperand& operand, const AttrValue& item) {
    switch (operand.kind) {
        case UpdateOperand::Kind::Value:
            return operand.value;
        case UpdateOperand::Kind::Attr: {
            const AttrValue* v = resolvePath(item, operand.path);
            if (!v) {
                return std::unexpected(std::string(kMissingAttribute));
            }
            return *v;
        }
        case UpdateOperand::Kind::IfNotExists: {
            if (const AttrValue* v = resolvePath(item, operand.path)) {
                return *v;
            }
            return evalUpdateOperand(operand.args[0], item);
        }
        case UpdateOperand::Kind::ListAppend: {
            auto a = evalUpdateOperand(operand.args[0], item);
            if (!a) {
                return a;
            }
            auto b = evalUpdateOperand(operand.args[1], item);
            if (!b) {
                return b;
            }
            if (a->type != AttrType::List || b->type != AttrType::List) {
                return std::unexpected(std::string(kBadOperandType));
            }
            for (auto& element : b->list) {
                a->list.push_back(std::move(element));
            }
            return a;
        }
    }
    return std::unexpected(std::string(kBadOperandType));
}

// Writes `value` at `path`; every parent must already exist.
std::optional<std::string> assignAt(AttrValue& item, const Path& path, AttrValue value) {
    AttrValue* parent = resolveMutable(item, path, path.size() - 1);
    if (!parent) {
        return std::string(kInvalidPath);
    }
    const auto& last = path.back();
    if (last.isIndex) {
        if (parent->type != AttrType::List) {
            return std::string(kInvalidPath);
        }
        if (last.index < parent->list.size()) {
            parent->list[last.index] = std::move(value);
        } else {
            parent->list.push_back(std::move(value));
        }
    } else {
        if (parent->type != AttrType::Map) {
            return std::string(kInvalidPath);
        }
        parent->set(last.name, std::move(value));
    }
    return std::nullopt;
}

struct Selection {
    bool all = false;
    std::vector<std::pair<PathElement, Selection>> children;
};

std::optional<AttrValue> selectFrom(const AttrValue& source, const Selection& selection) {
    if (selection.all) {
        return source;
    }
    if (source.type == AttrType::Map) {
        AttrValue out = AttrValue::ofMap();
        for (const auto& [name, value] : source.map) {
            for (const auto& [element, child] : selection.children) {
                if (!element.isIndex && element.name == name) {
                    if (auto selected = selectFrom(value, child)) {
                        out.map.emplace_back(name, std::move(*selected));
                    }
                    break;
                }
            }
        }
        if (out.map.empty()) {
            return std::nullopt;
        }
        return out;
    }
    if (source.type == AttrType::List) {
        std::vector<const std::pair<PathElement, Selection>*> indexed;
        for (const auto& child : selection.children) {
            if (child.first.isIndex && child.first.index < source.list.size()) {
                indexed.push_back(&child);
            }
        }
        std::sort(indexed.begin(), indexed.end(),
                  [](const auto* a, const auto* b) { return a->first.index < b->first.index; });
        AttrValue out = AttrValue::ofList();
        for (const auto* child : indexed) {
            if (auto selected = selectFrom(source.list[child->first.index], child->second)) {
                out.list.push_back(std::move(*selected));
            }
        }
        if (out.list.empty()) {
            return std::nullopt;
        }
        return out;
    }
    return std::nullopt;
}

}  // namespace

// ============================================================== Condition

std::expected<Condition, std::string> Condition::parse(std::string_view text, Placeholders& placeholders) {
    Parser parser(text, placeholders);
    Condition condition;
    if (text.find_first_not_of(" \t\r\n") == std::string_view::npos) {
        return std::unexpected("The expression can not be empty;");
    }
    if (!parser.conditionExpression(condition.root_)) {
        return std::unexpected(parser.error());
    }
    return condition;
}

bool Condition::matches(const AttrValue& item) const {
    return evalNode(root_, item);
}

std::expected<KeyCondition, std::string> extractKeyCondition(const Condition& condition, std::string_view hashName,
                                                             std::string_view rangeName) {
    using Op = ConditionNode::Op;
    std::vector<const ConditionNode*> leaves;
    std::string badOperator;
    if (!collectKeyLeaves(condition.root(), leaves, badOperator)) {
        return std::unexpected("Invalid operator used in KeyConditionExpression: " + badOperator);
    }
    if (leaves.size() > 2) {
        return std::unexpected(
            "Invalid KeyConditionExpression: KeyConditionExpressions must only contain one "
            "condition per key");
    }
    KeyCondition out;
    bool haveHash = false, haveRange = false;
    for (const ConditionNode* leaf : leaves) {
        const auto& target = leaf->operands[0];
        if (target.kind != Operand::Kind::Attr || target.path.size() != 1 || target.path[0].isIndex) {
            return std::unexpected(
                "Invalid KeyConditionExpression: a key condition must compare a key attribute with a value");
        }
        for (size_t i = 1; i < leaf->operands.size(); ++i) {
            if (leaf->operands[i].kind != Operand::Kind::Value) {
                return std::unexpected(
                    "Invalid condition in KeyConditionExpression: the operands of a key condition "
                    "must be expression attribute values");
            }
        }
        const std::string& name = target.path[0].name;
        if (name == hashName && !haveHash && leaf->op == Op::Eq) {
            haveHash = true;
            out.hash = leaf->operands[1].value;
            continue;
        }
        if (name == hashName) {
            if (haveHash) {
                return std::unexpected(
                    "Invalid KeyConditionExpression: KeyConditionExpressions must only contain one "
                    "condition per key");
            }
            return std::unexpected("Query key condition not supported");
        }
        if (rangeName.empty() || name != rangeName) {
            return std::unexpected("Query condition missed key schema element: " +
                                   std::string(haveHash && !rangeName.empty() ? rangeName : hashName));
        }
        if (haveRange) {
            return std::unexpected(
                "Invalid KeyConditionExpression: KeyConditionExpressions must only contain one "
                "condition per key");
        }
        haveRange = true;
        out.low = leaf->operands[1].value;
        switch (leaf->op) {
            case Op::Eq:
                out.rangeOp = KeyCondition::RangeOp::Eq;
                break;
            case Op::Lt:
                out.rangeOp = KeyCondition::RangeOp::Lt;
                break;
            case Op::Le:
                out.rangeOp = KeyCondition::RangeOp::Le;
                break;
            case Op::Gt:
                out.rangeOp = KeyCondition::RangeOp::Gt;
                break;
            case Op::Ge:
                out.rangeOp = KeyCondition::RangeOp::Ge;
                break;
            case Op::Between:
                out.rangeOp = KeyCondition::RangeOp::Between;
                out.high = leaf->operands[2].value;
                break;
            case Op::BeginsWith:
                out.rangeOp = KeyCondition::RangeOp::BeginsWith;
                break;
            default:
                return std::unexpected("Query key condition not supported");
        }
    }
    if (!haveHash) {
        return std::unexpected("Query condition missed key schema element: " + std::string(hashName));
    }
    return out;
}

// ================================================================= Update

std::expected<Update, std::string> Update::parse(std::string_view text, Placeholders& placeholders) {
    Parser parser(text, placeholders);
    Update update;
    if (!parser.updateExpression(update.actions_)) {
        return std::unexpected(parser.error());
    }
    return update;
}

std::vector<Path> Update::paths() const {
    std::vector<Path> out;
    out.reserve(actions_.size());
    for (const auto& action : actions_) {
        out.push_back(action.path);
    }
    return out;
}

std::optional<std::string> Update::apply(AttrValue& item) const {
    // Every right-hand side reads the item as it was.
    std::vector<AttrValue> computed(actions_.size());
    for (size_t i = 0; i < actions_.size(); ++i) {
        const auto& action = actions_[i];
        if (action.kind == UpdateAction::Kind::Set) {
            auto first = evalUpdateOperand(action.first, item);
            if (!first) {
                return first.error();
            }
            if (!action.hasSecond) {
                computed[i] = std::move(*first);
                continue;
            }
            auto second = evalUpdateOperand(action.second, item);
            if (!second) {
                return second.error();
            }
            if (first->type != AttrType::Number || second->type != AttrType::Number) {
                return std::string(kBadOperandType);
            }
            const auto sum = decimalAdd(first->number, second->number, action.minus);
            if (!sum) {
                return "The result of the arithmetic in the update expression cannot be stored exactly as a number "
                       "by this server";
            }
            computed[i] = AttrValue::ofNumber(*sum);
        } else if (action.kind == UpdateAction::Kind::Add || action.kind == UpdateAction::Kind::Delete) {
            const AttrValue* existing = resolvePath(item, action.path);
            if (!existing) {
                // ADD starts from nothing; DELETE from nothing leaves nothing
                // (an empty set, which the next pass does not write).
                computed[i] = action.addend;
                if (action.kind == UpdateAction::Kind::Delete) {
                    computed[i].list.clear();
                }
                continue;
            }
            if (action.addend.isSet()) {
                if (existing->type != action.addend.type) {
                    return std::string(kBadOperandType);
                }
                computed[i] = *existing;
                if (action.kind == UpdateAction::Kind::Add) {
                    uniteSets(computed[i], action.addend);
                } else {
                    subtractSet(computed[i], action.addend);
                }
                continue;
            }
            if (existing->type != AttrType::Number) {
                return std::string(kBadOperandType);
            }
            const auto sum = decimalAdd(existing->number, action.addend.number, false);
            if (!sum) {
                return "The result of the ADD in the update expression cannot be stored exactly as a number by this "
                       "server";
            }
            computed[i] = AttrValue::ofNumber(*sum);
        }
    }

    for (size_t i = 0; i < actions_.size(); ++i) {
        const auto& action = actions_[i];
        if (action.kind == UpdateAction::Kind::Remove) {
            continue;
        }
        if (computed[i].isSet() && computed[i].list.empty()) {
            // There is no empty set: the attribute goes with its last member.
            AttrValue* parent = resolveMutable(item, action.path, action.path.size() - 1);
            const PathElement& last = action.path.back();
            if (!parent || parent->type != (last.isIndex ? AttrType::List : AttrType::Map)) {
                return std::string(kInvalidPath);
            }
            if (!last.isIndex) {
                parent->erase(last.name);
            } else if (last.index < parent->list.size()) {
                parent->list.erase(parent->list.begin() + last.index);
            }
            continue;
        }
        if (auto err = assignAt(item, action.path, std::move(computed[i]))) {
            return err;
        }
    }

    // Removals: attributes first, then list elements from the highest index
    // down so the indexes the expression named still mean what they meant.
    std::vector<const UpdateAction*> listRemovals;
    for (const auto& action : actions_) {
        if (action.kind != UpdateAction::Kind::Remove) {
            continue;
        }
        if (action.path.back().isIndex) {
            listRemovals.push_back(&action);
            continue;
        }
        AttrValue* parent = resolveMutable(item, action.path, action.path.size() - 1);
        if (!parent) {
            return std::string(kInvalidPath);
        }
        if (parent->type != AttrType::Map) {
            return std::string(kInvalidPath);
        }
        parent->erase(action.path.back().name);
    }
    std::sort(listRemovals.begin(), listRemovals.end(),
              [](const UpdateAction* a, const UpdateAction* b) { return a->path.back().index > b->path.back().index; });
    for (const UpdateAction* action : listRemovals) {
        AttrValue* parent = resolveMutable(item, action->path, action->path.size() - 1);
        if (!parent || parent->type != AttrType::List) {
            return std::string(kInvalidPath);
        }
        const uint32_t index = action->path.back().index;
        if (index < parent->list.size()) {
            parent->list.erase(parent->list.begin() + index);
        }
    }
    return std::nullopt;
}

// ============================================================= projection

std::expected<std::vector<Path>, std::string> parseProjection(std::string_view text, Placeholders& placeholders) {
    Parser parser(text, placeholders);
    std::vector<Path> paths;
    if (!parser.projectionExpression(paths)) {
        return std::unexpected(parser.error());
    }
    return paths;
}

AttrValue project(const AttrValue& item, const std::vector<Path>& paths) {
    Selection root;
    for (const auto& path : paths) {
        Selection* node = &root;
        for (const auto& element : path) {
            Selection* next = nullptr;
            for (auto& [existing, child] : node->children) {
                if (existing == element) {
                    next = &child;
                    break;
                }
            }
            if (!next) {
                node->children.emplace_back(element, Selection{});
                next = &node->children.back().second;
            }
            node = next;
        }
        node->all = true;
    }
    if (auto selected = selectFrom(item, root)) {
        return std::move(*selected);
    }
    return AttrValue::ofMap();
}

}  // namespace timestar::docstore::table
