#pragma once

// DynamoDB's expression languages, parsed once per request and evaluated
// against AttrValue items:
//
//   condition / filter / key condition
//       a = :v   a <> b   < <= > >=   a BETWEEN :x AND :y   a IN (:x, :y)
//       attribute_exists(p)  attribute_not_exists(p)  attribute_type(p, :t)
//       begins_with(p, :s)   contains(p, :v)   size(p) as an operand
//       AND  OR  NOT  ( )
//   update
//       SET p = v [, ...]   v := operand | operand + operand | operand - operand
//           operand := path | :v | if_not_exists(path, operand) | list_append(operand, operand)
//       REMOVE p [, ...]    ADD p :n [, ...]    (DELETE acts on sets, which are not supported)
//   projection
//       p [, ...]
//
// with #name and :value placeholders, nested paths (a.b) and list indexes
// (a[2]). The semantics are DynamoDB's, checked against DynamoDB Local by the
// differential suite (test_api/dynamodb): a comparison with a missing
// attribute is false except `<>`, which is true; types never coerce; update
// right-hand sides all read the item as it was before the update.
//
// A parsed expression is immutable and may be evaluated from any shard.

#include "table_value.hpp"

#include <array>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace timestar::docstore::table {

struct PathElement {
    bool isIndex = false;
    std::string name;
    uint32_t index = 0;
    bool operator==(const PathElement&) const = default;
};
using Path = std::vector<PathElement>;

// "[a, b, [2]]", as DynamoDB prints a path in its messages.
std::string describePath(const Path& path);
// The value at `path`, or nullptr. `item` is a Map.
const AttrValue* resolvePath(const AttrValue& item, const Path& path);

// ExpressionAttributeNames / ExpressionAttributeValues, and which of them the
// request's expressions used (DynamoDB refuses a request that defines a
// placeholder it never uses).
struct Placeholders {
    struct NameEntry {
        std::string placeholder;
        std::string name;
        bool used = false;
    };
    struct ValueEntry {
        std::string placeholder;
        AttrValue value;
        bool used = false;
    };
    static constexpr size_t kInlineCapacity = 8;

    std::array<NameEntry, kInlineCapacity> inlineNames;
    size_t inlineNameCount = 0;
    std::vector<NameEntry> overflowNames;

    std::array<ValueEntry, kInlineCapacity> inlineValues;
    size_t inlineValueCount = 0;
    std::vector<ValueEntry> overflowValues;

    bool namesSupplied = false;
    bool valuesSupplied = false;

    void reserveNames(size_t n) {
        if (n > kInlineCapacity) {
            overflowNames.reserve(n - kInlineCapacity);
        }
    }
    void reserveValues(size_t n) {
        if (n > kInlineCapacity) {
            overflowValues.reserve(n - kInlineCapacity);
        }
    }
    size_t nameCount() const noexcept { return inlineNameCount + overflowNames.size(); }
    size_t valueCount() const noexcept { return inlineValueCount + overflowValues.size(); }
    const std::string* findPlaceholderForName(std::string_view attribute) const {
        for (size_t i = 0; i < inlineNameCount; ++i) {
            if (inlineNames[i].name == attribute) {
                return &inlineNames[i].placeholder;
            }
        }
        for (const auto& entry : overflowNames) {
            if (entry.name == attribute) {
                return &entry.placeholder;
            }
        }
        return nullptr;
    }
    bool hasName(std::string_view placeholder) const;
    bool hasValue(std::string_view placeholder) const;
    void addName(std::string placeholder, std::string name);
    void addValue(std::string placeholder, AttrValue value);
    const std::string* name(std::string_view placeholder);
    const AttrValue* value(std::string_view placeholder);
    // The ValidationException message for an unused placeholder, if any.
    std::optional<std::string> unusedError() const;
};

// ------------------------------------------------------------- conditions

struct Operand {
    enum class Kind : uint8_t { Attr, Value, Size };
    Kind kind = Kind::Value;
    Path path;        // Attr, Size
    AttrValue value;  // Value
};

struct ConditionNode {
    enum class Op : uint8_t {
        And,
        Or,
        Not,
        Eq,
        Ne,
        Lt,
        Le,
        Gt,
        Ge,
        Between,
        In,
        Exists,
        NotExists,
        AttributeType,
        BeginsWith,
        Contains
    };
    Op op = Op::And;
    bool parenthesized = false;  // written inside its own ( ): only the parser cares
    std::vector<Operand> operands;
    std::vector<ConditionNode> children;
};

class Condition {
public:
    // The error is the text after "Invalid ConditionExpression: ".
    static std::expected<Condition, std::string> parse(std::string_view text, Placeholders& placeholders);
    // `item` is a Map; pass an empty Map for "no such item".
    bool matches(const AttrValue& item) const;
    // The same verdict read straight from an item's stored text, without
    // building the item, or nullopt when the text route is not sure (a path
    // through a list, size(), a comparison with a map, ...). It never answers
    // differently from matches(parseStoredItem(stored)) —
    // TextConditionsAgreeWithTheParsedRoute.
    std::optional<bool> matchesText(std::string_view stored) const;
    const ConditionNode& root() const { return root_; }

private:
    ConditionNode root_;
};

// What a KeyConditionExpression says about the two key attributes.
struct KeyCondition {
    enum class RangeOp : uint8_t { None, Eq, Lt, Le, Gt, Ge, Between, BeginsWith };
    AttrValue hash;
    RangeOp rangeOp = RangeOp::None;
    AttrValue low;   // the operand of a one-operand condition, or BETWEEN's lower bound
    AttrValue high;  // BETWEEN's upper bound
};
// `rangeName` is empty for a key with no range attribute. The error is a
// complete ValidationException message.
std::expected<KeyCondition, std::string> extractKeyCondition(const Condition& condition, std::string_view hashName,
                                                             std::string_view rangeName);

// ----------------------------------------------------------------- updates

struct UpdateOperand {
    enum class Kind : uint8_t { Attr, Value, IfNotExists, ListAppend };
    Kind kind = Kind::Value;
    Path path;                        // Attr, IfNotExists
    AttrValue value;                  // Value
    std::vector<UpdateOperand> args;  // IfNotExists: the fallback; ListAppend: both lists
};

struct UpdateAction {
    enum class Kind : uint8_t { Set, Remove, Add, Delete };
    Kind kind = Kind::Set;
    Path path;
    UpdateOperand first;  // Set
    bool hasSecond = false;
    bool minus = false;
    UpdateOperand second;
    AttrValue addend;  // Add: a number or a set. Delete: a set.
};

class Update {
public:
    // The error is the text after "Invalid UpdateExpression: ".
    static std::expected<Update, std::string> parse(std::string_view text, Placeholders& placeholders);
    // Applies every action to `item` (a Map; empty when the item does not
    // exist yet). On failure `item` is left in an unspecified state and the
    // result is a complete ValidationException message.
    std::optional<std::string> apply(AttrValue& item) const;
    // The same update made on an item's stored text: appends the new stored
    // text to `out` and returns true, or returns false with `out` untouched
    // when it is not sure — anything but SET (to constants, attributes,
    // if_not_exists() and sums of those), ADD of a number and REMOVE on
    // attributes of maps that exist, and every case in which apply() would
    // report an error. When it answers, `out` is byte for byte
    // appendStoredItem(apply(parseStoredItem(stored))) —
    // TextUpdatesStoreWhatTheParsedRouteWould.
    bool applyToText(std::string_view stored, std::string& out) const;
    const std::vector<UpdateAction>& actions() const { return actions_; }
    // Every path the expression names, for UPDATED_OLD / UPDATED_NEW.
    std::vector<Path> paths() const;

private:
    std::vector<UpdateAction> actions_;
};

// -------------------------------------------------------------- projection

// The error is the text after "Invalid ProjectionExpression: ".
std::expected<std::vector<Path>, std::string> parseProjection(std::string_view text, Placeholders& placeholders);
// The parts of `item` the paths select, keeping their nesting. A selected
// list element keeps its relative order, not its index. Always a Map.
AttrValue project(const AttrValue& item, const std::vector<Path>& paths);
// The projection of an item's stored text, written in the wire form: what
// appendWireMap(project(parseStoredItem(stored), paths)) writes. False (and
// nothing appended) when it is not sure: only top-level attributes with plain
// names are selected from text — ProjectedTextAgreesWithTheParsedRoute.
bool projectTextToWire(std::string& out, std::string_view stored, const std::vector<Path>& paths);
// Zero-allocation overload for top-level plain attribute names (used by the
// direct GetItem projection fast path).
bool projectTopLevelTextToWire(std::string& out, std::string_view stored, const std::string_view* names, size_t count);

}  // namespace timestar::docstore::table
