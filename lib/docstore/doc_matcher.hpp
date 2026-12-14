#pragma once

// The DocumentDb query dialect: a port of iot-core's QueryMatcher
// (src/documentdb/query_matcher.js).
//
//   { "<dotted.path>": <value> | { "$op": <operand>, ... }, ... }      (AND)
//
// Operators: $eq $ne $gt $gte $lt $lte $all. A bare value is strict equality;
// a bare array is order-insensitive equality of scalars; an object value is
// always a set of operators.
//
// Held to the JavaScript implementation by golden vectors generated from it
// (test/fixtures/docdb/, doc_matcher_golden_test.cpp), with these deliberate
// differences, all of which make a query that JavaScript answered with
// silence or coercion either an error or "no match":
//
//   - an unknown operator, a top-level key starting with '$', or `$all` with a
//     non-array operand is rejected at compile() instead of matching nothing;
//   - $gt/$gte/$lt/$lte compare number with number and string with string
//     (byte order) and are false otherwise — no ToNumber/ToString coercion;
//   - a path does not reach into a string ("name.length", "name.0") or into
//     JavaScript prototype properties.

#include "doc_json.hpp"

#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore {

enum class MatchOp : uint8_t { Eq, Ne, Gt, Gte, Lt, Lte, All };

class Matcher {
public:
    struct Condition {
        std::string path;
        std::vector<std::string> segments;
        // Exactly one of these forms:
        bool isOps = false;                         // object value: every op must hold
        Json bare;                                  // !isOps: scalar / array to equal
        std::vector<std::pair<MatchOp, Json>> ops;  // isOps
        std::vector<std::string> sortedBareKeys;    // bare array of scalars: JS-sorted string forms
        bool bareArrayComparable = false;           // bare array holding only scalars
        // Raw route (see matchesRaw): each path segment as it appears as a key
        // in canonical JSON (`"seg"`), and whether this condition can be
        // decided from a raw scalar token at all.
        std::vector<std::string> quotedSegments;
        bool rawSimple = false;
        // For a bare string condition: its canonical escaped inner bytes
        // (without quotes), enabling direct byte comparison without unescaping.
        std::optional<std::string> canonicalBareString;
        // For numeric range/equality operator conditions on a property key:
        // `"<last segment>":` needle + pre-extracted numeric bounds, allowing
        // SIMD substring scan + inline number check to reject non-matching
        // documents without walking preceding JSON fields.
        std::string keyColonNeedle;
        std::vector<std::pair<MatchOp, double>> numericOps;
    };

    // Validates and compiles a query. The error string is a client error (HTTP 400).
    static std::expected<Matcher, std::string> compile(const Json& query);

    bool matches(const Json& doc) const;
    // One condition in isolation (usage statistics for adaptive indexes).
    bool conditionMatches(size_t i, const Json& doc) const;

    const std::vector<Condition>& conditions() const { return conditions_; }
    bool empty() const { return conditions_.empty() && !pinnedIdOnly_; }

    // Byte strings every matching document's canonical JSON must contain.
    // A document missing one cannot match and need not be parsed.
    const std::vector<std::string>& needles() const { return needles_; }
    bool mayMatchRaw(std::string_view canonicalJson) const;

    // The fast route: decide the query from the document's canonical JSON text
    // without building a DOM. It walks the text to each condition's value and
    // compares the raw token.
    //
    // It is only ever a performance choice. It answers nullopt ("undecided")
    // for anything it does not handle exactly — array conditions and $all, a
    // path that walks through an array, an escape sequence the canonical
    // writer does not produce — and the caller then parses the document and
    // uses matches(). Where it does answer, the answer must equal matches() on
    // the parsed document: MatchesRawAgreesWithTheDomMatcher holds it to that.
    //
    // `canonicalJson` MUST be the output of writeJson (which is what the store
    // holds): the walk relies on its compact form and unique keys.
    std::optional<bool> matchesRaw(std::string_view canonicalJson) const;
    std::optional<bool> conditionMatchesRaw(size_t i, std::string_view canonicalJson) const;
    bool rawCapable() const { return rawCapable_; }

    // The one id the query pins: { id: "<string>" } or { id: { $eq: "<string>" } },
    // with or without other conditions.
    const std::optional<std::string>& pinnedId() const { return pinnedId_; }
    // True when the id condition is the whole query.
    bool onlyPinsId() const { return pinnedIdOnly_ || (pinnedId_.has_value() && conditions_.size() == 1); }

private:
    std::vector<Condition> conditions_;
    std::vector<std::string> needles_;
    std::optional<std::string> pinnedId_;
    bool rawCapable_ = true;  // every condition is rawSimple
    bool hasNumericPrefilter_ = false;
    bool pinnedIdOnly_ = false;
    bool pinnedIdPlain_ = false;

    static bool evalCondition(const Condition& c, const Json& doc);
    static std::optional<bool> evalConditionRaw(const Condition& c, std::string_view json);
};

// The string JavaScript's default Array.prototype.sort compares by, for a
// scalar JSON value (String(null) = "null", numbers as Number::toString).
std::string jsSortKey(const Json& scalar);

}  // namespace timestar::docstore
