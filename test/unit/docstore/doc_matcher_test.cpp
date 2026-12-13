// The DocumentDb query dialect. The golden test holds it to iot-core's
// JavaScript matcher; the unit tests pin the deliberate differences.

#include "../../../lib/docstore/doc_matcher.hpp"
#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

using namespace timestar::docstore;
using docstore_test::parse;

namespace {

bool matches(std::string_view query, std::string_view doc) {
    auto m = Matcher::compile(parse(query));
    EXPECT_TRUE(m.has_value()) << "query did not compile: " << query << " — " << (m ? "" : m.error());
    if (!m) {
        return false;
    }
    return m->matches(parse(doc));
}

std::string compileError(std::string_view query) {
    auto m = Matcher::compile(parse(query));
    return m ? std::string() : m.error();
}

}  // namespace

TEST(DocMatcherTest, EqualityAndDottedPaths) {
    EXPECT_TRUE(matches(R"({"name":"John"})", R"({"name":"John","age":30})"));
    EXPECT_FALSE(matches(R"({"name":"Jane"})", R"({"name":"John"})"));
    EXPECT_TRUE(matches(R"({"address.city":"NY"})", R"({"address":{"city":"NY"}})"));
    EXPECT_FALSE(matches(R"({"address.city":"NY"})", R"({"address":"NY"})"));
    EXPECT_TRUE(matches(R"({})", R"({"anything":1})"));
}

TEST(DocMatcherTest, EqualityIsStrict) {
    EXPECT_FALSE(matches(R"({"n":1})", R"({"n":"1"})"));
    EXPECT_FALSE(matches(R"({"n":"1"})", R"({"n":1})"));
    EXPECT_FALSE(matches(R"({"b":1})", R"({"b":true})"));
    EXPECT_TRUE(matches(R"({"n":1})", R"({"n":1.0})"));
}

TEST(DocMatcherTest, NullIsNotMissing) {
    EXPECT_TRUE(matches(R"({"a":null})", R"({"a":null})"));
    EXPECT_FALSE(matches(R"({"a":null})", R"({})"));
    EXPECT_TRUE(matches(R"({"a":{"$ne":1}})", R"({})")) << "a missing field is not equal to anything";
    EXPECT_FALSE(matches(R"({"a":{"$eq":null}})", R"({})"));
}

TEST(DocMatcherTest, RelationalOperators) {
    EXPECT_TRUE(matches(R"({"age":{"$gt":25}})", R"({"age":30})"));
    EXPECT_FALSE(matches(R"({"age":{"$gt":30}})", R"({"age":30})"));
    EXPECT_TRUE(matches(R"({"age":{"$gte":30}})", R"({"age":30})"));
    EXPECT_TRUE(matches(R"({"age":{"$lt":31}})", R"({"age":30})"));
    EXPECT_TRUE(matches(R"({"age":{"$lte":30}})", R"({"age":30})"));
    EXPECT_TRUE(matches(R"({"age":{"$gte":25,"$lt":40}})", R"({"age":30})"));
    EXPECT_FALSE(matches(R"({"age":{"$gte":25,"$lt":30}})", R"({"age":30})"));
    EXPECT_TRUE(matches(R"({"date":{"$lt":"2026-01-01"}})", R"({"date":"2025-12-31"})"));
}

// Deliberate difference from JavaScript: no coercion across types.
TEST(DocMatcherTest, RelationalOperatorsNeverMatchAcrossTypes) {
    EXPECT_FALSE(matches(R"({"n":{"$gt":5}})", R"({"n":"10"})"));     // JS: "10" > 5 is true
    EXPECT_FALSE(matches(R"({"n":{"$gte":0}})", R"({"n":null})"));    // JS: null >= 0 is true
    EXPECT_FALSE(matches(R"({"n":{"$lt":2}})", R"({"n":true})"));     // JS: true < 2 is true
    EXPECT_FALSE(matches(R"({"n":{"$lt":"b"}})", R"({"n":1})"));
    EXPECT_FALSE(matches(R"({"n":{"$gt":0}})", R"({})"));
    EXPECT_FALSE(matches(R"({"n":{"$gt":0}})", R"({"n":[1]})"));
}

TEST(DocMatcherTest, ArrayEqualityIgnoresOrderOfScalars) {
    EXPECT_TRUE(matches(R"({"tags":["a","b"]})", R"({"tags":["b","a"]})"));
    EXPECT_FALSE(matches(R"({"tags":["a","b"]})", R"({"tags":["a","c"]})"));
    EXPECT_FALSE(matches(R"({"tags":["a"]})", R"({"tags":["a","a"]})"));
    EXPECT_TRUE(matches(R"({"tags":[]})", R"({"tags":[]})"));
    EXPECT_TRUE(matches(R"({"n":[10,9,1]})", R"({"n":[1,9,10]})"));
    // Objects inside are distinct references in JavaScript: never equal.
    EXPECT_FALSE(matches(R"({"tags":[{}]})", R"({"tags":[{}]})"));
    // A bare array against a non-array is plain ===.
    EXPECT_FALSE(matches(R"({"tags":["a"]})", R"({"tags":"a"})"));
}

TEST(DocMatcherTest, ArrayEqualityKeepsJavaScriptsTieOrder) {
    // 1 and "1" sort as the same string; the stable sort keeps each array's own
    // order between them, so these compare 1 === "1" and fail.
    EXPECT_FALSE(matches(R"({"a":[1,"1"]})", R"({"a":["1",1]})"));
    EXPECT_TRUE(matches(R"({"a":[1,"1"]})", R"({"a":[1,"1"]})"));
}

TEST(DocMatcherTest, EqOnArraysIsNeverTrue) {
    EXPECT_FALSE(matches(R"({"a":{"$eq":[1]}})", R"({"a":[1]})"));
    EXPECT_TRUE(matches(R"({"a":{"$ne":[1]}})", R"({"a":[1]})"));
}

TEST(DocMatcherTest, AllOperator) {
    EXPECT_TRUE(matches(R"({"tags":{"$all":["a","b"]}})", R"({"tags":["a","b","c"]})"));
    EXPECT_FALSE(matches(R"({"tags":{"$all":["a","d"]}})", R"({"tags":["a","b","c"]})"));
    EXPECT_TRUE(matches(R"({"tags":{"$all":[]}})", R"({"tags":[]})"));
    EXPECT_FALSE(matches(R"({"tags":{"$all":["a"]}})", R"({"tags":"a"})"));
    EXPECT_FALSE(matches(R"({"tags":{"$all":["a"]}})", R"({})"));
}

TEST(DocMatcherTest, EmptyOperatorObjectIsNoConstraint) {
    EXPECT_TRUE(matches(R"({"a":{}})", R"({"a":5})"));
    EXPECT_TRUE(matches(R"({"a":{}})", R"({})"));
}

TEST(DocMatcherTest, ArrayIndexAndLengthPaths) {
    EXPECT_TRUE(matches(R"({"arr.1":"b"})", R"({"arr":["a","b"]})"));
    EXPECT_TRUE(matches(R"({"arr.length":2})", R"({"arr":["a","b"]})"));
    EXPECT_TRUE(matches(R"({"arr.0.x":1})", R"({"arr":[{"x":1}]})"));
    EXPECT_FALSE(matches(R"({"arr.5":"b"})", R"({"arr":["a","b"]})"));
}

// Deliberate difference from JavaScript: these are errors, not silent "no match".
TEST(DocMatcherTest, UnsupportedQueriesAreRejected) {
    EXPECT_NE(compileError(R"({"a":{"$in":[1,2]}})").find("$in"), std::string::npos);
    EXPECT_NE(compileError(R"({"a":{"$regex":"x"}})").find("not supported"), std::string::npos);
    EXPECT_NE(compileError(R"({"$or":[{"a":1}]})").find("$or"), std::string::npos);
    EXPECT_NE(compileError(R"({"shipping":{"city":"Perth"}})").find("shipping.city"), std::string::npos)
        << "the message should point at the dotted-path form";
    EXPECT_NE(compileError(R"({"a":{"$all":"x"}})").find("$all"), std::string::npos);
    EXPECT_FALSE(Matcher::compile(parse("[]")).has_value());
    EXPECT_FALSE(Matcher::compile(parse("5")).has_value());
}

TEST(DocMatcherTest, PinnedId) {
    auto bare = Matcher::compile(parse(R"({"id":"abc"})"));
    ASSERT_TRUE(bare.has_value());
    EXPECT_EQ(bare->pinnedId(), "abc");
    EXPECT_TRUE(bare->onlyPinsId());

    auto eq = Matcher::compile(parse(R"({"id":{"$eq":"abc"},"n":{"$gt":1}})"));
    ASSERT_TRUE(eq.has_value());
    EXPECT_EQ(eq->pinnedId(), "abc");
    EXPECT_FALSE(eq->onlyPinsId());

    for (const char* q : {R"({"id":5})", R"({"id":{"$ne":"abc"}})", R"({"id":{"$eq":"a","$ne":"b"}})",
                          R"({"id":{"$gt":"a"}})", R"({"other":"abc"})", R"({"id":["a"]})"}) {
        auto m = Matcher::compile(parse(q));
        ASSERT_TRUE(m.has_value()) << q;
        EXPECT_FALSE(m->pinnedId().has_value()) << q;
    }
}

TEST(DocMatcherTest, NeedlesAreBuiltForPrimitiveEquality) {
    auto m = Matcher::compile(parse(R"({"valveId":"v-1","controller.type":"lorawan","n":{"$eq":5},"ok":true,"z":null})"));
    ASSERT_TRUE(m.has_value());
    const std::vector<std::string> expected = {R"("valveId":"v-1")", R"("type":"lorawan")", R"("n":5)", R"("ok":true)",
                                               R"("z":null)"};
    EXPECT_EQ(m->needles(), expected);
}

TEST(DocMatcherTest, NoNeedleWhereTheLastSegmentIsNotAProperty) {
    for (const char* q : {R"({"arr.0":"a"})", R"({"arr.length":2})", R"({"a":{"$gt":1}})", R"({"a":{"$ne":1}})",
                          R"({"a":[1]})", R"({"a":{"$eq":1,"$ne":2}})"}) {
        auto m = Matcher::compile(parse(q));
        ASSERT_TRUE(m.has_value()) << q;
        EXPECT_TRUE(m->needles().empty()) << q;
    }
}

// The prefilter may only ever skip documents the matcher would reject.
TEST(DocMatcherTest, NeedlePrefilterIsSound) {
    const std::vector<std::string> queries = {
        R"({"valveId":"v-1"})",          R"({"controller.type":"lorawan"})", R"({"n":5})",
        R"({"n":5,"s":"a"})",            R"({"flag":true})",                R"({"z":null})",
        R"({"s":"q\"uote"})",            R"({"n":1.5})",                    R"({"n":{"$eq":0}})",
    };
    const std::vector<std::string> docs = {
        R"({"valveId":"v-1"})",
        R"({"valveId":"v-10"})",
        R"({"controller":{"type":"lorawan"},"n":5})",
        R"({"type":"lorawan"})",
        R"({"n":5,"s":"a"})",
        R"({"n":50,"s":"a"})",
        R"({"flag":true,"z":null})",
        R"({"s":"q\"uote","n":1.5})",
        R"({"n":0})",
        R"({"x":{"n":5}})",
        R"({"deep":{"valveId":"v-1"}})",
    };
    for (const auto& q : queries) {
        auto m = Matcher::compile(parse(q));
        ASSERT_TRUE(m.has_value());
        for (const auto& d : docs) {
            const auto doc = parse(d);
            const std::string canonical = writeJson(doc);
            if (m->matches(doc)) {
                EXPECT_TRUE(m->mayMatchRaw(canonical)) << "prefilter rejected a matching document: " << q << " / " << d;
            }
        }
    }
}

TEST(DocMatcherTest, ConditionMatchesEvaluatesOneConditionAlone) {
    auto m = Matcher::compile(parse(R"({"a":1,"b":{"$gt":5}})"));
    ASSERT_TRUE(m.has_value());
    const auto doc = parse(R"({"a":1,"b":3})");
    EXPECT_FALSE(m->matches(doc));
    EXPECT_TRUE(m->conditionMatches(0, doc));
    EXPECT_FALSE(m->conditionMatches(1, doc));
}

// Every vector records what iot-core's QueryMatcher returned. The tags name
// the documented differences; nothing else may differ.
TEST(DocMatcherGoldenTest, MatchesIotCoreQueryMatcher) {
    const auto lines = docstore_test::readLines(docstore_test::fixturePath("matcher_vectors.jsonl"));
    ASSERT_GT(lines.size(), 3000u) << "golden vectors missing";
    size_t checked = 0, skipped = 0, matched = 0;
    for (const auto& line : lines) {
        const auto vector = parse(line);
        const auto& query = docstore_test::field(vector, "query");
        const auto& doc = docstore_test::field(vector, "doc");
        auto m = Matcher::compile(query);
        ASSERT_TRUE(m.has_value()) << "generated query did not compile: " << line << " — " << m.error();
        const bool got = m->matches(doc);  // must not crash on any vector, tagged or not
        if (docstore_test::hasTag(vector, "crossType") || docstore_test::hasTag(vector, "stringPath")) {
            ++skipped;
            continue;
        }
        const auto* expected = docstore_test::field(vector, "matches").get_if<bool>();
        ASSERT_NE(expected, nullptr) << "JavaScript threw on an untagged vector: " << line;
        ASSERT_EQ(got, *expected) << line;
        // And the prefilter never hides a match.
        if (got) {
            ASSERT_TRUE(m->mayMatchRaw(writeJson(doc))) << line;
            ++matched;
        }
        ++checked;
    }
    EXPECT_GT(checked, 2500u);
    EXPECT_GT(matched, 500u) << "the vectors should exercise plenty of positive matches";
    EXPECT_LT(skipped, 400u);
}

// ---------------------------------------------------------------------------
// The raw route decides a query from canonical JSON text without a DOM. It is
// only a performance choice: wherever it answers, it must give the DOM
// matcher's answer.
// ---------------------------------------------------------------------------

namespace {

// nullopt = undecided; otherwise the raw route's answer.
std::optional<bool> raw(std::string_view query, std::string_view doc) {
    auto m = Matcher::compile(parse(query));
    EXPECT_TRUE(m.has_value()) << query;
    return m->matchesRaw(writeJson(parse(doc)));
}

}  // namespace

TEST(DocMatcherRawTest, DecidesScalarConditionsFromText) {
    EXPECT_EQ(raw(R"({"valveId":"v-1"})", R"({"id":"a","valveId":"v-1"})"), true);
    EXPECT_EQ(raw(R"({"valveId":"v-1"})", R"({"id":"a","valveId":"v-10"})"), false);
    EXPECT_EQ(raw(R"({"n":{"$gte":2,"$lt":5}})", R"({"n":3.5})"), true);
    EXPECT_EQ(raw(R"({"n":{"$gte":2,"$lt":5}})", R"({"n":5})"), false);
    EXPECT_EQ(raw(R"({"n":{"$gt":"a"}})", R"({"n":3})"), false);
    EXPECT_EQ(raw(R"({"a.b.c":true})", R"({"a":{"x":[1,{"b":2}],"b":{"c":true}}})"), true);
    EXPECT_EQ(raw(R"({"a.b.c":true})", R"({"a":{"b":{"c":false}}})"), false);
    EXPECT_EQ(raw(R"({"z":null})", R"({"z":null})"), true);
    EXPECT_EQ(raw(R"({"z":null})", R"({"y":null})"), false);
    EXPECT_EQ(raw(R"({"z":{"$ne":1}})", R"({})"), true);
    EXPECT_EQ(raw(R"({"big":1e21,"small":1e-7})", R"({"big":1e21,"small":1e-7})"), true);
    EXPECT_EQ(raw(R"({})", R"({"a":1})"), true);
}

TEST(DocMatcherRawTest, HandlesEverythingTheCanonicalWriterEscapes) {
    const char* doc = R"({"s":"q\"uote \\ back\nline\ttab \u0001 é","t":"plain","k\"ey":1})";
    EXPECT_EQ(raw(R"({"s":"q\"uote \\ back\nline\ttab \u0001 é"})", doc), true);
    EXPECT_EQ(raw(R"({"s":"q\"uote"})", doc), false);
    EXPECT_EQ(raw(R"({"t":"plain"})", doc), true) << "a string with quotes and backslashes before it is skipped correctly";
    EXPECT_EQ(raw(R"({"k\"ey":1})", doc), true) << "keys are compared in their escaped form";
    EXPECT_EQ(raw(R"({"s":{"$gt":"q"}})", doc), true);
    // A value ending in backslashes must not swallow the closing quote.
    EXPECT_EQ(raw(R"({"b":2})", R"({"a":"ends with backslash\\","b":2})"), true);
    EXPECT_EQ(raw(R"({"b":2})", R"({"a":"\\\\","b":2})"), true);
    EXPECT_EQ(raw(R"({"b":2})", R"({"a":"\\\"","b":2})"), true);
}

TEST(DocMatcherRawTest, ObjectsAndArraysAreNeverEqualToAScalar) {
    EXPECT_EQ(raw(R"({"a":1})", R"({"a":{"x":1}})"), false);
    EXPECT_EQ(raw(R"({"a":{"$ne":1}})", R"({"a":[1]})"), true);
    EXPECT_EQ(raw(R"({"a":{"$gt":0}})", R"({"a":[1]})"), false);
    EXPECT_EQ(raw(R"({"a":{"$eq":[1]}})", R"({"a":[1]})"), false);
    // A path through a scalar finds nothing.
    EXPECT_EQ(raw(R"({"a.b":1})", R"({"a":5})"), false);
    EXPECT_EQ(raw(R"({"a.b":{"$ne":1}})", R"({"a":"text"})"), true);
}

TEST(DocMatcherRawTest, LeavesWhatItDoesNotHandleToTheDom) {
    EXPECT_FALSE(raw(R"({"tags":["a","b"]})", R"({"tags":["b","a"]})").has_value()) << "array equality";
    EXPECT_FALSE(raw(R"({"tags":{"$all":["a"]}})", R"({"tags":["a"]})").has_value()) << "$all";
    EXPECT_FALSE(raw(R"({"arr.0":1})", R"({"arr":[1]})").has_value()) << "a path through an array";
    EXPECT_FALSE(raw(R"({"arr.length":1})", R"({"arr":[1]})").has_value());
    // A condition it can decide as false still ends the query, even if a later
    // one would have been undecided — exactly as the DOM matcher short-circuits.
    EXPECT_EQ(raw(R"({"n":5,"arr.0":1})", R"({"n":6,"arr":[1]})"), false);
    // Text that stops being JSON part-way through a walk: undecided, never a guess.
    auto m = Matcher::compile(parse(R"({"a":1})"));
    EXPECT_FALSE(m->matchesRaw(R"({"x":"unterminated)").has_value());
    EXPECT_FALSE(m->matchesRaw(R"({"x":1 "a":1})").has_value());
    EXPECT_FALSE(m->matchesRaw(R"({"x":[1,2)").has_value());
    EXPECT_FALSE(m->matchesRaw("").has_value());
}

TEST(DocMatcherRawTest, MatchesRawAgreesWithTheDomMatcher) {
    const auto lines = docstore_test::readLines(docstore_test::fixturePath("matcher_vectors.jsonl"));
    ASSERT_GT(lines.size(), 3000u) << "golden vectors missing";
    size_t decided = 0, undecided = 0, perCondition = 0;
    for (const auto& line : lines) {
        const auto vector = parse(line);
        auto m = Matcher::compile(docstore_test::field(vector, "query"));
        ASSERT_TRUE(m.has_value());
        const auto& doc = docstore_test::field(vector, "doc");
        const std::string canonical = writeJson(doc);

        // Whole query.
        if (auto r = m->matchesRaw(canonical)) {
            ASSERT_EQ(*r, m->matches(doc)) << line;
            ++decided;
        } else {
            ++undecided;
        }
        // Each condition on its own (the adaptive-index statistics use this).
        for (size_t i = 0; i < m->conditions().size(); ++i) {
            if (auto r = m->conditionMatchesRaw(i, canonical)) {
                ASSERT_EQ(*r, m->conditionMatches(i, doc)) << "condition " << i << " of " << line;
                ++perCondition;
            }
        }
    }
    EXPECT_GT(decided, 1500u) << "the raw route should decide most queries";
    EXPECT_GT(undecided, 100u) << "the vectors should also exercise the fallback";
    EXPECT_GT(perCondition, 2500u);
}

// Documents shaped to stress the text walk: deep nesting, keys that are
// prefixes of each other, brackets and quotes inside strings.
TEST(DocMatcherRawTest, AgreesOnAwkwardDocuments) {
    const std::vector<std::string> docs = {
        R"({"a":{"a":{"a":{"a":1}}},"aa":2,"a.a":3})",
        R"({"x":"} ] , : { [ \" ","y":{"x":"{\"y\":1}","z":[{"y":9},"]"]},"z":7})",
        R"({"k":"","kk":" ","kkk":"k","":"empty key","n":-0.0,"e":[],"o":{}})",
        R"({"deep":{"l1":{"l2":{"l3":{"l4":{"v":"bottom"}}}}},"v":"top"})",
        R"({"num":123456789.125,"neg":-2.25,"exp":1e-7,"big":1e21,"int":100})",
        R"({"u":"é 日本 😀","esc":"a\u0000b","tab":"\t"})",
    };
    const std::vector<std::string> queries = {
        R"({"a.a.a.a":1})",      R"({"aa":2})",           R"({"a":3})",          R"({"z":7})",
        R"({"y.x":"{\"y\":1}"})", R"({"y.z":7})",          R"({"k":""})",         R"({"kk":" "})",
        R"({"":"empty key"})",   R"({"n":0})",            R"({"e":1})",          R"({"o":{"$ne":null}})",
        R"({"deep.l1.l2.l3.l4.v":"bottom"})",             R"({"v":"top"})",      R"({"v":{"$gt":"bottom"}})",
        R"({"num":123456789.125})", R"({"neg":{"$lt":-2}})", R"({"exp":1e-7})",  R"({"big":{"$gte":1e21}})",
        R"({"u":"é 日本 😀"})",   R"({"esc":"a\u0000b"})", R"({"tab":"\t"})",     R"({"missing.deep":{"$ne":1}})",
        R"({"x":"} ] , : { [ \" "})",
    };
    size_t decided = 0;
    for (const auto& q : queries) {
        auto m = Matcher::compile(parse(q));
        ASSERT_TRUE(m.has_value()) << q;
        for (const auto& d : docs) {
            const auto doc = parse(d);
            if (auto r = m->matchesRaw(writeJson(doc))) {
                EXPECT_EQ(*r, m->matches(doc)) << q << " on " << d;
                ++decided;
            }
        }
    }
    EXPECT_EQ(decided, queries.size() * docs.size()) << "none of these needs the DOM";
}
