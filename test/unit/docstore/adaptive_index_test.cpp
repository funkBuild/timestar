// The pure parts of adaptive indexing: value encoding, range planning,
// statistics and catalogue records.

#include "../../../lib/docstore/adaptive_index.hpp"
#include "../../../lib/docstore/docstore_keys.hpp"
#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

#include <random>

using namespace timestar::docstore;
using docstore_test::parse;

namespace {

std::string enc(std::string_view json) {
    auto v = encodeIndexValue(parse(json));
    EXPECT_TRUE(v.has_value()) << json;
    return v.value_or("");
}

Matcher::Condition condition(std::string_view query) {
    auto m = Matcher::compile(parse(query));
    EXPECT_TRUE(m.has_value()) << query;
    return m->conditions().at(0);
}

bool inRange(const IndexRange& r, const std::string& encoded) {
    if (r.empty) {
        return false;
    }
    return encoded >= r.start && (r.end.empty() || encoded < r.end);
}

}  // namespace

TEST(AdaptiveIndexEncodingTest, TypesSortInAFixedOrder) {
    const std::vector<std::string> ordered = {enc("null"), enc("false"), enc("true"), enc("-1e300"), enc("-1"),
                                              enc("-0.5"),  enc("0"),     enc("0.5"),  enc("1"),      enc("2"),
                                              enc("1e300"), enc("\"\""),  enc("\"a\""), enc("\"aa\""), enc("\"b\"")};
    for (size_t i = 0; i + 1 < ordered.size(); ++i) {
        EXPECT_LT(ordered[i], ordered[i + 1]) << "position " << i;
    }
}

TEST(AdaptiveIndexEncodingTest, NegativeZeroEqualsZero) {
    Json negZero = -0.0;
    EXPECT_EQ(*encodeIndexValue(negZero), enc("0"));
}

TEST(AdaptiveIndexEncodingTest, ObjectsArraysAndNonFiniteNumbersAreNotIndexed) {
    EXPECT_FALSE(encodeIndexValue(parse("{}")).has_value());
    EXPECT_FALSE(encodeIndexValue(parse("[1]")).has_value());
    Json inf = std::numeric_limits<double>::infinity();
    EXPECT_FALSE(encodeIndexValue(inf).has_value());
}

TEST(AdaptiveIndexEncodingTest, NumberOrderMatchesNumericOrder) {
    std::mt19937_64 rng(42);
    std::uniform_real_distribution<double> dist(-1e6, 1e6);
    for (int i = 0; i < 2000; ++i) {
        const double a = dist(rng), b = dist(rng);
        Json ja = a, jb = b;
        const auto ea = *encodeIndexValue(ja), eb = *encodeIndexValue(jb);
        EXPECT_EQ(a < b, ea < eb) << a << " vs " << b;
        EXPECT_EQ(a == b, ea == eb);
    }
}

TEST(AdaptiveIndexEncodingTest, StringOrderMatchesByteOrderIncludingNul) {
    const std::vector<std::string> strings = {std::string(),          std::string("\0", 1), std::string("\0\0", 2),
                                              std::string("\0a", 2), "a",                  std::string("a\0", 2),
                                              std::string("a\0b", 3), "aa",                 "ab",
                                              "b"};
    for (size_t i = 0; i < strings.size(); ++i) {
        for (size_t j = 0; j < strings.size(); ++j) {
            Json a = strings[i], b = strings[j];
            EXPECT_EQ(strings[i] < strings[j], *encodeIndexValue(a) < *encodeIndexValue(b)) << i << " vs " << j;
        }
    }
}

TEST(AdaptiveIndexEncodingTest, LongStringsAreIndexedByPrefix) {
    const std::string base(kIndexStringCap, 'x');
    Json exact = base, longer1 = base + "tail-one", longer2 = base + "tail-two";
    const auto e0 = *encodeIndexValue(exact), e1 = *encodeIndexValue(longer1), e2 = *encodeIndexValue(longer2);
    EXPECT_EQ(e1, e2) << "strings sharing the first 128 bytes share a bucket";
    EXPECT_NE(e0, e1) << "but a string of exactly 128 bytes is told apart from a cut one";
    EXPECT_LT(e0, e1);
}

TEST(AdaptiveIndexEncodingTest, EntriesSplitBackIntoValueAndId) {
    const std::vector<std::string> ids = {"doc-1", "", std::string("id\0with\0nul", 11), std::string("\x00\x01\x02", 3),
                                          "0f8fad5b-d9cb-469f-a165-70867728950e"};
    for (const char* value : {"null", "true", "false", "1.5", "-3", "\"\"", "\"abc\"", "\"a\\u0000b\""}) {
        for (const auto& id : ids) {
            const std::string encoded = enc(value);
            const std::string entry = encoded + id;  // the views returned below point into it
            auto parts = splitIndexEntry(entry);
            ASSERT_TRUE(parts.has_value()) << value;
            EXPECT_EQ(parts->first, encoded);
            EXPECT_EQ(parts->second, id);
        }
    }
    EXPECT_FALSE(splitIndexEntry("").has_value());
    EXPECT_FALSE(splitIndexEntry("\x7f").has_value());
    EXPECT_FALSE(splitIndexEntry(std::string("\x40unterminated")).has_value());
}

// Index entries are read straight from document text. Wherever that route
// decides, it must produce the entry the parsed document would.
TEST(AdaptiveIndexEncodingTest, RawIndexValueAgreesWithTheDom) {
    std::vector<std::string> docs = {
        R"({"s":"a\"b\\c\n","n":-2.5,"t":true,"f":false,"z":null,"o":{"k":"v","n":7},"arr":[1,{"x":2}],"e":""})",
        "{\"long\":\"" + std::string(kIndexStringCap + 40, 'x') + "\",\"exact\":\"" + std::string(kIndexStringCap, 'y') +
            "\"}",
        R"({"nul":"a\u0000b","big":1e+21,"small":1e-7,"zero":0,"neg0":-0.0})",
    };
    for (const auto& line : docstore_test::readLines(docstore_test::fixturePath("matcher_vectors.jsonl"))) {
        docs.push_back(writeJson(docstore_test::field(parse(line), "doc")));
        if (docs.size() >= 600) {
            break;
        }
    }
    const std::vector<std::string> paths = {"s", "n", "t", "f", "z", "o", "o.k", "o.n", "arr", "arr.0", "arr.1.x", "e",
                                            "long", "exact", "nul", "big", "small", "zero", "neg0", "missing", "s.x",
                                            "a", "b", "c", "obj.x", "obj.deep.x", "arr.length", "flag", "obj.type"};
    size_t decided = 0, undecided = 0, entries = 0;
    for (const auto& text : docs) {
        const std::string canonical = writeJson(parse(text));
        const Json doc = parse(canonical);
        for (const auto& path : paths) {
            IndexDef def;
            def.setPath(path);
            Json scratch;
            const Json* v = getPath(doc, def.segments, scratch);
            const std::optional<std::string> viaDom = v ? encodeIndexValue(*v) : std::nullopt;
            const auto viaText = encodeIndexValueAt(canonical, def.quotedSegments);
            if (!viaText) {
                ++undecided;
                continue;
            }
            ++decided;
            entries += viaText->has_value() ? 1 : 0;
            ASSERT_EQ(*viaText, viaDom) << "path " << path << " in " << canonical.substr(0, 200);
        }
    }
    EXPECT_GT(decided, 10000u);
    EXPECT_GT(entries, 1000u);
    EXPECT_GT(undecided, 100u) << "paths through arrays must fall back, and the vectors should exercise that";
}

TEST(AdaptiveIndexPlanTest, WhichConditionsAnIndexCanServe) {
    EXPECT_TRUE(isIndexableCondition(condition(R"({"a":"x"})")));
    EXPECT_TRUE(isIndexableCondition(condition(R"({"a":5})")));
    EXPECT_TRUE(isIndexableCondition(condition(R"({"a":null})")));
    EXPECT_TRUE(isIndexableCondition(condition(R"({"a":{"$eq":"x"}})")));
    EXPECT_TRUE(isIndexableCondition(condition(R"({"a":{"$gt":1}})")));
    EXPECT_TRUE(isIndexableCondition(condition(R"({"a":{"$gte":"a","$lt":"b"}})")));
    EXPECT_TRUE(isIndexableCondition(condition(R"({"a":{"$ne":1,"$lt":5}})")));
    EXPECT_FALSE(isIndexableCondition(condition(R"({"a":{"$ne":1}})")));
    EXPECT_FALSE(isIndexableCondition(condition(R"({"a":{"$all":[1]}})")));
    EXPECT_FALSE(isIndexableCondition(condition(R"({"a":[1,2]})")));
    EXPECT_FALSE(isIndexableCondition(condition(R"({"a":{}})")));
}

TEST(AdaptiveIndexPlanTest, EqualityIsAPointLookup) {
    const auto r = indexRangeFor(condition(R"({"a":"lorawan"})"));
    EXPECT_TRUE(r.pointLookup);
    EXPECT_FALSE(r.empty);
    EXPECT_TRUE(inRange(r, enc("\"lorawan\"") + "some-id"));
    EXPECT_FALSE(inRange(r, enc("\"lorawan2\"") + "some-id"));
    EXPECT_FALSE(inRange(r, enc("\"lorawa\"") + "some-id"));
}

TEST(AdaptiveIndexPlanTest, ImpossibleConditionsPlanAnEmptyRange) {
    EXPECT_TRUE(indexRangeFor(condition(R"({"a":{"$eq":[1]}})")).empty);
    EXPECT_TRUE(indexRangeFor(condition(R"({"a":{"$gt":1,"$lt":"z"}})")).empty) << "no value is a number and a string";
    EXPECT_TRUE(indexRangeFor(condition(R"({"a":{"$gt":true}})")).empty) << "relational operators never match a boolean";
    EXPECT_TRUE(indexRangeFor(condition(R"({"a":{"$gt":5,"$lt":1}})")).empty);
}

// Soundness: whatever value a document holds, if the condition accepts it then
// its index entry lies inside the planned range. (The reverse need not hold —
// candidates are re-checked by the matcher.)
TEST(AdaptiveIndexPlanTest, PlannedRangeContainsEveryMatchingValue) {
    const std::string longA(kIndexStringCap + 20, 'a');
    const std::string longB = std::string(kIndexStringCap, 'a') + "zzzz";
    std::vector<std::string> values = {"null", "true", "false", "0", "1", "-1", "2", "5", "5.5", "10", "-100", "1e9",
                                       "\"\"", "\"a\"", "\"aa\"", "\"ab\"", "\"b\"", "\"10\"", "\"5\"", "\"z\""};
    values.push_back("\"" + longA + "\"");
    values.push_back("\"" + longB + "\"");
    const std::vector<std::string> operands = values;
    const std::vector<std::string> ops = {"$eq", "$gt", "$gte", "$lt", "$lte"};

    size_t accepted = 0;
    auto check = [&](const std::string& query) {
        auto m = Matcher::compile(parse(query));
        ASSERT_TRUE(m.has_value()) << query;
        const auto& c = m->conditions().at(0);
        if (!isIndexableCondition(c)) {
            return;
        }
        const auto range = indexRangeFor(c);
        for (const auto& v : values) {
            const auto doc = parse("{\"f\":" + v + "}");
            if (m->matches(doc)) {
                ++accepted;
                EXPECT_TRUE(inRange(range, enc(v) + "id")) << query << " accepts " << v.substr(0, 40)
                                                           << " but its entry is outside the planned range";
            }
        }
    };
    for (const auto& operand : operands) {
        check("{\"f\":" + operand + "}");
        for (const auto& op : ops) {
            check("{\"f\":{\"" + op + "\":" + operand + "}}");
            for (const auto& op2 : ops) {
                for (const auto& operand2 : {std::string("3"), std::string("\"ab\""), operand}) {
                    if (op2 != op) {
                        check("{\"f\":{\"" + op + "\":" + operand + ",\"" + op2 + "\":" + operand2 + "}}");
                    }
                }
            }
        }
    }
    EXPECT_GT(accepted, 500u) << "the sweep should exercise plenty of accepting conditions";
}

TEST(AdaptiveIndexPlanTest, RangesAreReasonablyTight) {
    // Not required for correctness, but an index that returns everything is useless.
    const auto r = indexRangeFor(condition(R"({"f":{"$gte":10,"$lt":20}})"));
    EXPECT_FALSE(inRange(r, enc("5") + "id"));
    EXPECT_FALSE(inRange(r, enc("25") + "id"));
    EXPECT_FALSE(inRange(r, enc("\"15\"") + "id"));
    EXPECT_TRUE(inRange(r, enc("15") + "id"));
    const auto s = indexRangeFor(condition(R"({"f":{"$gt":"b"}})"));
    EXPECT_FALSE(inRange(s, enc("\"a\"") + "id"));
    EXPECT_FALSE(inRange(s, enc("7") + "id"));
    EXPECT_TRUE(inRange(s, enc("\"c\"") + "id"));
}

TEST(AdaptiveIndexStatsTest, DecayHalvesAfterOneHalfLife) {
    PathStats s;
    s.examined = 1000;
    s.matched = 100;
    s.scans = 10;
    s.lastUpdateMs = 1000;
    s.decayTo(1000 + 3600 * 1000, 3600.0 * 1000);
    EXPECT_NEAR(s.examined, 500, 1e-6);
    EXPECT_NEAR(s.matched, 50, 1e-6);
    EXPECT_NEAR(s.selectivity(), 0.1, 1e-9) << "decay keeps the ratio";
    EXPECT_NEAR(s.wasted(), 450, 1e-6);
}

TEST(AdaptiveIndexStatsTest, RecommendationNeedsWasteSelectivityAndTime) {
    IndexDecisionConfig cfg;
    cfg.createWastedDocs = 1000;
    cfg.maxSelectivity = 0.25;
    cfg.minObservationMs = 60 * 1000;
    cfg.maxPerCollection = 2;

    CollectionState state;
    auto add = [&](const std::string& path, double examined, double matched, int64_t firstSeen) {
        PathStats s;
        s.examined = examined;
        s.matched = matched;
        s.firstSeenMs = firstSeen;
        s.lastUpdateMs = firstSeen;
        state.stats[path] = s;
    };
    const int64_t now = 10 * 60 * 1000;
    add("selective", 10000, 100, 0);        // qualifies
    add("unselective", 10000, 9000, 0);     // matches most of what it examines
    add("rare", 500, 5, 0);                 // not enough wasted work
    add("new", 10000, 100, now - 1000);     // not observed long enough
    add("alsoSelective", 5000, 10, 0);      // qualifies, less waste
    add("third", 4000, 10, 0);              // qualifies, but the collection is full

    auto recs = recommendIndexes(state, cfg, now);
    ASSERT_EQ(recs.size(), 2u);
    EXPECT_EQ(recs[0], "selective") << "most wasted work first";
    EXPECT_EQ(recs[1], "alsoSelective");

    // An existing index on the path is not recommended again, and counts
    // against the per-collection limit.
    IndexDef def;
    def.id = 1;
    def.path = "selective";
    def.state = IndexState::Ready;
    state.indexes.push_back(def);
    recs = recommendIndexes(state, cfg, now);
    ASSERT_EQ(recs.size(), 1u);
    EXPECT_EQ(recs[0], "alsoSelective");

    // A dropping index frees its slot and its path.
    state.indexes[0].state = IndexState::Dropping;
    recs = recommendIndexes(state, cfg, now);
    EXPECT_EQ(recs.size(), 2u);
}

TEST(AdaptiveIndexCatalogueTest, RoundTrip) {
    CollectionState state;
    state.ns = "project-1";
    state.collection = "cannon_audit";
    state.approxDocs = 53132;
    state.approxBytes = 44057295;
    IndexDef a;
    a.id = 1;
    a.setPath("requestId");
    a.state = IndexState::Ready;
    a.automatic = true;
    a.createdMs = 1765447200123;
    a.lastUsedMs = 1765447300000;
    a.entries = 51922;
    IndexDef b;
    b.id = 4;
    b.setPath("user.email");
    b.state = IndexState::Building;
    b.automatic = false;
    b.backfillCursor = std::string("doc\0cursor", 10);
    state.indexes = {a, b};

    CollectionState decoded;
    ASSERT_TRUE(decodeCatalogue(encodeCatalogue(state), decoded));
    EXPECT_EQ(decoded.ns, state.ns);
    EXPECT_EQ(decoded.collection, state.collection);
    EXPECT_EQ(decoded.approxDocs, state.approxDocs);
    EXPECT_EQ(decoded.approxBytes, state.approxBytes);
    ASSERT_EQ(decoded.indexes.size(), 2u);
    EXPECT_EQ(decoded.indexes[0].id, 1);
    EXPECT_EQ(decoded.indexes[0].path, "requestId");
    EXPECT_EQ(decoded.indexes[0].state, IndexState::Ready);
    EXPECT_TRUE(decoded.indexes[0].automatic);
    EXPECT_EQ(decoded.indexes[0].createdMs, a.createdMs);
    EXPECT_EQ(decoded.indexes[0].lastUsedMs, a.lastUsedMs);
    EXPECT_EQ(decoded.indexes[0].entries, a.entries);
    EXPECT_EQ(decoded.indexes[1].id, 4);
    EXPECT_EQ(decoded.indexes[1].segments, (std::vector<std::string>{"user", "email"}));
    EXPECT_EQ(decoded.indexes[1].quotedSegments, (std::vector<std::string>{"\"user\"", "\"email\""}));
    EXPECT_EQ(decoded.indexes[1].state, IndexState::Building);
    EXPECT_FALSE(decoded.indexes[1].automatic);
    EXPECT_EQ(decoded.indexes[1].backfillCursor, b.backfillCursor);
}

TEST(AdaptiveIndexCatalogueTest, UnreadableRecordsAreRejected) {
    CollectionState decoded;
    EXPECT_FALSE(decodeCatalogue("not json", decoded));
    EXPECT_FALSE(decodeCatalogue("[]", decoded));
    EXPECT_FALSE(decodeCatalogue(R"({"ns":"a"})", decoded));
    EXPECT_FALSE(decodeCatalogue(R"({"ns":"a","collection":"c","indexes":[{"id":1,"path":"p","state":9}]})", decoded));
    EXPECT_TRUE(decodeCatalogue(R"({"ns":"a","collection":"c"})", decoded));
}

TEST(AdaptiveIndexCatalogueTest, IndexIdsAreAllocatedAroundOnesInUse) {
    CollectionState state;
    EXPECT_EQ(state.allocateIndexId(), 1);
    IndexDef d;
    d.id = 1;
    d.state = IndexState::Dropping;  // still occupies its id until its entries are gone
    state.indexes.push_back(d);
    d.id = 2;
    d.state = IndexState::Ready;
    state.indexes.push_back(d);
    EXPECT_EQ(state.allocateIndexId(), 3);
    EXPECT_EQ(state.liveIndexCount(), 1u);
    EXPECT_TRUE(state.hasMaintainedIndexes());
    EXPECT_EQ(state.findByPath(""), &state.indexes[1]) << "a dropping index is not found by path";
}
