// The DocumentDb update dialect. The golden test holds it to iot-core's
// JavaScript updater; the unit tests pin the oddities it keeps and the
// deliberate differences.

#include "../../../lib/docstore/doc_updater.hpp"
#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

using namespace timestar::docstore;
using docstore_test::parse;

namespace {

constexpr int64_t kNow = 1765447200123;  // FIXED_NOW_MS in generate_vectors.mjs

// Applies `update` to `doc` and returns the canonical result, or "ERROR: …".
std::string apply(std::string_view doc, std::string_view update) {
    auto u = Updater::compile(parse(update));
    if (!u) {
        return "ERROR: " + u.error();
    }
    Json d = parse(doc);
    if (auto r = u->apply(d, kNow); !r) {
        return "ERROR: " + r.error();
    }
    return writeJson(d);
}

bool isError(const std::string& s) {
    return s.starts_with("ERROR: ");
}

}  // namespace

TEST(DocUpdaterTest, SetAndBareKeys) {
    EXPECT_EQ(apply(R"({"a":1,"b":2})", R"({"a":3,"c":4})"), R"({"a":3,"b":2,"c":4})");
    EXPECT_EQ(apply(R"({"a":1,"b":2})", R"({"$set":{"a":3,"c":4}})"), R"({"a":3,"b":2,"c":4})");
    EXPECT_EQ(apply(R"({"a":{"b":1}})", R"({"$set":{"a.c.d":2}})"), R"({"a":{"b":1,"c":{"d":2}}})");
    // A bare key is NOT split on dots.
    EXPECT_EQ(apply(R"({})", R"({"a.b":1})"), R"({"a.b":1})");
}

TEST(DocUpdaterTest, SetReplacesFalsyIntermediates) {
    EXPECT_EQ(apply(R"({"a":0})", R"({"$set":{"a.b":1}})"), R"({"a":{"b":1}})");
    EXPECT_EQ(apply(R"({"a":null})", R"({"$set":{"a.b":1}})"), R"({"a":{"b":1}})");
    EXPECT_EQ(apply(R"({"a":""})", R"({"$set":{"a.b":1}})"), R"({"a":{"b":1}})");
}

TEST(DocUpdaterTest, UnsetCreatesTheIntermediatesItWalks) {
    EXPECT_EQ(apply(R"({"a":1,"b":2})", R"({"$unset":{"a":""}})"), R"({"b":2})");
    // JavaScript's walk creates "a" before deleting "a.b".
    EXPECT_EQ(apply(R"({})", R"({"$unset":{"a.b":""}})"), R"({"a":{}})");
}

TEST(DocUpdaterTest, IncAndMul) {
    EXPECT_EQ(apply(R"({"a":1})", R"({"$inc":{"a":2,"b":5}})"), R"({"a":3,"b":5})");
    EXPECT_EQ(apply(R"({"a":2})", R"({"$mul":{"a":3}})"), R"({"a":6})");
    EXPECT_EQ(apply(R"({"a":{"n":1}})", R"({"$inc":{"a.n":-1.5}})"), R"({"a":{"n":-0.5}})");
}

// Kept from JavaScript: the field is read with `|| 1`, so 0 starts from 1.
TEST(DocUpdaterTest, MulTreatsZeroAndMissingAsOne) {
    EXPECT_EQ(apply(R"({"a":0})", R"({"$mul":{"a":3}})"), R"({"a":3})");
    EXPECT_EQ(apply(R"({})", R"({"$mul":{"a":3}})"), R"({"a":3})");
}

// Deliberate difference: JavaScript would concatenate / coerce.
TEST(DocUpdaterTest, IncOnANonNumberIsAnError) {
    EXPECT_TRUE(isError(apply(R"({"a":"5"})", R"({"$inc":{"a":1}})")));
    EXPECT_TRUE(isError(apply(R"({"a":true})", R"({"$inc":{"a":1}})")));
    EXPECT_TRUE(isError(apply(R"({"a":1})", R"({"$inc":{"a":"1"}})")));
    EXPECT_TRUE(isError(apply(R"({"a":{"x":1}})", R"({"$mul":{"a":2}})")));
}

TEST(DocUpdaterTest, Rename) {
    EXPECT_EQ(apply(R"({"a":1,"z":0})", R"({"$rename":{"a":"b"}})"), R"({"z":0,"b":1})");
    EXPECT_EQ(apply(R"({"a":1})", R"({"$rename":{"a":"x.y"}})"), R"({"x":{"y":1}})");
    // Renaming a missing field sets nothing, but still creates the path it walked...
    EXPECT_EQ(apply(R"({})", R"({"$rename":{"a":"b.c"}})"), R"({"b":{}})");
    // ...and, as in JavaScript, assigns `undefined` to the target: an existing
    // field of that name disappears.
    EXPECT_EQ(apply(R"({"s":[1],"k":2})", R"({"$rename":{"missing":"s"}})"), R"({"k":2})");
}

TEST(DocUpdaterTest, MinMax) {
    EXPECT_EQ(apply(R"({"a":5})", R"({"$min":{"a":3}})"), R"({"a":3})");
    EXPECT_EQ(apply(R"({"a":5})", R"({"$min":{"a":7}})"), R"({"a":5})");
    EXPECT_EQ(apply(R"({"a":5})", R"({"$max":{"a":9}})"), R"({"a":9})");
    EXPECT_EQ(apply(R"({})", R"({"$min":{"a":3}})"), R"({"a":3})");
    EXPECT_EQ(apply(R"({"a":"b"})", R"({"$max":{"a":"c"}})"), R"({"a":"c"})");
    // Never across types.
    EXPECT_EQ(apply(R"({"a":null})", R"({"$min":{"a":-1}})"), R"({"a":null})");
    EXPECT_EQ(apply(R"({"a":"x"})", R"({"$max":{"a":5}})"), R"({"a":"x"})");
}

TEST(DocUpdaterTest, CurrentDate) {
    EXPECT_EQ(apply(R"({})", R"({"$currentDate":{"at":true}})"), R"({"at":"2025-12-11T10:00:00.123Z"})");
    EXPECT_EQ(apply(R"({})", R"({"$currentDate":{"at":{"type":"date"}}})"), R"({"at":"2025-12-11T10:00:00.123Z"})");
    EXPECT_EQ(apply(R"({})", R"({"$currentDate":{"ms":{"type":"timestamp"}}})"), R"({"ms":1765447200123})");
    EXPECT_EQ(apply(R"({})", R"({"$currentDate":{"ms":false}})"), R"({"ms":1765447200123})");
}

TEST(DocUpdaterTest, ArrayOperators) {
    EXPECT_EQ(apply(R"({"a":[1,2]})", R"({"$addToSet":{"a":[2,3]}})"), R"({"a":[1,2,3]})");
    EXPECT_EQ(apply(R"({"a":[1,2]})", R"({"$addToSet":{"a":2}})"), R"({"a":[1,2]})");
    EXPECT_EQ(apply(R"({})", R"({"$addToSet":{"a":1}})"), R"({"a":[1]})");
    EXPECT_EQ(apply(R"({"a":[1,2,3]})", R"({"$pop":{"a":1}})"), R"({"a":[1,2]})");
    EXPECT_EQ(apply(R"({"a":[1,2,3]})", R"({"$pop":{"a":-1}})"), R"({"a":[2,3]})");
    EXPECT_EQ(apply(R"({})", R"({"$pop":{"a":1}})"), R"({"a":[]})");
    EXPECT_EQ(apply(R"({"a":[1,2,3,4]})", R"({"$pull":{"a":{"$gte":3}}})"), R"({"a":[1,2]})");
    EXPECT_EQ(apply(R"({"a":[1,2,3]})", R"({"$pull":{"a":2}})"), R"({"a":[1,3]})");
    EXPECT_EQ(apply(R"({"a":[1]})", R"({"$push":{"a":[2,3]}})"), R"({"a":[1,2,3]})");
    EXPECT_EQ(apply(R"({"a":[1]})", R"({"$push":{"a":2}})"), R"({"a":[1,2]})");
    EXPECT_EQ(apply(R"({"a":[1,2,3,2]})", R"({"$pullAll":{"a":[2]}})"), R"({"a":[1,3]})");
}

TEST(DocUpdaterTest, ArrayOperatorsLeaveANonArrayAlone) {
    EXPECT_EQ(apply(R"({"a":5})", R"({"$push":{"a":1}})"), R"({"a":5})");
    EXPECT_EQ(apply(R"({"a":"s"})", R"({"$addToSet":{"a":1}})"), R"({"a":"s"})");
    EXPECT_EQ(apply(R"({"a":{"x":1}})", R"({"$pop":{"a":1}})"), R"({"a":{"x":1}})");
}

TEST(DocUpdaterTest, ArrayElementsByIndex) {
    EXPECT_EQ(apply(R"({"a":[1,2]})", R"({"$set":{"a.0":9}})"), R"({"a":[9,2]})");
    EXPECT_EQ(apply(R"({"a":[1,2]})", R"({"$set":{"a.4":9}})"), R"({"a":[1,2,null,null,9]})");
    EXPECT_EQ(apply(R"({"a":[1,2,3]})", R"({"$unset":{"a.1":""}})"), R"({"a":[1,null,3]})");
    EXPECT_EQ(apply(R"({"a":[{"x":1}]})", R"({"$set":{"a.0.x":2}})"), R"({"a":[{"x":2}]})");
}

TEST(DocUpdaterTest, CommandsApplyInTheUpdatesOwnOrder) {
    EXPECT_EQ(apply(R"({"a":1})", R"({"$inc":{"a":1},"$mul":{"a":10}})"), R"({"a":20})");
    EXPECT_EQ(apply(R"({"a":1})", R"({"$mul":{"a":10},"$inc":{"a":1}})"), R"({"a":11})");
}

TEST(DocUpdaterTest, RejectedUpdates) {
    EXPECT_TRUE(isError(apply(R"({})", R"({"$bogus":{"a":1}})")));
    EXPECT_TRUE(isError(apply(R"({})", R"({})")));
    EXPECT_TRUE(isError(apply(R"({})", R"({"$set":"status"})")));
    EXPECT_TRUE(isError(apply(R"({})", R"({"$pullAll":{"a":1}})")));
    EXPECT_TRUE(isError(apply(R"({})", R"({"$rename":{"a":5}})")));
    EXPECT_TRUE(isError(apply(R"({})", R"([])")));
    // A path cannot walk through a number or string, or name an array by a non-index.
    EXPECT_TRUE(isError(apply(R"({"a":5})", R"({"$set":{"a.b":1}})")));
    EXPECT_TRUE(isError(apply(R"({"a":"s"})", R"({"$set":{"a.b":1}})")));
    EXPECT_TRUE(isError(apply(R"({"a":[1]})", R"({"$set":{"a.x":1}})")));
    // One update cannot allocate an unbounded array.
    EXPECT_TRUE(isError(apply(R"({"a":[]})", R"({"$set":{"a.100000":1}})")));
}

TEST(DocUpdaterTest, PrototypePathsAreRefused) {
    for (const char* u : {R"({"$set":{"__proto__.polluted":"x"}})", R"({"$set":{"constructor.prototype.p":"x"}})",
                          R"({"$unset":{"__proto__.toString":1}})", R"({"$inc":{"prototype.count":1}})",
                          R"({"$rename":{"a":"__proto__.a"}})", R"({"__proto__":{"x":1}})"}) {
        const auto result = apply(R"({"a":1})", u);
        EXPECT_TRUE(isError(result)) << u;
        EXPECT_NE(result.find("field path"), std::string::npos) << u;
    }
}

TEST(DocUpdaterTest, IsoTimestamp) {
    EXPECT_EQ(isoTimestamp(0), "1970-01-01T00:00:00.000Z");
    EXPECT_EQ(isoTimestamp(1765447200123), "2025-12-11T10:00:00.123Z");
    EXPECT_EQ(isoTimestamp(951782400000), "2000-02-29T00:00:00.000Z");
}

// Every vector records what iot-core's DocumentUpdater produced (or that it
// threw). The tags name the documented differences; nothing else may differ.
TEST(DocUpdaterGoldenTest, MatchesIotCoreDocumentUpdater) {
    const auto lines = docstore_test::readLines(docstore_test::fixturePath("updater_vectors.jsonl"));
    ASSERT_GT(lines.size(), 2500u) << "golden vectors missing";
    size_t checked = 0, skipped = 0, errors = 0, mismatches = 0;
    for (const auto& line : lines) {
        const auto vector = parse(line);
        const auto& update = docstore_test::field(vector, "update");
        Json doc = docstore_test::field(vector, "doc");
        const auto& result = *docstore_test::field(vector, "result").get_if<JsonObject>();
        const bool jsThrew = result.find(std::string_view("error")) != result.end();

        auto u = Updater::compile(update);
        bool failed = !u.has_value();
        if (u) {
            failed = !u->apply(doc, kNow).has_value();  // must not crash on any vector, tagged or not
        }
        if (docstore_test::hasTag(vector, "nonObjectPath") || docstore_test::hasTag(vector, "coercion") ||
            docstore_test::hasTag(vector, "crossType")) {
            ++skipped;
            continue;
        }
        // Report every mismatch (up to a limit), not just the first: one run
        // should show the whole shape of a divergence.
        if (failed != jsThrew) {
            if (++mismatches <= 25) {
                ADD_FAILURE() << (jsThrew ? "JavaScript threw, TimeStar did not: " : "TimeStar failed, JavaScript did not: ")
                              << line;
            }
        } else if (jsThrew) {
            ++errors;
        } else {
            const auto& expected = result.find(std::string_view("doc"))->second;
            if (!docstore_test::deepEqual(doc, expected) && ++mismatches <= 25) {
                ADD_FAILURE() << line << "\n  got:  " << writeJson(doc) << "\n  want: " << writeJson(expected);
            }
        }
        ++checked;
    }
    EXPECT_EQ(mismatches, 0u);
    EXPECT_GT(checked, 1700u);
    EXPECT_LT(skipped, 800u);
    (void)errors;
}

TEST(DocUpdaterTest, ApplyToTextMatchesDomOnAllGoldenVectors) {
    const auto lines = docstore_test::readLines(docstore_test::fixturePath("updater_vectors.jsonl"));
    ASSERT_GT(lines.size(), 2500u);
    size_t decided = 0;
    for (const auto& line : lines) {
        const auto vector = parse(line);
        const auto& update = docstore_test::field(vector, "update");
        const auto u = Updater::compile(update);
        if (!u || !u->textCapable()) {
            continue;
        }
        Json doc = docstore_test::field(vector, "doc");
        const std::string canonicalBefore = writeJson(doc);
        std::string textOut;
        if (!u->applyToText(canonicalBefore, kNow, textOut)) {
            EXPECT_TRUE(textOut.empty()) << "failed applyToText must leave output untouched";
            continue;
        }
        ++decided;
        const auto domRes = u->apply(doc, kNow);
        ASSERT_TRUE(domRes.has_value()) << "applyToText succeeded where DOM failed: " << line;
        ASSERT_EQ(textOut, writeJson(doc)) << "applyToText diverged from DOM: " << line;
    }
    EXPECT_GT(decided, 350u) << "fast text updater must actually cover a meaningful share of updates";
}
