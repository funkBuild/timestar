// Canonical JSON: the stored form of every document. Held to JavaScript's
// JSON.stringify by golden vectors, because iot-core's documents were written
// by it and the byte-needle prefilter depends on one writer.

#include "../../../lib/docstore/doc_json.hpp"
#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

#include "../../../lib/docstore/doc_json_simd.hpp"

#include <limits>
#include <random>

using namespace timestar::docstore;
using docstore_test::parse;

namespace {
std::string jsNumber(double v) {
    std::string out;
    appendJsNumber(out, v);
    return out;
}
}  // namespace

TEST(DocJsonTest, NumbersAreWrittenAsJavaScriptWritesThem) {
    EXPECT_EQ(jsNumber(0), "0");
    EXPECT_EQ(jsNumber(-0.0), "0");
    EXPECT_EQ(jsNumber(1), "1");
    EXPECT_EQ(jsNumber(-1), "-1");
    EXPECT_EQ(jsNumber(1.5), "1.5");
    EXPECT_EQ(jsNumber(100), "100");
    EXPECT_EQ(jsNumber(0.1), "0.1");
    EXPECT_EQ(jsNumber(0.000001), "0.000001");
    EXPECT_EQ(jsNumber(1e-7), "1e-7");
    EXPECT_EQ(jsNumber(1.5e-10), "1.5e-10");
    EXPECT_EQ(jsNumber(1e21), "1e+21");
    EXPECT_EQ(jsNumber(1e20), "100000000000000000000");
    EXPECT_EQ(jsNumber(123456789012345680000.0), "123456789012345680000");
    EXPECT_EQ(jsNumber(9007199254740991.0), "9007199254740991");
    EXPECT_EQ(jsNumber(0.1 + 0.2), "0.30000000000000004");
    EXPECT_EQ(jsNumber(5e-324), "5e-324");
    EXPECT_EQ(jsNumber(1.7976931348623157e308), "1.7976931348623157e+308");
}

TEST(DocJsonTest, NonFiniteNumbersSerialiseAsNull) {
    Json v = std::numeric_limits<double>::infinity();
    EXPECT_EQ(writeJson(v), "null");
    v = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(writeJson(v), "null");
}

TEST(DocJsonTest, StringsAreEscapedLikeJsonStringify) {
    std::string out;
    appendJsonString(out, "q\"uote back\\slash \n\t\r\b\f");
    EXPECT_EQ(out, R"("q\"uote back\\slash \n\t\r\b\f")");
    out.clear();
    appendJsonString(out, std::string("\x01\x1f", 2));
    EXPECT_EQ(out, R"("\u0001\u001f")");
    out.clear();
    appendJsonString(out, "é 日本 /");
    EXPECT_EQ(out, "\"é 日本 /\"");
}

// The vectorised scan for "first byte that needs escaping" is only a faster
// way to find the same index as the byte-at-a-time loop.
TEST(DocJsonTest, SimdEscapeScanMatchesTheScalarScan) {
    using timestar::docstore::simd::findJsonEscape;
    using timestar::docstore::simd::findJsonEscapeScalar;
    // Nothing to escape, at every length around the vector widths.
    for (size_t len = 0; len < 300; ++len) {
        const std::string clean(len, 'a');
        EXPECT_EQ(findJsonEscape(clean.data(), len), len);
    }
    // One escapable byte at every position of every length, for each kind.
    for (unsigned char bad : {static_cast<unsigned char>('"'), static_cast<unsigned char>('\\'),
                              static_cast<unsigned char>(0x00), static_cast<unsigned char>(0x1f),
                              static_cast<unsigned char>('\n')}) {
        for (size_t len = 1; len < 200; ++len) {
            for (size_t pos = 0; pos < len; ++pos) {
                std::string s(len, 'x');
                s[pos] = static_cast<char>(bad);
                ASSERT_EQ(findJsonEscape(s.data(), len), pos) << "len " << len << " pos " << pos;
            }
        }
    }
    // Bytes that must NOT stop the scan: 0x20, 0x7f, and every high byte (UTF-8).
    std::string high;
    for (int c = 0x20; c < 256; ++c) {
        if (c != '"' && c != '\\') {
            high.push_back(static_cast<char>(c));
        }
    }
    high += high;
    EXPECT_EQ(findJsonEscape(high.data(), high.size()), high.size());
    // Random buffers against the reference.
    std::mt19937 rng(99);
    for (int round = 0; round < 2000; ++round) {
        std::string s(rng() % 400, '\0');
        for (auto& ch : s) {
            ch = static_cast<char>(rng() % 5 == 0 ? rng() % 256 : 'a' + rng() % 26);
        }
        const size_t offset = s.empty() ? 0 : rng() % s.size();
        ASSERT_EQ(findJsonEscape(s.data() + offset, s.size() - offset),
                  findJsonEscapeScalar(s.data() + offset, s.size() - offset));
    }
}

TEST(DocJsonTest, LongStringsEscapeTheSameAsShortOnes) {
    // Long enough to take the vectorised route, with escapes at both ends and
    // in the middle of runs.
    std::string in = "\"start";
    in.append(100, 'a');
    in += "\n";
    in.append(77, 'b');
    in += "\\\t";
    in.append(200, 'c');
    in.push_back('\x01');
    in += "é日本";
    in.append(40, 'd');
    in.push_back('"');
    std::string expected = "\"\\\"start";
    expected.append(100, 'a');
    expected += "\\n";
    expected.append(77, 'b');
    expected += "\\\\\\t";
    expected.append(200, 'c');
    expected += "\\u0001é日本";
    expected.append(40, 'd');
    expected += "\\\"\"";
    std::string out;
    appendJsonString(out, in);
    EXPECT_EQ(out, expected);
    // And it parses back to what went in.
    Json back;
    ASSERT_FALSE(parseJson(out, back).has_value());
    EXPECT_EQ(*back.get_if<std::string>(), in);
}

TEST(DocJsonTest, ObjectsKeepInsertionOrderAndAreCompact) {
    const auto v = parse(R"(  { "b" : 1 , "a" : [ 1 , { "z" : null } ] , "c" : "x" }  )");
    EXPECT_EQ(writeJson(v), R"({"b":1,"a":[1,{"z":null}],"c":"x"})");
}

TEST(DocJsonTest, CanonicalFormIsAFixedPoint) {
    const std::string text = R"({"id":"x","n":1.5,"t":true,"f":false,"z":null,"a":[],"o":{},"s":"a\nb"})";
    EXPECT_EQ(writeJson(parse(text)), text);
    // Different spellings of the same number converge on one form.
    EXPECT_EQ(writeJson(parse("[1.0, 1e0, 10e-1, 100e-2]")), "[1,1,1,1]");
}

TEST(DocJsonTest, ParseRejectsMalformedInput) {
    Json v;
    EXPECT_TRUE(parseJson("{", v).has_value());
    EXPECT_TRUE(parseJson("{\"a\":}", v).has_value());
    EXPECT_TRUE(parseJson("", v).has_value());
    EXPECT_FALSE(parseJson("{}", v).has_value());
}

TEST(DocJsonTest, ParseDoesNotNeedANulTerminator) {
    const std::string buffer = R"({"a":1}GARBAGE)";
    Json v;
    EXPECT_FALSE(parseJson(std::string_view(buffer).substr(0, 7), v).has_value());
    EXPECT_EQ(writeJson(v), R"({"a":1})");
}

TEST(DocJsonTest, GetPathFollowsObjectsArraysAndLength) {
    const auto doc = parse(R"({"a":{"b":{"c":5}},"arr":[10,{"x":"y"}],"s":"text","zero":0,"n":null})");
    Json scratch;
    auto get = [&](std::string_view path) { return getPath(doc, splitPath(path), scratch); };

    ASSERT_NE(get("a.b.c"), nullptr);
    EXPECT_EQ(*get("a.b.c")->get_if<double>(), 5);
    EXPECT_EQ(*get("arr.0")->get_if<double>(), 10);
    EXPECT_EQ(*get("arr.1.x")->get_if<std::string>(), "y");
    EXPECT_EQ(*get("arr.length")->get_if<double>(), 2);
    EXPECT_EQ(get("arr.2"), nullptr);
    EXPECT_EQ(get("arr.01"), nullptr) << "\"01\" is not an array index";
    EXPECT_EQ(get("missing"), nullptr);
    EXPECT_EQ(get("a.missing.c"), nullptr);
    // A falsy value ends the walk (`o ? o[k] : undefined`)...
    EXPECT_EQ(get("zero.x"), nullptr);
    EXPECT_EQ(get("n.x"), nullptr);
    // ...but is itself returned when it is the last step.
    ASSERT_NE(get("zero"), nullptr);
    ASSERT_NE(get("n"), nullptr);
    // Strings have no fields here.
    EXPECT_EQ(get("s.length"), nullptr);
    EXPECT_EQ(get("s.0"), nullptr);
}

TEST(DocJsonTest, StrictEqualsAndCompareLike) {
    const auto one = parse("1"), oneStr = parse("\"1\""), nul = parse("null"), arr = parse("[1]");
    EXPECT_TRUE(strictEquals(&one, one));
    EXPECT_FALSE(strictEquals(&one, oneStr));
    EXPECT_TRUE(strictEquals(&nul, nul));
    EXPECT_FALSE(strictEquals(nullptr, nul)) << "undefined is not null";
    EXPECT_FALSE(strictEquals(&arr, arr)) << "two arrays are distinct references";

    const auto two = parse("2"), a = parse("\"a\""), b = parse("\"b\"");
    EXPECT_EQ(compareLike(&one, two), -1);
    EXPECT_EQ(compareLike(&two, one), 1);
    EXPECT_EQ(compareLike(&a, b), -1);
    EXPECT_FALSE(compareLike(&one, a).has_value()) << "no comparison across types";
    EXPECT_FALSE(compareLike(&nul, one).has_value());
    EXPECT_FALSE(compareLike(nullptr, one).has_value());
}

TEST(DocJsonTest, ArrayIndexParsing) {
    size_t i = 99;
    EXPECT_TRUE(parseArrayIndex("0", i));
    EXPECT_EQ(i, 0u);
    EXPECT_TRUE(parseArrayIndex("17", i));
    EXPECT_EQ(i, 17u);
    EXPECT_FALSE(parseArrayIndex("", i));
    EXPECT_FALSE(parseArrayIndex("01", i));
    EXPECT_FALSE(parseArrayIndex("-1", i));
    EXPECT_FALSE(parseArrayIndex("1.0", i));
    EXPECT_FALSE(parseArrayIndex("99999999999", i));
}

// The canonical writer must produce exactly what JSON.stringify produced for
// the same value. Vectors come from test/fixtures/docdb/generate_vectors.mjs.
TEST(DocJsonGoldenTest, CanonicalWriterMatchesJsonStringify) {
    const auto lines = docstore_test::readLines(docstore_test::fixturePath("json_vectors.jsonl"));
    ASSERT_GT(lines.size(), 400u) << "golden vectors missing";
    size_t checked = 0;
    for (const auto& line : lines) {
        const auto vector = parse(line);
        if (docstore_test::hasTag(vector, "keyOrder")) {
            continue;  // JavaScript reorders integer-like keys; the store keeps insertion order
        }
        const auto& value = docstore_test::field(vector, "value");
        const auto& text = *docstore_test::field(vector, "text").get_if<std::string>();
        ASSERT_EQ(writeJson(value), text);
        ++checked;
    }
    EXPECT_GT(checked, 400u);
}
