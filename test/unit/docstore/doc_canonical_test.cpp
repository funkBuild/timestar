// The "already canonical" verifier and the DOM-free text walker. Both are
// fast routes with one contract: wherever they answer, they agree with
// parse-and-rewrite.

#include "../../../lib/docstore/doc_canonical.hpp"
#include "../../../lib/docstore/doc_raw.hpp"
#include "../../../lib/docstore/doc_scan_simd.hpp"
#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

#include <random>

using namespace timestar::docstore;
using docstore_test::parse;

namespace {

// The definition: what the general route would store for this text, or
// nullopt if the parser rejects it.
std::optional<std::string> rewritten(std::string_view text) {
    Json j;
    if (parseJson(text, j)) {
        return std::nullopt;
    }
    return writeJson(j);
}

}  // namespace

TEST(DocCanonicalTest, AcceptsWhatTheCanonicalWriterProduces) {
    for (const char* text : {
             R"({})",
             R"([])",
             R"({"id":"a","n":1,"f":1.5,"neg":-2.25,"t":true,"z":null,"arr":[1,"x",{"k":[]}],"o":{"p":{}}})",
             R"({"big":1e+21,"small":1e-7,"tiny":5e-324,"huge":1.7976931348623157e+308,"int":123456789012345680000})",
             R"({"s":"q\"uote \\ back\nline\ttab\r\b\f \u0001\u001f é 日本 😀"})",
             R"("just a string")",
             R"(0)",
             R"(-5)",
             R"(9007199254740991)",
             R"(0.30000000000000004)",
             R"(null)",
         }) {
        EXPECT_TRUE(isCanonicalJson(text)) << text;
        EXPECT_EQ(rewritten(text), text) << "the test's own claim that this is canonical";
    }
}

TEST(DocCanonicalTest, RejectsEveryOtherSpelling) {
    for (const char* text : {
             R"({ "a":1})",          // whitespace
             R"({"a": 1})",
             R"({"a":1} )",
             "{\"a\":1}\n",
             R"({"a":1.0})",         // numbers JavaScript would write differently
             R"({"a":1e3})",
             R"({"a":1E+21})",
             R"({"a":1e21})",
             R"({"a":-0})",
             R"({"a":01})",
             R"({"a":1.})",
             R"({"a":.5})",
             R"({"a":0.10})",
             R"({"a":100000000000000000000000})",
             R"({"a":"\/"})",        // escapes the writer does not use
             R"({"a":1,"a":2})",     // repeated key
             R"({"a":1,})",          // not JSON
             R"({"a"})",
             R"({a:1})",
             R"([1,])",
             R"(tru)",
             R"({"a":1}{"b":2})",
             R"()",
             R"({"a":"unterminated)",
             R"({"a":"bad \x escape"})",
         }) {
        EXPECT_FALSE(isCanonicalJson(text)) << text;
    }
    // Unicode escapes the writer would spell differently. (The literals are
    // split so that nothing translates the escape before the verifier sees it.)
    EXPECT_FALSE(isCanonicalJson("{\"a\":\"\\" "u0041\"}")) << "a printable character";
    EXPECT_FALSE(isCanonicalJson("{\"a\":\"\\" "u000a\"}")) << "has a short form";
    EXPECT_FALSE(isCanonicalJson("{\"a\":\"\\" "u001F\"}")) << "uppercase hex";
    EXPECT_TRUE(isCanonicalJson("{\"a\":\"\\" "u001f\"}"));
    // Raw control characters and invalid UTF-8 inside a string.
    EXPECT_FALSE(isCanonicalJson(std::string("\"a\tb\"")));
    EXPECT_FALSE(isCanonicalJson(std::string("\"a\0b\"", 5)));
    EXPECT_FALSE(isCanonicalJson(std::string("\"\xff\xfe\"")));
    EXPECT_FALSE(isCanonicalJson(std::string("\"\xc0\xaf\"")));          // overlong
    EXPECT_FALSE(isCanonicalJson(std::string("\"\xed\xa0\x80\"")));      // surrogate
    EXPECT_FALSE(isCanonicalJson(std::string("\"\xe6\x97\"")));          // truncated
    EXPECT_TRUE(isCanonicalJson(std::string("\"\xe6\x97\xa5\"")));       // 日
}

// Most numbers are judged from their digits alone, without converting them.
// That shortcut must give the verdict conversion gives.
TEST(DocCanonicalTest, NumbersAreJudgedAsConversionWouldJudgeThem) {
    std::mt19937 rng(77);
    auto digits = [&](size_t n, bool allowLeadingZero) {
        std::string out;
        for (size_t i = 0; i < n; ++i) {
            out.push_back(static_cast<char>('0' + rng() % 10));
        }
        if (!allowLeadingZero && !out.empty() && out[0] == '0' && rng() % 4 != 0) {
            out[0] = '7';
        }
        return out;
    };
    size_t canonical = 0, total = 0;
    for (int round = 0; round < 60000; ++round) {
        std::string token = rng() % 3 == 0 ? "-" : "";
        switch (rng() % 6) {
            case 0:  // integers around the 15/16/17-digit boundary
                token += digits(1 + rng() % 24, false);
                break;
            case 1:  // 0.000ddd, around the five-zeros boundary
                token += "0." + std::string(rng() % 9, '0') + digits(1 + rng() % 18, true);
                break;
            case 2:  // int.frac around 15 significant digits
                token += digits(1 + rng() % 17, false) + "." + digits(1 + rng() % 17, true);
                break;
            case 3:  // exponents
                token += digits(1 + rng() % 3, false) + (rng() % 2 ? "." + digits(1 + rng() % 4, true) : "") + "e" +
                         (rng() % 2 ? "+" : "-") + digits(1 + rng() % 3, false);
                break;
            case 4:  // short, everyday values
                token += digits(1 + rng() % 4, false) + "." + digits(1 + rng() % 3, true);
                break;
            default:  // 2^53 neighbourhood and other integers that are not exact
                token += std::to_string(9007199254740000ULL + rng() % 2000) + (rng() % 3 == 0 ? "0" : "");
                break;
        }
        ++total;
        const auto again = rewritten(token);
        const bool expected = again.has_value() && *again == token;
        ASSERT_EQ(isCanonicalJson(token), expected) << token << " rewrites to " << again.value_or("<rejected>");
        canonical += expected ? 1 : 0;
        // And inside a document, where the number is followed by more text.
        const std::string doc = "{\"a\":[" + token + "," + token + "],\"b\":" + token + "}";
        ASSERT_EQ(isCanonicalJson(doc), expected) << doc;
    }
    EXPECT_GT(canonical, total / 5) << "the generator must produce plenty of canonical numbers too";
    EXPECT_LT(canonical, total * 4 / 5);
}

// Strings are scanned through a bitmap built 64 bytes at a time: every kind of
// byte must be seen at every position within a block and across block edges.
TEST(DocCanonicalTest, StringRulesHoldAtEveryOffset) {
    const std::vector<std::pair<std::string, bool>> pieces = {
        {"plain", true},
        {"\xc3\xa9", true},               // two-byte
        {"\xe6\x97\xa5\xe6\x9c\xac", true},  // three-byte, twice
        {"\xf0\x9f\x98\x80", true},       // four-byte
        {"\\\"", true},                    // escaped quote
        {"\\\\", true},                   // escaped backslash
        {"\\n", true},
        {"\x01", false},                   // raw control character
        {"\x1f", false},
        {"\x7f", true},                    // DEL is not a control character to JSON
        {"\xff", false},
        {"\xc3", false},                   // cut short (the closing quote follows)
        {"\xe6\x97", false},
        {"\xc0\xaf", false},               // overlong
        {"\xed\xa0\x80", false},           // surrogate
        {"\xf4\x90\x80\x80", false},       // above U+10FFFF
        {"\\x", false},                    // not an escape
        {"\\/", false},                    // an escape the writer does not use
    };
    for (size_t pad = 0; pad < 140; ++pad) {
        for (const auto& [piece, ok] : pieces) {
            const std::string text = "{\"k\":\"" + std::string(pad, 'a') + piece + "tail\",\"n\":1}";
            ASSERT_EQ(isCanonicalJson(text), ok) << "pad " << pad << " piece " << piece;
            const auto again = rewritten(text);
            ASSERT_EQ(again.has_value() && *again == text, ok) << "the test's own claim, pad " << pad;
        }
    }
    // Longer than the on-stack bitmap covers.
    const std::string big = "{\"k\":\"" + std::string(70000, 'a') + "\",\"z\":\"\xe6\x97\xa5\"}";
    EXPECT_TRUE(isCanonicalJson(big));
    EXPECT_FALSE(isCanonicalJson(big.substr(0, big.size() - 3) + "\x01\"}"));
}

TEST(DocCanonicalTest, RepeatedKeysAreFoundInLargeObjectsToo) {
    std::string unique = "{", repeated = "{";
    for (int i = 0; i < 80; ++i) {
        unique += (i ? "," : "") + std::string("\"k") + std::to_string(i) + "\":" + std::to_string(i);
        repeated += (i ? "," : "") + std::string("\"k") + std::to_string(i == 79 ? 3 : i) + "\":" + std::to_string(i);
    }
    unique += "}";
    repeated += "}";
    EXPECT_TRUE(isCanonicalJson(unique));
    EXPECT_FALSE(isCanonicalJson(repeated));
    // The same key in DIFFERENT objects is fine.
    EXPECT_TRUE(isCanonicalJson(R"({"a":{"a":{"a":1}},"b":[{"a":1},{"a":2}]})"));
}

TEST(DocCanonicalTest, VeryDeepNestingIsLeftToTheParser) {
    std::string deep(100, '[');
    deep += std::string(100, ']');
    EXPECT_FALSE(isCanonicalJson(deep));
    std::string fine(40, '[');
    fine += std::string(40, ']');
    EXPECT_TRUE(isCanonicalJson(fine));
}

// JSON.stringify's own output is canonical: that is the whole point.
TEST(DocCanonicalTest, EverythingJsonStringifyWroteIsRecognised) {
    const auto lines = docstore_test::readLines(docstore_test::fixturePath("json_vectors.jsonl"));
    ASSERT_GT(lines.size(), 400u) << "golden vectors missing";
    size_t recognised = 0;
    for (const auto& line : lines) {
        const auto vector = parse(line);
        if (docstore_test::hasTag(vector, "keyOrder")) {
            continue;
        }
        const auto& text = *docstore_test::field(vector, "text").get_if<std::string>();
        EXPECT_TRUE(isCanonicalJson(text)) << text;
        ++recognised;
    }
    EXPECT_GT(recognised, 400u);
    // And the golden-vector lines themselves (query, doc, tags...) are JSON.stringify output.
    for (const auto& name : {"matcher_vectors.jsonl", "updater_vectors.jsonl"}) {
        for (const auto& line : docstore_test::readLines(docstore_test::fixturePath(name))) {
            const auto again = rewritten(line);
            ASSERT_TRUE(again.has_value());
            // JavaScript orders integer-like keys first; where it did, the
            // line is not in OUR canonical order and must not be accepted.
            EXPECT_EQ(isCanonicalJson(line), *again == line) << line.substr(0, 200);
        }
    }
}

// The contract. For any text at all: if the verifier says "canonical", the
// parser accepts it and writing it back gives the same bytes.
TEST(DocCanonicalTest, CanonicalVerdictAgreesWithParseAndRewrite) {
    std::vector<std::string> seeds;
    for (const auto& line : docstore_test::readLines(docstore_test::fixturePath("matcher_vectors.jsonl"))) {
        seeds.push_back(writeJson(docstore_test::field(parse(line), "doc")));
        if (seeds.size() >= 300) {
            break;
        }
    }
    seeds.push_back(R"({"s":"q\"uote \\ back\nline \u0001 é 日本 😀","n":[1e+21,1e-7,-2.25,0,123456789.125],"o":{"a":{"b":[true,false,null]}}})");
    ASSERT_GT(seeds.size(), 100u);

    std::mt19937 rng(20261211);
    // Bytes chosen to land on the interesting cases far more often than uniform noise would.
    const std::string alphabet = std::string("\"\\{}[],:0123456789.eE+-tfn \t\nau/") + "\x01\x7f\x80\xc3\xa9\xe6\xff" + std::string(1, '\0');
    size_t saidCanonical = 0, mutants = 0;
    for (const auto& seed : seeds) {
        ASSERT_TRUE(isCanonicalJson(seed)) << seed;
        for (int round = 0; round < 60; ++round) {
            std::string text = seed;
            const int edits = 1 + static_cast<int>(rng() % 3);
            for (int e = 0; e < edits && !text.empty(); ++e) {
                const size_t pos = rng() % text.size();
                const char ch = alphabet[rng() % alphabet.size()];
                switch (rng() % 4) {
                    case 0:
                        text[pos] = ch;
                        break;
                    case 1:
                        text.insert(pos, 1, ch);
                        break;
                    case 2:
                        text.erase(pos, 1);
                        break;
                    default:  // duplicate a slice (repeated keys, doubled commas, ...)
                        text.insert(pos, text.substr(pos, 1 + rng() % 12));
                        break;
                }
            }
            ++mutants;
            if (!isCanonicalJson(text)) {
                continue;
            }
            ++saidCanonical;
            const auto again = rewritten(text);
            ASSERT_TRUE(again.has_value()) << "verifier accepted text the parser rejects: " << text;
            ASSERT_EQ(*again, text) << "verifier accepted text the writer would change";
        }
    }
    EXPECT_GT(mutants, 15000u);
    EXPECT_GT(saidCanonical, 200u) << "some mutations (inside strings, digit swaps) stay canonical; the check must see them";
}

TEST(DocCanonicalTest, InsertBodiesSplitIntoTheirDocuments) {
    std::vector<std::string_view> docs;
    ASSERT_TRUE(splitCanonicalInsertBody(R"({"documents":[{"id":"a","v":[1,{"x":"]}"}]},{"id":"b"},{}]})", docs));
    ASSERT_EQ(docs.size(), 3u);
    EXPECT_EQ(docs[0], R"({"id":"a","v":[1,{"x":"]}"}]})");
    EXPECT_EQ(docs[1], R"({"id":"b"})");
    EXPECT_EQ(docs[2], "{}");

    ASSERT_TRUE(splitCanonicalInsertBody(R"({"document":{"id":"a"}})", docs));
    ASSERT_EQ(docs.size(), 1u);
    EXPECT_EQ(docs[0], R"({"id":"a"})");

    ASSERT_TRUE(splitCanonicalInsertBody(R"({"documents":[]})", docs));
    EXPECT_TRUE(docs.empty());
    // "documents" wins when both are present, wherever it sits.
    ASSERT_TRUE(splitCanonicalInsertBody(R"({"document":{"id":"one"},"documents":[{"id":"many"}]})", docs));
    ASSERT_EQ(docs.size(), 1u);
    EXPECT_EQ(docs[0], R"({"id":"many"})");

    // Anything else goes to the parsed route, which reports the error.
    EXPECT_FALSE(splitCanonicalInsertBody(R"({"documents":[{"id":"a"},"text"]})", docs));
    EXPECT_FALSE(splitCanonicalInsertBody(R"({"documents":{"id":"a"}})", docs));
    EXPECT_FALSE(splitCanonicalInsertBody(R"({"document":"text"})", docs));
    EXPECT_FALSE(splitCanonicalInsertBody(R"({"other":1})", docs));
    EXPECT_FALSE(splitCanonicalInsertBody(R"({"documents": [{"id":"a"}]})", docs)) << "not canonical: a space";
    EXPECT_FALSE(splitCanonicalInsertBody(R"([{"id":"a"}])", docs));
    EXPECT_FALSE(splitCanonicalInsertBody("", docs));
}

// The vectorised container skip against the byte-at-a-time walk, on bytes that
// are not even JSON: the two are the same function.
TEST(DocRawTest, ContainerSkipMatchesTheByteAtATimeWalk) {
    using timestar::docstore::simd::skipJsonContainer;
    using timestar::docstore::simd::skipJsonContainerScalar;
    // Every byte value, alone, at every position around the block edges.
    for (int c = 0; c < 256; ++c) {
        for (size_t pos : {1u, 2u, 31u, 32u, 62u, 63u, 64u, 65u, 127u, 128u, 129u}) {
            std::string s = "[" + std::string(pos - 1, 'x') + static_cast<char>(c) + "x]x]\"]";
            ASSERT_EQ(skipJsonContainer(s.data(), s.size()), skipJsonContainerScalar(s.data(), s.size()))
                << "byte " << c << " at " << pos;
        }
    }
    // Runs of backslashes of every length ending at every offset: the escape
    // carry across a block boundary.
    for (size_t pad = 0; pad < 70; ++pad) {
        for (size_t run = 0; run < 12; ++run) {
            for (const char* after : {"\"]}", "\"x\"]", "]\"]", "{\"]}"}) {
                const std::string s = "[\"" + std::string(pad, 'x') + std::string(run, '\\') + after + "]]]\"]]";
                ASSERT_EQ(skipJsonContainer(s.data(), s.size()), skipJsonContainerScalar(s.data(), s.size()))
                    << "pad " << pad << " run " << run << " then " << after;
            }
        }
    }
    // Deep nesting across many blocks, and text that ends too early.
    for (size_t depth : {1u, 2u, 63u, 64u, 65u, 200u, 1000u}) {
        const std::string closed = std::string(depth, '[') + std::string(depth, ']');
        EXPECT_EQ(skipJsonContainer(closed.data(), closed.size()), closed.size());
        EXPECT_EQ(skipJsonContainer(closed.data(), closed.size() - 1), 0u);
        const std::string more = closed + "]]";
        EXPECT_EQ(skipJsonContainer(more.data(), more.size()), closed.size());
    }
    // Arbitrary bytes drawn mostly from the ones that matter, at every alignment.
    std::mt19937 rng(5);
    const std::string alphabet = std::string("\"\"\\\\{}[]{}[]Y_;=xyz,:0 ") + '\x80' + '\xfb' + '\xdd' + '\x5c';
    size_t terminated = 0;
    for (int round = 0; round < 40000; ++round) {
        const size_t lead = rng() % 8;
        std::string s(lead, ' ');
        s.push_back(rng() % 2 ? '{' : '[');
        const size_t len = rng() % 260;
        for (size_t i = 0; i < len; ++i) {
            s.push_back(rng() % 5 == 0 ? alphabet[rng() % alphabet.size()] : 'a');
        }
        const size_t fast = skipJsonContainer(s.data() + lead, s.size() - lead);
        ASSERT_EQ(fast, skipJsonContainerScalar(s.data() + lead, s.size() - lead)) << s;
        terminated += fast != 0 ? 1 : 0;
    }
    EXPECT_GT(terminated, 5000u);
}

TEST(DocRawTest, AttentionBitmapMatchesTheByteAtATimeScan) {
    using timestar::docstore::simd::jsonAttentionBitmap;
    using timestar::docstore::simd::jsonAttentionBitmapScalar;
    auto same = [](const std::string& s) {
        const size_t words = (s.size() + 63) / 64;
        std::vector<uint64_t> fast(words + 1, 0xAAAAAAAAAAAAAAAAULL), slow(words + 1, 0xAAAAAAAAAAAAAAAAULL);
        jsonAttentionBitmap(s.data(), s.size(), fast.data());
        jsonAttentionBitmapScalar(s.data(), s.size(), slow.data());
        return fast == slow;  // including the untouched guard word
    };
    for (size_t len = 0; len < 200; ++len) {
        ASSERT_TRUE(same(std::string(len, 'a'))) << len;
        ASSERT_TRUE(same(std::string(len, '"'))) << len;
    }
    for (int c = 0; c < 256; ++c) {
        for (size_t len : {1u, 63u, 64u, 65u, 130u}) {
            for (size_t pos = 0; pos < len; ++pos) {
                std::string s(len, 'a');
                s[pos] = static_cast<char>(c);
                ASSERT_TRUE(same(s)) << "byte " << c << " at " << pos << " of " << len;
            }
        }
    }
    std::mt19937 rng(9);
    for (int round = 0; round < 5000; ++round) {
        std::string s(rng() % 400, '\0');
        for (auto& ch : s) {
            ch = static_cast<char>(rng() % 3 == 0 ? rng() % 256 : 'a' + rng() % 26);
        }
        ASSERT_TRUE(same(s));
    }
}

TEST(DocRawTest, FindSubstringMatchesStdFind) {
    using timestar::docstore::simd::findSubstring;
    auto check = [](std::string_view hay, std::string_view needle) {
        const bool expected = hay.find(needle) != std::string_view::npos;
        ASSERT_EQ(findSubstring(hay.data(), hay.size(), needle.data(), needle.size()), expected)
            << "hay=" << hay.size() << " needle=" << needle;
    };
    check("", "");
    check("abc", "");
    check("", "a");
    check("a", "a");
    check("a", "b");
    check("ab", "ab");
    check("ab", "ba");
    // Boundary positions around 16/32/64-byte SIMD lanes, including JSON-shaped needles.
    for (const std::string needle : {std::string(R"("id":"x")"), std::string(R"("requestId":"req-0042")"),
                                     std::string(R"("a":1)"), std::string("z"), std::string("zz"),
                                     std::string(70, 'q')}) {
        for (size_t prefix : {0u, 1u, 15u, 16u, 17u, 31u, 32u, 33u, 62u, 63u, 64u, 65u, 127u, 128u}) {
            for (size_t suffix : {0u, 1u, 15u, 32u, 64u}) {
                std::string hay = std::string(prefix, 'a') + needle + std::string(suffix, 'b');
                check(hay, needle);
                // Corrupt one byte inside the needle so it no longer matches.
                if (needle.size() >= 3) {
                    hay[prefix + needle.size() / 2] ^= 1;
                    check(hay, needle);
                }
            }
        }
    }
    std::mt19937 rng(42);
    for (int round = 0; round < 5000; ++round) {
        const size_t hlen = rng() % 200;
        const size_t nlen = rng() % 40;
        std::string hay(hlen, ' ');
        for (char& c : hay) {
            c = static_cast<char>('a' + (rng() % 4));
        }
        std::string needle(nlen, ' ');
        for (char& c : needle) {
            c = static_cast<char>('a' + (rng() % 4));
        }
        check(hay, needle);
    }
}

TEST(DocRawTest, SkippingAValueAgreesWithTheScalarWalkAndTheParser) {
    std::vector<std::string> values;
    for (const auto& line : docstore_test::readLines(docstore_test::fixturePath("updater_vectors.jsonl"))) {
        values.push_back(writeJson(docstore_test::field(parse(line), "doc")));
        if (values.size() >= 400) {
            break;
        }
    }
    values.push_back(R"({"x":"} ] , : { [ \" ","y":{"x":"{\"y\":1}","z":[{"y":9},"]"]},"z":[[[[]]]]})");
    values.push_back("[" + std::string(500, '[') + std::string(500, ']') + "]");
    for (const auto& v : values) {
        // Followed by text that must not be consumed.
        const std::string padded = v + ",\"next\":1}";
        const char* begin = padded.data();
        const char* end = begin + padded.size();
        const char* fast = raw::skipValue(begin, end);
        const char* slow = raw::skipValueScalar(begin, end);
        ASSERT_EQ(fast, slow) << v.substr(0, 120);
        ASSERT_NE(fast, nullptr);
        EXPECT_EQ(static_cast<size_t>(fast - begin), v.size());
    }
    // Truncated text is reported, not walked off the end of.
    const std::string open = R"({"a":[1,2,{"b":"c")";
    EXPECT_EQ(raw::skipValue(open.data(), open.data() + open.size()), nullptr);
    EXPECT_EQ(raw::skipValueScalar(open.data(), open.data() + open.size()), nullptr);
}

TEST(DocRawTest, LookupReturnsTheTextOfEachKind) {
    const std::string doc = R"({"s":"a\"b","n":-2.5,"t":true,"f":false,"z":null,"o":{"k":[1,2]},"arr":[{"x":1}],"deep":{"a":{"b":"c"}}})";
    auto at = [&](std::initializer_list<const char*> path) {
        std::vector<std::string> quoted;
        for (const char* seg : path) {
            quoted.push_back(std::string("\"") + seg + "\"");
        }
        return raw::lookup(doc, quoted);
    };
    std::string scratch;
    EXPECT_EQ(at({"s"}).kind, raw::Kind::String);
    EXPECT_EQ(at({"s"}).text, R"(a\"b)");
    EXPECT_EQ(raw::stringBytes(at({"s"}), scratch), "a\"b");
    EXPECT_EQ(raw::numberValue(at({"n"})), -2.5);
    EXPECT_EQ(at({"t"}).kind, raw::Kind::True);
    EXPECT_EQ(at({"f"}).kind, raw::Kind::False);
    EXPECT_EQ(at({"z"}).kind, raw::Kind::Null);
    EXPECT_EQ(at({"o"}).kind, raw::Kind::Container);
    EXPECT_EQ(at({"o"}).text, R"({"k":[1,2]})");
    EXPECT_EQ(at({"o", "k"}).text, "[1,2]");
    EXPECT_EQ(at({"deep", "a", "b"}).text, "c");
    EXPECT_EQ(at({"missing"}).kind, raw::Kind::Missing);
    EXPECT_EQ(at({"s", "x"}).kind, raw::Kind::Missing) << "a scalar has no fields";
    EXPECT_EQ(at({"arr", "0"}).kind, raw::Kind::Unsupported) << "paths through arrays are left to the DOM";
    EXPECT_FALSE(raw::numberValue(at({"s"})).has_value());
    EXPECT_FALSE(raw::stringBytes(at({"n"}), scratch).has_value());
}

TEST(DocRawTest, ForEachElementWalksAnArray) {
    std::vector<std::string> seen;
    EXPECT_TRUE(raw::forEachElement(R"([1,"a,b",{"x":[1,2]},[],null])", [&](std::string_view e) {
        seen.emplace_back(e);
        return true;
    }));
    EXPECT_EQ(seen, (std::vector<std::string>{"1", "\"a,b\"", R"({"x":[1,2]})", "[]", "null"}));
    seen.clear();
    EXPECT_TRUE(raw::forEachElement("[]", [&](std::string_view) { return true; }));
    EXPECT_FALSE(raw::forEachElement("[1,2", [&](std::string_view) { return true; }));
    EXPECT_FALSE(raw::forEachElement("{}", [&](std::string_view) { return true; }));
    // Stopping early is not an error.
    int n = 0;
    EXPECT_TRUE(raw::forEachElement("[1,2,3]", [&](std::string_view) { return ++n < 2; }));
    EXPECT_EQ(n, 2);
}
