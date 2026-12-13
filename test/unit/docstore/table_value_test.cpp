// Attribute values of the table store: DynamoDB's typed JSON, the stored
// canonical JSON, numbers that must be exact, binaries, and key encodings.

#include "../../../lib/docstore/table_value.hpp"

#include "docstore_test_util.hpp"

#include "table_random.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <random>

using namespace timestar::docstore;
using namespace timestar::docstore::table;
using docstore_test::parse;

namespace {

AttrValue fromWire(std::string_view typed) {
    AttrValue out;
    const auto err = wireToAttr(parse(typed), out);
    EXPECT_FALSE(err.has_value()) << typed << ": " << (err ? *err : "");
    return out;
}

AttrValue mapFromWire(std::string_view object) {
    AttrValue out;
    const auto err = wireToAttrMap(parse(object), out);
    EXPECT_FALSE(err.has_value()) << object << ": " << (err ? *err : "");
    return out;
}

std::string wireError(std::string_view typed) {
    AttrValue out;
    const auto err = wireToAttr(parse(typed), out);
    return err ? *err : std::string();
}

std::string stored(const AttrValue& item) {
    std::string out;
    appendStoredItem(out, item);
    return out;
}

std::string wire(const AttrValue& map) {
    std::string out;
    appendWireMap(out, map);
    return out;
}

std::string plain(double v) {
    std::string out;
    appendPlainNumber(out, v);
    return out;
}

// A random value tree, including the shapes that need care: binaries, maps
// that look like the binary marker, empty containers, awkward strings.
using table_random::randomItem;

}  // namespace

TEST(TableValueTest, NumbersAreAcceptedOnlyWhenADoubleHoldsThemExactly) {
    const std::pair<std::string, std::string> exact[] = {
        {"0", "0"},
        {"-0", "0"},
        {"0.0", "0"},
        {"1", "1"},
        {"1.50", "1.5"},
        {"1e2", "100"},
        {"1.0E2", "100"},
        {"+7", "7"},
        {".5", "0.5"},
        {"5.", "5"},
        {"-12.50e3", "-12500"},
        {"0.000001", "0.000001"},
        {"1E-7", "0.0000001"},
        {"1.5e-10", "0.00000000015"},
        {"1e21", "1000000000000000000000"},
        {"1e30", "1000000000000000000000000000000"},
        {"123456789012345", "123456789012345"},
        {"9007199254740992", "9007199254740992"},  // 2^53: sixteen digits, exact
        {"0.1", "0.1"},
        {"1E-130", "0." + std::string(129, '0') + "1"},
    };
    for (const auto& [text, printed] : exact) {
        double value = 0;
        const auto err = parseWireNumber(text, value);
        EXPECT_FALSE(err.has_value()) << text << ": " << (err ? *err : "");
        EXPECT_EQ(plain(value), printed) << text;
    }

    // Representable in DynamoDB, not in a double: refused, never rounded.
    for (const char* text : {"9007199254740993", "123456789012345678", "0.1234567890123456789",
                             "12345678901234567890123456789012345678", "1.0000000000000000000001"}) {
        double value = 0;
        const auto err = parseWireNumber(text, value);
        ASSERT_TRUE(err.has_value()) << text;
        EXPECT_NE(err->find("cannot be stored exactly"), std::string::npos) << *err;
    }

    // Not numbers, or outside DynamoDB's own limits.
    for (const char* text : {"", "abc", "1e", "1.2.3", "--1", " 1", "1 ", "0x10", "NaN", "Infinity", "1e+", "."}) {
        double value = 0;
        EXPECT_TRUE(parseWireNumber(text, value).has_value()) << text;
    }
    double value = 0;
    EXPECT_NE(parseWireNumber("1e126", value)->find("overflow"), std::string::npos);
    EXPECT_NE(parseWireNumber("1e-131", value)->find("underflow"), std::string::npos);
    EXPECT_NE(parseWireNumber("1" + std::string(38, '0') + "1", value)->find("38 significant digits"),
              std::string::npos);
}

TEST(TableValueTest, PrintedNumbersReadBackAsTheSameDouble) {
    std::mt19937_64 rng(11);
    for (int i = 0; i < 20000; ++i) {
        // Up to fifteen significant digits at an exponent inside DynamoDB's range.
        const int digits = 1 + static_cast<int>(rng() % 15);
        uint64_t mantissa = rng() % 1000000000000000ull;
        for (int d = 15; d > digits; --d) {
            mantissa /= 10;
        }
        const int exp10 = static_cast<int>(rng() % 200) - 100;
        const std::string text = (rng() % 2 ? "-" : "") + std::to_string(mantissa) + "e" + std::to_string(exp10);
        double value = 0;
        ASSERT_FALSE(parseWireNumber(text, value).has_value()) << text;
        const std::string printed = plain(value);
        EXPECT_EQ(printed.find('e'), std::string::npos) << printed;
        double again = 0;
        ASSERT_FALSE(parseWireNumber(printed, again).has_value()) << printed;
        EXPECT_EQ(value, again) << text << " -> " << printed;
    }
}

TEST(TableValueTest, ArithmeticIsDecimal) {
    EXPECT_EQ(decimalAdd(0.1, 0.2, false), 0.3);  // not 0.30000000000000004
    EXPECT_EQ(decimalAdd(5, 0.1, false), 5.1);
    EXPECT_EQ(decimalAdd(1, 1, true), 0.0);
    EXPECT_EQ(decimalAdd(0, 7.25, true), -7.25);
    EXPECT_EQ(decimalAdd(1e21, 1, true), std::nullopt);  // 999999999999999999999 is not a double
    EXPECT_EQ(decimalAdd(9007199254740992.0, 1, false), std::nullopt);
    EXPECT_EQ(decimalAdd(1e100, 1e-100, false), std::nullopt);
    EXPECT_EQ(decimalAdd(1e100, 0, false), 1e100);
    // A counter stays exact for as long as a double can count.
    double counter = 0;
    for (int i = 0; i < 1000; ++i) {
        counter = *decimalAdd(counter, 0.01, false);
    }
    EXPECT_EQ(counter, 10.0);
}

TEST(TableValueTest, WireValuesAreTypedExactly) {
    EXPECT_EQ(fromWire(R"({"S":"x"})").type, AttrType::String);
    EXPECT_EQ(fromWire(R"({"S":""})").text, "");
    EXPECT_EQ(fromWire(R"({"N":"1.50"})").number, 1.5);
    EXPECT_EQ(fromWire(R"({"BOOL":false})").boolean, false);
    EXPECT_EQ(fromWire(R"({"NULL":true})").type, AttrType::Null);
    EXPECT_EQ(fromWire(R"({"L":[{"N":"1"},{"S":"a"}]})").list.size(), 2u);
    EXPECT_EQ(fromWire(R"({"M":{"a":{"M":{}}}})").map.size(), 1u);
    // Base64 is held in one spelling, so equal bytes compare equal.
    EXPECT_EQ(fromWire(R"({"B":"aGk="})").text, "aGk=");
    EXPECT_EQ(fromWire(R"({"B":"aGk"})").text, "aGk=");
    EXPECT_EQ(fromWire(R"({"B":"aGl="})").text, "aGk=");  // non-zero trailing bits

    EXPECT_NE(wireError(R"({})").find("is empty"), std::string::npos);
    EXPECT_NE(wireError(R"({"S":"a","N":"1"})").find("more than one"), std::string::npos);
    EXPECT_NE(wireError(R"({"NULL":false})").find("Null attribute"), std::string::npos);
    EXPECT_EQ(wireError(R"({"SS":["b","a","b"]})"),
              "One or more parameter values were invalid: Input collection [b, a, b] contains duplicates");
    EXPECT_EQ(wireError(R"({"NS":["1","1.0"]})"), "Input collection contains duplicates");
    EXPECT_EQ(wireError(R"({"SS":[]})"), "One or more parameter values were invalid: An string set  may not be empty");
    EXPECT_NE(wireError(R"({"NS":["x"]})").find("numeric"), std::string::npos);
    EXPECT_NE(wireError(R"({"B":"not base64!"})").find("base64"), std::string::npos);
    EXPECT_NE(wireError(R"({"N":"abc"})").find("numeric"), std::string::npos);
    EXPECT_FALSE(wireError(R"({"S":5})").empty());
    EXPECT_FALSE(wireError(R"({"X":"a"})").empty());
    EXPECT_EQ(wireError(R"({"M":{"":{"S":"a"}}})"), "Empty attribute name");
    {
        AttrValue out;
        EXPECT_EQ(wireToAttrMap(parse(R"({"":{"S":"a"}})"), out), "Empty attribute name");
    }

    std::string deep = R"({"S":"x"})";
    for (int i = 0; i < 40; ++i) {
        deep = R"({"L":[)" + deep + "]}";
    }
    EXPECT_NE(wireError(deep).find("Nesting Levels"), std::string::npos);
}

TEST(TableValueTest, StoredFormIsPlainCanonicalJson) {
    const AttrValue item =
        mapFromWire(R"({"pk":{"S":"dev-1"},"n":{"N":"1e2"},"ok":{"BOOL":true},"nil":{"NULL":true},)"
                    R"("tags":{"L":[{"S":"a"},{"N":"2.50"}]},"cfg":{"M":{"x":{"N":"-0"}}},"blob":{"B":"AAEC"}})");
    EXPECT_EQ(stored(item),
              R"({"pk":"dev-1","n":100,"ok":true,"nil":null,"tags":["a",2.5],"cfg":{"x":0},"blob":{"$b":"AAEC"}})");
}

TEST(TableValueTest, AMapThatLooksLikeABinaryIsNotMistakenForOne) {
    // A nested one-key map named like the marker gains a '$' in storage...
    AttrValue item = mapFromWire(R"({"m":{"M":{"$b":{"S":"AAEC"}}},"mm":{"M":{"$$b":{"N":"1"}}},)"
                                 R"("two":{"M":{"$b":{"S":"x"},"c":{"N":"1"}}},"bin":{"B":"AAEC"}})");
    EXPECT_EQ(stored(item), R"({"m":{"$$b":"AAEC"},"mm":{"$$$b":1},"two":{"$b":"x","c":1},"bin":{"$b":"AAEC"}})");
    // ...and loses it again on the way out.
    AttrValue back;
    ASSERT_TRUE(parseStoredItem(stored(item), back));
    EXPECT_TRUE(attrEquals(item, back));
    EXPECT_EQ(back.find("m")->type, AttrType::Map);
    EXPECT_EQ(back.find("m")->map.front().first, "$b");
    EXPECT_EQ(back.find("bin")->type, AttrType::Binary);

    // The root item is always a map: an item whose only attribute is "$b" is
    // stored as it is.
    AttrValue root = mapFromWire(R"({"$b":{"S":"x"}})");
    EXPECT_EQ(stored(root), R"({"$b":"x"})");
    ASSERT_TRUE(parseStoredItem(stored(root), back));
    EXPECT_TRUE(attrEquals(root, back));
}

// Three spellings, one value: wire -> memory -> stored -> memory -> wire comes
// back to the same thing, and the direct stored -> wire transcoder (the read
// path) writes exactly what the route through memory writes.
TEST(TableValueTest, EveryRouteBetweenTheSpellingsAgrees) {
    std::mt19937_64 rng(2026);
    for (int i = 0; i < 5000; ++i) {
        const AttrValue item = randomItem(rng);
        const std::string text = stored(item);

        // Stored text is canonical JSON: the document store's writer agrees.
        Json dom;
        ASSERT_FALSE(parseJson(text, dom).has_value()) << text;
        ASSERT_EQ(writeJson(dom), text);

        AttrValue fromStored;
        ASSERT_TRUE(parseStoredItem(text, fromStored)) << text;
        ASSERT_TRUE(attrEquals(item, fromStored)) << text;

        const std::string viaMemory = wire(fromStored);
        std::string direct = "prefix";
        ASSERT_TRUE(storedItemToWire(direct, text)) << text;
        ASSERT_EQ(direct, "prefix" + viaMemory) << text;

        AttrValue fromWireAgain;
        ASSERT_FALSE(wireToAttrMap(parse(viaMemory), fromWireAgain).has_value()) << viaMemory;
        ASSERT_TRUE(attrEquals(item, fromWireAgain)) << viaMemory;
        ASSERT_EQ(stored(fromWireAgain), text);
    }
}

TEST(TableValueTest, TextThatIsNotAStoredItemIsRefusedByBothReaders) {
    for (const char* text : {"", "[]", "5", "{", "{\"a\":}", "{\"a\":1,}", "{\"a\":1}x", "{\"a\" :1}", "{\"a\":tru}",
                             "{\"a\":\"\\q\"}", "{\"a\":[1,]}", "{\"a\":{\"$b\":5}}"}) {
        AttrValue out;
        EXPECT_FALSE(parseStoredItem(text, out)) << text;
    }
    for (const char* text :
         {"", "[]", "5", "{", "{\"a\":}", "{\"a\":1,}", "{\"a\":1}x", "{\"a\" :1}", "{\"a\":tru}", "{\"a\":[1,]}"}) {
        std::string out = "keep";
        EXPECT_FALSE(storedItemToWire(out, text)) << text;
        EXPECT_EQ(out, "keep") << text;
    }
}

TEST(TableValueTest, EqualityAndOrderFollowDynamoDb) {
    EXPECT_TRUE(attrEquals(fromWire(R"({"N":"1.0"})"), fromWire(R"({"N":"1"})")));
    EXPECT_FALSE(attrEquals(fromWire(R"({"N":"1"})"), fromWire(R"({"S":"1"})")));
    EXPECT_TRUE(attrEquals(fromWire(R"({"M":{"a":{"N":"1"},"b":{"S":"x"}}})"),
                           fromWire(R"({"M":{"b":{"S":"x"},"a":{"N":"1"}}})")));
    EXPECT_FALSE(attrEquals(fromWire(R"({"L":[{"N":"1"},{"N":"2"}]})"), fromWire(R"({"L":[{"N":"2"},{"N":"1"}]})")));
    EXPECT_TRUE(attrEquals(fromWire(R"({"B":"aGk"})"), fromWire(R"({"B":"aGk="})")));

    EXPECT_EQ(attrCompare(fromWire(R"({"N":"2"})"), fromWire(R"({"N":"10"})")), -1);
    EXPECT_EQ(attrCompare(fromWire(R"({"S":"2"})"), fromWire(R"({"S":"10"})")), 1);
    EXPECT_EQ(attrCompare(fromWire(R"({"S":"a"})"), fromWire(R"({"S":"é"})")), -1);       // unsigned bytes
    EXPECT_EQ(attrCompare(fromWire(R"({"B":"/w=="})"), fromWire(R"({"B":"AA=="})")), 1);  // 0xFF > 0x00
    EXPECT_EQ(attrCompare(fromWire(R"({"N":"2"})"), fromWire(R"({"S":"2"})")), std::nullopt);
    EXPECT_EQ(attrCompare(fromWire(R"({"BOOL":true})"), fromWire(R"({"BOOL":false})")), std::nullopt);
}

TEST(TableValueTest, Base64) {
    std::mt19937_64 rng(5);
    for (int i = 0; i < 2000; ++i) {
        std::string bytes(rng() % 40, '\0');
        for (auto& c : bytes) {
            c = static_cast<char>(rng());
        }
        const std::string encoded = base64EncodeCanonical(bytes);
        EXPECT_TRUE(isCanonicalBase64(encoded));
        EXPECT_EQ(base64Decode(encoded), bytes);
        EXPECT_EQ(base64DecodedSize(encoded), bytes.size());
    }
    EXPECT_FALSE(isCanonicalBase64("aGk"));   // unpadded
    EXPECT_FALSE(isCanonicalBase64("aGl="));  // trailing bits set
    EXPECT_FALSE(isCanonicalBase64("a$k="));
    EXPECT_FALSE(base64Decode("a").has_value());
    EXPECT_FALSE(base64Decode("ab!d").has_value());
}

TEST(TableValueTest, KeyBytesSortAsTheValuesDo) {
    std::mt19937_64 rng(77);
    std::vector<double> numbers = {0, -0.0, 1, -1, 0.5, -0.5, 1e100, -1e100, 1e-100, -1e-100, 2, 10, 9.99};
    for (int i = 0; i < 500; ++i) {
        numbers.push_back(std::ldexp(static_cast<double>(static_cast<int64_t>(rng() % 2000001) - 1000000),
                                     static_cast<int>(rng() % 60) - 30));
    }
    for (size_t i = 0; i < numbers.size(); ++i) {
        std::string a;
        appendKeyNumber(a, numbers[i]);
        ASSERT_EQ(a.size(), 8u);
        EXPECT_EQ(decodeKeyNumber(a), numbers[i] == 0 ? 0 : numbers[i]);
        for (size_t j = 0; j < numbers.size(); ++j) {
            std::string b;
            appendKeyNumber(b, numbers[j]);
            EXPECT_EQ(numbers[i] < numbers[j], a < b) << numbers[i] << " vs " << numbers[j];
        }
    }

    std::vector<std::string> strings = {"",
                                        "a",
                                        "ab",
                                        "b",
                                        std::string("a\0", 2),
                                        std::string("a\0b", 3),
                                        std::string("\0", 1),
                                        std::string("\0\0", 2),
                                        "a\xFF",
                                        "\xFF",
                                        "a\x01"};
    for (int i = 0; i < 200; ++i) {
        std::string s(rng() % 6, '\0');
        for (auto& c : s) {
            c = static_cast<char>(rng() % 4 == 0 ? 0 : rng() % 3);
        }
        strings.push_back(std::move(s));
    }
    for (const auto& x : strings) {
        std::string a;
        appendKeyStringTerminated(a, x);
        // Followed by more key, as it always is.
        std::string withTail = a + "tail";
        std::string_view view = withTail;
        EXPECT_EQ(takeKeyString(view), x);
        EXPECT_EQ(view, "tail");
        for (const auto& y : strings) {
            std::string b;
            appendKeyStringTerminated(b, y);
            EXPECT_EQ(x < y, a < b);
            // Whatever follows cannot change the order of different strings.
            if (x != y) {
                EXPECT_EQ(x < y, a + "\xFF\xFF" < b + std::string("\0\0", 2));
            }
            // A value starts with a prefix exactly when its bytes start with the escaped prefix.
            std::string escaped;
            appendKeyStringEscaped(escaped, y);
            EXPECT_EQ(x.starts_with(y), a.starts_with(escaped));
        }
    }
    std::string_view truncated("abc");
    EXPECT_FALSE(takeKeyString(truncated).has_value());
}

// A set is stored in order under its type's marker, so equal sets are equal
// bytes; an ordinary map that looks like one is told apart.
TEST(TableValueTest, Sets) {
    const AttrValue item = mapFromWire(
        R"({"s":{"SS":["b","","a"]},"n":{"NS":["10","2","1.50"]},"b":{"BS":["/w==","AA==","AQ"]},"m":{"M":{"$ss":{"L":[{"S":"a"}]}}}})");
    EXPECT_EQ(stored(item), R"({"s":{"$ss":["","a","b"]},"n":{"$ns":[1.5,2,10]},"b":{"$bs":["AA==","AQ==","/w=="]},"m":{"$$ss":["a"]}})");
    EXPECT_EQ(wire(item), R"({"s":{"SS":["","a","b"]},"n":{"NS":["1.5","2","10"]},"b":{"BS":["AA==","AQ==","/w=="]},)"
                          R"("m":{"M":{"$ss":{"L":[{"S":"a"}]}}}})");
    // Stored text that names a set type and is not one is no item.
    for (const char* text : {R"({"a":{"$ss":[1]}})", R"({"a":{"$ns":["1"]}})", R"({"a":{"$ss":[]}})", R"({"a":{"$bs":"x"}})"}) {
        AttrValue out;
        EXPECT_FALSE(parseStoredItem(text, out)) << text;
        std::string typed;
        EXPECT_FALSE(storedItemToWire(typed, text)) << text;
    }
    EXPECT_TRUE(attrEquals(fromWire(R"({"SS":["a","b"]})"), fromWire(R"({"SS":["b","a"]})")));
    EXPECT_FALSE(attrEquals(fromWire(R"({"SS":["1"]})"), fromWire(R"({"NS":["1"]})")));

    std::mt19937_64 rng(6);
    for (int i = 0; i < 3000; ++i) {
        AttrValue a = table_random::randomSet(rng);
        AttrValue b = table_random::randomSet(rng);
        if (a.type != b.type) {
            continue;
        }
        const auto has = [](const AttrValue& set, const AttrValue& member) {
            return std::any_of(set.list.begin(), set.list.end(), [&](const auto& m) { return attrEquals(m, member); });
        };
        AttrValue both = a;
        uniteSets(both, b);
        AttrValue left = a;
        subtractSet(left, b);
        size_t shared = 0;
        for (const auto& member : b.list) {
            shared += has(a, member);
            ASSERT_TRUE(has(both, member));
            ASSERT_FALSE(has(left, member));
        }
        ASSERT_EQ(both.list.size(), a.list.size() + b.list.size() - shared);
        ASSERT_EQ(left.list.size(), a.list.size() - shared);
        AttrValue again = both;
        ASSERT_TRUE(normalizeSet(again));
        ASSERT_TRUE(attrEquals(again, both)) << "the union is not in order";
    }
}
