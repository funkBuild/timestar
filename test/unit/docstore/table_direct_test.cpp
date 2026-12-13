// The direct routes of the table store's write path (table_direct.hpp) and
// the number shortcuts they lean on. Each is a faster way to the bytes the
// general route produces, so every test here is a comparison with that route:
// where the direct one answers, the bytes must be identical; where it is not
// sure it must say so and leave nothing behind.

#include "../../../lib/docstore/doc_json.hpp"
#include "../../../lib/docstore/table_direct.hpp"
#include "../../../lib/docstore/table_value.hpp"
#include "table_random.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <cstring>
#include <optional>
#include <random>
#include <string>
#include <vector>

using namespace timestar::docstore;
using namespace timestar::docstore::table;

namespace {

// What the general route stores for `wire`, or nullopt when it refuses it.
std::optional<std::string> generalRoute(std::string_view wire) {
    Json dom;
    if (parseJson(wire, dom)) {
        return std::nullopt;
    }
    AttrValue item;
    if (wireToAttrMap(dom, item)) {
        return std::nullopt;
    }
    std::string out;
    appendStoredItem(out, item);
    return out;
}

struct Direct {
    bool decided = false;
    std::string stored;
    std::vector<WireAttribute> attributes;
};

Direct directRoute(std::string_view wire) {
    Direct d;
    d.stored = "keep";
    d.decided = wireItemToStored(wire, d.stored, d.attributes);
    if (d.decided) {
        EXPECT_EQ(d.stored.substr(0, 4), "keep");
        d.stored.erase(0, 4);
    } else {
        EXPECT_EQ(d.stored, "keep") << "a refused item left bytes behind: " << wire;
        EXPECT_TRUE(d.attributes.empty());
    }
    return d;
}

// The contract, for any text at all.
void expectAgreement(std::string_view wire) {
    const Direct direct = directRoute(wire);
    if (!direct.decided) {
        return;
    }
    const auto general = generalRoute(wire);
    ASSERT_TRUE(general.has_value()) << "the direct route accepted what the general route refuses: " << wire;
    ASSERT_EQ(direct.stored, *general) << wire;
}

using table_random::randomItem;

std::string wireOf(const AttrValue& item) {
    std::string out;
    appendWireMap(out, item);
    return out;
}

}  // namespace

// An item as an SDK sends it — compact, the canonical writer's escapes — is
// always taken by the direct route, and stored exactly as the general route
// stores it. The top-level attributes it reports are the item's, in order.
TEST(TableDirectTest, DirectPutRouteStoresWhatTheGeneralRouteWould) {
    std::mt19937_64 rng(20261212);
    for (int i = 0; i < 20000; ++i) {
        const AttrValue item = randomItem(rng);
        const std::string wire = wireOf(item);
        const Direct direct = directRoute(wire);
        ASSERT_EQ(direct.decided, !table_random::holdsASet(item)) << wire;  // sets are the general route's
        if (!direct.decided) {
            continue;
        }
        const auto general = generalRoute(wire);
        ASSERT_TRUE(general.has_value()) << wire;
        ASSERT_EQ(direct.stored, *general) << wire;

        ASSERT_EQ(direct.attributes.size(), item.map.size()) << wire;
        for (size_t a = 0; a < item.map.size(); ++a) {
            ASSERT_EQ(direct.attributes[a].name, item.map[a].first) << wire;
            Json typed;
            ASSERT_FALSE(parseJson(direct.attributes[a].typed, typed).has_value()) << direct.attributes[a].typed;
            AttrValue value;
            ASSERT_FALSE(wireToAttr(typed, value, 1).has_value());
            ASSERT_TRUE(attrEquals(value, item.map[a].second)) << direct.attributes[a].typed;
        }
    }
}

// Whitespace between tokens (boto3 writes ", " and ": ") does not change what
// is stored, and does not send the item to the general route.
TEST(TableDirectTest, WhitespaceBetweenTokensIsAccepted) {
    std::mt19937_64 rng(7);
    static const char* const kSpaces[] = {" ", "\n", "\t", "\r\n", "  "};
    int taken = 0;
    for (int i = 0; i < 4000; ++i) {
        AttrValue item = randomItem(rng);
        while (table_random::holdsASet(item)) {
            item = randomItem(rng);
        }
        const std::string wire = wireOf(item);
        std::string spaced;
        bool inString = false;
        for (size_t c = 0; c < wire.size(); ++c) {
            const char ch = wire[c];
            if (inString) {
                spaced.push_back(ch);
                if (ch == '\\') {
                    spaced.push_back(wire[++c]);
                } else if (ch == '"') {
                    inString = false;
                }
                continue;
            }
            // Between tokens only: a literal such as `true` is one token.
            const bool boundary = ch == '{' || ch == '}' || ch == '[' || ch == ']' || ch == ':' || ch == ',' || ch == '"';
            if (boundary && rng() % 3 == 0) {
                spaced.append(kSpaces[rng() % std::size(kSpaces)]);
            }
            spaced.push_back(ch);
            if (boundary && ch != '"' && rng() % 4 == 0) {
                spaced.append(kSpaces[rng() % std::size(kSpaces)]);
            }
            inString = ch == '"';
        }
        if (rng() % 2 == 0) {
            spaced.append(" \n");
        }
        const Direct direct = directRoute(spaced);
        ASSERT_TRUE(direct.decided) << spaced;
        ASSERT_EQ(direct.stored, generalRoute(wire).value()) << spaced;
        ++taken;
    }
    EXPECT_EQ(taken, 4000);
}

// Whatever is done to the text, the direct route either stores what the
// general route stores or steps aside.
TEST(TableDirectTest, MutatedItemsNeverStoreAnythingElse) {
    std::mt19937_64 rng(99);
    static const std::string_view kPieces[] = {
        "\"",       "\\",       "{",        "}",         "[",          "]",        ",",         ":",       " ",
        "\\u0041",  "\\/",      "\\n",      "\\u000a",   "\\u001F",    "\\u001f",  "\xC3",      "\xff",    "\x01",
        "\"S\"",    "\"N\"",    "\"B\"",    "\"M\"",     "\"L\"",      "\"SS\"",   "\"NS\"",    "\"BOOL\"", "\"NULL\"",
        "true",     "false",    "null",     "1",         "0",          "-",        "+",         ".",       "e5",
        "E-3",      "00",       "1.0",      "9999999999999999", "{\"S\":\"x\"}", "{\"N\":\"1.50\"}", "\"a\":",
        "\"pk\":{\"S\":\"again\"},", "{\"$b\":\"AA==\"}", "\"$b\":", "=", "A",
    };
    int decided = 0;
    for (int i = 0; i < 60000; ++i) {
        std::string wire = wireOf(randomItem(rng));
        const int edits = 1 + static_cast<int>(rng() % 3);
        for (int e = 0; e < edits && !wire.empty(); ++e) {
            const size_t at = rng() % wire.size();
            switch (rng() % 4) {
                case 0:
                    wire.erase(at, 1 + rng() % 3);
                    break;
                case 1:
                    wire.insert(at, kPieces[rng() % std::size(kPieces)]);
                    break;
                case 2:
                    wire[at] = static_cast<char>(rng());
                    break;
                default: {
                    // Repeat a slice of the text somewhere else (repeated members, nested copies).
                    const size_t len = 1 + rng() % 24;
                    const std::string slice = wire.substr(at, len);
                    wire.insert(rng() % wire.size(), slice);
                    break;
                }
            }
        }
        const Direct direct = directRoute(wire);
        if (direct.decided) {
            ++decided;
            const auto general = generalRoute(wire);
            ASSERT_TRUE(general.has_value()) << "accepted what the general route refuses: " << wire;
            ASSERT_EQ(direct.stored, *general) << wire;
        }
    }
    // The mutations are not all fatal: a good share of the texts stay items.
    EXPECT_GT(decided, 2000);
}

TEST(TableDirectTest, NumbersAreStoredAsTheGeneralRouteStoresThem) {
    static const char* const kNumbers[] = {
        "0",       "-0",      "0.0",     "1",        "-1",      "10",         "007",      "1.0",     "1.50",
        "21.5",    "-21.5",   "0.5",     "-0.5",     "0.05",    "0.000001",   "0.0000001", "1e3",    "1E3",
        "1e-7",    "1.5e2",   "+5",      ".5",       "5.",      "1e",         "abc",      "",        "0x10",
        "1 ",      " 1",      "1,5",     "123456789012345",     "1234567890123456",       "12345678901234567",
        "99999999999999999999",          "0.1234567890123456",  "1234567.12345678",       "123456789.1234567",
        "9007199254740993",   "1e125",   "1e126",    "1e-130",  "1e-131",     "1e400",
        "12345678901234567890123456789012345678",    "123456789012345678901234567890123456789",
        "0.000001234567890123456", "100000000000000000000", "1000000000000000000000", "-0.0", "--1", "1.2.3",
        "Infinity", "NaN", "1e+5", "1E+05", "0e0", "00.5", "-00", "1_000",
    };
    for (const char* number : kNumbers) {
        expectAgreement("{\"n\":{\"N\":\"" + std::string(number) + "\"}}");
        expectAgreement("{\"m\":{\"M\":{\"n\":{\"N\":\"" + std::string(number) + "\"}}},\"l\":{\"L\":[{\"N\":\"" +
                        std::string(number) + "\"}]}}");
    }
    // The everyday spellings are handled, not passed on.
    for (const char* number : {"0", "1", "21.5", "-0.25", "1765432100123", "0.001", "1.50", "1e3", "100000000000000000000"}) {
        const std::string wire = "{\"n\":{\"N\":\"" + std::string(number) + "\"}}";
        EXPECT_TRUE(directRoute(wire).decided) << wire;
    }
    // Random decimals of every length, both spellings of each.
    std::mt19937_64 rng(11);
    for (int i = 0; i < 40000; ++i) {
        std::string text;
        if (rng() % 2) {
            text.push_back('-');
        }
        const size_t whole = rng() % 20;
        for (size_t d = 0; d < whole; ++d) {
            text.push_back(static_cast<char>('0' + rng() % 10));
        }
        if (rng() % 2) {
            text.push_back('.');
            const size_t places = rng() % 22;
            for (size_t d = 0; d < places; ++d) {
                text.push_back(static_cast<char>('0' + (rng() % 4 == 0 ? 0 : rng() % 10)));
            }
        }
        if (rng() % 8 == 0) {
            text += "e" + std::to_string(static_cast<int>(rng() % 60) - 30);
        }
        expectAgreement("{\"n\":{\"N\":\"" + text + "\"}}");
    }
}

TEST(TableDirectTest, WhatTheDirectRouteIsNotSureOfItLeavesToTheGeneralRoute) {
    for (const char* wire : {
             R"({"pk":{"S":"a"},"pk":{"S":"b"}})",                      // a repeated name
             R"({"m":{"M":{"a":{"N":"1"},"a":{"N":"2"}}}})",            // repeated, nested
             R"({"p\"k":{"S":"a"}})",                                   // an escape in a top-level name
             "{\"pk\":{\"S\":\"\\u0041\"}}",  // an escape the writer would not emit
             R"({"pk":{"S":"a\/b"}})",                                  //
             R"({"pk":{"SS":["a"]}})",                                  // a set
             R"({"pk":{"X":"a"}})",                                     // not a type
             R"({"pk":{"S":"a","N":"1"}})",                             // two types
             R"({"pk":{}})",                                            // none
             R"({"pk":{"NULL":false}})",                                //
             R"({"pk":{"BOOL":"true"}})",                               //
             R"({"pk":{"N":1}})",                                       // a bare number
             R"({"pk":{"N":"abc"}})",                                   //
             R"({"pk":{"B":"not base64!"}})",                           //
             R"({"":{"S":"a"}})",                                       // an empty name
             R"({"pk":{"S":"a"}} x)",                                   // trailing text
             R"([{"pk":{"S":"a"}}])",                                   //
             "{\"pk\":{\"S\":\"\xff\"}}",                               // not UTF-8
             "{\"pk\":{\"S\":\"a\nb\"}}",                               // a raw control character
             "",
             "{",
         }) {
        EXPECT_FALSE(directRoute(wire).decided) << wire;
    }
    // Nesting at DynamoDB's limit is the general route's to refuse.
    std::string deep = R"({"N":"1"})";
    for (int i = 0; i < 40; ++i) {
        deep = "{\"L\":[" + deep + "]}";
    }
    expectAgreement("{\"a\":" + deep + "}");
    EXPECT_FALSE(directRoute("{\"a\":" + deep + "}").decided);
    std::string shallow = R"({"N":"1"})";
    for (int i = 0; i < 31; ++i) {
        shallow = "{\"M\":{\"k\":" + shallow + "}}";
    }
    expectAgreement("{\"a\":" + shallow + "}");
    EXPECT_TRUE(directRoute("{\"a\":" + shallow + "}").decided);
    expectAgreement("{\"a\":{\"M\":{\"k\":" + shallow + "}}}");
}

// A one-member nested map whose name looks like the binary marker is stored
// with one more '$' (and a binary is stored under the marker itself).
TEST(TableDirectTest, BinaryMarkersAreEscapedAsTheWriterEscapesThem) {
    for (const char* wire : {
             R"({"a":{"M":{"$b":{"S":"x"}}}})",
             R"({"a":{"M":{"$$b":{"S":"x"}}}})",
             R"({"a":{"M":{"$ss":{"L":[{"S":"x"}]}}}})",
             R"({"a":{"M":{"$$ns":{"S":"x"}}}})",
             R"({"a":{"M":{"$bs":{"S":"x"},"c":{"N":"1"}}}})",
             R"({"a":{"M":{"$b":{"S":"x"},"c":{"N":"1"}}}})",
             R"({"$b":{"S":"top level is never escaped"}})",
             R"({"a":{"B":"aGVsbG8="}})",
             R"({"a":{"B":"aGVsbG8"}})",
             R"({"a":{"M":{"$b":{"B":"AA=="}}}})",
             R"({"a":{"L":[{"M":{"$b":{"M":{"$b":{"S":"x"}}}}}]}})",
         }) {
        const Direct direct = directRoute(wire);
        ASSERT_TRUE(direct.decided) << wire;
        ASSERT_EQ(direct.stored, generalRoute(wire).value()) << wire;
    }
    EXPECT_EQ(directRoute(R"({"a":{"M":{"$b":{"S":"x"}}}})").stored, R"({"a":{"$$b":"x"}})");
    EXPECT_EQ(directRoute(R"({"a":{"B":"aGVsbG8"}})").stored, R"({"a":{"$b":"aGVsbG8="}})");
}

// Many names in one map: the repeat check must not mistake distinct names for
// repeats, nor miss a real one among them.
TEST(TableDirectTest, WideMapsAreCheckedForRepeatsExactly) {
    std::string wide = "{";
    for (int i = 0; i < 500; ++i) {
        wide += (i ? "," : "") + std::string("\"attr") + std::to_string(i) + "\":{\"N\":\"" + std::to_string(i) + "\"}";
    }
    const Direct direct = directRoute(wide + "}");
    ASSERT_TRUE(direct.decided);
    EXPECT_EQ(direct.stored, generalRoute(wide + "}").value());
    EXPECT_EQ(direct.attributes.size(), 500u);
    EXPECT_FALSE(directRoute(wide + ",\"attr137\":{\"N\":\"0\"}}").decided);
    EXPECT_FALSE(directRoute("{\"m\":{\"M\":" + wide + ",\"attr499\":{\"S\":\"x\"}}}}").decided);
}

namespace {

// The body with every lifted item put back, as the general route reads it.
std::string unlifted(const LiftedItems& lifted, std::string_view original) {
    Json rest;
    EXPECT_FALSE(parseJson(lifted.rest, rest).has_value()) << lifted.rest;
    Json whole;
    EXPECT_FALSE(parseJson(original, whole).has_value()) << original;
    // Walk both: where the rest has a number under "Item", the original has
    // the item, and the lifted text must be what the general route stores.
    size_t seen = 0;
    const auto walk = [&](auto&& self, const Json& a, const Json& b) -> void {
        if (const auto* object = a.get_if<JsonObject>()) {
            const auto* other = b.get_if<JsonObject>();
            ASSERT_TRUE(other && other->size() == object->size());
            for (const auto& [name, value] : *object) {
                const auto it = other->find(name);
                ASSERT_TRUE(it != other->end()) << name;
                if (name == "Item" && value.template get_if<double>()) {
                    const auto at = static_cast<size_t>(*value.template get_if<double>());
                    ASSERT_LT(at, lifted.items.size());
                    AttrValue item;
                    ASSERT_FALSE(wireToAttrMap(it->second, item).has_value());
                    std::string expected;
                    appendStoredItem(expected, item);
                    ASSERT_EQ(lifted.items[at].stored, expected);
                    ++seen;
                } else {
                    self(self, value, it->second);
                }
            }
        } else if (const auto* array = a.get_if<JsonArray>()) {
            const auto* other = b.get_if<JsonArray>();
            ASSERT_TRUE(other && other->size() == array->size());
            for (size_t i = 0; i < array->size(); ++i) {
                self(self, (*array)[i], (*other)[i]);
            }
        } else {
            ASSERT_EQ(writeJson(a), writeJson(b));
        }
    };
    walk(walk, rest, whole);
    EXPECT_EQ(seen, lifted.items.size());
    return lifted.rest;
}

std::string lift(std::string_view body, ItemPlacement placement, size_t expected) {
    LiftedItems lifted;
    EXPECT_TRUE(liftItems(body, placement, lifted)) << body;
    EXPECT_EQ(lifted.items.size(), expected) << body;
    return unlifted(lifted, body);
}

}  // namespace

TEST(TableDirectTest, ItemsAreLiftedOutOfTheRequestsThatCarryThem) {
    EXPECT_EQ(lift(R"({"TableName":"T", "Item" : {"pk":{"S":"a}"},"l":{"L":[]}} ,"ReturnValues":"NONE","n":12})",
                   ItemPlacement::PutItem, 1),
              R"({"TableName":"T", "Item" : 0 ,"ReturnValues":"NONE","n":12})");
    EXPECT_EQ(lift(R"({"RequestItems":{"A":[{"PutRequest":{"Item":{"pk":{"S":"1"}}}},{"DeleteRequest":{"Key":{"pk":{"S":"2"}}}}],)"
                   R"("B": [ {"PutRequest" : {"Item": {"pk":{"N":"3"}} } } ] }})",
                   ItemPlacement::BatchWriteItem, 2),
              R"({"RequestItems":{"A":[{"PutRequest":{"Item":0}},{"DeleteRequest":{"Key":{"pk":{"S":"2"}}}}],)"
              R"("B": [ {"PutRequest" : {"Item": 1 } } ] }})");
    EXPECT_EQ(lift(R"({"TransactItems":[{"Put":{"TableName":"A","Item":{"pk":{"S":"1"}}}},{"Update":{"TableName":"A",)"
                   R"("Key":{"pk":{"S":"2"}},"UpdateExpression":"SET a = :v"}},{"Put":{"Item":{"pk":{"S":"3"}}}}]})",
                   ItemPlacement::TransactWriteItems, 2),
              R"({"TransactItems":[{"Put":{"TableName":"A","Item":0}},{"Update":{"TableName":"A",)"
              R"("Key":{"pk":{"S":"2"}},"UpdateExpression":"SET a = :v"}},{"Put":{"Item":1}}]})");
    // An item the direct writer is not sure of stays; its neighbours go.
    EXPECT_EQ(lift(R"({"TransactItems":[{"Put":{"Item":{"pk":{"S":"a\/b"}}}},{"Put":{"Item":{"pk":{"S":"3"}}}}]})",
                   ItemPlacement::TransactWriteItems, 1),
              R"({"TransactItems":[{"Put":{"Item":{"pk":{"S":"a\/b"}}}},{"Put":{"Item":0}}]})");

    // Nothing to lift, or a body that is the parser's business: in particular
    // any body where an Item is already a number, which would be taken for ours.
    using P = ItemPlacement;
    for (const auto& [placement, body] : std::vector<std::pair<P, std::string>>{
             {P::PutItem, ""},
             {P::PutItem, "[]"},
             {P::PutItem, "{"},
             {P::PutItem, "{}"},
             {P::PutItem, R"({"Item":0})"},
             {P::PutItem, R"({"Item":null})"},
             {P::PutItem, R"({"Item":{"pk":{"S":"a"}}}x)"},
             {P::PutItem, R"({"Item":{"pk":{"S":"a"}},"Item":{"pk":{"S":"b"}}})"},
             {P::PutItem, R"({"Item":{"pk":{"S":"a"}},})"},
             {P::PutItem, R"({"Item":{"pk":{"S":"a"}},"Item":0})"},
             {P::PutItem, R"({"Item":{"pk":{"S":"a"}},"b":})"},
             {P::PutItem, R"({"Item":{"pk":{"S":"a"}})"},
             {P::BatchWriteItem, R"({"RequestItems":{"A":[{"PutRequest":{"Item":{"pk":{"S":"1"}}}},{"PutRequest":{"Item":0}}]}})"},
             {P::BatchWriteItem, R"({"RequestItems":{"A":[{"DeleteRequest":{"Key":{"pk":{"S":"2"}}}}]}})"},
             {P::BatchWriteItem, R"({"RequestItems":{"A":{}}})"},
             {P::BatchWriteItem, R"({"RequestItems":[]})"},
             {P::TransactWriteItems, R"({"TransactItems":[{"Put":{"Item":{"pk":{"S":"1"}}}},{"Put":{"Item":1}}]})"},
             {P::TransactWriteItems, R"({"TransactItems":[]})"},
             {P::TransactWriteItems, R"({"TransactItems":[{"Put":{"Item":{"pk":{"S":"1"}}}},]})"},
         }) {
        LiftedItems lifted;
        EXPECT_FALSE(liftItems(body, placement, lifted)) << body;
    }
}

TEST(TableDirectTest, RandomBatchesAreLiftedAsTheGeneralRouteReadsThem) {
    std::mt19937_64 rng(2025);
    for (int i = 0; i < 3000; ++i) {
        std::string batch = "{\"RequestItems\":{\"T\":[";
        std::string transaction = "{\"TransactItems\":[";
        const size_t n = 1 + rng() % 6;
        for (size_t k = 0; k < n; ++k) {
            AttrValue value = randomItem(rng);
            while (table_random::holdsASet(value)) {
                value = randomItem(rng);
            }
            const std::string item = wireOf(value);
            batch += (k ? "," : "") + ("{\"PutRequest\":{\"Item\":" + item + "}}");
            transaction += (k ? "," : "") + ("{\"Put\":{\"Item\":" + item + ",\"TableName\":\"T\"}}");
        }
        (void)lift(batch + "]}}", ItemPlacement::BatchWriteItem, n);
        (void)lift(transaction + "]}", ItemPlacement::TransactWriteItems, n);
        if (HasFatalFailure()) {
            return;
        }
    }
}

// appendJsNumber's shortcuts for whole numbers and short decimals write what
// the shortest-digits writer writes.
TEST(TableDirectTest, ShortNumbersAreWrittenAsTheGeneralWriterWritesThem) {
    const auto check = [](double value) {
        std::string fast;
        std::string general;
        appendJsNumber(fast, value);
        appendJsNumberGeneral(general, value);
        ASSERT_EQ(fast, general) << std::hexfloat << value;
    };
    for (double value : {0.0,   -0.0,  1.0,    -1.0,  0.5,    0.1,     0.2,       0.3,     0.1 + 0.2, 21.5,
                         0.001, 0.0001, 0.00001, 1e-6, 1e-7,  1e15,    1e15 - 1,  1e15 + 2, 1e21,    1e22,
                         9007199254740991.0, 9007199254740992.0, 9007199254740994.0, 123456789012345.6,
                         99999999999999.9,   999999999999.999,   0.1234,  1234.5678, 4.35,   2.675,  1.005,
                         1.7976931348623157e308, 5e-324, 2.2250738585072014e-308, 0.30000000000000004,
                         std::nan(""), HUGE_VAL, -HUGE_VAL, 100.0, 1e20, 123456789012345678.0}) {
        check(value);
        check(-value);
    }
    std::mt19937_64 rng(3);
    for (int i = 0; i < 300000; ++i) {
        // Whole numbers of every size.
        const int bits = 1 + static_cast<int>(rng() % 62);
        check(static_cast<double>(rng() >> (64 - bits)));
        // Decimals with one to six places, built as a client would.
        const uint64_t digits = rng() % 1000000000000ULL;
        const int places = 1 + static_cast<int>(rng() % 6);
        check(static_cast<double>(digits) / std::pow(10.0, places));
        check(std::stod(std::to_string(digits % 100000) + "." + std::to_string(rng() % 1000)));
        // Arbitrary doubles, including ones just off a short decimal.
        double any;
        const uint64_t raw = rng();
        std::memcpy(&any, &raw, sizeof(any));
        check(any);
        check(std::nextafter(static_cast<double>(digits) / 100.0, 1e300));
        check(std::nextafter(static_cast<double>(digits) / 1000.0, -1e300));
    }
}

// The stored reader's shortcut for plain decimals reads the double that the
// general number reader reads.
TEST(TableDirectTest, StoredNumbersAreReadAsTheGeneralReaderReadsThem) {
    std::mt19937_64 rng(17);
    for (int i = 0; i < 200000; ++i) {
        double value = 0;
        switch (rng() % 4) {
            case 0:
                value = static_cast<double>(rng() % 1000000000000000ULL);
                break;
            case 1:
                value = static_cast<double>(rng() % 100000000000ULL) / std::pow(10.0, 1 + static_cast<int>(rng() % 9));
                break;
            case 2: {
                const uint64_t raw = rng();
                std::memcpy(&value, &raw, sizeof(value));
                if (!std::isfinite(value)) {
                    value = 1;
                }
                break;
            }
            default:
                value = std::ldexp(static_cast<double>(rng() % 9007199254740992ULL), static_cast<int>(rng() % 80) - 40);
                break;
        }
        if (rng() % 2) {
            value = -value;
        }
        AttrValue item = AttrValue::ofMap();
        item.set("n", AttrValue::ofNumber(value));
        std::string text;
        appendStoredItem(text, item);
        AttrValue back;
        ASSERT_TRUE(parseStoredItem(text, back)) << text;
        const double read = back.find("n")->number;
        ASSERT_EQ(std::signbit(read) && read != 0, std::signbit(value) && value != 0) << text;
        ASSERT_EQ(read, value == 0 ? 0.0 : value) << text;
    }
}

// Whole numbers take a shortcut in decimalAdd; it must give what the decimal
// route gives, which a fraction too small to survive the sum exposes.
TEST(TableDirectTest, WholeNumbersAddAsDecimalsDo) {
    std::mt19937_64 rng(8);
    for (int i = 0; i < 200000; ++i) {
        const int bits = 1 + static_cast<int>(rng() % 51);
        auto a = static_cast<int64_t>(rng() >> (64 - bits));
        auto b = static_cast<int64_t>(rng() >> (64 - bits));
        a = rng() % 2 ? -a : a;
        b = rng() % 2 ? -b : b;
        const bool subtract = rng() % 2 == 0;
        const auto sum = decimalAdd(static_cast<double>(a), static_cast<double>(b), subtract);
        ASSERT_TRUE(sum.has_value());
        ASSERT_EQ(*sum, static_cast<double>(subtract ? a - b : a + b)) << a << " " << b;
        ASSERT_FALSE(std::signbit(*sum) && *sum == 0);
    }
    EXPECT_EQ(decimalAdd(0.1, 0.2, false), 0.3);
    EXPECT_EQ(decimalAdd(1, 0.1, true), 0.9);
}
