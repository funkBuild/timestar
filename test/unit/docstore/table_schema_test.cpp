// The table store's physical key layout and its table declarations. Both are
// on-disk format: the bytes asserted here must not change without a migration.

#include "../../../lib/docstore/table_schema.hpp"

#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <random>

using namespace timestar::docstore;
using namespace timestar::docstore::table;
using docstore_test::parse;

namespace {

std::string hex(std::string_view bytes) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string out;
    for (unsigned char c : bytes) {
        out.push_back(kDigits[c >> 4]);
        out.push_back(kDigits[c & 15]);
    }
    return out;
}

AttrValue item(std::string_view wire) {
    AttrValue out;
    const auto err = wireToAttrMap(parse(wire), out);
    EXPECT_FALSE(err.has_value()) << wire;
    return out;
}

std::string wire(const AttrValue& map) {
    std::string out;
    appendWireMap(out, map);
    return out;
}

TableSchema sampleSchema() {
    TableSchema s;
    s.id = 0x0102;
    s.ns = "prod";
    s.name = "Orders";
    s.hash = {"customer", KeyType::String};
    s.hasRange = true;
    s.range = {"placed", KeyType::Number};
    s.ttlAttribute = "expires";
    s.createdMs = 1765432100123;
    IndexDef byStatus;
    byStatus.id = 1;
    byStatus.name = "by-status";
    byStatus.hash = {"status", KeyType::String};
    byStatus.hasRange = true;
    byStatus.range = {"total", KeyType::Number};
    IndexDef byEmail;
    byEmail.id = 2;
    byEmail.name = "by-email";
    byEmail.hash = {"email", KeyType::String};
    byEmail.ready = false;
    s.indexes = {byStatus, byEmail};
    s.nextIndexId = 3;
    return s;
}

}  // namespace

TEST(TableSchemaTest, DeclarationsRoundTrip) {
    const TableSchema schema = sampleSchema();
    const auto decoded = TableSchema::decode(schema.encode());
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->encode(), schema.encode());
    EXPECT_EQ(decoded->id, 0x0102u);
    EXPECT_EQ(decoded->name, "Orders");
    EXPECT_EQ(decoded->range.type, KeyType::Number);
    EXPECT_EQ(decoded->ttlAttribute, "expires");
    EXPECT_EQ(decoded->createdMs, 1765432100123);
    ASSERT_EQ(decoded->indexes.size(), 2u);
    EXPECT_TRUE(decoded->indexes[0].ready);
    EXPECT_FALSE(decoded->indexes[1].ready);
    EXPECT_EQ(decoded->findIndex("by-email")->id, 2);
    EXPECT_EQ(decoded->findIndex("nope"), nullptr);
    EXPECT_NE(schema.encode().front(), '\0');  // never the LSM's tombstone byte

    // Anything truncated or extended is refused rather than half-read.
    const std::string bytes = schema.encode();
    for (size_t cut = 0; cut < bytes.size(); ++cut) {
        EXPECT_FALSE(TableSchema::decode(std::string_view(bytes).substr(0, cut)).has_value()) << cut;
    }
    EXPECT_FALSE(TableSchema::decode(bytes + "x").has_value());
}

TEST(TableSchemaTest, TableNames) {
    EXPECT_TRUE(validTableName("abc"));
    EXPECT_TRUE(validTableName("production_Device.Shadow-2"));
    EXPECT_FALSE(validTableName("ab"));
    EXPECT_FALSE(validTableName(""));
    EXPECT_FALSE(validTableName("has space"));
    EXPECT_FALSE(validTableName("slash/y"));
    EXPECT_FALSE(validTableName(std::string(256, 'a')));
    EXPECT_TRUE(validTableName(std::string(255, 'a')));
}

// The layout itself, byte for byte.
TEST(TableSchemaTest, KeyLayoutIsPinned) {
    const TableSchema schema = sampleSchema();
    const AttrValue order =
        item(R"({"customer":{"S":"c1"},"placed":{"N":"2"},"status":{"S":"open"},"total":{"N":"-1.5"}})");
    const auto key = itemKeyFrom(schema, order, false);
    ASSERT_TRUE(key.has_value()) << key.error();

    char vs[2] = {static_cast<char>(key->vshard >> 8), static_cast<char>(key->vshard & 0xFF)};
    const std::string vshardHex = hex(std::string_view(vs, 2));
    EXPECT_EQ(key->vshard, vshardOf("prod", "c1"));  // where the document store would put partition "c1"
    //            tag  table id   vshard      "c1" + terminator   2.0 as a sortable double
    EXPECT_EQ(hex(key->partition),
              "20"
              "00000102" +
                  vshardHex +
                  "6331"
                  "0000");
    EXPECT_EQ(hex(key->key),
              "20"
              "00000102" +
                  vshardHex +
                  "6331"
                  "0000"
                  "c000000000000000");

    const auto entry = indexEntryKey(schema, schema.indexes[0], order, key->key);
    ASSERT_TRUE(entry.has_value());
    //         tag  table id  index "open"+term   -1.5 (bits flipped)   then the item key from the vshard on
    EXPECT_EQ(hex(*entry),
              "21"
              "00000102"
              "01"
              "6f70656e"
              "0000"
              "4007ffffffffffff" +
                  vshardHex +
                  "6331"
                  "0000"
                  "c000000000000000");
    EXPECT_EQ(indexEntryValue(key->key), std::string(vs, 2));

    EXPECT_EQ(hex(schemaKey("prod", "Orders")),
              "f0"
              "70726f64"
              "00"
              "4f7264657273");
    EXPECT_EQ(hex(intentKey(0x0102030405060708ull)),
              "f2"
              "0102030405060708");
    EXPECT_EQ(hex(dropKey(0x0102)),
              "f3"
              "00000102");
    EXPECT_EQ(hex(metaKey("nextTableId")),
              "f1"
              "6e6578745461626c654964");
    EXPECT_EQ(hex(tableItemPrefix(7)), "2000000007");
    EXPECT_EQ(hex(indexPrefix(7, 9)), "210000000709");
}

TEST(TableSchemaTest, ItemKeysAreValidatedLikeDynamoDb) {
    const TableSchema schema = sampleSchema();
    auto error = [&](std::string_view wireMap, bool exact) {
        const auto key = itemKeyFrom(schema, item(wireMap), exact);
        return key ? std::string() : key.error();
    };
    EXPECT_EQ(error(R"({"customer":{"S":"c"},"placed":{"N":"1"}})", true), "");
    EXPECT_EQ(error(R"({"customer":{"S":"c"},"placed":{"N":"1"},"more":{"N":"1"}})", false), "");

    static const std::string kMismatch = "The provided key element does not match the schema";
    EXPECT_EQ(error(R"({"customer":{"S":"c"}})", true), kMismatch);
    EXPECT_EQ(error(R"({"customer":{"S":"c"},"placed":{"N":"1"},"more":{"N":"1"}})", true), kMismatch);
    EXPECT_EQ(error(R"({"customer":{"N":"1"},"placed":{"N":"1"}})", true), kMismatch);
    EXPECT_EQ(error(R"({"customer":{"S":"c"},"placed":{"S":"1"}})", true), kMismatch);

    EXPECT_NE(error(R"({"placed":{"N":"1"}})", false).find("Missing the key customer in the item"), std::string::npos);
    EXPECT_NE(error(R"({"customer":{"S":"c"}})", false).find("Missing the key placed in the item"), std::string::npos);
    EXPECT_NE(error(R"({"customer":{"N":"1"},"placed":{"N":"1"}})", false)
                  .find("Type mismatch for key customer expected: S actual: N"),
              std::string::npos);
    EXPECT_NE(error(R"({"customer":{"S":""},"placed":{"N":"1"}})", false).find("empty string value. Key: customer"),
              std::string::npos);
    const std::string longKey(kMaxHashKeyBytes + 1, 'x');
    EXPECT_NE(error(R"({"customer":{"S":")" + longKey + R"("},"placed":{"N":"1"}})", false).find("Size of hashkey"),
              std::string::npos);

    // Index key attributes must have the declared type when present.
    EXPECT_FALSE(validateIndexKeys(schema, item(R"({"status":{"S":"open"},"total":{"N":"1"}})")).has_value());
    EXPECT_FALSE(validateIndexKeys(schema, item(R"({"other":{"S":"x"}})")).has_value());
    EXPECT_NE(validateIndexKeys(schema, item(R"({"status":{"N":"1"}})"))
                  ->find("Type mismatch for Index Key status Expected: S Actual: N IndexName: by-status"),
              std::string::npos);
    EXPECT_NE(validateIndexKeys(schema, item(R"({"email":{"S":""}})"))->find("IndexName: by-email, IndexKey: email"),
              std::string::npos);
}

// Keys sort as (partition, range value) does, and every key decodes back to
// the attributes it was built from.
TEST(TableSchemaTest, KeysSortAndDecode) {
    std::mt19937_64 rng(404);
    for (const bool numericRange : {true, false}) {
        TableSchema schema = sampleSchema();
        schema.range.type = numericRange ? KeyType::Number : KeyType::String;
        struct Row {
            std::string customer;
            double placedNumber;
            std::string placedString;
            std::string key;
        };
        std::vector<Row> rows;
        for (int i = 0; i < 300; ++i) {
            Row row;
            row.customer = "c";  // one partition, so the vshard is the same throughout
            row.placedNumber = static_cast<double>(static_cast<int64_t>(rng() % 2001) - 1000) / 8.0;
            row.placedString = std::string(1 + rng() % 4, 'a');
            for (auto& c : row.placedString) {
                c = static_cast<char>(rng() % 3 == 0 ? 0 : 'a' + rng() % 3);
            }
            AttrValue attrs = AttrValue::ofMap();
            attrs.set("customer", AttrValue::ofString(row.customer));
            attrs.set("placed",
                      numericRange ? AttrValue::ofNumber(row.placedNumber) : AttrValue::ofString(row.placedString));
            const auto key = itemKeyFrom(schema, attrs, true);
            ASSERT_TRUE(key.has_value()) << key.error();
            row.key = key->key;
            ASSERT_TRUE(row.key.starts_with(key->partition));

            AttrValue decoded = AttrValue::ofMap();
            ASSERT_TRUE(decodeItemOrderKey(schema, std::string_view(row.key).substr(kItemOrderOffset), decoded));
            ASSERT_TRUE(attrEquals(decoded, attrs)) << wire(decoded) << " vs " << wire(attrs);
            rows.push_back(std::move(row));
        }
        for (const auto& a : rows) {
            for (const auto& b : rows) {
                const bool less = numericRange ? a.placedNumber < b.placedNumber : a.placedString < b.placedString;
                ASSERT_EQ(less, a.key < b.key);
            }
        }
    }
}

TEST(TableSchemaTest, IndexEntriesPointBackAtTheirItem) {
    const TableSchema schema = sampleSchema();
    const IndexDef& byStatus = schema.indexes[0];
    const AttrValue order = item(
        R"({"customer":{"S":"c\u0000x"},"placed":{"N":"7"},"status":{"S":"op\u0000en"},"total":{"N":"12.5"},"email":{"S":"a@b"}})");
    const auto key = itemKeyFrom(schema, order, false);
    ASSERT_TRUE(key.has_value());

    const auto entry = indexEntryKey(schema, byStatus, order, key->key);
    ASSERT_TRUE(entry.has_value());
    std::string back;
    ASSERT_TRUE(itemKeyOfIndexEntry(schema, byStatus, *entry, back));
    EXPECT_EQ(back, key->key);

    AttrValue decoded = AttrValue::ofMap();
    ASSERT_TRUE(decodeIndexOrderKey(schema, byStatus, std::string_view(*entry).substr(kIndexOrderOffset), decoded));
    EXPECT_EQ(wire(decoded),
              R"({"status":{"S":"op\u0000en"},"total":{"N":"12.5"},"customer":{"S":"c\u0000x"},"placed":{"N":"7"}})");

    // An index with no range key.
    const auto byEmail = indexEntryKey(schema, schema.indexes[1], order, key->key);
    ASSERT_TRUE(byEmail.has_value());
    ASSERT_TRUE(itemKeyOfIndexEntry(schema, schema.indexes[1], *byEmail, back));
    EXPECT_EQ(back, key->key);

    // Sparse: an item without the index's attributes, or with one of another
    // type, has no entry.
    EXPECT_FALSE(indexEntryKey(schema, byStatus, item(R"({"status":{"S":"open"}})"), key->key).has_value());
    EXPECT_FALSE(indexEntryKey(schema, byStatus, item(R"({"total":{"N":"1"}})"), key->key).has_value());
    EXPECT_FALSE(
        indexEntryKey(schema, byStatus, item(R"({"status":{"N":"1"},"total":{"N":"1"}})"), key->key).has_value());

    // Entries of one index value sort by the index's range key.
    auto entryFor = [&](double total) {
        AttrValue o = order;
        o.set("total", AttrValue::ofNumber(total));
        return *indexEntryKey(schema, byStatus, o, key->key);
    };
    EXPECT_LT(entryFor(-3), entryFor(-1));
    EXPECT_LT(entryFor(-1), entryFor(0));
    EXPECT_LT(entryFor(0), entryFor(2.5));
    EXPECT_LT(entryFor(2.5), entryFor(1e9));

    EXPECT_FALSE(itemKeyOfIndexEntry(schema, byStatus, "\x21short", back));
}

TEST(TableSchemaTest, ReRoutingKnowsWhereEachKindOfEntryGoes) {
    const TableSchema schema = sampleSchema();
    const AttrValue order =
        item(R"({"customer":{"S":"c1"},"placed":{"N":"2"},"status":{"S":"open"},"total":{"N":"1"}})");
    const auto key = itemKeyFrom(schema, order, false);
    ASSERT_TRUE(key.has_value());
    const auto entry = indexEntryKey(schema, schema.indexes[0], order, key->key);
    ASSERT_TRUE(entry.has_value());

    std::vector<unsigned> targets;
    for (unsigned shards : {1u, 2u, 3u, 8u}) {
        const unsigned owner = ownerShardOfVShard(key->vshard, shards);
        // An item and its index entries travel together.
        ASSERT_TRUE(rerouteTableEntry(key->key, "value", 5, shards, targets));
        EXPECT_EQ(targets, std::vector<unsigned>{owner});
        ASSERT_TRUE(rerouteTableEntry(*entry, indexEntryValue(key->key), 5, shards, targets));
        EXPECT_EQ(targets, std::vector<unsigned>{owner});

        // Declarations: shard 0 is the authority and every shard gets a copy.
        std::vector<unsigned> all(shards);
        for (unsigned s = 0; s < shards; ++s) {
            all[s] = s;
        }
        ASSERT_TRUE(rerouteTableEntry(schemaKey("prod", "Orders"), schema.encode(), 0, shards, targets));
        EXPECT_EQ(targets, all);
        ASSERT_TRUE(rerouteTableEntry(schemaKey("prod", "Orders"), schema.encode(), 1, shards, targets));
        EXPECT_TRUE(targets.empty());
        ASSERT_TRUE(rerouteTableEntry(metaKey("nextTableId"), "n", 0, shards, targets));
        EXPECT_EQ(targets, std::vector<unsigned>{0});
        ASSERT_TRUE(rerouteTableEntry(metaKey("nextTableId"), "n", 3, shards, targets));
        EXPECT_TRUE(targets.empty());
        // A pending purge must reach wherever the table's data may now be.
        ASSERT_TRUE(rerouteTableEntry(dropKey(9), "d", 2, shards, targets));
        EXPECT_EQ(targets, all);
        // An intent is replayed by virtual shard from wherever it is found.
        ASSERT_TRUE(rerouteTableEntry(intentKey(1), "i", 2, shards, targets));
        EXPECT_EQ(targets, std::vector<unsigned>{0});
    }

    // Document-store keys are not the table store's to route.
    EXPECT_FALSE(rerouteTableEntry(partitionPrefix("prod", "c1"), "", 0, 2, targets));
    EXPECT_FALSE(rerouteTableEntry(catalogueKey(partitionPrefix("prod", "c1")), "", 0, 2, targets));
    EXPECT_FALSE(rerouteTableEntry("", "", 0, 2, targets));
}
