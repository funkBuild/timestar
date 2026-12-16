// Key layout, routing and the value envelope are on-disk format. These tests
// pin them with fixed vectors: a change that breaks one changes what existing
// data means.

#include "../../../lib/docstore/docstore_keys.hpp"

#include <gtest/gtest.h>

#include <string>
#include <vector>

using namespace timestar::docstore;

TEST(DocStoreKeysTest, VShardIsPinned) {
    // XXH3_64(partition, seed = XXH3_64(ns)) & 4095, computed once with the
    // reference xxHash and frozen. If these change, every stored key is in the
    // wrong place.
    EXPECT_EQ(vshardOf("p", "c"), 2110);
    EXPECT_EQ(vshardOf("project-1", "valves"), 568);
    EXPECT_EQ(vshardOf("production", "0a1b2c3d-device"), 2846);
    EXPECT_EQ(vshardOf("ns", "notifications_new_42"), 3186);
    EXPECT_EQ(vshardOf("", ""), 2035);
    EXPECT_EQ(vshardOf("ns", "part"), 605);
}

TEST(DocStoreKeysTest, TheNamespaceAndPartitionAreHashedAsAPair) {
    // Moving a byte across the boundary, or swapping the two, changes the hash.
    EXPECT_NE(vshardOf("ab", "c"), vshardOf("a", "bc"));
    EXPECT_NE(vshardOf("a", "b"), vshardOf("b", "a"));
}

TEST(DocStoreKeysTest, VShardsSpreadEvenly) {
    std::vector<int> perShard(8, 0);
    for (int i = 0; i < 80000; ++i) {
        perShard[ownerShardOfVShard(vshardOf("project", "collection-" + std::to_string(i)), 8)]++;
    }
    for (int n : perShard) {
        EXPECT_GT(n, 9000);
        EXPECT_LT(n, 11000);
    }
}

TEST(DocStoreKeysTest, TableIsNotPartOfRouting) {
    // One device's rows in different tables share a partition, hence a shard.
    const auto a = itemKey(partitionPrefix("prod", "device-1"), "DeviceShadow", "default");
    const auto b = itemKey(partitionPrefix("prod", "device-1"), "ShadowSyncState", "");
    EXPECT_EQ(vshardOfKey(a), vshardOfKey(b));
}

TEST(DocStoreKeysTest, ItemKeyLayout) {
    const auto prefix = partitionPrefix("ns", "part");
    const uint16_t v = vshardOf("ns", "part");
    std::string expected;
    expected.push_back(static_cast<char>(v >> 8));
    expected.push_back(static_cast<char>(v & 0xFF));
    expected.append("ns");
    expected.push_back('\0');
    expected.append("part");
    expected.push_back('\0');
    EXPECT_EQ(prefix, expected);

    expected.push_back(0x01);
    expected.append("table");
    expected.push_back('\0');
    EXPECT_EQ(tablePrefix(prefix, "table"), expected);
    expected.append("sort/key");
    EXPECT_EQ(itemKey(prefix, "table", "sort/key"), expected);
}

TEST(DocStoreKeysTest, ItemKeyRoundTrip) {
    const std::string sortKey("with\0nul and / slash", 20);
    const auto key = itemKey(partitionPrefix("ns", "part"), "table", sortKey);
    auto decoded = decodeItemKey(key);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->vshard, vshardOf("ns", "part"));
    EXPECT_EQ(decoded->ns, "ns");
    EXPECT_EQ(decoded->partition, "part");
    EXPECT_EQ(decoded->table, "table");
    EXPECT_EQ(decoded->sortKey, sortKey);

    // A document collection: empty table. The decoded views point into the key,
    // so the key has to outlive them.
    const auto docKey = itemKey(partitionPrefix("ns", "coll"), "", "doc-1");
    auto doc = decodeItemKey(docKey);
    ASSERT_TRUE(doc.has_value());
    EXPECT_EQ(doc->table, "");
    EXPECT_EQ(doc->sortKey, "doc-1");
}

TEST(DocStoreKeysTest, NonItemKeysDoNotDecodeAsItems) {
    const auto prefix = partitionPrefix("ns", "part");
    EXPECT_FALSE(decodeItemKey(indexPrefix(prefix, 1) + "x").has_value());
    EXPECT_FALSE(decodeItemKey(catalogueKey(prefix)).has_value());
    EXPECT_FALSE(decodeItemKey("x").has_value());
}

TEST(DocStoreKeysTest, ItemsSortBySortKeyWithinATable) {
    const auto prefix = partitionPrefix("ns", "part");
    EXPECT_LT(itemKey(prefix, "t", ""), itemKey(prefix, "t", "a"));
    EXPECT_LT(itemKey(prefix, "t", "a"), itemKey(prefix, "t", "aa"));
    EXPECT_LT(itemKey(prefix, "t", "aa"), itemKey(prefix, "t", "b"));
    // Every item of the table sits inside [tablePrefix, prefixEnd(tablePrefix)).
    const auto tp = tablePrefix(prefix, "t");
    EXPECT_GE(itemKey(prefix, "t", ""), tp);
    EXPECT_LT(itemKey(prefix, "t", std::string(64, '\xff')), prefixEnd(tp));
    // ...and a table whose name extends this one's does not.
    EXPECT_GE(itemKey(prefix, "t2", ""), prefixEnd(tp));
}

TEST(DocStoreKeysTest, PartitionOwnsOneContiguousRange) {
    const auto prefix = partitionPrefix("ns", "part");
    const auto end = prefixEnd(prefix);
    for (const auto& key : {itemKey(prefix, "", "id"), itemKey(prefix, "table", "sk"), indexPrefix(prefix, 7) + "v"}) {
        EXPECT_GE(key, prefix);
        EXPECT_LT(key, end);
    }
    // A partition whose name merely starts with this one's is outside it.
    EXPECT_FALSE(partitionPrefix("ns", "part2").starts_with(prefix));
}

TEST(DocStoreKeysTest, CatalogueKeysCarryTheirVShard) {
    const auto prefix = partitionPrefix("ns", "part");
    const auto key = catalogueKey(prefix);
    EXPECT_TRUE(key.starts_with(catalogueScanPrefix()));
    EXPECT_EQ(vshardOfKey(key), vshardOf("ns", "part"));
    EXPECT_EQ(vshardOfKey(itemKey(prefix, "t", "s")), vshardOf("ns", "part"));
    // The catalogue sorts after every vshard range.
    EXPECT_GT(key, itemKey(prefix, "t", "s"));
    EXPECT_FALSE(vshardOfKey("x").has_value());
}

TEST(DocStoreKeysTest, PrefixEnd) {
    EXPECT_EQ(prefixEnd("abc"), "abd");
    EXPECT_EQ(prefixEnd(std::string("a\xff", 2)), "b");
    EXPECT_EQ(prefixEnd(std::string("\xff\xff", 2)), "");
    EXPECT_EQ(prefixEnd(""), "");
}

TEST(DocStoreKeysTest, NameValidation) {
    EXPECT_TRUE(validName("ns"));
    EXPECT_FALSE(validName(""));
    EXPECT_TRUE(validName("", true));
    EXPECT_FALSE(validName(std::string("a\0b", 3)));
    EXPECT_TRUE(validName(std::string(kMaxNameBytes, 'x')));
    EXPECT_FALSE(validName(std::string(kMaxNameBytes + 1, 'x')));
    EXPECT_TRUE(validSortKey(""));
    EXPECT_TRUE(validSortKey(std::string(kMaxSortKeyBytes, 'x')));
    EXPECT_FALSE(validSortKey(std::string(kMaxSortKeyBytes + 1, 'x')));
}

TEST(DocStoreKeysTest, ValueEnvelopeRoundTrip) {
    for (uint64_t rev : {uint64_t{0}, uint64_t{1}, uint64_t{127}, uint64_t{128}, uint64_t{300}, uint64_t{1} << 40,
                         ~uint64_t{0}}) {
        for (auto format : {ValueFormat::JsonDoc, ValueFormat::Opaque}) {
            const std::string payload("pay\0load", 8);
            const auto stored = encodeValue(format, rev, payload);
            auto view = decodeValue(stored);
            ASSERT_TRUE(view.has_value());
            EXPECT_EQ(view->format, format);
            EXPECT_EQ(view->rev, rev);
            EXPECT_EQ(view->payload, payload);
        }
    }
}

TEST(DocStoreKeysTest, ValueEnvelopeLayoutIsPinned) {
    EXPECT_EQ(encodeValue(ValueFormat::JsonDoc, 1, "{}"), std::string("\x01\x01{}", 4));
    EXPECT_EQ(encodeValue(ValueFormat::Opaque, 300, "x"), std::string("\x02\xac\x02x", 4));
}

TEST(DocStoreKeysTest, EnvelopeIsNeverTheTombstoneSentinel) {
    // The LSM reserves a value of exactly one NUL byte.
    const auto empty = encodeValue(ValueFormat::Opaque, 0, "");
    EXPECT_GE(empty.size(), 2u);
    EXPECT_NE(empty[0], '\0');
}

TEST(DocStoreKeysTest, MalformedEnvelopesAreRejected) {
    EXPECT_FALSE(decodeValue("").has_value());
    EXPECT_FALSE(decodeValue("\x01").has_value());
    EXPECT_FALSE(decodeValue(std::string("\x09\x01x", 3)).has_value());                  // unknown format
    EXPECT_FALSE(decodeValue(std::string("\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff", 12)).has_value());
}
