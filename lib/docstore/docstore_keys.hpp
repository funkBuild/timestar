#pragma once

// Physical key layout of the document store. This is on-disk format: the hash,
// the byte layout and the value envelope are pinned by docstore_keys_test.cpp.
//
//   vshard(u16 BE) | ns \0 | partition \0 | kind(u8) | ...
//     kind 0x01 | table \0 | sortKey          -> item (value envelope below)
//     kind 0x03 | indexId(u8) | value | id    -> ""   (secondary index entry)
//
//   0xFF 0xFF | vshard(u16 BE) | ns \0 | partition \0   -> index catalogue entry
//
// Everything a partition owns is one contiguous key range, and so is a
// virtual shard, which is what lets a shard-count change (or, later, a move to
// another server) relocate data by range without rehashing each key. The
// catalogue lives outside the vshard ranges so that startup can load every
// index definition with one short scan; it carries the vshard inside the key
// so a re-route can still place it.
//
// A document collection is a partition whose table is the empty string and
// whose sort key is the document id.

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace timestar::docstore {

inline constexpr uint16_t kVShardCount = 4096;
inline constexpr uint16_t kCatalogueMarker = 0xFFFF;

inline constexpr char kKindItem = 0x01;
inline constexpr char kKindIndex = 0x03;

// Limits on the client-supplied address components.
inline constexpr size_t kMaxNameBytes = 512;      // ns, partition, table
inline constexpr size_t kMaxSortKeyBytes = 1024;  // DynamoDB's range-key limit, which iot-core ids already obey

// Virtual shard of a partition:  XXH3_64(partition, seed = XXH3_64(ns)) & 4095.
// The table name is deliberately not hashed, so one partition's rows in
// different tables land on the same shard.
uint16_t vshardOf(std::string_view ns, std::string_view partition);

// The Seastar shard that owns a partition. The single definition of routing.
unsigned ownerShard(std::string_view ns, std::string_view partition);
unsigned ownerShardOfVShard(uint16_t vshard, unsigned shardCount);

// ns / partition / table: at most kMaxNameBytes, no NUL. ns and partition must
// be non-empty; a table may be empty (that is what a document collection uses).
bool validName(std::string_view name, bool allowEmpty = false);
bool validSortKey(std::string_view sortKey);

// vshard | ns \0 | partition \0
std::string partitionPrefix(std::string_view ns, std::string_view partition);
// prefix | 0x01 | table \0
std::string tablePrefix(std::string_view partitionPrefix, std::string_view table);
// prefix | 0x01 | table \0 | sortKey
std::string itemKey(std::string_view partitionPrefix, std::string_view table, std::string_view sortKey);
// prefix | 0x03 | indexId
std::string indexPrefix(std::string_view partitionPrefix, uint8_t indexId);
// 0xFFFF | prefix
std::string catalogueKey(std::string_view partitionPrefix);
std::string catalogueScanPrefix();

// Smallest key strictly greater than every key that starts with `prefix`
// (empty when there is none, i.e. the prefix is all 0xFF).
std::string prefixEnd(std::string_view prefix);

// The vshard a physical key belongs to, for re-routing. Works for both item /
// index keys and catalogue keys. nullopt for a key too short to carry one.
std::optional<uint16_t> vshardOfKey(std::string_view key);

struct DecodedItemKey {
    uint16_t vshard = 0;
    std::string_view ns;
    std::string_view partition;
    std::string_view table;
    std::string_view sortKey;
};
// Views point into `key`. nullopt if `key` is not an item key.
std::optional<DecodedItemKey> decodeItemKey(std::string_view key);

// ---------------------------------------------------------------------------
// Value envelope:  format(u8) | rev(varint u64) | payload
// ---------------------------------------------------------------------------
//
// `rev` starts at 1 and increments on every write of the item. The envelope is
// at least two bytes and its first byte is never NUL, so it can never be
// mistaken for the LSM's one-NUL-byte tombstone.

enum class ValueFormat : uint8_t {
    JsonDoc = 0x01,  // canonical compact JSON (see doc_json.hpp)
    Opaque = 0x02,   // bytes the store does not interpret
};

struct ValueView {
    ValueFormat format = ValueFormat::Opaque;
    uint64_t rev = 0;
    std::string_view payload;
};

std::string encodeValue(ValueFormat format, uint64_t rev, std::string_view payload);
// nullopt for a malformed envelope. The view points into `stored`.
std::optional<ValueView> decodeValue(std::string_view stored);

}  // namespace timestar::docstore
