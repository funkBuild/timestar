#pragma once

// Declared tables of the table store, and the physical keys their data uses.
// The layout is on-disk format, pinned by table_schema_test.cpp.
//
//   0x20 | tableId(u32 BE) | vshard(u16 BE) | hashKey | rangeKey          item
//   0x21 | tableId(u32 BE) | indexId(u8) | indexHash | indexRange? |
//          vshard(u16 BE) | hashKey | rangeKey                           index entry (value: vshard, u16 BE)
//   0xF0 | ns \0 | table                                                  table declaration (every shard)
//   0xF1 | name                                                           store metadata (shard 0)
//   0xF2 | transactionId(u64 BE)                                          transaction intent
//   0xF3 | tableId(u32 BE)                                                a dropped table's data awaits purging
//
// The document store's own keys start with a virtual shard (first byte 0x00 to
// 0x0F) or 0xFF 0xFF, so the two families cannot collide.
//
// A table is one contiguous range on each shard (scan, drop) and a partition
// is one contiguous range inside it. The table id, not its name, is in the
// key: a dropped table's data can be purged in the background while a new
// table of the same name is already in use. The virtual shard stays in the
// key (and in an index entry's value) so that a shard-count change can re-route
// every entry without knowing the schema.
//
// Key attribute encodings are order-preserving (see table_value.hpp): a
// number is eight bytes; a string is escaped and terminated unless it is the
// last component of the key, where it is written raw.

#include "docstore_keys.hpp"
#include "table_value.hpp"

#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore::table {

inline constexpr char kTagItem = 0x20;
inline constexpr char kTagIndex = 0x21;
inline constexpr char kTagSchema = '\xF0';
inline constexpr char kTagMeta = '\xF1';
inline constexpr char kTagIntent = '\xF2';
inline constexpr char kTagDrop = '\xF3';

inline constexpr size_t kMaxHashKeyBytes = 2048;  // DynamoDB's limits
inline constexpr size_t kMaxRangeKeyBytes = 1024;
inline constexpr size_t kMaxIndexesPerTable = 20;

enum class KeyType : uint8_t { String = 0, Number = 1, Binary = 2 };
// "S", "N", "B".
std::string_view keyTypeName(KeyType type);

struct KeyAttr {
    std::string name;
    KeyType type = KeyType::String;
    bool operator==(const KeyAttr&) const = default;
};

struct IndexDef {
    uint8_t id = 0;  // part of the key; never reused within a table
    std::string name;
    KeyAttr hash;
    bool hasRange = false;
    KeyAttr range;
    bool ready = true;  // false while existing items are still being indexed
    // Pre-quoted single-element JSON paths for raw::lookup (in-memory only, not persisted).
    std::vector<std::string> quotedHashPath;
    std::vector<std::string> quotedRangePath;
};

struct TableSchema {
    uint32_t id = 0;
    std::string ns;
    std::string name;
    KeyAttr hash;
    bool hasRange = false;
    KeyAttr range;
    std::vector<IndexDef> indexes;
    uint8_t nextIndexId = 1;
    std::string ttlAttribute;  // empty: no TTL
    int64_t createdMs = 0;
    // Pre-quoted single-element JSON path for ttlAttribute (in-memory only).
    std::vector<std::string> quotedTtlPath;

    void prepareTextPaths();
    const IndexDef* findIndex(std::string_view indexName) const;
    std::string encode() const;
    static std::optional<TableSchema> decode(std::string_view bytes);
};

// 3 to 255 characters of a-z A-Z 0-9 _ - .
bool validTableName(std::string_view name);

// ------------------------------------------------------------------- keys

std::string schemaKey(std::string_view ns, std::string_view table);
std::string schemaScanPrefix();
std::string metaKey(std::string_view name);
std::string intentKey(uint64_t transactionId);
std::string intentScanPrefix();
std::string dropKey(uint32_t tableId);
std::string dropScanPrefix();
std::string tableItemPrefix(uint32_t tableId);               // 0x20 | id
std::string tableIndexPrefix(uint32_t tableId);              // 0x21 | id
std::string indexPrefix(uint32_t tableId, uint8_t indexId);  // 0x21 | id | indexId
inline constexpr size_t kItemOrderOffset = 5;                // an item key from here on: vshard | hash | range
inline constexpr size_t kIndexOrderOffset = 6;  // an index entry from here on: hash | range? | vshard | ...

// The key attribute's bytes, or nullopt when `value` is not of the declared type.
std::optional<std::string> encodeKeyAttr(const KeyAttr& attr, const AttrValue& value, bool terminated);

struct ItemKey {
    std::string partition;  // 0x20 | id | vshard | hashKey: the partition's prefix, and its lock
    std::string key;        // partition | rangeKey
    uint16_t vshard = 0;
};

// The virtual shard and partition prefix for a hash-key value. The error is a
// ValidationException message.
std::expected<ItemKey, std::string> partitionKeyFor(const TableSchema& schema, const AttrValue& hashValue);
// From a map holding the key attributes. With `exact`, the map is a Key
// parameter and must hold the key attributes and nothing else; without, it is
// an item.
std::expected<ItemKey, std::string> itemKeyFrom(const TableSchema& schema, const AttrValue& map, bool exact);

// Lightweight scalar key attribute parsed straight from wire JSON without
// building a Json DOM or AttrValue map (S and N only).
struct RawKeyAttr {
    std::string_view name;
    AttrType type = AttrType::String;
    std::string_view text;
    double number = 0.0;
};

// Direct key builder from an already-extracted AttrValue map into a reusable
// ItemKey buffer (preserves partition/key capacities). Returns true on valid
// non-empty key; false on any mismatch so caller falls back for error text.
bool tryBuildItemKeyFromMap(const TableSchema& schema, const AttrValue& map, ItemKey& out);

// Direct key builder for GetItem / DeleteItem fast paths. Returns true on exact
// schema match; false on any mismatch or unsupported type (e.g. Binary), so the
// caller falls back to the general route for exact error messages.
bool tryBuildItemKey(const TableSchema& schema, const RawKeyAttr* attrs, size_t count, bool needPartition,
                     ItemKey& out);

// Direct partition-prefix builder for single-partition Query fast path (S/N only).
bool tryBuildPartitionKey(const TableSchema& schema, const RawKeyAttr& hashAttr, ItemKey& out);
// Direct index-partition-prefix builder for single-partition GSI Query fast path (S/N only).
bool tryBuildIndexPartitionKey(const TableSchema& schema, const IndexDef& index, const RawKeyAttr& hashAttr,
                               std::string& out);

// What a new item must satisfy besides having its key: index key attributes
// of the declared types. nullopt when it does.
std::optional<std::string> validateIndexKeys(const TableSchema& schema, const AttrValue& item);

// The index entry an item has, or nullopt if it is not in the index (it lacks
// an index key attribute, or holds one of another type).
std::optional<std::string> indexEntryKey(const TableSchema& schema, const IndexDef& index, const AttrValue& item,
                                         std::string_view itemKey);
bool indexEntryKeyInto(const TableSchema& schema, const IndexDef& index, const AttrValue& item,
                       std::string_view itemKey, std::string& out);
void appendIndexPrefix(std::string& out, uint32_t tableId, uint8_t indexId);
std::string indexEntryValue(std::string_view itemKey);
// The item an index entry points at. False for a malformed entry.
bool itemKeyOfIndexEntry(const TableSchema& schema, const IndexDef& index, std::string_view entryKey,
                         std::string& itemKey);

// Key attributes back from key bytes, appended to the Map `out`. `order` is an
// item key from kItemOrderOffset, or an index entry from kIndexOrderOffset.
bool decodeItemOrderKey(const TableSchema& schema, std::string_view order, AttrValue& out);
bool decodeIndexOrderKey(const TableSchema& schema, const IndexDef& index, std::string_view order, AttrValue& out);

// ---------------------------------------------------------------- re-route

// True when `key` belongs to the table store. `targets` then receives the
// shards the entry must exist on once there are `newShardCount` shards (empty:
// drop it). Table declarations are taken from old shard 0 only, which is the
// authority for them, and copied to every shard.
bool rerouteTableEntry(std::string_view key, std::string_view value, unsigned oldShard, unsigned newShardCount,
                       std::vector<unsigned>& targets);

}  // namespace timestar::docstore::table
