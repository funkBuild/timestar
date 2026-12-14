#pragma once

// The cross-shard half of the table store: routing an item operation to the
// shard that owns its partition, fanning a table scan or an index query out to
// every shard and merging the slices, keeping the table catalogue identical on
// every shard, and running transactions that span shards.
//
// Stateless: it holds only the sharded DocStore, and may be used from any
// shard. Both front-ends (the DynamoDB protocol endpoint, and later the native
// JSON API) are thin layers over this class.
//
// Fan-out reads. Every shard holds a slice of a table (and of each index) in
// the same key order, so a global order exists: the physical key with the
// table prefix removed (ReadEntry::order). Each shard is asked for one page
// from the cursor; the pages are merged in that order and cut at the limit.
// A shard that stopped early may hold keys below another shard's last key, so
// nothing past the smallest "last key of a shard that has more" is returned:
// the result is then a short page with a cursor, which is always a legal
// answer. The order does not depend on the shard count, so a cursor stays
// valid across a re-shard.
//
// Transactions. All shards are one process, so this is not two-phase commit
// between strangers:
//   1. take every partition lock, shards in ascending order and partitions in
//      key order within a shard (one global order: no deadlock);
//   2. on each shard evaluate every condition and compute the exact writes;
//   3. if anything failed, release and report a reason per action;
//   4. more than one shard: write an INTENT holding every staged write to this
//      shard's WAL and fsync it;
//   5. apply on each shard, fsync, delete the intent, fsync, release.
// A crash after 4 leaves the intent; start-up replays it before serving
// (recover()). The staged writes are final values, so replay is idempotent,
// and the locks are held until the intent is durably gone, so no later write
// can be overwritten by a replay.

#include "doc_store.hpp"
#include "table_store.hpp"

#include <cstdint>
#include <expected>
#include <optional>
#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore::table {

struct OpError {
    enum class Kind : uint8_t { Validation, NoSuchTable, TableExists, LimitExceeded };
    Kind kind = Kind::Validation;
    std::string message;
};

struct ReadPlan {
    ReadRequest request;
    // Set when one shard holds the whole range (a partition of the table).
    std::optional<unsigned> shard;
};

struct ReadResult {
    bool noSuchTable = false;
    std::vector<ReadEntry> entries;  // evaluated items (or matched-only on single shard), in order
    std::string itemArena;           // contiguous backing store for entry payloads
    std::string orderArena;          // contiguous backing store for entry order keys
    uint64_t scannedCount = 0;       // total non-expired items evaluated
    std::string lastOrder;           // set when truncated == true: order key of the last evaluated item
    bool truncated = false;          // more may follow; resume after lastOrder

    std::string_view itemOf(const ReadEntry& e) const noexcept {
        return std::string_view(itemArena).substr(e.itemOffset, e.itemLen);
    }

    std::string_view orderOf(const ReadEntry& e) const noexcept {
        return std::string_view(orderArena).substr(e.orderOffset, e.orderLen);
    }
};

struct TransactResult {
    bool committed = false;
    // One per action, in request order. When not committed these are the
    // reasons: Ok for an action that would have gone through.
    std::vector<WriteOutcome> outcomes;
};

class TableOps {
public:
    explicit TableOps(seastar::sharded<DocStore>& stores) : stores_(stores) {}

    // Run once after every shard's store has started and before serving:
    // makes every shard's catalogue match shard 0's, replays transaction
    // intents, and finishes index builds a restart interrupted.
    seastar::future<> recover();

    // ------------------------------------------------------------- catalogue
    // This shard's copy (identical on every shard outside a change in flight).
    SchemaPtr find(std::string_view ns, std::string_view name) const;
    std::vector<SchemaPtr> list(std::string_view ns) const;

    // `proposed` carries names, keys and indexes; ids and times are assigned.
    seastar::future<std::expected<TableSchema, OpError>> createTable(TableSchema proposed);
    seastar::future<std::expected<TableSchema, OpError>> deleteTable(std::string ns, std::string name);
    // Empty attribute: TTL off.
    seastar::future<std::expected<TableSchema, OpError>> setTtl(std::string ns, std::string name,
                                                                std::string attribute);
    // Adds an index and indexes the existing items before it becomes usable.
    seastar::future<std::expected<TableSchema, OpError>> createIndex(std::string ns, std::string name, IndexDef index);
    seastar::future<std::expected<TableSchema, OpError>> deleteIndex(std::string ns, std::string name,
                                                                     std::string indexName);

    // ----------------------------------------------------------------- items
    // The caller keeps everything a request points at alive until the future resolves.
    seastar::future<std::optional<std::string>> get(const TableSchema& schema, const ItemKey& key);
    seastar::future<std::vector<std::optional<std::string>>> batchGet(
        const std::vector<std::pair<const TableSchema*, const ItemKey*>>& keys);
    seastar::future<WriteOutcome> write(const WriteRequest& request);
    seastar::future<std::vector<WriteOutcome>> batchWrite(const std::vector<const WriteRequest*>& requests);
    seastar::future<ReadResult> read(const ReadPlan& plan);
    // Every action must address a different item.
    seastar::future<TransactResult> transact(const std::vector<WriteRequest>& actions);

    static unsigned shardOf(const ItemKey& key);

private:
    seastar::sharded<DocStore>& stores_;
};

}  // namespace timestar::docstore::table
