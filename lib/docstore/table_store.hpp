#pragma once

// The table store: declared tables with a partition key and an optional range
// key, items that carry their own key attributes, secondary indexes, TTL and
// transactions. One instance per shard, inside that shard's DocStore and on
// its LSM; it shares the partition locks and the WAL with the document store
// and nothing with the time-series engine.
//
// This class is the SHARD-LOCAL half. Every method runs on the shard it is
// called on and touches only that shard's data: an item operation must be
// called on the shard that owns the item's partition (ItemKey::vshard ->
// ownerShardOfVShard), a read of a whole table or of an index returns this
// shard's slice. Routing, fan-out, merging and cross-shard transactions are
// the coordinator's job (table_ops.hpp).
//
// Requests carry pointers to objects that live on the coordinator's shard (the
// schema, parsed expressions, the item). They are only read here, never
// copied by reference count or freed; the coordinator keeps them alive across
// the call.
//
// The rules that must not drift:
//   - A write holds its partition's lock across read, condition, index
//     maintenance and write. Index entries are written in the same batch as
//     the item, so an index read on this shard is as consistent as an item
//     read.
//   - An index entry is only a pointer. A reader fetches the item and checks
//     that it still has that entry, so a stale entry costs a read and can
//     never produce a wrong result.
//   - An item past its TTL does not exist: not for reads, not for conditions,
//     not for updates. It is still physically there until overwritten or
//     swept, and its index entries are removed with it.

#include "docstore_keys.hpp"
#include "lsm_store.hpp"
#include "partition_locks.hpp"
#include "table_expr.hpp"
#include "table_schema.hpp"

#include <tsl/robin_map.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/timer.hh>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace timestar::docstore::table {

using SchemaPtr = seastar::lw_shared_ptr<const TableSchema>;

enum class ReturnValues : uint8_t { None, AllOld, UpdatedOld, AllNew, UpdatedNew };

struct WriteRequest {
    enum class Kind : uint8_t { Put, Update, Delete, ConditionCheck };
    Kind kind = Kind::Put;
    const TableSchema* schema = nullptr;
    ItemKey key;
    const AttrValue* keyAttributes = nullptr;  // Update: what a new item starts from
    const RawKeyAttr* rawKeyAttrs =
        nullptr;  // Update fast path: lazy key attrs (avoids AttrValue map when item exists)
    uint8_t rawKeyCount = 0;
    const AttrValue* item = nullptr;  // Put
    // Put, direct route: the item's stored text, already written by the
    // coordinator. `item` then holds only the attributes the coordinator's
    // declaration names (key and index key attributes), which is all a put
    // reads of the new item; the owner parses the text if its own declaration
    // names an attribute the coordinator's does not.
    const std::string* storedItem = nullptr;
    const Update* update = nullptr;  // Update
    const Condition* condition = nullptr;
    ReturnValues returnValues = ReturnValues::None;
    bool returnOldOnConditionFailure = false;
};

enum class WriteStatus : uint8_t { Ok, ConditionFailed, Invalid, NoSuchTable };

struct WriteOutcome {
    WriteStatus status = WriteStatus::Ok;
    std::string error;       // Invalid: a ValidationException message
    std::string attributes;  // what ReturnValues asked for, as a wire map; empty when there is nothing
    std::string oldItem;     // ConditionFailed, when asked for and the item exists: the item as a wire map
};

struct ReadRequest {
    const TableSchema* schema = nullptr;
    const IndexDef* index = nullptr;  // null: the table itself
    std::string start;                // physical keys [start, end)
    std::string end;
    bool reverse = false;
    uint64_t limit = 0;  // items to evaluate at most; 0 = no limit
    uint64_t maxBytes = 1024 * 1024;
    const Condition* filter = nullptr;
    bool wantItems = true;  // false: only count
    // Optional shard-side wire encoding / top-level projection pushdown.
    // When set, each owning shard encodes matched items directly into wire JSON
    // (setting ReadEntry::alreadyWire = true), parallelising wire transcoding
    // across shards and avoiding full-item copies on projected Scans/Queries.
    const std::string_view* projectTopLevel = nullptr;
    size_t projectTopLevelCount = 0;
    bool encodeToWire = false;
};

struct ReadEntry {
    uint32_t orderOffset = 0;  // byte offset into owning ReadPage / ReadResult orderArena
    uint32_t orderLen = 0;     // byte length in orderArena (0 when compactUnmatched)
    uint32_t itemOffset = 0;   // byte offset into owning ReadPage / ReadResult itemArena
    uint32_t itemLen = 0;      // byte length in itemArena; 0 unless matched and wanted
    uint32_t bytes = 0;        // unprojected stored payload bytes (for DynamoDB 1 MB budget)
    bool matched = false;
    bool alreadyWire = false;  // true when itemOf(entry) is already DynamoDB wire JSON
};

struct ReadPage {
    std::vector<ReadEntry> entries;  // evaluated items (or matched-only when compactUnmatched), in read order
    std::string itemArena;           // contiguous backing store for entry payloads (avoids 1 heap string per row)
    std::string orderArena;          // contiguous backing store for entry order keys (avoids 1 heap string per row)
    uint64_t scannedCount = 0;       // total non-expired items evaluated (equals entries.size() when !compactUnmatched)
    std::string lastOrder;           // set when more == true: order key of the last evaluated item
    bool more = false;               // stopped at the limit or the byte budget, not at the end of the range
    bool noSuchTable = false;

    std::string_view itemOf(const ReadEntry& e) const noexcept {
        return std::string_view(itemArena).substr(e.itemOffset, e.itemLen);
    }

    std::string_view orderOf(const ReadEntry& e) const noexcept {
        return std::string_view(orderArena).substr(e.orderOffset, e.orderLen);
    }

    void appendItem(ReadEntry& e, std::string_view payload) {
        e.itemOffset = static_cast<uint32_t>(itemArena.size());
        e.itemLen = static_cast<uint32_t>(payload.size());
        itemArena.append(payload);
    }

    void appendOrder(ReadEntry& e, std::string_view order) {
        e.orderOffset = static_cast<uint32_t>(orderArena.size());
        e.orderLen = static_cast<uint32_t>(order.size());
        orderArena.append(order);
    }
};

struct StagedWrite {
    uint16_t vshard = 0;
    std::string batch;  // IndexWriteBatch::serializeTo
};

struct PrepareResult {
    std::vector<WriteOutcome> outcomes;
    std::vector<StagedWrite> staged;  // one per action that writes something
};

// Test seam: called at each step of a transaction, on the shard where the step
// happened. The crash tests (test/crash/table_crash_worker.cpp) kill the
// process from it. "Buffered" steps come after a write has reached the log's
// memory and before it has reached the disk.
enum class TxnStep : uint8_t {
    Locked,          // every lock taken
    Prepared,        // every action evaluated, nothing written
    IntentBuffered,  // several shards: the intent
    IntentDurable,
    ApplyBuffered,  // one shard's writes
    Applied,
    ClearBuffered,  // the intent's removal
    Cleared,
    Released,  // one shard's locks
    Replayed   // recovery: one of an intent's writes
};
using TxnStepHook = void (*)(TxnStep);
void setTxnStepHook(TxnStepHook hook);  // before the stores start
bool hasTxnStepHook();
void txnStep(TxnStep step);

struct TableStoreStats {
    uint64_t gets = 0, writes = 0, conditionFailures = 0, reads = 0;
    uint64_t itemsEvaluated = 0, staleIndexEntries = 0, expiredSkipped = 0, expiredSwept = 0;
    uint64_t transactions = 0, tablesPurged = 0;
    uint64_t directPuts = 0;   // puts whose stored text came straight from the request
    uint64_t textUpdates = 0;  // updates made on the stored text, without building the item
    uint64_t textFilters = 0;  // read filters decided from the stored text
};

class TableStore {
public:
    TableStore(index::LsmStore& lsm, PartitionLocks& locks, seastar::gate& gate, std::function<int64_t()> nowMs);
    ~TableStore();

    // Loads this shard's catalogue and resumes purging dropped tables.
    seastar::future<> load();
    // Stops the timer and ends transactions in flight. The owner closes the gate.
    void shutdown();
    void setSyncAlways(bool always) { syncAlways_ = always; }
    void setMaxItemBytes(uint64_t bytes) { maxItemBytes_ = bytes; }

    // ------------------------------------------------- catalogue (this shard)
    SchemaPtr find(std::string_view ns, std::string_view name) const;
    std::vector<SchemaPtr> list(std::string_view ns) const;
    bool isLive(uint32_t tableId) const { return live_.contains(tableId); }
    // Creates the table here, or replaces its declaration. Durable on return.
    seastar::future<> install(TableSchema schema);
    // Removes the declaration (durably) and purges the data in the background.
    seastar::future<> uninstall(std::string ns, std::string name);
    // Shard 0 only: the next table id, durably reserved.
    seastar::future<uint32_t> allocateTableId();
    // Shard 0 only: held across a catalogue change so two cannot interleave.
    seastar::semaphore& catalogueMutex() { return catalogueMutex_; }
    // Every declaration this shard holds, encoded (start-up reconciliation).
    std::vector<std::string> encodedCatalogue() const;

    // ------------------------------------------------------------------ items
    // The stored JSON of a live item.
    seastar::future<std::optional<std::string>> get(const TableSchema& schema, const ItemKey& key);
    // Synchronous zero-copy view of a live item's stored JSON when served from
    // MemTables or cached SSTable blocks. Returns true when resolved (with
    // `found` indicating presence and `payloadOut` valid until the next
    // mutation or suspension); returns false on cache miss (caller calls get()).
    // Throws gate_closed_exception if the store is shutting down.
    bool tryGetView(const TableSchema& schema, std::string_view physicalKey, std::string_view& payloadOut, bool& found);
    seastar::future<std::vector<std::optional<std::string>>> batchGet(
        const std::vector<std::pair<const TableSchema*, const ItemKey*>>& keys);
    seastar::future<WriteOutcome> write(const WriteRequest& request);
    // Synchronous-prepare fast path for local writes: returns nullopt with no
    // side effects when the partition is locked or the item misses cache, so
    // the caller can safely hand off owned state to an async coroutine.
    std::optional<seastar::future<WriteOutcome>> tryWriteFast(const WriteRequest& request);
    seastar::future<std::vector<WriteOutcome>> batchWrite(const std::vector<const WriteRequest*>& requests);
    std::optional<seastar::future<std::vector<WriteOutcome>>> tryBatchWriteFast(
        const std::vector<const WriteRequest*>& requests);
    seastar::future<ReadPage> read(const ReadRequest& request, bool compactUnmatched = false);
    // Zero-coroutine synchronous non-index read when all blocks hit BlockCache.
    // Returns true if completed synchronously (or table not found), false on
    // cache miss / preemption / index read (caller calls read()).
    bool tryReadSync(const ReadRequest& request, bool compactUnmatched, ReadPage& page);

    // Single-shard atomic transaction fast path (when no TxnStepHook is installed):
    // locks -> prepare -> writeBatch -> release -> sync in a single shard call.
    seastar::future<std::pair<bool, std::vector<WriteOutcome>>> transactSingleShard(
        const std::vector<std::string>& partitions, const std::vector<const WriteRequest*>& actions);
    std::optional<seastar::future<std::pair<bool, std::vector<WriteOutcome>>>> tryTransactSingleShardFast(
        const std::vector<std::string_view>& partitions, const std::vector<const WriteRequest*>& actions);

    // ----------------------------------------------------------- transactions
    // The coordinator locks every participating shard in shard order, each
    // shard's partitions in key order, then prepares, then applies.
    seastar::future<> txnLock(uint64_t txn, const std::vector<std::string>& partitions);
    // Evaluates every action against the locked state and stages its writes.
    seastar::future<PrepareResult> txnPrepare(uint64_t txn, const std::vector<const WriteRequest*>& actions);
    // Makes durable what txnPrepare() evaluated against. A transaction over
    // several shards calls it on each of them before its intent is written:
    // the intent holds final values, so replaying one that outlived an
    // earlier, unsynced transaction would bring back that transaction's
    // effect on the items they share and lose the rest of it. In "always"
    // mode a transaction keeps its locks until it is durable, and there is
    // nothing to do.
    seastar::future<> txnSyncBase();
    seastar::future<> txnApply(uint64_t txn, bool forceSync);
    void txnRelease(uint64_t txn);
    seastar::future<> writeIntent(uint64_t txn, const std::string& record);
    seastar::future<> clearIntent(uint64_t txn);
    seastar::future<std::vector<std::pair<uint64_t, std::string>>> pendingIntents();
    // Applies a staged write that was read back from an intent record.
    seastar::future<> applyStaged(const std::string& serializedBatch);

    static std::string encodeIntent(const std::vector<StagedWrite>& writes);
    static std::optional<std::vector<StagedWrite>> decodeIntent(std::string_view record);

    // ------------------------------------------------------------ maintenance
    // Indexes every existing item of this shard into `indexId` (a new index).
    seastar::future<> backfillIndex(const TableSchema& schema, uint8_t indexId);
    // Removes this shard's entries of a dropped index.
    seastar::future<> purgeIndex(uint32_t tableId, uint8_t indexId);
    // One pass over every table with a TTL attribute. Returns items deleted.
    seastar::future<uint64_t> sweepExpired();
    // Resolves once no dropped table is still being purged (tests).
    seastar::future<> waitForPurges();
    const TableStoreStats& stats() const { return stats_; }
    // Test seam: read every item through the parser instead of the text
    // walker, so the two routes can be compared.
    void setForceParse(bool force) { forceParse_ = force; }
    size_t openTransactions() const { return txns_.size(); }

private:
    struct Live {
        SchemaPtr schema;
        seastar::lw_shared_ptr<seastar::gate> users;  // writers and readers of this incarnation
    };
    struct TxnSession {
        std::vector<PartitionLocks::Holder> locks;
        std::vector<seastar::gate::holder> tables;
        index::IndexWriteBatch batch;
    };

    std::optional<std::string> finishGet(const TableSchema& schema, std::optional<std::string> stored);
    seastar::future<std::optional<std::string>> getSlow(const TableSchema& schema,
                                                        seastar::future<std::optional<std::string>> fut);
    // Under the partition lock: reads the item, decides, and adds the writes
    // to `batch`. Writes nothing.
    WriteOutcome prepareFromRaw(const WriteRequest& request, const TableSchema& schema, bool rawFound,
                                std::string_view rawVal, index::IndexWriteBatch& batch);
    seastar::future<WriteOutcome> prepareSlow(const WriteRequest& request, const TableSchema& schema,
                                              index::IndexWriteBatch& batch);
    seastar::future<WriteOutcome> prepare(const WriteRequest& request, const TableSchema& schema,
                                          index::IndexWriteBatch& batch);
    seastar::future<WriteOutcome> writeSlow(const WriteRequest& request, SchemaPtr schema,
                                            seastar::lw_shared_ptr<seastar::gate> users,
                                            seastar::future<PartitionLocks::Holder> lockFut);
    seastar::future<WriteOutcome> finishWriteSlow(seastar::lw_shared_ptr<seastar::gate> users,
                                                  PartitionLocks::Holder lock, WriteOutcome out,
                                                  seastar::future<> wbFut);
    seastar::future<std::vector<WriteOutcome>> finishBatchWriteSlow(
        std::vector<seastar::lw_shared_ptr<seastar::gate>> users, std::vector<PartitionLocks::Holder> locks,
        std::vector<WriteOutcome> outcomes, seastar::future<> wbFut);
    seastar::future<std::vector<WriteOutcome>> batchWriteSlow(const std::vector<const WriteRequest*>& requests);
    seastar::future<std::pair<bool, std::vector<WriteOutcome>>> finishTransactSingleShardSlow(
        std::vector<seastar::lw_shared_ptr<seastar::gate>> users, std::vector<PartitionLocks::Holder> locks,
        std::vector<WriteOutcome> outcomes, seastar::future<> wbFut);
    seastar::future<std::pair<bool, std::vector<WriteOutcome>>> transactSingleShardSlow(
        const std::vector<std::string>& partitions, const std::vector<const WriteRequest*>& actions);
    seastar::future<ReadPage> readSlow(const ReadRequest& request, bool compactUnmatched);
    bool expired(const TableSchema& schema, const AttrValue& item) const;
    bool updateOnText(const WriteRequest& request, const TableSchema& schema, const ValueView& view,
                      index::IndexWriteBatch& batch, WriteOutcome& out);
    seastar::future<> sync();
    void startPurge(uint32_t tableId, seastar::lw_shared_ptr<seastar::gate> users);
    seastar::future<> purgeTable(uint32_t tableId, seastar::lw_shared_ptr<seastar::gate> users);
    seastar::future<> deleteRange(std::string start, std::string end);
    seastar::future<uint64_t> sweepTable(SchemaPtr schema, seastar::lw_shared_ptr<seastar::gate> users);

    struct TransparentStringHash {
        using is_transparent = void;
        size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
    };
    template <typename V>
    using StringMap = std::unordered_map<std::string, V, TransparentStringHash, std::equal_to<>>;

    index::LsmStore& lsm_;
    PartitionLocks& locks_;
    seastar::gate& gate_;
    std::function<int64_t()> nowMs_;
    bool syncAlways_ = true;
    uint64_t maxItemBytes_ = 4 * 1024 * 1024;
    bool forceParse_ = false;

    tsl::robin_map<uint32_t, Live> live_;
    StringMap<StringMap<uint32_t>> byName_;  // ns -> (table name -> id), zero-alloc lookup
    std::unordered_map<uint64_t, std::unique_ptr<TxnSession>> txns_;
    seastar::semaphore catalogueMutex_{1};
    size_t purgesRunning_ = 0;
    seastar::condition_variable purgesIdle_;
    seastar::timer<seastar::lowres_clock> ttlTimer_;
    TableStoreStats stats_;
};

}  // namespace timestar::docstore::table
