#pragma once

// The document store: one instance per shard, serving keyed tables and
// document collections from its own LSM (shard_N/docstore/). It shares no
// SSTables, WAL, memtables or caches with the time-series engine.
//
// Storage model: an item lives at (ns, partition, table, sortKey). A partition
// and everything it owns — items in every table, secondary index entries, its
// change-feed subscribers, its write lock — live on exactly one shard, chosen
// by hashing (ns, partition). A document collection is a partition whose table
// is "" and whose sort key is the document id.
//
// EVERY method below must be called on the shard that owns the partition
// (docstore::ownerShard). Callers on another shard go through
// sharded<DocStore>::invoke_on and keep their arguments alive across the call;
// the store copies whatever it retains into this shard's memory (see "A run
// holds only this shard's memory" in CLAUDE.md — the same rule applies here).
//
// Concurrency: a partition's writes are serialised by a per-partition lock
// held across the whole read-modify-write. Reads take no lock; since the one
// owner serves them all they are strongly consistent, with one caveat — a
// read can observe a write whose fsync is still in flight. That write has not
// been acknowledged, and a crash before the fsync loses it AND everything
// after it in the WAL, so durable state is always a prefix of what was seen.
//
// Durability: with wal_sync_mode = "always" a write returns after its WAL
// record is fsynced. The partition lock is released BEFORE waiting for the
// fsync so that writes to one partition share fsync rounds (group commit).

#include "adaptive_index.hpp"
#include "change_feed.hpp"
#include "doc_json.hpp"
#include "doc_matcher.hpp"
#include "doc_updater.hpp"
#include "docstore_keys.hpp"
#include "docstore_util.hpp"
#include "lsm_store.hpp"
#include "partition_locks.hpp"

#include <tsl/robin_map.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <random>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/timer.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore {

namespace table {
class TableStore;
}

enum class Status : uint8_t {
    Ok,
    NotFound,
    ConditionFailed,  // a conditional write's condition did not hold (HTTP 412)
    BadRequest,       // client error; `error` says why (HTTP 400)
    TooLarge,         // an item exceeds docstore.max_item_bytes (HTTP 413)
    Unavailable,      // store is shutting down / not open (HTTP 503)
};

struct ItemAddr {
    std::string_view ns;
    std::string_view partition;
    std::string_view table;
    std::string_view sortKey;
};

// What a conditional write requires of the item as it stands.
struct Condition {
    enum class Kind : uint8_t { None, IfAbsent, IfRev, IfDocMatch };
    Kind kind = Kind::None;
    uint64_t rev = 0;                // IfRev
    const Matcher* match = nullptr;  // IfDocMatch: the stored JSON must satisfy it (absent item fails)
};

struct Item {
    ValueFormat format = ValueFormat::Opaque;
    uint64_t rev = 0;
    std::string payload;
};

struct WriteResult {
    Status status = Status::Ok;
    uint64_t rev = 0;      // the item's revision after a successful put
    bool existed = false;  // an item was there before (put: replaced; remove: deleted)
    std::string error;
};

struct RangeItem {
    std::string sortKey;
    ValueFormat format = ValueFormat::Opaque;
    uint64_t rev = 0;
    std::string payload;
};

struct RangePage {
    std::vector<RangeItem> items;
    bool more = false;  // continue with after = items.back().sortKey
};

// --- Documents ---

struct QueryExplain {
    std::string route = "scan";  // "id", "scan" or "index"
    std::string indexPath;
    uint64_t examined = 0;  // documents read (scan) or candidates fetched (index)
    uint64_t examinedBytes = 0;
    uint64_t returned = 0;
};

struct QueryPage {
    Status status = Status::Ok;
    std::string error;
    std::string documents;  // matched documents' canonical JSON, comma-separated (no brackets)
    uint64_t count = 0;
    bool more = false;  // continue with after = nextAfter
    std::string nextAfter;
    QueryExplain explain;
};

struct QueryOptions {
    uint64_t limit = 0;                    // 0 = no limit
    std::optional<std::string> after;      // exclusive id cursor
    uint64_t pageBytes = 1024 * 1024;      // stop a page once this much has been returned...
    uint64_t scanBytes = 4 * 1024 * 1024;  // ...or this much has been read without filling it
    bool allowIndex = true;
};

struct DocWriteResult {
    Status status = Status::Ok;
    std::string error;
    std::string documents;  // affected documents' canonical JSON, comma-separated
    uint64_t count = 0;     // documents in `documents`
    uint64_t written = 0;   // documents actually written / removed
};

// This shard's collections in one namespace.
struct CollectionList {
    Status status = Status::Ok;
    std::vector<std::string> names;  // in no useful order: by virtual shard, then name
};

struct IndexInfo {
    uint8_t id = 0;
    std::string path;
    std::string state;  // "building" | "ready" | "dropping"
    bool automatic = true;
    int64_t createdMs = 0;
    int64_t lastUsedMs = 0;
    uint64_t entries = 0;
    uint64_t uses = 0;
};

struct PathUsage {
    std::string path;
    double examined = 0;
    double matched = 0;
    double scans = 0;
    bool recommended = false;
};

struct CollectionIndexReport {
    bool tracked = false;
    uint64_t approxDocs = 0;
    uint64_t approxBytes = 0;
    std::vector<IndexInfo> indexes;
    std::vector<PathUsage> usage;
};

struct DocStoreStats {
    uint64_t gets = 0, puts = 0, removes = 0, conditionFailures = 0;
    uint64_t rangeReads = 0;
    uint64_t docQueries = 0, docInserts = 0, docUpdates = 0, docDeletes = 0;
    uint64_t docsExamined = 0, docsReturned = 0, docsSkippedByNeedle = 0;
    uint64_t indexQueries = 0, indexFallbacks = 0, indexesBuilt = 0, indexesDropped = 0;
    uint64_t feedEvents = 0;
};

class DocStore : public seastar::peering_sharded_service<DocStore> {
public:
    DocStore();
    ~DocStore();

    // Opens this shard's store under <data_dir>/shard_<id>/docstore.
    seastar::future<> start();
    seastar::future<> stop();
    bool isOpen() const { return open_; }

    // ------------------------------------------------------------- keyed items
    seastar::future<std::optional<Item>> get(ItemAddr addr);
    // JSON payloads are parsed and stored in canonical form.
    seastar::future<WriteResult> put(ItemAddr addr, ValueFormat format, std::string_view payload,
                                     Condition condition = {});
    seastar::future<WriteResult> remove(ItemAddr addr, Condition condition = {});
    // Items of one table in a partition, in sort-key order, starting after `after`.
    seastar::future<RangePage> range(std::string_view ns, std::string_view partition, std::string_view table,
                                     std::string_view sortKeyPrefix, std::optional<std::string> after,
                                     uint64_t limitItems, uint64_t limitBytes);
    // Deletes every item of one table in a partition. Returns how many.
    seastar::future<uint64_t> removeRange(std::string_view ns, std::string_view partition, std::string_view table);

    // --------------------------------------------------------------- documents
    // `body` is {"document":{…}} or {"documents":[…]}.
    seastar::future<DocWriteResult> insertDocuments(std::string_view ns, std::string_view collection,
                                                    std::string_view body);
    seastar::future<QueryPage> queryDocuments(std::string_view ns, std::string_view collection, const Matcher& matcher,
                                              const QueryOptions& options);
    seastar::future<DocWriteResult> updateDocuments(std::string_view ns, std::string_view collection,
                                                    const Matcher& matcher, const Updater& updater);
    seastar::future<DocWriteResult> deleteDocuments(std::string_view ns, std::string_view collection,
                                                    const Matcher& matcher);
    // Names of the namespace's collections that hold at least one document and
    // that this shard owns. Reads one key per collection (and one per virtual
    // shard without any), never the documents.
    seastar::future<CollectionList> listCollections(std::string_view ns);

    // ------------------------------------------------------------- change feed
    // Registers a subscriber whose FeedSubscriber lives on `subscriberShard`
    // (looked up there by `subscriberId`).
    Status subscribe(std::string_view ns, std::string_view collection, unsigned subscriberShard, uint64_t subscriberId);
    void unsubscribe(std::string_view ns, std::string_view collection, unsigned subscriberShard, uint64_t subscriberId);
    // Subscriber-shard side: the local inbox table.
    uint64_t registerSubscriber(seastar::lw_shared_ptr<FeedSubscriber> subscriber);
    void unregisterSubscriber(uint64_t subscriberId);
    void deliverFeed(uint64_t subscriberId, std::string event);
    void deliverFeedBatch(const std::vector<uint64_t>& subscriberIds, const std::vector<std::string>& events);
    // Ends every change-feed stream whose connection is on this shard.
    void closeSubscribers();
    size_t localSubscriberCount() const { return localSubscribers_.size(); }
    size_t feedSubscriberCount() const { return feed_.totalSubscribers(); }

    // ------------------------------------------------------------------ indexes
    CollectionIndexReport indexReport(std::string_view ns, std::string_view collection);
    // Create an index now, regardless of statistics (operator / test use).
    seastar::future<Status> createIndex(std::string_view ns, std::string_view collection, std::string_view path,
                                        bool automatic = false);
    seastar::future<Status> dropIndex(std::string_view ns, std::string_view collection, std::string_view path);
    // Runs the periodic housekeeping once: persist last-used times, retire
    // idle indexes, restart interrupted builds/drops.
    seastar::future<> runIndexMaintenance();
    // Resolves once no backfill / drop fiber is running (tests).
    seastar::future<> waitForIndexTasks();

    // ---------------------------------------------------------------- operations
    seastar::future<> flush();    // memtable -> SSTable now
    seastar::future<> compact();  // full compaction
    seastar::future<std::vector<backup::CapturedFile>> snapshotShard(const std::string& snapshotRootDir,
                                                                     bool flush = true);
    const DocStoreStats& stats() const { return stats_; }
    index::LsmStore& lsm() { return lsm_; }
    // Declared tables with keys, indexes, TTL and transactions (table_store.hpp).
    // Shares this store's LSM, WAL and partition locks. Valid once start() returned.
    table::TableStore& tables() { return *tables_; }
    size_t activePartitionLocks() const { return locks_.activePartitions(); }
    size_t trackedCollections() const { return collections_.size(); }

    void setBackgroundSchedulingGroup(seastar::scheduling_group sg) { bgGroup_ = sg; }
    // Test seams.
    void setClock(std::function<int64_t()> clock) { clock_ = std::move(clock); }
    int64_t nowMs() const { return clock_(); }

private:
    friend struct DocStoreTestAccess;

    struct FoundDoc {
        std::string id;
        uint64_t rev = 0;
        std::string json;
        Json doc;  // parsed only when the caller asked for it
    };
    struct FindBudget {
        uint64_t limit = 0;  // 0 = unlimited
        uint64_t returnBytes = UINT64_MAX;
        uint64_t scanBytes = UINT64_MAX;
    };
    struct FindOutcome {
        std::vector<FoundDoc> docs;  // empty when the sink concatenates
        uint64_t matched = 0;
        bool more = false;
        std::string nextAfter;
        QueryExplain explain;
    };
    // Where matches go. A query only needs the matched JSON joined together,
    // so its sink appends the stored bytes straight to the response; update
    // and delete collect the documents (parsed, if they will be modified or
    // have index entries to maintain).
    struct FindSink {
        bool keepParsed = false;
        std::string* concat = nullptr;
        uint64_t* concatCount = nullptr;
    };

    seastar::future<> syncIfConfigured();
    std::optional<std::string> checkAddr(const ItemAddr& addr, bool requireTable) const;
    static std::optional<Item> finishGet(std::optional<std::string> stored);
    seastar::future<std::optional<Item>> getSlow(seastar::future<std::optional<std::string>> fut);
    seastar::future<WriteResult> finishWriteResultSlow(PartitionLocks::Holder lock, WriteResult result,
                                                       seastar::future<> wbFut);
    seastar::future<WriteResult> putSlow(ItemAddr addr, ValueFormat format, std::string_view payload,
                                         Condition condition);
    seastar::future<WriteResult> removeSlow(ItemAddr addr, Condition condition);
    seastar::future<RangePage> rangeSlow(std::string_view ns, std::string_view partition, std::string_view table,
                                         std::string_view sortKeyPrefix, std::optional<std::string> after,
                                         uint64_t limitItems, uint64_t limitBytes);
    seastar::future<DocWriteResult> finishDocWriteSlow(PartitionLocks::Holder lock, DocWriteResult result,
                                                       seastar::future<> wbFut);
    seastar::future<DocWriteResult> insertDocumentsSlow(std::string_view ns, std::string_view collection,
                                                        std::string_view body, bool preSplit = false,
                                                        std::vector<std::string_view> preSpans = {},
                                                        std::string preArena = {},
                                                        std::vector<std::pair<uint32_t, uint32_t>> preArenaSpans = {});
    seastar::future<DocWriteResult> updateDocumentsSlow(std::string_view ns, std::string_view collection,
                                                        const Matcher& matcher, const Updater& updater);
    QueryPage finishPinnedQuery(const Matcher& matcher, std::optional<std::string> stored);
    seastar::future<QueryPage> queryPinnedSlow(const Matcher& matcher, seastar::future<std::optional<std::string>> fut);
    seastar::future<QueryPage> queryDocumentsSlow(std::string_view ns, std::string_view collection,
                                                  const Matcher& matcher, const QueryOptions& options);

    // The documents a query matches, in id order. Used by query (no lock) and
    // by update / delete (under the partition lock).
    seastar::future<FindOutcome> findDocuments(const std::string& prefix, const Matcher& matcher,
                                               const std::optional<std::string>& after, FindBudget budget,
                                               FindSink sink, bool allowIndex);
    seastar::future<FindOutcome> findByScan(const std::string& prefix, const Matcher& matcher,
                                            const std::optional<std::string>& after, FindBudget budget, FindSink sink,
                                            CollectionState* state);
    seastar::future<std::optional<FindOutcome>> findByIndex(const std::string& prefix, const Matcher& matcher,
                                                            const std::optional<std::string>& after, FindBudget budget,
                                                            FindSink sink,
                                                            seastar::lw_shared_ptr<CollectionState> state);
    static void emitFound(FindOutcome& out, const FindSink& sink, std::string_view id, uint64_t rev,
                          std::string_view payload, Json& doc, bool parsed);

    // --- change feed (owner side) ---
    void publish(const std::string& prefix, std::vector<ChangeEvent>& events);

    // --- adaptive indexes (doc_store_index.cpp) ---
    seastar::lw_shared_ptr<CollectionState> findCollection(std::string_view prefix);
    seastar::lw_shared_ptr<CollectionState> trackCollection(const std::string& prefix, std::string_view ns,
                                                            std::string_view collection);
    seastar::future<> loadCatalogue();
    void putCatalogue(index::IndexWriteBatch& batch, const CollectionState& state);
    // Adds the index-entry changes for one document write to `batch`.
    // `before` / `after` are the document's canonical text before and after
    // the write (nullopt = it did not / will not exist).
    void maintainIndexes(CollectionState& state, const std::string& prefix, std::string_view id,
                         std::optional<std::string_view> before, std::optional<std::string_view> after,
                         index::IndexWriteBatch& batch);
    void recordScan(const std::string& prefix, std::string_view ns, std::string_view collection, const Matcher& matcher,
                    uint64_t examined, uint64_t examinedBytes, const std::vector<uint64_t>& perConditionMatched,
                    bool complete, bool fromStart);
    void considerIndexCreation(seastar::lw_shared_ptr<CollectionState> state);
    seastar::future<> createRecommendedIndexes(seastar::lw_shared_ptr<CollectionState> state,
                                               std::vector<std::string> paths);
    seastar::future<Status> createIndexLocked(seastar::lw_shared_ptr<CollectionState> state, std::string path,
                                              bool automatic);
    void startIndexTask(seastar::lw_shared_ptr<CollectionState> state, uint8_t indexId);
    seastar::future<> backfillIndex(seastar::lw_shared_ptr<CollectionState> state, uint8_t indexId);
    seastar::future<> dropIndexEntries(seastar::lw_shared_ptr<CollectionState> state, uint8_t indexId);
    IndexDecisionConfig decisionConfig() const;
    void evictIdleCollections();

    std::string newUuid();
    void setupMetrics();

    index::LsmStore lsm_;
    PartitionLocks locks_;
    std::unique_ptr<table::TableStore> tables_;
    bool open_ = false;
    bool stopped_ = false;
    bool syncAlways_ = true;
    seastar::gate gate_;  // background fibers and feed deliveries
    seastar::scheduling_group bgGroup_ = seastar::default_scheduling_group();
    std::function<int64_t()> clock_;
    std::mt19937_64 rng_;

    // Change feed
    ChangeFeedRegistry feed_;
    tsl::robin_map<uint64_t, seastar::lw_shared_ptr<FeedSubscriber>> localSubscribers_;
    uint64_t nextSubscriberId_ = 1;

    // Adaptive indexes: state only for collections that have had a large scan
    // or own an index. Keyed by partition prefix.
    StringMap<seastar::lw_shared_ptr<CollectionState>> collections_;
    size_t indexTasksRunning_ = 0;      // backfill / drop fibers
    size_t indexCreationsPending_ = 0;  // automatic creations queued behind a partition lock
    seastar::condition_variable indexTasksIdle_;
    seastar::timer<seastar::lowres_clock> maintenanceTimer_;

    DocStoreStats stats_;
    seastar::metrics::metric_groups metrics_;
};

}  // namespace timestar::docstore
