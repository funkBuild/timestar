#include "table_ops.hpp"

#include "placement_table.hpp"
#include "shard_count.hpp"

#include <algorithm>
#include <map>
#include <random>
#include <ranges>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/log.hh>
#include <unordered_set>

namespace timestar::docstore {
extern seastar::logger docstore_log;
}

namespace timestar::docstore::table {

namespace {

using Stores = seastar::sharded<DocStore>;
using SchemaResult = std::expected<TableSchema, OpError>;

std::unexpected<OpError> opError(OpError::Kind kind, std::string message) {
    return std::unexpected(OpError{kind, std::move(message)});
}

uint64_t newTransactionId() {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    return rng();
}

// Shard 0: the declaration durable here first, then on every other shard.
seastar::future<> installEverywhere(Stores& stores, TableSchema schema) {
    co_await stores.local().tables().install(schema);
    co_await stores.invoke_on_others([schema](DocStore& store) { return store.tables().install(schema); });
}

seastar::future<SchemaResult> createOnShard0(Stores& stores, TableSchema proposed) {
    auto& tables = stores.local().tables();
    const auto units = co_await seastar::get_units(tables.catalogueMutex(), 1);
    if (tables.find(proposed.ns, proposed.name)) {
        co_return opError(OpError::Kind::TableExists, "Cannot create preexisting table");
    }
    proposed.id = co_await tables.allocateTableId();
    proposed.createdMs = stores.local().nowMs();
    uint8_t nextIndexId = 1;
    for (auto& index : proposed.indexes) {
        index.id = nextIndexId++;
        index.ready = true;  // a new table has nothing to index
    }
    proposed.nextIndexId = nextIndexId;
    co_await installEverywhere(stores, proposed);
    co_return proposed;
}

seastar::future<SchemaResult> deleteOnShard0(Stores& stores, std::string ns, std::string name) {
    auto& tables = stores.local().tables();
    const auto units = co_await seastar::get_units(tables.catalogueMutex(), 1);
    const SchemaPtr current = tables.find(ns, name);
    if (!current) {
        co_return opError(OpError::Kind::NoSuchTable, "Cannot do operations on a non-existent table");
    }
    TableSchema removed = *current;
    co_await tables.uninstall(ns, name);
    co_await stores.invoke_on_others([ns, name](DocStore& store) { return store.tables().uninstall(ns, name); });
    co_return removed;
}

seastar::future<SchemaResult> setTtlOnShard0(Stores& stores, std::string ns, std::string name, std::string attribute) {
    auto& tables = stores.local().tables();
    const auto units = co_await seastar::get_units(tables.catalogueMutex(), 1);
    const SchemaPtr current = tables.find(ns, name);
    if (!current) {
        co_return opError(OpError::Kind::NoSuchTable, "Cannot do operations on a non-existent table");
    }
    TableSchema next = *current;
    next.ttlAttribute = std::move(attribute);
    co_await installEverywhere(stores, next);
    co_return next;
}

// Indexes the existing items on every shard, then publishes the index as ready.
seastar::future<> finishIndexBuild(Stores& stores, TableSchema schema, uint8_t indexId) {
    co_await stores.invoke_on_all(
        [schema, indexId](DocStore& store) { return store.tables().backfillIndex(schema, indexId); });
    for (auto& index : schema.indexes) {
        if (index.id == indexId) {
            index.ready = true;
        }
    }
    co_await installEverywhere(stores, std::move(schema));
}

seastar::future<SchemaResult> createIndexOnShard0(Stores& stores, std::string ns, std::string name, IndexDef index) {
    auto& tables = stores.local().tables();
    const auto units = co_await seastar::get_units(tables.catalogueMutex(), 1);
    const SchemaPtr current = tables.find(ns, name);
    if (!current) {
        co_return opError(OpError::Kind::NoSuchTable, "Cannot do operations on a non-existent table");
    }
    if (current->findIndex(index.name)) {
        co_return opError(OpError::Kind::Validation, "Attempting to create an index which already exists");
    }
    if (current->indexes.size() >= kMaxIndexesPerTable || current->nextIndexId == 255) {
        co_return opError(OpError::Kind::LimitExceeded, "Index limit exceeded for this table");
    }
    TableSchema next = *current;
    index.id = next.nextIndexId++;
    index.ready = false;
    const uint8_t indexId = index.id;
    next.indexes.push_back(std::move(index));
    // Once this is installed on a shard, every write there maintains the new
    // index; only then are the items that already exist indexed.
    co_await installEverywhere(stores, next);
    co_await finishIndexBuild(stores, next, indexId);
    co_return *tables.find(ns, name);
}

seastar::future<SchemaResult> deleteIndexOnShard0(Stores& stores, std::string ns, std::string name,
                                                  std::string indexName) {
    auto& tables = stores.local().tables();
    const auto units = co_await seastar::get_units(tables.catalogueMutex(), 1);
    const SchemaPtr current = tables.find(ns, name);
    if (!current) {
        co_return opError(OpError::Kind::NoSuchTable, "Cannot do operations on a non-existent table");
    }
    const IndexDef* index = current->findIndex(indexName);
    if (!index) {
        co_return opError(OpError::Kind::NoSuchTable, "Requested resource not found");
    }
    const uint8_t indexId = index->id;
    const uint32_t tableId = current->id;
    TableSchema next = *current;
    std::erase_if(next.indexes, [indexId](const IndexDef& candidate) { return candidate.id == indexId; });
    co_await installEverywhere(stores, next);
    co_await stores.invoke_on_all(
        [tableId, indexId](DocStore& store) { return store.tables().purgeIndex(tableId, indexId); });
    co_return next;
}

// A shard other than 0: adopt shard 0's catalogue.
seastar::future<> reconcileCatalogue(DocStore& store, std::vector<std::string> authority) {
    auto& tables = store.tables();
    std::vector<TableSchema> wanted;
    for (const auto& bytes : authority) {
        if (auto schema = TableSchema::decode(bytes)) {
            wanted.push_back(std::move(*schema));
        }
    }
    for (const auto& bytes : tables.encodedCatalogue()) {
        const auto mine = TableSchema::decode(bytes);
        if (!mine) {
            continue;
        }
        const bool keep = std::any_of(wanted.begin(), wanted.end(), [&](const TableSchema& w) {
            return w.id == mine->id && w.ns == mine->ns && w.name == mine->name;
        });
        if (!keep) {
            docstore_log.warn("Shard {}: dropping table {}/{} (id {}), which shard 0 does not declare",
                              seastar::this_shard_id(), mine->ns, mine->name, mine->id);
            co_await tables.uninstall(mine->ns, mine->name);
        }
    }
    for (size_t i = 0; i < wanted.size(); ++i) {
        const SchemaPtr mine = tables.find(wanted[i].ns, wanted[i].name);
        if (!mine || mine->encode() != wanted[i].encode()) {
            co_await tables.install(wanted[i]);
        }
    }
}

seastar::future<> recoverOnShard0(Stores& stores) {
    // 1. One catalogue.
    const std::vector<std::string> authority = stores.local().tables().encodedCatalogue();
    co_await stores.invoke_on_others([authority](DocStore& store) { return reconcileCatalogue(store, authority); });

    // 2. Transactions that were decided but not fully applied.
    for (unsigned shard = 0; shard < timestar::shardCount(); ++shard) {
        auto intents =
            co_await stores.invoke_on(shard, [](DocStore& store) { return store.tables().pendingIntents(); });
        for (auto& [txn, record] : intents) {
            const auto writes = TableStore::decodeIntent(record);
            if (!writes) {
                docstore_log.error("Shard {}: transaction intent {:016x} is unreadable and was left in place", shard,
                                   txn);
                continue;
            }
            for (const auto& write : *writes) {
                const unsigned target = ownerShardOfVShard(write.vshard, timestar::shardCount());
                co_await stores.invoke_on(
                    target, [batch = write.batch](DocStore& store) { return store.tables().applyStaged(batch); });
            }
            co_await stores.invoke_on(shard, [txn](DocStore& store) { return store.tables().clearIntent(txn); });
            docstore_log.info("Replayed transaction {:016x} ({} writes) found on shard {}", txn, writes->size(), shard);
        }
    }

    // 3. Index builds a restart interrupted.
    std::vector<std::pair<TableSchema, uint8_t>> unfinished;
    for (const auto& bytes : stores.local().tables().encodedCatalogue()) {
        if (auto schema = TableSchema::decode(bytes)) {
            for (const auto& index : schema->indexes) {
                if (!index.ready) {
                    unfinished.emplace_back(*schema, index.id);
                }
            }
        }
    }
    for (auto& [schema, indexId] : unfinished) {
        const auto units = co_await seastar::get_units(stores.local().tables().catalogueMutex(), 1);
        const SchemaPtr current = stores.local().tables().find(schema.ns, schema.name);
        if (current && current->id == schema.id) {
            co_await finishIndexBuild(stores, *current, indexId);
        }
    }
}

}  // namespace

unsigned TableOps::shardOf(const ItemKey& key) {
    const auto& table = timestar::placement();
    if (table.coreCount() > 0) {
        return table.mapping(key.vshard).coreId;
    }
    return ownerShardOfVShard(key.vshard, timestar::shardCount());
}

seastar::future<> TableOps::recover() {
    return stores_.invoke_on(0, [&stores = stores_](DocStore&) { return recoverOnShard0(stores); });
}

SchemaPtr TableOps::find(std::string_view ns, std::string_view name) const {
    return stores_.local().tables().find(ns, name);
}

std::vector<SchemaPtr> TableOps::list(std::string_view ns) const {
    return stores_.local().tables().list(ns);
}

seastar::future<SchemaResult> TableOps::createTable(TableSchema proposed) {
    return stores_.invoke_on(0, [&stores = stores_, proposed = std::move(proposed)](DocStore&) mutable {
        return createOnShard0(stores, std::move(proposed));
    });
}

seastar::future<SchemaResult> TableOps::deleteTable(std::string ns, std::string name) {
    return stores_.invoke_on(0, [&stores = stores_, ns = std::move(ns), name = std::move(name)](DocStore&) mutable {
        return deleteOnShard0(stores, std::move(ns), std::move(name));
    });
}

seastar::future<SchemaResult> TableOps::setTtl(std::string ns, std::string name, std::string attribute) {
    return stores_.invoke_on(0, [&stores = stores_, ns = std::move(ns), name = std::move(name),
                                 attribute = std::move(attribute)](DocStore&) mutable {
        return setTtlOnShard0(stores, std::move(ns), std::move(name), std::move(attribute));
    });
}

seastar::future<SchemaResult> TableOps::createIndex(std::string ns, std::string name, IndexDef index) {
    return stores_.invoke_on(0, [&stores = stores_, ns = std::move(ns), name = std::move(name),
                                 index = std::move(index)](DocStore&) mutable {
        return createIndexOnShard0(stores, std::move(ns), std::move(name), std::move(index));
    });
}

seastar::future<SchemaResult> TableOps::deleteIndex(std::string ns, std::string name, std::string indexName) {
    return stores_.invoke_on(0, [&stores = stores_, ns = std::move(ns), name = std::move(name),
                                 indexName = std::move(indexName)](DocStore&) mutable {
        return deleteIndexOnShard0(stores, std::move(ns), std::move(name), std::move(indexName));
    });
}

// ================================================================== items

seastar::future<std::optional<std::string>> TableOps::get(const TableSchema& schema, const ItemKey& key) {
    return stores_.invoke_on(shardOf(key),
                             [&schema, &key](DocStore& store) { return store.tables().get(schema, key); });
}

seastar::future<std::vector<std::optional<std::string>>> TableOps::batchGet(
    const std::vector<std::pair<const TableSchema*, const ItemKey*>>& keys) {
    std::vector<std::optional<std::string>> out(keys.size());
    if (keys.empty()) {
        co_return out;
    }
    if (timestar::shardCount() <= 1) {
        co_return co_await stores_.invoke_on(0, [&keys](DocStore& store) { return store.tables().batchGet(keys); });
    }
    struct ShardGroup {
        unsigned shard = 0;
        std::vector<std::pair<const TableSchema*, const ItemKey*>> items;
        std::vector<size_t> positions;
    };
    std::vector<ShardGroup> groups;
    groups.reserve(timestar::shardCount());
    for (size_t i = 0; i < keys.size(); ++i) {
        const unsigned s = shardOf(*keys[i].second);
        auto it = std::find_if(groups.begin(), groups.end(), [s](const ShardGroup& g) { return g.shard == s; });
        if (it == groups.end()) {
            groups.push_back(ShardGroup{s, {}, {}});
            it = groups.end() - 1;
        }
        it->items.push_back(keys[i]);
        it->positions.push_back(i);
    }
    if (groups.size() == 1) {
        co_return co_await stores_.invoke_on(
            groups[0].shard, [&items = groups[0].items](DocStore& store) { return store.tables().batchGet(items); });
    }
    co_await seastar::parallel_for_each(groups, [this, &out](ShardGroup& g) {
        return stores_
            .invoke_on(g.shard, [&items = g.items](DocStore& store) { return store.tables().batchGet(items); })
            .then([&out, &positions = g.positions](std::vector<std::optional<std::string>> res) {
                for (size_t i = 0; i < res.size(); ++i) {
                    out[positions[i]] = std::move(res[i]);
                }
            });
    });
    co_return out;
}

seastar::future<WriteOutcome> TableOps::write(const WriteRequest& request) {
    return stores_.invoke_on(shardOf(request.key),
                             [&request](DocStore& store) { return store.tables().write(request); });
}

seastar::future<std::vector<WriteOutcome>> TableOps::batchWrite(const std::vector<const WriteRequest*>& requests) {
    std::vector<WriteOutcome> out(requests.size());
    if (requests.empty()) {
        co_return out;
    }
    if (timestar::shardCount() <= 1) {
        co_return co_await stores_.invoke_on(
            0, [&requests](DocStore& store) { return store.tables().batchWrite(requests); });
    }
    struct ShardGroup {
        unsigned shard = 0;
        std::vector<const WriteRequest*> items;
        std::vector<size_t> positions;
    };
    std::vector<ShardGroup> groups;
    groups.reserve(timestar::shardCount());
    for (size_t i = 0; i < requests.size(); ++i) {
        const unsigned s = shardOf(requests[i]->key);
        auto it = std::find_if(groups.begin(), groups.end(), [s](const ShardGroup& g) { return g.shard == s; });
        if (it == groups.end()) {
            groups.push_back(ShardGroup{s, {}, {}});
            it = groups.end() - 1;
        }
        it->items.push_back(requests[i]);
        it->positions.push_back(i);
    }
    if (groups.size() == 1) {
        co_return co_await stores_.invoke_on(
            groups[0].shard, [&items = groups[0].items](DocStore& store) { return store.tables().batchWrite(items); });
    }
    co_await seastar::parallel_for_each(groups, [this, &out](ShardGroup& g) {
        return stores_
            .invoke_on(g.shard, [&items = g.items](DocStore& store) { return store.tables().batchWrite(items); })
            .then([&out, &positions = g.positions](std::vector<WriteOutcome> res) {
                for (size_t i = 0; i < res.size(); ++i) {
                    out[positions[i]] = std::move(res[i]);
                }
            });
    });
    co_return out;
}

seastar::future<ReadResult> TableOps::read(const ReadPlan& plan) {
    const ReadRequest& request = plan.request;
    ReadResult result;
    if (plan.shard || timestar::shardCount() <= 1) {
        const unsigned target = plan.shard.value_or(0);
        ReadPage page = co_await stores_.invoke_on(
            target, [&request](DocStore& store) { return store.tables().read(request, true); });
        result.noSuchTable = page.noSuchTable;
        result.entries = std::move(page.entries);
        result.itemArena = std::move(page.itemArena);
        result.scannedCount = page.scannedCount;
        result.lastOrder = std::move(page.lastOrder);
        result.truncated = page.more;
        co_return result;
    }

    std::vector<ReadPage> pages =
        co_await stores_.map([&request](DocStore& store) { return store.tables().read(request, false); });

    if (pages.size() == 1) {
        result.noSuchTable = pages[0].noSuchTable;
        result.entries = std::move(pages[0].entries);
        result.itemArena = std::move(pages[0].itemArena);
        result.orderArena = std::move(pages[0].orderArena);
        result.scannedCount = pages[0].scannedCount;
        result.lastOrder = std::move(pages[0].lastOrder);
        result.truncated = pages[0].more;
        co_return result;
    }

    // Nothing past the nearest "last key of a shard that stopped early" is
    // safe to return: that shard may hold keys before it that it did not send.
    bool anyMore = false;
    std::string_view bound;
    size_t total = 0;
    size_t arenaBytes = 0;
    for (const auto& page : pages) {
        if (page.noSuchTable) {
            result.noSuchTable = true;
            co_return result;
        }
        total += page.entries.size();
        arenaBytes += page.itemArena.size();
        if (page.more && !page.entries.empty()) {
            const std::string_view last = page.orderOf(page.entries.back());
            if (!anyMore || (request.reverse ? last > bound : last < bound)) {
                bound = last;
            }
            anyMore = true;
        }
    }

    struct MergedRef {
        const ReadPage* page;
        ReadEntry* entry;
        std::string_view order;
    };
    std::vector<MergedRef> merged;
    merged.reserve(total);
    for (auto& page : pages) {
        for (auto& entry : page.entries) {
            merged.push_back({&page, &entry, page.orderOf(entry)});
        }
    }
    std::sort(merged.begin(), merged.end(), [reverse = request.reverse](const MergedRef& a, const MergedRef& b) {
        return reverse ? a.order > b.order : a.order < b.order;
    });

    result.entries.reserve(request.limit ? static_cast<size_t>(std::min<uint64_t>(request.limit, merged.size()))
                                         : merged.size());
    if (request.wantItems && arenaBytes > 0) {
        result.itemArena.reserve(std::min<size_t>(arenaBytes, request.maxBytes + 4096));
    }
    uint64_t evaluated = 0;
    uint64_t bytes = 0;
    std::string_view lastMergedOrder;
    for (const MergedRef& ref : merged) {
        ReadEntry* entry = ref.entry;
        if (anyMore && (request.reverse ? ref.order < bound : ref.order > bound)) {
            break;
        }
        ++evaluated;
        bytes += entry->bytes;
        lastMergedOrder = ref.order;
        if (entry->itemLen > 0) {
            const std::string_view payload = ref.page->itemOf(*entry);
            entry->itemOffset = static_cast<uint32_t>(result.itemArena.size());
            result.itemArena.append(payload);
        }
        entry->orderOffset = 0;
        entry->orderLen = 0;
        result.entries.push_back(*entry);
        if ((request.limit && evaluated >= request.limit) || bytes >= request.maxBytes) {
            result.truncated = true;
            break;
        }
    }
    if (anyMore) {
        result.truncated = true;
    }
    result.scannedCount = evaluated;
    if (result.truncated && !lastMergedOrder.empty()) {
        result.lastOrder.assign(lastMergedOrder);
    }
    co_return result;
}

// =========================================================== transactions

seastar::future<TransactResult> TableOps::transact(const std::vector<WriteRequest>& actions) {
    struct ShardPlan {
        unsigned shard = 0;
        std::vector<std::string> partitions;
        std::vector<const WriteRequest*> actions;
        std::vector<size_t> positions;
    };
    std::vector<ShardPlan> shards;
    shards.reserve(std::min<size_t>(actions.size(), timestar::shardCount()));
    for (size_t i = 0; i < actions.size(); ++i) {
        const unsigned s = shardOf(actions[i].key);
        auto it = std::find_if(shards.begin(), shards.end(), [s](const ShardPlan& p) { return p.shard == s; });
        if (it == shards.end()) {
            shards.push_back(ShardPlan{s, {}, {}, {}});
            it = shards.end() - 1;
            it->partitions.reserve(actions.size());
            it->actions.reserve(actions.size());
            it->positions.reserve(actions.size());
        }
        it->partitions.push_back(actions[i].key.partition);
        it->actions.push_back(&actions[i]);
        it->positions.push_back(i);
    }
    if (shards.size() > 1) {
        std::sort(shards.begin(), shards.end(),
                  [](const ShardPlan& a, const ShardPlan& b) { return a.shard < b.shard; });
    }
    for (auto& plan : shards) {
        std::sort(plan.partitions.begin(), plan.partitions.end());
        plan.partitions.erase(std::unique(plan.partitions.begin(), plan.partitions.end()), plan.partitions.end());
    }

    // Fast path for single-shard transactions when no crash-test hook is active:
    // lock -> prepare -> writeBatch -> release -> sync in a single shard call
    // instead of 4 separate invoke_on hops and session map entries.
    if (shards.size() == 1 && !hasTxnStepHook()) {
        auto& plan = shards[0];
        auto [committed, outcomes] = co_await stores_.invoke_on(plan.shard, [&plan](DocStore& store) {
            return store.tables().transactSingleShard(plan.partitions, plan.actions);
        });
        TransactResult result;
        result.committed = committed;
        result.outcomes = std::move(outcomes);
        co_return result;
    }

    const uint64_t txn = newTransactionId();
    TransactResult result;
    result.outcomes.resize(actions.size());
    std::vector<unsigned> entered;
    entered.reserve(shards.size());
    std::exception_ptr failure;
    bool intentWritten = false;
    const bool parallelShards = shards.size() > 1 && !hasTxnStepHook();
    try {
        for (auto& plan : shards) {
            entered.push_back(plan.shard);
            co_await stores_.invoke_on(
                plan.shard, [txn, &plan](DocStore& store) { return store.tables().txnLock(txn, plan.partitions); });
        }

        txnStep(TxnStep::Locked);
        std::vector<StagedWrite> staged;
        staged.reserve(actions.size());
        bool allOk = true;
        if (parallelShards) {
            std::vector<PrepareResult> preparedList(shards.size());
            co_await seastar::parallel_for_each(
                std::views::iota(size_t{0}, shards.size()), [this, txn, &shards, &preparedList](size_t idx) {
                    ShardPlan& plan = shards[idx];
                    return stores_
                        .invoke_on(
                            plan.shard,
                            [txn, &plan](DocStore& store) { return store.tables().txnPrepare(txn, plan.actions); })
                        .then([&preparedList, idx](PrepareResult p) { preparedList[idx] = std::move(p); });
                });
            for (size_t idx = 0; idx < shards.size(); ++idx) {
                ShardPlan& plan = shards[idx];
                PrepareResult& prepared = preparedList[idx];
                for (size_t i = 0; i < prepared.outcomes.size(); ++i) {
                    allOk = allOk && prepared.outcomes[i].status == WriteStatus::Ok;
                    result.outcomes[plan.positions[i]] = std::move(prepared.outcomes[i]);
                }
                for (auto& write : prepared.staged) {
                    staged.push_back(std::move(write));
                }
            }
        } else {
            for (auto& plan : shards) {
                PrepareResult prepared = co_await stores_.invoke_on(
                    plan.shard, [txn, &plan](DocStore& store) { return store.tables().txnPrepare(txn, plan.actions); });
                for (size_t i = 0; i < prepared.outcomes.size(); ++i) {
                    allOk = allOk && prepared.outcomes[i].status == WriteStatus::Ok;
                    result.outcomes[plan.positions[i]] = std::move(prepared.outcomes[i]);
                }
                for (auto& write : prepared.staged) {
                    staged.push_back(std::move(write));
                }
            }
        }

        txnStep(TxnStep::Prepared);
        if (allOk) {
            if (shards.size() == 1) {
                co_await stores_.invoke_on(shards[0].shard,
                                           [txn](DocStore& store) { return store.tables().txnApply(txn, false); });
            } else if (!staged.empty()) {
                co_await seastar::parallel_for_each(shards, [this](const ShardPlan& plan) {
                    return stores_.invoke_on(plan.shard, [](DocStore& store) { return store.tables().txnSyncBase(); });
                });
                const std::string record = TableStore::encodeIntent(staged);
                co_await stores_.local().tables().writeIntent(txn, record);
                intentWritten = true;
                if (parallelShards) {
                    co_await seastar::parallel_for_each(shards, [this, txn](const ShardPlan& plan) {
                        return stores_.invoke_on(plan.shard,
                                                 [txn](DocStore& store) { return store.tables().txnApply(txn, true); });
                    });
                } else {
                    for (auto& plan : shards) {
                        co_await stores_.invoke_on(
                            plan.shard, [txn](DocStore& store) { return store.tables().txnApply(txn, true); });
                    }
                }
                co_await stores_.local().tables().clearIntent(txn);
                intentWritten = false;
            }
            result.committed = true;
        }
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure && intentWritten) {
        // Decided and durable, but not applied everywhere. The intent stays
        // and the next start replays it; until then the shards disagree.
        docstore_log.error(
            "Transaction {:016x} was committed but could not be applied on every shard ({}). Its "
            "intent is kept and will be replayed at the next start.",
            txn, failure);
    }
    if (parallelShards && entered.size() > 1) {
        co_await seastar::parallel_for_each(entered, [this, txn](unsigned shard) {
            return stores_.invoke_on(shard, [txn](DocStore& store) { store.tables().txnRelease(txn); })
                .handle_exception([txn, shard](std::exception_ptr ep) {
                    docstore_log.warn("Releasing transaction {:016x} on shard {} failed: {}", txn, shard, ep);
                });
        });
    } else {
        for (unsigned shard : entered) {
            try {
                co_await stores_.invoke_on(shard, [txn](DocStore& store) { store.tables().txnRelease(txn); });
            } catch (...) {
                docstore_log.warn("Releasing transaction {:016x} on shard {} failed: {}", txn, shard,
                                  std::current_exception());
            }
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return result;
}

}  // namespace timestar::docstore::table
