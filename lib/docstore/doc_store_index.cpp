// Adaptive secondary indexes: the lifecycle (statistics -> creation ->
// backfill -> use -> idle -> drop). The pure parts are in adaptive_index.cpp.
//
// Everything here runs on the shard that owns the collection. An index is
// created, backfilled, maintained and dropped under that collection's
// partition lock, so it can never observe half of a write.

#include "doc_store.hpp"
#include "timestar_config.hpp"

#include <algorithm>
#include <seastar/core/coroutine.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>

namespace timestar::docstore {

extern seastar::logger docstore_log;

namespace {

// Statistics are kept for at most this many paths of one collection, and for
// at most this many collections per shard that do not own an index.
constexpr size_t kMaxTrackedPaths = 64;
constexpr size_t kMaxTrackedCollections = 4096;
// lastUsed is persisted when it has moved by at least this much.
constexpr int64_t kLastUsedPersistMs = 3600 * 1000;

const char* stateName(IndexState s) {
    switch (s) {
        case IndexState::Building:
            return "building";
        case IndexState::Ready:
            return "ready";
        case IndexState::Dropping:
            return "dropping";
    }
    return "unknown";
}

std::string entryKey(const std::string& indexPrefixBytes, std::string_view encodedValue, std::string_view id) {
    std::string key;
    key.reserve(indexPrefixBytes.size() + encodedValue.size() + id.size());
    key.append(indexPrefixBytes);
    key.append(encodedValue);
    key.append(id);
    return key;
}

// The entry value one index holds for a document, given the document's
// canonical text (nullopt text = no such document). Read straight from the
// text; only a path that walks through an array needs the document parsed,
// and then it is parsed at most once per document (`dom` / `domParsed` are
// shared by all of a collection's indexes).
std::optional<std::string> entryValue(const IndexDef& def, std::optional<std::string_view> json, Json& dom,
                                      bool& domParsed) {
    if (!json) {
        return std::nullopt;
    }
    if (auto decided = encodeIndexValueAt(*json, def.quotedSegments)) {
        return std::move(*decided);
    }
    if (!domParsed) {
        if (parseJson(*json, dom)) {
            return std::nullopt;
        }
        domParsed = true;
    }
    Json scratch;
    const Json* v = getPath(dom, def.segments, scratch);
    if (v == nullptr) {
        return std::nullopt;
    }
    return encodeIndexValue(*v);
}

}  // namespace

IndexDecisionConfig DocStore::decisionConfig() const {
    const auto& cfg = timestar::config().docstore;
    IndexDecisionConfig out;
    out.createWastedDocs = static_cast<double>(cfg.index_create_wasted_docs);
    out.maxSelectivity = cfg.index_max_selectivity;
    out.minObservationMs = static_cast<int64_t>(cfg.index_min_observation_seconds) * 1000;
    out.maxPerCollection = cfg.index_max_per_collection;
    return out;
}

seastar::lw_shared_ptr<CollectionState> DocStore::findCollection(std::string_view prefix) {
    if (collections_.empty()) {
        return nullptr;
    }
    auto it = collections_.find(prefix);
    return it == collections_.end() ? nullptr : it->second;
}

seastar::lw_shared_ptr<CollectionState> DocStore::trackCollection(const std::string& prefix, std::string_view ns,
                                                                  std::string_view collection) {
    if (collections_.size() >= kMaxTrackedCollections) {
        evictIdleCollections();
        if (collections_.size() >= kMaxTrackedCollections) {
            return nullptr;
        }
    }
    auto state = seastar::make_lw_shared<CollectionState>();
    state->prefix = prefix;
    state->ns.assign(ns);
    state->collection.assign(collection);
    collections_.emplace(prefix, state);
    return state;
}

void DocStore::evictIdleCollections() {
    // Drop the least recently scanned half of the collections that own no
    // index. Their statistics are a cache: a collection that matters is
    // scanned again and re-tracked.
    std::vector<std::pair<int64_t, std::string>> idle;
    for (auto it = collections_.begin(); it != collections_.end(); ++it) {
        if (it->second->indexes.empty() && !it->second->creationInFlight) {
            idle.emplace_back(it->second->lastScanMs, it->first);
        }
    }
    std::sort(idle.begin(), idle.end());
    for (size_t i = 0; i < idle.size() / 2 + 1 && i < idle.size(); ++i) {
        collections_.erase(idle[i].second);
    }
}

seastar::future<> DocStore::loadCatalogue() {
    const std::string scanPrefix = catalogueScanPrefix();
    std::vector<std::pair<std::string, std::string>> records;
    co_await lsm_.prefixScan(scanPrefix, [&](std::string_view key, std::string_view value) {
        records.emplace_back(std::string(key.substr(scanPrefix.size())), std::string(value));
        return true;
    });
    for (auto& [prefix, value] : records) {
        auto state = seastar::make_lw_shared<CollectionState>();
        state->prefix = prefix;
        if (!decodeCatalogue(value, *state)) {
            docstore_log.error("Unreadable index catalogue record on shard {} — its indexes are ignored",
                               seastar::this_shard_id());
            continue;
        }
        collections_[prefix] = std::move(state);
    }
}

void DocStore::putCatalogue(index::IndexWriteBatch& batch, const CollectionState& state) {
    if (state.indexes.empty()) {
        batch.remove(catalogueKey(state.prefix));
    } else {
        batch.put(catalogueKey(state.prefix), encodeCatalogue(state));
    }
}

void DocStore::maintainIndexes(CollectionState& state, const std::string& prefix, std::string_view id,
                               std::optional<std::string_view> before, std::optional<std::string_view> after,
                               index::IndexWriteBatch& batch) {
    Json beforeDom, afterDom;
    bool beforeParsed = false, afterParsed = false;
    for (auto& def : state.indexes) {
        if (def.state == IndexState::Dropping) {
            continue;
        }
        const auto oldValue = entryValue(def, before, beforeDom, beforeParsed);
        const auto newValue = entryValue(def, after, afterDom, afterParsed);
        if (oldValue == newValue) {
            continue;  // the indexed field did not change: nothing to write
        }
        const std::string ip = indexPrefix(prefix, def.id);
        if (oldValue) {
            batch.remove(entryKey(ip, *oldValue, id));
            if (def.entries > 0) {
                --def.entries;
            }
        }
        if (newValue) {
            batch.put(entryKey(ip, *newValue, id), std::string());
            ++def.entries;
        }
    }
}

void DocStore::recordScan(const std::string& prefix, std::string_view ns, std::string_view collection,
                          const Matcher& matcher, uint64_t examined, uint64_t examinedBytes,
                          const std::vector<uint64_t>& perConditionMatched, bool complete, bool fromStart) {
    const auto& cfg = timestar::config().docstore;
    if (cfg.index_mode == "off") {
        return;
    }
    auto state = findCollection(prefix);
    if (!state) {
        // The size gate: a collection is worth tracking only once a scan of it
        // has had to read a meaningful amount. Almost none ever do.
        if (!fromStart || examinedBytes < cfg.index_min_collection_bytes) {
            return;
        }
        state = trackCollection(prefix, ns, collection);
        if (!state) {
            return;
        }
    }
    const int64_t now = nowMs();
    state->lastScanMs = now;
    if (fromStart) {
        state->scanAccDocs = 0;
        state->scanAccBytes = 0;
    }
    state->scanAccDocs += examined;
    state->scanAccBytes += examinedBytes;
    if (complete) {
        state->approxDocs = state->scanAccDocs;
        state->approxBytes = state->scanAccBytes;
    } else {
        state->approxDocs = std::max(state->approxDocs, state->scanAccDocs);
        state->approxBytes = std::max(state->approxBytes, state->scanAccBytes);
    }
    if (state->approxBytes < cfg.index_min_collection_bytes) {
        return;  // shrank back under the gate
    }

    const auto& conditions = matcher.conditions();
    if (perConditionMatched.size() != conditions.size() || examined == 0) {
        return;
    }
    const double halfLifeMs = static_cast<double>(cfg.index_stats_half_life_seconds) * 1000.0;
    for (size_t i = 0; i < conditions.size(); ++i) {
        const auto& c = conditions[i];
        if (c.path == "id" || !isIndexableCondition(c)) {
            continue;
        }
        auto it = state->stats.find(c.path);
        if (it == state->stats.end()) {
            if (state->stats.size() >= kMaxTrackedPaths) {
                continue;
            }
            it = state->stats.emplace(c.path, PathStats{}).first;
            it.value().firstSeenMs = now;
        }
        auto& s = it.value();
        s.decayTo(now, halfLifeMs);
        s.examined += static_cast<double>(examined);
        s.matched += static_cast<double>(std::min(perConditionMatched[i], examined));
        if (fromStart) {
            s.scans += 1;
        }
    }
    considerIndexCreation(state);
}

void DocStore::considerIndexCreation(seastar::lw_shared_ptr<CollectionState> state) {
    if (timestar::config().docstore.index_mode != "auto" || state->creationInFlight || !open_) {
        return;
    }
    auto paths = recommendIndexes(*state, decisionConfig(), nowMs());
    if (paths.empty()) {
        return;
    }
    state->creationInFlight = true;
    ++indexCreationsPending_;
    // A named coroutine taking its arguments by value, NOT a capturing lambda:
    // a lambda's captures die when the call that started it returns, which is
    // long before a coroutine that suspends on the partition lock is done.
    (void)createRecommendedIndexes(std::move(state), std::move(paths));
}

seastar::future<> DocStore::createRecommendedIndexes(seastar::lw_shared_ptr<CollectionState> state,
                                                     std::vector<std::string> paths) {
    try {
        auto holder = gate_.hold();  // throws if the store is stopping
        for (auto& path : paths) {
            docstore_log.info("Creating automatic index on \"{}\" of {}/{} (shard {})", path, state->ns,
                              state->collection, seastar::this_shard_id());
            auto lock = co_await locks_.acquire(state->prefix);
            (void)co_await createIndexLocked(state, std::move(path), true);
        }
    } catch (...) {
        docstore_log.warn("Automatic index creation for {}/{} failed: {}", state->ns, state->collection,
                          std::current_exception());
    }
    state->creationInFlight = false;
    --indexCreationsPending_;
    indexTasksIdle_.broadcast();
}

seastar::future<Status> DocStore::createIndexLocked(seastar::lw_shared_ptr<CollectionState> state, std::string path,
                                                    bool automatic) {
    if (state->findByPath(path)) {
        co_return Status::Ok;  // already there (or being built)
    }
    if (state->liveIndexCount() >= timestar::config().docstore.index_max_per_collection) {
        co_return Status::BadRequest;
    }
    auto id = state->allocateIndexId();
    if (!id) {
        co_return Status::Unavailable;
    }
    IndexDef def;
    def.id = *id;
    def.setPath(std::move(path));
    def.state = IndexState::Building;
    def.automatic = automatic;
    def.createdMs = nowMs();
    def.lastUsedMs = def.createdMs;
    def.persistedLastUsedMs = def.createdMs;
    state->indexes.push_back(std::move(def));

    // From this record on, every write to the collection maintains the index.
    index::IndexWriteBatch batch;
    putCatalogue(batch, *state);
    try {
        co_await lsm_.writeBatch(std::move(batch));
        co_await lsm_.syncDurable();
    } catch (...) {
        state->indexes.pop_back();
        throw;
    }
    startIndexTask(state, *id);
    co_return Status::Ok;
}

seastar::future<Status> DocStore::createIndex(std::string_view ns, std::string_view collection, std::string_view path,
                                              bool automatic) {
    if (!open_) {
        co_return Status::Unavailable;
    }
    if (checkAddr(ItemAddr{ns, collection, {}, {}}, false) || path.empty() || path == "id" ||
        path.size() > kMaxNameBytes) {
        co_return Status::BadRequest;
    }
    const auto prefix = partitionPrefix(ns, collection);
    auto lock = co_await locks_.acquire(prefix);
    auto state = findCollection(prefix);
    if (!state) {
        state = trackCollection(prefix, ns, collection);
        if (!state) {
            co_return Status::Unavailable;
        }
    }
    co_return co_await createIndexLocked(state, std::string(path), automatic);
}

seastar::future<Status> DocStore::dropIndex(std::string_view ns, std::string_view collection, std::string_view path) {
    if (!open_) {
        co_return Status::Unavailable;
    }
    const auto prefix = partitionPrefix(ns, collection);
    auto lock = co_await locks_.acquire(prefix);
    auto state = findCollection(prefix);
    IndexDef* def = state ? state->findByPath(path) : nullptr;
    if (!def) {
        co_return Status::NotFound;
    }
    // Retire the definition first: queries stop using it and writes stop
    // maintaining it before a single entry is deleted.
    def->state = IndexState::Dropping;
    const uint8_t id = def->id;
    index::IndexWriteBatch batch;
    putCatalogue(batch, *state);
    co_await lsm_.writeBatch(std::move(batch));
    co_await lsm_.syncDurable();
    startIndexTask(state, id);
    co_return Status::Ok;
}

void DocStore::startIndexTask(seastar::lw_shared_ptr<CollectionState> state, uint8_t indexId) {
    IndexDef* def = state->findIndex(indexId);
    if (!def || def->taskRunning || def->state == IndexState::Ready) {
        return;
    }
    def->taskRunning = true;
    ++indexTasksRunning_;
    const bool building = def->state == IndexState::Building;
    (void)seastar::try_with_gate(gate_,
                                 [this, state, indexId, building] {
                                     return seastar::with_scheduling_group(bgGroup_, [this, state, indexId, building] {
                                         return building ? backfillIndex(state, indexId)
                                                         : dropIndexEntries(state, indexId);
                                     });
                                 })
        .handle_exception([state, indexId](std::exception_ptr ep) {
            docstore_log.warn("Index task for {}/{} (index {}) failed: {} — it will be retried", state->ns,
                              state->collection, indexId, ep);
        })
        .finally([this, state, indexId, building] {
            IndexDef* d = state->findIndex(indexId);
            if (d) {
                d->taskRunning = false;
            }
            --indexTasksRunning_;
            // An index dropped while it was still building: the backfill has
            // just stepped aside, so the drop (which found a task already
            // running and could not start its own) starts now.
            if (building && d && d->state == IndexState::Dropping && open_) {
                startIndexTask(state, indexId);
            }
            if (indexTasksRunning_ == 0) {
                indexTasksIdle_.broadcast();
            }
        });
}

seastar::future<> DocStore::backfillIndex(seastar::lw_shared_ptr<CollectionState> state, uint8_t indexId) {
    const auto& cfg = timestar::config().docstore;
    const auto tp = tablePrefix(state->prefix, {});
    const std::string end = prefixEnd(tp);
    const std::string ip = indexPrefix(state->prefix, indexId);
    static constexpr size_t kChunkBytes = 1024 * 1024;

    while (open_) {
        {
            // One chunk per lock acquisition: a write to the collection waits
            // for at most one chunk, and sees an index that already covers
            // everything up to the cursor.
            auto lock = co_await locks_.acquire(state->prefix);
            IndexDef* def = state->findIndex(indexId);
            if (!def || def->state != IndexState::Building) {
                co_return;
            }
            std::string start = tp;
            if (!def->backfillCursor.empty()) {
                start.append(def->backfillCursor);
                start.push_back('\0');
            }
            index::IndexWriteBatch batch;
            const size_t maxDocs = std::max<uint32_t>(1, cfg.index_backfill_chunk_docs);
            batch.reserve(std::min<size_t>(maxDocs, 1024) + 1);
            size_t docsSeen = 0;
            size_t bytes = 0;
            uint64_t added = 0;
            std::string lastId;
            const auto quotedSegments = def->quotedSegments;
            const auto segments = def->segments;
            co_await lsm_.scanRange(start, end, [&](std::string_view key, std::string_view value) {
                auto view = decodeValue(value);
                if (view && view->format == ValueFormat::JsonDoc) {
                    const std::string_view id = key.substr(tp.size());
                    ++docsSeen;
                    bytes += view->payload.size();
                    lastId.assign(id);
                    if (auto decided = encodeIndexValueAt(view->payload, quotedSegments)) {
                        if (*decided) {
                            batch.put(entryKey(ip, **decided, id), std::string());
                            ++added;
                        }
                    } else {
                        Json dom;
                        if (!parseJson(view->payload, dom)) {
                            Json scratch;
                            if (const Json* v = getPath(dom, segments, scratch)) {
                                if (auto enc = encodeIndexValue(*v)) {
                                    batch.put(entryKey(ip, *enc, id), std::string());
                                    ++added;
                                }
                            }
                        }
                    }
                }
                return docsSeen < maxDocs && bytes < kChunkBytes;
            });

            // The scan suspended: re-resolve the definition before touching it.
            def = state->findIndex(indexId);
            if (!def || def->state != IndexState::Building) {
                co_return;
            }
            if (docsSeen == 0) {
                def->state = IndexState::Ready;
                def->backfillCursor.clear();
                def->lastUsedMs = nowMs();
                def->persistedLastUsedMs = def->lastUsedMs;
                putCatalogue(batch, *state);
                co_await lsm_.writeBatch(std::move(batch));
                co_await lsm_.syncDurable();
                ++stats_.indexesBuilt;
                docstore_log.info("Index on \"{}\" of {}/{} is ready ({} entries, shard {})", def->path, state->ns,
                                  state->collection, def->entries, seastar::this_shard_id());
                co_return;
            }
            def->backfillCursor = std::move(lastId);
            def->entries += added;
            putCatalogue(batch, *state);
            co_await lsm_.writeBatch(std::move(batch));
        }
        co_await seastar::coroutine::maybe_yield();
    }
}

seastar::future<> DocStore::dropIndexEntries(seastar::lw_shared_ptr<CollectionState> state, uint8_t indexId) {
    const std::string ip = indexPrefix(state->prefix, indexId);
    static constexpr size_t kBatch = 1000;
    while (open_) {
        {
            auto lock = co_await locks_.acquire(state->prefix);
            std::vector<std::string> keys;
            co_await lsm_.prefixScan(ip, [&](std::string_view key, std::string_view) {
                keys.emplace_back(key);
                return keys.size() < kBatch;
            });
            index::IndexWriteBatch batch;
            if (keys.empty()) {
                auto& defs = state->indexes;
                defs.erase(std::remove_if(defs.begin(), defs.end(),
                                          [indexId](const IndexDef& d) {
                                              return d.id == indexId && d.state == IndexState::Dropping;
                                          }),
                           defs.end());
                putCatalogue(batch, *state);
                co_await lsm_.writeBatch(std::move(batch));
                co_await lsm_.syncDurable();
                ++stats_.indexesDropped;
                co_return;
            }
            batch.reserve(keys.size());
            for (auto& key : keys) {
                batch.remove(std::move(key));
            }
            co_await lsm_.writeBatch(std::move(batch));
        }
        co_await seastar::coroutine::maybe_yield();
    }
}

seastar::future<> DocStore::waitForIndexTasks() {
    while (indexTasksRunning_ > 0 || indexCreationsPending_ > 0) {
        co_await indexTasksIdle_.wait();
    }
}

seastar::future<> DocStore::runIndexMaintenance() {
    if (!open_) {
        co_return;
    }
    const auto& cfg = timestar::config().docstore;
    const int64_t idleMs = static_cast<int64_t>(cfg.index_idle_days) * 86400 * 1000;
    std::vector<seastar::lw_shared_ptr<CollectionState>> states;
    states.reserve(collections_.size());
    for (auto it = collections_.begin(); it != collections_.end(); ++it) {
        if (!it->second->indexes.empty()) {
            states.push_back(it->second);
        }
    }
    for (auto& state : states) {
        if (!open_) {
            co_return;
        }
        auto lock = co_await locks_.acquire(state->prefix);
        const int64_t now = nowMs();
        bool dirty = false;
        std::vector<uint8_t> toStart;
        for (auto& def : state->indexes) {
            if (def.state == IndexState::Ready) {
                // An automatic index nobody has used for the idle period goes.
                // (Only in auto mode: an operator who turned the mode down
                // does not expect indexes to start disappearing.)
                if (def.automatic && cfg.index_mode == "auto" && idleMs > 0 && now - def.lastUsedMs > idleMs) {
                    docstore_log.info("Dropping idle index on \"{}\" of {}/{} (shard {})", def.path, state->ns,
                                      state->collection, seastar::this_shard_id());
                    def.state = IndexState::Dropping;
                    dirty = true;
                    toStart.push_back(def.id);
                } else if (def.lastUsedMs - def.persistedLastUsedMs >= kLastUsedPersistMs) {
                    def.persistedLastUsedMs = def.lastUsedMs;
                    dirty = true;
                }
            } else if (!def.taskRunning) {
                toStart.push_back(def.id);  // an interrupted backfill or drop
            }
        }
        if (dirty) {
            index::IndexWriteBatch batch;
            putCatalogue(batch, *state);
            co_await lsm_.writeBatch(std::move(batch));
            co_await lsm_.syncDurable();
        }
        for (uint8_t id : toStart) {
            startIndexTask(state, id);
        }
    }
    if (collections_.size() > kMaxTrackedCollections / 2) {
        evictIdleCollections();
    }
}

CollectionIndexReport DocStore::indexReport(std::string_view ns, std::string_view collection) {
    CollectionIndexReport report;
    auto state = findCollection(partitionPrefix(ns, collection));
    if (!state) {
        return report;
    }
    report.tracked = true;
    report.approxDocs = state->approxDocs;
    report.approxBytes = state->approxBytes;
    for (const auto& d : state->indexes) {
        IndexInfo info;
        info.id = d.id;
        info.path = d.path;
        info.state = stateName(d.state);
        info.automatic = d.automatic;
        info.createdMs = d.createdMs;
        info.lastUsedMs = d.lastUsedMs;
        info.entries = d.entries;
        info.uses = d.uses;
        report.indexes.push_back(std::move(info));
    }
    const auto recommended = recommendIndexes(*state, decisionConfig(), nowMs());
    for (auto it = state->stats.begin(); it != state->stats.end(); ++it) {
        PathUsage u;
        u.path = it->first;
        u.examined = it->second.examined;
        u.matched = it->second.matched;
        u.scans = it->second.scans;
        u.recommended = std::find(recommended.begin(), recommended.end(), u.path) != recommended.end();
        report.usage.push_back(std::move(u));
    }
    std::sort(report.usage.begin(), report.usage.end(),
              [](const PathUsage& a, const PathUsage& b) { return a.path < b.path; });
    return report;
}

seastar::future<std::optional<DocStore::FindOutcome>> DocStore::findByIndex(
    const std::string& prefix, const Matcher& matcher, const std::optional<std::string>& after, FindBudget budget,
    FindSink sink, seastar::lw_shared_ptr<CollectionState> state) {
    // Pick the condition to drive the lookup: an equality if there is one
    // (its ids arrive already sorted), otherwise the first usable range.
    const auto& conditions = matcher.conditions();
    const Matcher::Condition* chosen = nullptr;
    uint8_t chosenId = 0;
    IndexRange range;
    for (const auto& c : conditions) {
        if (c.path == "id" || !isIndexableCondition(c)) {
            continue;
        }
        IndexDef* def = state->findByPath(c.path);
        if (!def || def->state != IndexState::Ready) {
            continue;
        }
        IndexRange r = indexRangeFor(c);
        if (!chosen || (r.pointLookup && !range.pointLookup) || r.empty) {
            chosen = &c;
            chosenId = def->id;
            range = std::move(r);
            if (range.empty || range.pointLookup) {
                break;
            }
        }
    }
    if (!chosen) {
        co_return std::nullopt;
    }

    FindOutcome out;
    out.explain.route = "index";
    out.explain.indexPath = chosen->path;
    auto touch = [&] {
        if (IndexDef* def = state->findIndex(chosenId)) {
            def->lastUsedMs = nowMs();
            ++def->uses;
        }
        ++stats_.indexQueries;
    };
    if (range.empty) {
        touch();
        co_return out;  // the condition can match nothing at all
    }

    // Collect candidate ids. If the index does not narrow the collection
    // enough, reading the candidates one by one costs more than a scan.
    const auto& cfg = timestar::config().docstore;
    const uint64_t maxCandidates = std::max<uint64_t>(
        1024, static_cast<uint64_t>(static_cast<double>(state->approxDocs) * cfg.index_max_candidate_fraction));
    const std::string ip = indexPrefix(prefix, chosenId);
    std::string scanStart = ip + range.start;
    if (after && range.pointLookup) {
        // Point lookup entries share one encoded value prefix, so ids arrive
        // sorted and we can seek straight past the cursor.
        scanStart.append(*after);
        scanStart.push_back('\0');
    }
    const std::string scanEnd = range.end.empty() ? prefixEnd(ip) : ip + range.end;
    std::string idArena;
    std::vector<std::pair<uint32_t, uint32_t>> idSpans;
    idArena.reserve(1024);
    idSpans.reserve(64);
    bool tooMany = false;
    auto collectId = [&](std::string_view key, std::string_view) -> bool {
        auto parts = splitIndexEntry(key.substr(ip.size()));
        if (!parts) {
            return true;
        }
        if (after && parts->second <= std::string_view(*after)) {
            return true;
        }
        if (idSpans.size() >= maxCandidates) {
            tooMany = true;
            return false;
        }
        const uint32_t off = static_cast<uint32_t>(idArena.size());
        idArena.append(parts->second);
        idSpans.emplace_back(off, static_cast<uint32_t>(parts->second.size()));
        return true;
    };
    if (!lsm_.tryScanRangeSync(scanStart, scanEnd, collectId)) {
        idArena.clear();
        idSpans.clear();
        tooMany = false;
        co_await lsm_.scanRange(scanStart, scanEnd, collectId);
    }
    if (tooMany) {
        ++stats_.indexFallbacks;
        co_return std::nullopt;
    }
    auto spanView = [&idArena](const std::pair<uint32_t, uint32_t>& sp) {
        return std::string_view(idArena.data() + sp.first, sp.second);
    };
    if (!range.pointLookup) {
        std::sort(idSpans.begin(), idSpans.end(),
                  [&](const auto& a, const auto& b) { return spanView(a) < spanView(b); });
    }
    // A truncated-string bucket or a range can name one id more than once only
    // through a stale entry; either way a document is returned once.
    idSpans.erase(std::unique(idSpans.begin(), idSpans.end(),
                              [&](const auto& a, const auto& b) { return spanView(a) == spanView(b); }),
                  idSpans.end());

    uint64_t returnedBytes = 0;
    std::string keyBuf = tablePrefix(prefix, {});
    const size_t keyBaseLen = keyBuf.size();
    bool concatReserved = false;
    for (size_t idx = 0; idx < idSpans.size(); ++idx) {
        const std::string_view id = spanView(idSpans[idx]);
        keyBuf.resize(keyBaseLen);
        keyBuf.append(id);
        std::string_view rawVal;
        bool found = false;
        std::optional<std::string> ownedStored;
        if (!lsm_.tryGetView(keyBuf, rawVal, found)) {
            ownedStored = co_await lsm_.get(keyBuf);
            if (ownedStored) {
                rawVal = *ownedStored;
                found = true;
            }
        }
        if (!found) {
            continue;  // stale entry: the document is gone
        }
        auto view = decodeValue(rawVal);
        if (!view || view->format != ValueFormat::JsonDoc) {
            continue;
        }
        ++out.explain.examined;
        out.explain.examinedBytes += view->payload.size();
        // The index only nominated this document: the whole query decides.
        {
            Json doc;
            bool parsed = false;
            bool matched = false;
            if (!matcher.mayMatchRaw(view->payload)) {
                matched = false;
            } else if (auto decided = matcher.matchesRaw(view->payload)) {
                matched = *decided;
            } else if (!parseJson(view->payload, doc)) {
                parsed = true;
                matched = matcher.matches(doc);
            }
            if (matched && sink.keepParsed && !parsed) {
                matched = !parseJson(view->payload, doc);
                parsed = matched;
            }
            if (matched) {
                if (sink.concat && !concatReserved && idSpans.size() > 1) {
                    const size_t est = std::min<size_t>(
                        idSpans.size() * (view->payload.size() + 2),
                        static_cast<size_t>(std::min<uint64_t>(budget.returnBytes + 64, 16 * 1024 * 1024)));
                    sink.concat->reserve(sink.concat->size() + est);
                    concatReserved = true;
                }
                returnedBytes += view->payload.size();
                emitFound(out, sink, id, view->rev, view->payload, doc, parsed);
            }
        }
        if ((budget.limit && out.matched >= budget.limit) || returnedBytes >= budget.returnBytes ||
            out.explain.examinedBytes >= budget.scanBytes) {
            if (idx + 1 < idSpans.size()) {
                out.more = true;
                out.nextAfter.assign(id);
            }
            break;
        }
    }
    out.explain.returned = out.matched;
    stats_.docsExamined += out.explain.examined;
    stats_.docsReturned += out.matched;
    touch();
    co_return out;
}

}  // namespace timestar::docstore
