#include "engine.hpp"

#include "aggregator.hpp"
#include "key_encoding.hpp"
#include "logger.hpp"
#include "logging_config.hpp"
#include "placement_table.hpp"
#include "query_runner.hpp"
#include "series_key.hpp"
#include "shard_count.hpp"
#include "tsm_compactor.hpp"
#include "tsm_writer.hpp"
#include "util.hpp"
#include "value_coercion.hpp"       // lossless coercion into a series' bound type
#include "value_type_dispatch.hpp"  // dispatchValueType / valueTypeOf / valueTypeName

#include <tsl/robin_map.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <ranges>
#include <seastar/core/reactor.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/later.hh>
#include <unordered_set>
#include <vector>

namespace fs = std::filesystem;

Engine::Engine() : index(seastar::this_shard_id()) {
    shardId = seastar::this_shard_id();
    // Directory creation moved to init() to avoid blocking the reactor thread
};

seastar::future<> Engine::init() {
    co_await createDirectoryStructure();
    co_await index.open();
    co_await tsmFileManager.init();
    // Order-independent handshake: the server creates scheduling groups AFTER
    // init(), in which case setIOSchedulingGroups() does the forwarding. Tests
    // and embedders that create them first are covered here.
    if (_schedulingGroupsCreated) {
        tsmFileManager.setCompactionGroup(_compactionGroup);
        tsmFileManager.setFlushGroup(_flushGroup);
    }
    // Wire retention into the PRODUCTION compaction path.
    //
    // Must come after tsmFileManager.init(), which is where the compactor is
    // constructed. Without this, TTL trimming and downsampling are dead code:
    // every merge ran with an empty policy map, so expired points survived in
    // any file that was not wholly expired, and the fold never happened at all.
    //
    // Lifetime: the compactor is owned by tsmFileManager, itself a member of
    // this Engine, and stop() closes the retention gate and stops the
    // compaction loop before any member teardown — so a provider capturing
    // `this` cannot outlive the Engine.
    if (auto* compactor = tsmFileManager.getCompactor()) {
        compactor->setRetentionContextProvider(
            [this](const std::vector<SeriesId128>& seriesIds) { return buildCompactionRetentionContext(seriesIds); },
            [this] { return hasActionableRetentionPolicy(); });
    }

    co_await walFileManager.init(*this, tsmFileManager);

    // Must follow both of the above: the day-bitmap repair reads per-series time
    // bounds from the TSM sparse index, and WAL replay has by now converted every
    // recovered store into a TSM file, so replayed points are covered too.
    co_await rebuildDayBitmaps();

    // Register per-shard Prometheus metrics
    _metrics.setup(*this);

    // Retention policy loading is done post-startup via loadAndBroadcastRetentionPolicies()
    // after setShardedRef() has been called on all shards.

    // The background compaction loop is now REQUIRED, not optional. writeMemstore()
    // no longer compacts inline (that coupling is what let a deep tier merge hold
    // the WAL conversion slot and stall ingest), so this loop is the only thing
    // that merges tiers. It is started by startBackgroundCompaction() rather than
    // here, because it must not run until the scheduling groups exist -- otherwise
    // merges would land in `main` and preempt foreground writes, which is exactly
    // the failure being fixed.
};

seastar::future<> Engine::startBackgroundCompaction() {
    if (!_schedulingGroupsCreated) {
        // Refuse rather than silently running merges in `main`. Starting the
        // loop before the groups exist reintroduces the exact regression this
        // path was added to prevent.
        timestar::compactor_log.warn("Shard {}: background compaction not started -- scheduling groups not yet set",
                                     shardId);
        co_return;
    }
    co_await tsmFileManager.startCompactionLoop();
}

seastar::future<> Engine::createDirectoryStructure() {
    std::string shardPath = basePath() + "/tsm";
    // Wrap blocking std::filesystem call in seastar::async to avoid
    // blocking the Seastar reactor thread.
    co_await seastar::async([&shardPath]() { fs::create_directories(shardPath); });
}

std::string Engine::basePath() {
    return timestar::shardDataPath(shardId);
}

seastar::future<> Engine::stop() {
    auto stopStart = std::chrono::steady_clock::now();
    auto elapsedMs = [&]() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stopStart)
            .count();
    };

    timestar::engine_log.info("[ENGINE_STOP] Starting shutdown on shard {}", shardId);

    if (!_insertGate.is_closed()) {
        timestar::engine_log.info("[ENGINE_STOP] Closing insert gate ({} in-flight) on shard {}",
                                  _insertGate.get_count(), shardId);
        co_await _insertGate.close();
        timestar::engine_log.info("[ENGINE_STOP] Insert gate closed ({}ms) on shard {}", elapsedMs(), shardId);
    }

    if (!_streamingGate.is_closed()) {
        co_await _streamingGate.close();
        timestar::engine_log.info("[ENGINE_STOP] Streaming gate closed ({}ms) on shard {}", elapsedMs(), shardId);
    }

    if (shardId == 0) {
        _retentionTimer.cancel();
    }
    if (!_retentionGate.is_closed()) {
        co_await _retentionGate.close();
        if (shardId == 0) {
            timestar::engine_log.info("[ENGINE_STOP] Retention drained ({}ms) on shard 0", elapsedMs());
        }
    }

    co_await tsmFileManager.stopCompactionLoop();
    timestar::engine_log.info("[ENGINE_STOP] Compaction loop stopped ({}ms) on shard {}", elapsedMs(), shardId);

    co_await tsmFileManager.stop();
    timestar::engine_log.info("[ENGINE_STOP] TSM files closed ({}ms) on shard {}", elapsedMs(), shardId);

    co_await walFileManager.close();
    timestar::engine_log.info("[ENGINE_STOP] WAL closed ({}ms) on shard {}", elapsedMs(), shardId);

    co_await index.close();
    timestar::engine_log.info("[ENGINE_STOP] Index closed ({}ms) on shard {}", elapsedMs(), shardId);

    timestar::engine_log.info("[ENGINE_STOP] Shutdown complete ({}ms) on shard {}", elapsedMs(), shardId);
}

template <class T>
seastar::future<> Engine::insert(TimeStarInsert<T> insertRequest, bool skipMetadataIndexing) {
    auto holder = _insertGate.hold();

    rejectIfIngestBacklogged();

    ++_metrics.inserts_total;
    _metrics.insert_points_total += insertRequest.values.size();

    LOG_INSERT_PATH(timestar::engine_log, debug,
                    "[ENGINE] Insert called for series: '{}', measurement: '{}', field: '{}', {} values",
                    insertRequest.seriesKey(), insertRequest.measurement, insertRequest.field,
                    insertRequest.values.size());

    // Enforce the series type binding here too. This overload has no production
    // callers (everything routes through insertBatch), but leaving a public
    // entry point unguarded is how the invariant gets lost later.
    {
        std::vector<TimeStarInsert<T>> one;
        one.push_back(std::move(insertRequest));
        auto kept = co_await enforceSeriesTypes<T>(std::move(one));
        if (kept.empty()) {
            // Converted into the bound type and already stored via insertBatch.
            co_return;
        }
        insertRequest = std::move(kept.front());
    }

    // Index metadata locally — each shard maintains its own NativeIndex
    // for the series it owns. Schema changes are broadcast via indexMetadataSync.
    if (!skipMetadataIndexing) {
        LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Indexing metadata locally for series: '{}'",
                        insertRequest.seriesKey());
    }
    // The caller's hint cannot replace validation of the owning shard's
    // metadata and LocalId. indexInsert already has an allocation-free hot path.
    co_await index.indexInsert(insertRequest);
    co_await index.sync();

    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Processing data storage for series: '{}'",
                    insertRequest.seriesKey());

    // Notify streaming subscribers BEFORE WAL insert, because the WAL+MemoryStore
    // path moves data out of the insert (insertMemory takes by rvalue).
    if (_subscriptionManager.hasSubscribers(insertRequest.measurement)) {
        auto remotes = _subscriptionManager.notifySubscribers(insertRequest.measurement, insertRequest.getTags(),
                                                              insertRequest.field, insertRequest.getTimestamps(),
                                                              insertRequest.values);
        for (auto& rd : remotes) {
            if (shardedRef) {
                (void)seastar::with_gate(_streamingGate, [this, rd = std::move(rd)]() mutable {
                    return shardedRef
                        ->invoke_on(rd.targetShard,
                                    [subId = rd.subscriptionId, b = std::move(rd.batch)](Engine& engine) mutable {
                                        engine.getSubscriptionManager().deliverBatch(subId, std::move(b));
                                        return seastar::make_ready_future<>();
                                    })
                        .handle_exception([](std::exception_ptr ep) {
                            try {
                                std::rethrow_exception(ep);
                            } catch (const std::exception& e) {
                                timestar::engine_log.warn("[STREAM] Cross-shard delivery failed: {}", e.what());
                            } catch (...) {
                                timestar::engine_log.warn("[STREAM] Cross-shard delivery failed: unknown error");
                            }
                        });
                }).handle_exception([](std::exception_ptr) {
                    // Gate is closed (shutting down) — delivery silently dropped, which is correct
                });
            }
        }
    }

    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Starting WAL insert for single series");
    co_await walFileManager.insert(insertRequest);
    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] WAL insert completed for single series");
}

seastar::future<std::optional<TSMValueType>> Engine::resolveSeriesType(const SeriesId128& seriesId) {
    // 1. Hot path: shard-local cache, one hash lookup, no suspension.
    if (auto it = _seriesTypeCache.find(seriesId); it != _seriesTypeCache.end()) {
        co_return it->second;
    }

    // 2. Synchronous oracles. Same probe order as isNonNumericSeries(): memory
    //    first because it is a pure hash lookup, then TSM (bloom + sparse
    //    index, no disk I/O). A series is exactly one type per source, so the
    //    first source that knows it decides.
    if (auto t = walFileManager.getSeriesType(seriesId)) {
        cacheSeriesType(seriesId, *t);
        co_return t;
    }
    if (auto t = tsmFileManager.getSeriesType(seriesId)) {
        cacheSeriesType(seriesId, *t);
        co_return t;
    }

    // 3. Durable binding. Only reached for a series neither memory nor TSM can
    //    see — e.g. one written on a previous boot whose data has since aged
    //    out. Paying an LSM read solely here keeps the hot path suspension-free.
    if (auto t = co_await index.getSeriesValueType(seriesId)) {
        cacheSeriesType(seriesId, *t);
        co_return t;
    }

    // 4. Genuinely unknown: first write for this series.
    co_return std::nullopt;
}

seastar::future<> Engine::bindSeriesType(const SeriesId128& seriesId, TSMValueType type) {
    co_await index.putSeriesValueType(seriesId, type);
    cacheSeriesType(seriesId, type);
}

template <class T>
seastar::future<std::vector<TimeStarInsert<T>>> Engine::enforceSeriesTypes(std::vector<TimeStarInsert<T>> requests) {
    constexpr TSMValueType kIncoming = timestar::valueTypeOf<T>();

    std::vector<TimeStarInsert<T>> kept;
    kept.reserve(requests.size());

    // Requests bound to some other type, grouped by that type. Converted and
    // re-inserted below.
    std::vector<TimeStarInsert<double>> asDouble;
    std::vector<TimeStarInsert<bool>> asBool;
    std::vector<TimeStarInsert<std::string>> asString;
    std::vector<TimeStarInsert<int64_t>> asInteger;

    std::vector<std::string> rejections;

    // Bindings for series seen for the first time in THIS request. Held back
    // until the whole request is known to be acceptable, so a rejected request
    // leaves nothing behind — not even a binding. Consulted during the loop so
    // that two elements for the same new series agree on one type rather than
    // both claiming to be first.
    std::unordered_map<SeriesId128, TSMValueType, SeriesId128::Hash> pendingBinds;

    for (auto& req : requests) {
        const SeriesId128 seriesId = req.seriesId128();
        auto bound = co_await resolveSeriesType(seriesId);
        if (!bound.has_value()) {
            if (auto p = pendingBinds.find(seriesId); p != pendingBinds.end())
                bound = p->second;
        }

        if (!bound.has_value()) {
            // First write wins: this is what the series is from now on.
            pendingBinds.emplace(seriesId, kIncoming);
            kept.push_back(std::move(req));
            continue;
        }
        if (*bound == kIncoming) {
            kept.push_back(std::move(req));
            continue;
        }

        // Bound to a different type. Convert losslessly or reject the whole
        // series batch — part-accepting would leave the caller unable to tell
        // which points landed.
        auto convert = [&]<class U>() -> bool {
            TimeStarInsert<U> out(req.measurement, req.field);
            out.setSharedTags(std::make_shared<const std::map<std::string, std::string>>(req.getTags()));
            if (req.sharedTimestampBatch())
                out.setSharedTimestamps(req.sharedTimestampBatch());
            else
                out.setSharedTimestamps(std::make_shared<const std::vector<uint64_t>>(req.getTimestamps()));
            out.setCachedSeriesId128(seriesId);
            out.values.reserve(req.values.size());
            for (size_t i = 0; i < req.values.size(); ++i) {
                // Bind to T explicitly: std::vector<bool> yields a proxy
                // reference, which would deduce the wrong source type.
                const T v = req.values[i];
                auto c = timestar::coerceValue<U>(v);
                if (!c.has_value()) {
                    rejections.push_back(
                        fmt::format("{} {}: series is bound to type '{}', refusing '{}' value {} "
                                    "(delete the series to re-type it)",
                                    req.measurement, req.field, timestar::valueTypeName(*bound),
                                    timestar::valueTypeName(kIncoming), timestar::describeValue(v)));
                    return false;
                }
                out.values.push_back(std::move(*c));
            }
            if constexpr (std::is_same_v<U, double>)
                asDouble.push_back(std::move(out));
            else if constexpr (std::is_same_v<U, bool>)
                asBool.push_back(std::move(out));
            else if constexpr (std::is_same_v<U, std::string>)
                asString.push_back(std::move(out));
            else
                asInteger.push_back(std::move(out));
            return true;
        };

        timestar::dispatchValueType(*bound, convert);
    }

    if (!rejections.empty()) {
        std::string msg = rejections.front();
        if (rejections.size() > 1)
            msg += fmt::format(" (and {} more type conflicts in this request)", rejections.size() - 1);
        throw std::invalid_argument(msg);
    }

    // Request is acceptable — now make the first-write bindings durable.
    for (const auto& [id, type] : pendingBinds) {
        co_await bindSeriesType(id, type);
    }

    // Re-enter for each converted group. These terminate: a converted batch
    // matches its binding by construction, so it takes the `kept` path.
    if constexpr (!std::is_same_v<T, double>)
        if (!asDouble.empty())
            co_await insertBatch<double>(std::move(asDouble));
    if constexpr (!std::is_same_v<T, bool>)
        if (!asBool.empty())
            co_await insertBatch<bool>(std::move(asBool));
    if constexpr (!std::is_same_v<T, std::string>)
        if (!asString.empty())
            co_await insertBatch<std::string>(std::move(asString));
    if constexpr (!std::is_same_v<T, int64_t>)
        if (!asInteger.empty())
            co_await insertBatch<int64_t>(std::move(asInteger));

    co_return kept;
}

template <class T>
seastar::future<WALTimingInfo> Engine::insertBatch(std::vector<TimeStarInsert<T>> insertRequests) {
    auto holder = _insertGate.hold();

    if (insertRequests.empty()) {
        co_return WALTimingInfo{};  // No work to do
    }

    rejectIfIngestBacklogged();

    // Enforce the per-series type binding BEFORE anything durable happens, so a
    // rejected write leaves no WAL record and no memstore entry, and before
    // subscribers are notified, so a stream never sees a value the store
    // rejected. Recovery is unaffected: WALReader::readAll calls
    // MemoryStore::insertMemory directly and never reaches this method.
    insertRequests = co_await enforceSeriesTypes<T>(std::move(insertRequests));
    if (insertRequests.empty()) {
        co_return WALTimingInfo{};  // everything was converted into other types
    }

    // Update Prometheus metrics for batch inserts
    ++_metrics.inserts_total;
    for (const auto& req : insertRequests) {
        _metrics.insert_points_total += req.getTimestamps().size();
    }

    // The data owner records metadata too. HTTP's known-series cache is an
    // optimization for schema broadcasts, not an authority on durability.
    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Processing batch data storage for {} requests",
                    insertRequests.size());

    // Notify streaming subscribers BEFORE WAL insert, because the WAL+MemoryStore
    // path moves data out of the request elements (insertMemory takes by rvalue).
    // Fast-path: skip the entire loop when there are no subscribers at all.
    if (_subscriptionManager.subscriptionCount() > 0) {
        for (const auto& req : insertRequests) {
            if (_subscriptionManager.hasSubscribers(req.measurement)) {
                auto remotes = _subscriptionManager.notifySubscribers(req.measurement, req.getTags(), req.field,
                                                                      req.getTimestamps(), req.values);
                for (auto& rd : remotes) {
                    if (shardedRef) {
                        (void)seastar::with_gate(_streamingGate, [this, rd = std::move(rd)]() mutable {
                            return shardedRef
                                ->invoke_on(
                                    rd.targetShard,
                                    [subId = rd.subscriptionId, b = std::move(rd.batch)](Engine& engine) mutable {
                                        engine.getSubscriptionManager().deliverBatch(subId, std::move(b));
                                        return seastar::make_ready_future<>();
                                    })
                                .handle_exception([](std::exception_ptr ep) {
                                    try {
                                        std::rethrow_exception(ep);
                                    } catch (const std::exception& e) {
                                        timestar::engine_log.warn("[STREAM] Cross-shard delivery failed: {}", e.what());
                                    } catch (...) {
                                        timestar::engine_log.warn(
                                            "[STREAM] Cross-shard delivery failed: unknown error");
                                    }
                                });
                        }).handle_exception([](std::exception_ptr) {
                            // Gate is closed (shutting down) — delivery silently dropped, which is correct
                        });
                    }
                }
            }
        }
    }

    // Use WAL file manager batch insert
    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Starting unified WAL batch insert for {} requests",
                    insertRequests.size());

#if TIMESTAR_LOG_INSERT_PATH
    auto start_wal_batch = std::chrono::high_resolution_clock::now();
#endif
    // Record day bitmaps for time-scoped discovery (0x0D postings) BEFORE the
    // WAL+MemoryStore insert below: InMemorySeries::insert takes the request by
    // rvalue and moves its timestamps out (takeTimestamps), so after that call
    // req.getTimestamps() is EMPTY and this loop would record nothing. That is
    // exactly what happened in production: the loop ran after the insert, so
    // an established series only ever got day membership from the first-batch
    // MetadataOp span (and from the startup repair) — and went invisible to
    // any time-scoped query whose range started after its last announcement.
    //
    // Recording ahead of the data write is safe: day bitmaps are a superset
    // filter, so membership for a write that then fails at the WAL only costs
    // pruning precision, never correctness. Create metadata on the owning shard
    // too: an HTTP announcement cache must not be the authority for whether a
    // new series has recoverable metadata. One durability barrier covers the
    // entire batch before any data can be acknowledged.
    for (const auto& req : insertRequests) {
        co_await index.indexInsert(req);
    }
    co_await index.sync();

    co_await walFileManager.insertBatch(insertRequests);

    // Create timing info
    WALTimingInfo walTiming;
#if TIMESTAR_LOG_INSERT_PATH
    auto end_wal_batch = std::chrono::high_resolution_clock::now();
    walTiming.walWriteTime = std::chrono::duration_cast<std::chrono::microseconds>(end_wal_batch - start_wal_batch);
#endif
    walTiming.walWriteCount = insertRequests.size();

    co_return walTiming;
}

template <class T>
seastar::future<SeriesId128> Engine::indexMetadata(TimeStarInsert<T> insertRequest) {
    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Indexing metadata for series: '{}' on shard {}",
                    insertRequest.seriesKey(), shardId);
    SeriesId128 seriesId = co_await index.indexInsert(insertRequest);
    co_await index.sync();
    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Metadata indexed, series ID: {}", seriesId.toHex());
    co_return seriesId;
}

seastar::future<> Engine::indexMetadataBatch(const std::vector<MetadataOp>& ops) {
    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Batch indexing metadata for {} ops on shard {}", ops.size(),
                    shardId);
    co_await index.indexMetadataBatch(ops);
    LOG_INSERT_PATH(timestar::engine_log, debug, "[ENGINE] Batch metadata indexing complete on shard {}", shardId);
}

seastar::future<> Engine::indexMetadataSync(std::vector<MetadataOp> metaOps) {
    if (metaOps.empty()) [[unlikely]] {
        co_return;
    }

    if (shardedRef == nullptr) [[unlikely]] {
        timestar::engine_log.warn("[METADATA] No shardedRef, dropping {} metadata ops", metaOps.size());
        co_return;
    }

    // Group MetadataOps by target shard based on series hash
    unsigned shardCount = timestar::shardCount();
    std::vector<std::vector<MetadataOp>> opsByShard(shardCount);

    for (auto& op : metaOps) {
        // The write handler pre-computes op.seriesId with the same hash used for
        // data routing, so metadata lands on the same shard as the data without
        // rebuilding + rehashing the series key here. Fall back to the canonical
        // buildSeriesKey + fromSeriesKey path only if a producer left it unset.
        if (op.seriesId.isZero()) [[unlikely]] {
            op.seriesId = SeriesId128::fromSeriesKey(timestar::buildSeriesKey(op.measurement, op.tags, op.fieldName));
        }
        unsigned targetShard = timestar::routeToCore(op.seriesId);
        opsByShard[targetShard].push_back(std::move(op));
    }

    // Dispatch each group to its owning shard IN PARALLEL (not sequential co_await).
    // Sequential dispatch was a critical scaling bottleneck: N cross-shard RPCs in series.
    std::vector<seastar::future<timestar::index::SchemaUpdate>> futures;
    futures.reserve(shardCount);
    for (unsigned s = 0; s < shardCount; ++s) {
        if (opsByShard[s].empty())
            continue;
        futures.push_back(shardedRef->invoke_on(
            s,
            [ops = std::move(opsByShard[s])](Engine& engine) mutable -> seastar::future<timestar::index::SchemaUpdate> {
                co_return co_await engine.index.indexMetadataBatchWithSchema(ops);
            }));
    }

    timestar::index::SchemaUpdate combined;
    if (!futures.empty()) {
        auto results = co_await seastar::when_all_succeed(futures.begin(), futures.end());
        for (auto& update : results) {
            combined.merge(update);
        }
    }

    // Broadcast schema changes — fire-and-forget (don't block write response).
    // Schema caches are eventually consistent; queries will see updates on next read.
    if (!combined.empty()) {
        (void)seastar::try_with_gate(_insertGate, [this, combined = std::move(combined)]() mutable {
            return broadcastSchemaUpdate(std::move(combined));
        }).handle_exception([](std::exception_ptr ep) {
            try {
                std::rethrow_exception(ep);
            } catch (const seastar::gate_closed_exception&) {
                // Shutting down — safe to discard.
            } catch (const std::exception& e) {
                timestar::engine_log.error("[METADATA] Schema broadcast failed: {}", e.what());
            }
        });
    }
}

seastar::future<> Engine::broadcastSchemaUpdate(timestar::index::SchemaUpdate update) {
    if (!shardedRef || update.empty())
        co_return;
    co_await shardedRef->invoke_on_all([update = std::move(update)](Engine& e) {
        // applySchemaUpdate is now a coroutine: it persists the deltas to the
        // receiving shard's KV store (complete schema replica per shard).
        return e.getIndex().applySchemaUpdate(update);
    });
}

seastar::future<std::optional<VariantQueryResult>> Engine::query(std::string series, uint64_t startTime,
                                                                 uint64_t endTime) {
    // Compute SeriesId128 once and pass through to avoid redundant SHA1 hashing
    SeriesId128 seriesId = SeriesId128::fromSeriesKey(series);
    co_return co_await query(std::move(series), seriesId, startTime, endTime);
}

seastar::future<std::optional<VariantQueryResult>> Engine::query(std::string series, const SeriesId128& seriesId,
                                                                 uint64_t startTime, uint64_t endTime) {
    QueryRunner runner(&tsmFileManager, &walFileManager);
    try {
        co_return co_await runner.runQuery(series, seriesId, startTime, endTime);
    } catch (const SeriesNotFoundException&) {
        co_return std::nullopt;
    }
}

seastar::future<std::optional<timestar::PushdownResult>> Engine::queryAggregated(
    [[maybe_unused]] const std::string& seriesKey, const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime,
    uint64_t aggregationInterval, timestar::AggregationMethod method, bool foldNoInterval, bool boolLatestAsNumeric) {
    QueryRunner runner(&tsmFileManager, &walFileManager);
    co_return co_await runner.queryTsmAggregated(seriesId, startTime, endTime, aggregationInterval, method,
                                                 foldNoInterval, boolLatestAsNumeric);
}

std::optional<TSMValueType> Engine::localSeriesValueType(const SeriesId128& seriesId) {
    QueryRunner runner(&tsmFileManager, &walFileManager);
    return runner.localSeriesValueType(seriesId);
}

// True when a series is non-numeric (Boolean or String).  A series is exactly
// one type across every source, so the first source that knows it decides;
// memory is probed first because it is a pure hash lookup.
static bool isNonNumericSeries(const std::vector<seastar::shared_ptr<MemoryStore>>& pinnedStores,
                               const std::vector<seastar::shared_ptr<TSM>>& tsmFiles, const SeriesId128& seriesId) {
    for (const auto& store : pinnedStores) {
        if (auto type = store->getSeriesType(seriesId))
            return isNonNumericValueType(*type);
    }
    for (const auto& tsmFile : tsmFiles) {
        if (auto type = tsmFile->getSeriesType(seriesId))
            return isNonNumericValueType(*type);
    }
    return false;
}

seastar::future<> Engine::batchLatest(std::vector<BatchLatestEntry>& entries, uint64_t startTime, uint64_t endTime,
                                      bool wantFirst) {
    if (entries.empty())
        co_return;

    // Pin the memory stores BEFORE snapshotting the TSM file list (visibility
    // invariant, see WALFileManager::pinMemoryStores): background WAL->TSM
    // conversion registers the TSM file first and erases the store second, so
    // this ordering guarantees Phase 3 still sees the data of any store whose
    // conversion completes while Phase 2 is suspended on DMA reads.
    const auto pinnedStores = walFileManager.pinMemoryStores();

    // --- Phase 1: TSM sparse index scan (zero I/O) ---
    // Snapshot TSM files once, ordered by dataRank DESCENDING (newest write
    // generation first).  On equal timestamps the strict comparisons below
    // keep the first-visited copy, so a rewrite of a point always beats the
    // stale copy in an older-generation file (last-write-wins).
    std::vector<seastar::shared_ptr<TSM>> tsmFiles;
    tsmFiles.reserve(tsmFileManager.getSequencedTsmFiles().size());
    for (const auto& [rank, tsmFile] : tsmFileManager.getSequencedTsmFiles()) {
        tsmFiles.push_back(tsmFile);
    }
    std::sort(tsmFiles.begin(), tsmFiles.end(),
              [](const seastar::shared_ptr<TSM>& a, const seastar::shared_ptr<TSM>& b) {
                  return a->dataRank() > b->dataRank();
              });

    // Non-numeric series (Boolean, String) never aggregate arithmetically and
    // must reach the caller in their written type, which BatchLatestEntry's
    // double cannot represent.  Leave them unresolved so the caller routes them
    // to the per-series path.
    std::vector<bool> skip(entries.size(), false);
    size_t skipCount = 0;
    for (size_t i = 0; i < entries.size(); ++i) {
        if (isNonNumericSeries(pinnedStores, tsmFiles, entries[i].seriesId)) {
            skip[i] = true;
            ++skipCount;
        }
    }

    // Track how many series are still unresolved (drives Phase 2 only).
    size_t unresolvedCount = entries.size() - skipCount;

    // Every file's sparse stats must be consulted — resolving an entry from
    // one file must NOT stop the scan, because an out-of-order flush can put
    // the series' true latest (or first) point in any file.  The scan is pure
    // in-memory hash lookups, so this stays zero-I/O.
    for (const auto& tsmFile : tsmFiles) {
        if (tsmFile->hasTombstones())
            continue;

        for (size_t i = 0; i < entries.size(); ++i) {
            if (skip[i])
                continue;
            auto& entry = entries[i];
            auto pt =
                wantFirst ? tsmFile->getFirstFromSparse(entry.seriesId) : tsmFile->getLatestFromSparse(entry.seriesId);
            if (!pt.has_value())
                continue;
            if (pt->timestamp < startTime || pt->timestamp > endTime)
                continue;

            if (!entry.resolved) {
                entry.timestamp = pt->timestamp;
                entry.value = pt->value;
                entry.resolved = true;
                --unresolvedCount;
            } else if (wantFirst ? (pt->timestamp < entry.timestamp) : (pt->timestamp > entry.timestamp)) {
                entry.timestamp = pt->timestamp;
                entry.value = pt->value;
            }
        }
    }

    // --- Phase 2: If sparse index missed some (no extended stats or tombstones),
    // fall back to selective DMA reads for unresolved series. ---
    if (unresolvedCount > 0) {
        for (const auto& tsmFile : tsmFiles) {
            if (unresolvedCount == 0)
                break;
            for (size_t i = 0; i < entries.size(); ++i) {
                if (skip[i])
                    continue;
                auto& entry = entries[i];
                if (entry.resolved)
                    continue;
                if (!tsmFile->seriesMayOverlapTime(entry.seriesId, startTime, endTime))
                    continue;

                timestar::BlockAggregator agg(
                    0, startTime, endTime,
                    wantFirst ? timestar::AggregationMethod::FIRST : timestar::AggregationMethod::LATEST, true);
                agg.enableFoldToSingleState();
                size_t pts =
                    co_await tsmFile->aggregateSeriesSelective(entry.seriesId, startTime, endTime, agg, !wantFirst, 1);
                if (pts > 0) {
                    auto state = agg.takeSingleState();
                    if (wantFirst) {
                        entry.timestamp = state.firstTimestamp;
                        entry.value = state.first;
                    } else {
                        entry.timestamp = state.latestTimestamp;
                        entry.value = state.latest;
                    }
                    entry.resolved = true;
                    --unresolvedCount;
                }
            }
        }
    }

    // --- Phase 3: Memory stores (may have newer/older data than TSM) ---
    // Iterate stores in outer loop (fewer stores than entries) for better
    // cache locality on the memory store's internal hash map.
    // Last-write-wins: memory writes are newer than any flushed copy, so on
    // EQUAL timestamps the memory value must override the TSM value picked in
    // Phase 1/2 (>= and <= comparisons below).  Stores are iterated
    // oldest→newest (pinnedStores is newest-first) so that among stores the
    // newest store's copy overrides on ties as well.
    auto checkMemSeries = [&](const auto* series, auto& entry) {
        if (!series || series->empty())
            return;
        const auto& timestamps = series->timestamps();
        const auto& values = series->values();
        if (!wantFirst) {
            // LATEST: check last element (timestamps are sorted ascending)
            auto it = std::upper_bound(timestamps.begin(), timestamps.end(), endTime);
            if (it == timestamps.begin())
                return;
            --it;
            if (*it < startTime)
                return;
            size_t idx = static_cast<size_t>(it - timestamps.begin());
            if (!entry.resolved || timestamps[idx] >= entry.timestamp) {
                entry.timestamp = timestamps[idx];
                entry.value = static_cast<double>(values[idx]);
                entry.resolved = true;
            }
        } else {
            // FIRST: check first element in range
            auto it = std::lower_bound(timestamps.begin(), timestamps.end(), startTime);
            if (it == timestamps.end() || *it > endTime)
                return;
            size_t idx = static_cast<size_t>(it - timestamps.begin());
            if (!entry.resolved || timestamps[idx] <= entry.timestamp) {
                entry.timestamp = timestamps[idx];
                entry.value = static_cast<double>(values[idx]);
                entry.resolved = true;
            }
        }
    };

    for (const auto& memStore : pinnedStores | std::views::reverse) {
        for (size_t i = 0; i < entries.size(); ++i) {
            if (skip[i])
                continue;
            // Bool series are always skipped above (non-numeric), so only the
            // two numeric types are probed here.
            checkMemSeries(memStore->querySeries<double>(entries[i].seriesId), entries[i]);
            checkMemSeries(memStore->querySeries<int64_t>(entries[i].seriesId), entries[i]);
        }
    }
}

seastar::future<> Engine::prefetchSeriesIndices(const std::vector<SeriesId128>& seriesIds, uint64_t startTime,
                                                uint64_t endTime) {
    // Snapshot TSM file pointers so compaction cannot invalidate iterators
    // across co_await suspension points.
    std::vector<seastar::shared_ptr<TSM>> tsmSnapshot;
    for (const auto& [rank, tsmFile] : tsmFileManager.getSequencedTsmFiles()) {
        tsmSnapshot.push_back(tsmFile);
    }
    // Bound cold-cache prefetch fan-out; each file prunes its sparse entries by time.
    co_await seastar::max_concurrent_for_each(
        tsmSnapshot, 8, [&seriesIds, startTime, endTime](seastar::shared_ptr<TSM>& tsmFile) {
            return tsmFile->prefetchFullIndexEntries(seriesIds, startTime, endTime);
        });
}

// Rebuild day-bitmap membership lost to an unclean shutdown.
//
// Day bitmaps gate time-scoped series discovery: findSeriesWithMetadataTimeScoped
// unions the per-day bitmaps a query's range spans and treats an empty union as
// "no active series". Membership lives in RAM until a flush, and unlike postings
// it cannot be derived from series metadata — it is a function of insert
// timestamps, which the index never persists per series. So an unclean exit
// silently drops every series from any query whose range STARTS in the lost
// window, while a wider range still finds them (it picks up an older, durable
// day). That asymmetry was the production symptom.
//
// The timestamps come from the storage layer instead: each TSM file's sparse
// index carries [minTime, maxTime] per series, already in memory after
// tsmFileManager.init() with no data-block I/O. TSM does not carry measurement
// names, so NativeIndex does the seriesId -> measurement join.
seastar::future<> Engine::rebuildDayBitmaps() {
    const uint32_t windowDays = timestar::config().index.day_bitmap_rebuild_window_days;

    // A clean shutdown flushed every dirty day bitmap, so there is nothing to
    // reconstruct and no reason to make ordinary restarts pay for a window-wide
    // scan. Anything else — a crash, an OOM kill, a failed final flush, a first
    // boot — reads as unclean and repairs.
    if (index.openedCleanly()) {
        ::timestar::engine_log.debug("[SHARD {}] Clean shutdown recorded — skipping the day-bitmap repair", shardId);
        co_return;
    }
    if (windowDays == 0) {
        co_await index.disableDayPruning();
        co_return;
    }

    // Widest day the data reaches, capped at ~today. A single point stamped
    // years in the future (a device with an unset or skewed clock — this fleet
    // has them) would otherwise drag the window off the data entirely: the
    // repair would run, find nothing, and every day lost to the crash would
    // stay lost. One day of slack absorbs ordinary skew.
    const uint32_t todayDay =
        timestar::index::keys::dayBucketFromNs(static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
                .count())) +
        1;

    // Two passes over the sparse indexes rather than one map of every series:
    // materializing {id, minTs, maxTs} for a multi-million-series shard is tens
    // of MB of transient allocation per shard at the worst possible moment
    // (startup, before metrics, with compaction about to begin). Pass 1 finds
    // the window; pass 2 collects only the series that fall inside it.
    uint32_t maxDay = 0;
    for (const auto& [seq, tsmFile] : tsmFileManager.getSequencedTsmFiles()) {
        if (!tsmFile) {
            continue;
        }
        tsmFile->forEachSeriesId([&](const SeriesId128& id) {
            maxDay = std::max(
                maxDay, std::min(timestar::index::keys::dayBucketFromNs(tsmFile->getSeriesMaxTime(id)), todayDay));
        });
    }

    // Repair the whole clamped window, ending at the newest day on disk.
    //
    // The floor is deliberately NOT raised to the watermark. The watermark is a
    // single "highest day recorded", so it says nothing about days BELOW it: a
    // device uploading days of buffered points marks older days that a crash
    // then loses, while the watermark — already at today — claims they are
    // durable. Starting the repair there would skip exactly those days, on this
    // boot and every later one, turning a crash-window gap into a permanent
    // one. Re-marking days already present is idempotent (addChecked), so the
    // wider floor costs only the scan, which the window bounds.
    const uint32_t fromDay = maxDay >= (windowDays - 1) ? maxDay - (windowDays - 1) : 0;
    const uint64_t fromTs = static_cast<uint64_t>(fromDay) * timestar::index::keys::NS_PER_DAY;
    const uint32_t watermark = index.dayBitmapWatermark().value_or(0);

    if (watermark > 0 && watermark + 1 < fromDay) {
        ::timestar::engine_log.warn(
            "[SHARD {}] Day-bitmap repair window is {} days [{}, {}], but membership was last durable on day {}. Days "
            "[{}, {}) will use conservative series discovery; raise index.day_bitmap_rebuild_window_days to "
            "restore day pruning there.",
            shardId, windowDays, fromDay, maxDay, watermark, watermark, fromDay);
    }

    // Pass 2: merge each in-window series' bounds across the files it appears in.
    tsl::robin_map<SeriesId128, timestar::index::NativeIndex::SeriesTimeBounds, SeriesId128::Hash> merged;
    for (const auto& [seq, tsmFile] : tsmFileManager.getSequencedTsmFiles()) {
        if (!tsmFile) {
            continue;
        }
        tsmFile->forEachSeriesId([&](const SeriesId128& id) {
            const uint64_t minTs = tsmFile->getSeriesMinTime(id);
            const uint64_t maxTs = tsmFile->getSeriesMaxTime(id);
            if (maxTs < fromTs) {
                return;  // entirely older than the window
            }
            auto it = merged.find(id);
            if (it == merged.end()) {
                merged.emplace(id, timestar::index::NativeIndex::SeriesTimeBounds{id, minTs, maxTs});
            } else {
                it.value().minTs = std::min(it->second.minTs, minTs);
                it.value().maxTs = std::max(it->second.maxTs, maxTs);
            }
        });
    }
    std::vector<timestar::index::NativeIndex::SeriesTimeBounds> bounds;
    bounds.reserve(merged.size());
    for (const auto& [id, b] : merged) {
        bounds.push_back(b);
    }
    merged.clear();

    const auto start = std::chrono::steady_clock::now();
    const uint64_t addedMemberships = co_await index.rebuildDayBitmapsFromBounds(bounds, fromDay, maxDay);
    const auto elapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();

    _metrics.day_bitmap_memberships_repaired_total += addedMemberships;

    if (addedMemberships > 0) {
        ::timestar::engine_log.info(
            "[SHARD {}] Repaired day bitmaps: {} series/day memberships restored across days [{}, {}] from {} series "
            "in {} ms",
            shardId, addedMemberships, fromDay, maxDay, bounds.size(), elapsedMs);
    } else {
        ::timestar::engine_log.debug("[SHARD {}] Day bitmaps intact across days [{}, {}] ({} ms)", shardId, fromDay,
                                     maxDay, elapsedMs);
    }
}

seastar::future<> Engine::startBackgroundTasks() {
    // Background TSM conversions are launched per-rollover via seastar::try_with_gate
    // in WALFileManager::rolloverMemoryStore(). No separate startup needed.
    co_return;
}

seastar::future<VariantQueryResult> Engine::queryBySeries(std::string measurement,
                                                          std::map<std::string, std::string> tags, std::string field,
                                                          uint64_t startTime, uint64_t endTime) {
    // Get series ID from index
    auto seriesIdOpt = co_await index.getSeriesId(measurement, tags, field);

    if (!seriesIdOpt.has_value()) {
        // Series doesn't exist, return empty result
        co_return VariantQueryResult{QueryResult<double>{}};
    }

    // Convert back to series key for now (until we fully migrate to numeric IDs)
    TimeStarInsert<double> temp(measurement, field);
    temp.tags = tags;
    std::string seriesKey = temp.seriesKey();

    // Pre-compute SeriesId128 once and pass through to avoid redundant SHA1
    SeriesId128 dataSeriesId = SeriesId128::fromSeriesKey(seriesKey);

    // Use existing query infrastructure - handle optional return
    auto resultOpt = co_await query(seriesKey, dataSeriesId, startTime, endTime);
    if (resultOpt.has_value()) {
        co_return std::move(resultOpt.value());
    }
    // Series data not found, return empty result
    co_return VariantQueryResult{QueryResult<double>{}};
}

seastar::future<std::vector<std::string>> Engine::getAllMeasurements() {
    auto measurements = co_await index.getAllMeasurements();
    // Convert set to vector (already sorted since std::set maintains order)
    std::vector<std::string> result(measurements.begin(), measurements.end());
    co_return result;
}

seastar::future<std::set<std::string>> Engine::getMeasurementFields(const std::string& measurement) {
    co_return co_await index.getFields(measurement);
}

seastar::future<std::set<std::string>> Engine::getMeasurementTags(const std::string& measurement) {
    co_return co_await index.getTags(measurement);
}

seastar::future<std::set<std::string>> Engine::getTagValues(const std::string& measurement, const std::string& tagKey) {
    co_return co_await index.getTagValues(measurement, tagKey);
}

seastar::future<std::vector<timestar::SeriesResult>> Engine::executeLocalQuery(const timestar::ShardQuery& shardQuery) {
    std::vector<timestar::SeriesResult> results;

    if (shardQuery.seriesIds.empty()) {
        co_return results;
    }

    // Fetch metadata from local index — each shard owns its own series metadata
    auto metadataBatch = co_await index.getSeriesMetadataBatch(shardQuery.seriesIds);

    // Process each series with its pre-fetched metadata
    for (const auto& [seriesId, seriesMetaOpt] : metadataBatch) {
        if (!seriesMetaOpt.has_value()) {
            continue;  // Series no longer exists
        }

        const auto& meta = seriesMetaOpt.value();

        // Convert to old-style series key for now (until we fully migrate)
        TimeStarInsert<double> temp(meta.measurement, meta.field);
        temp.tags = meta.tags;
        std::string seriesKey = temp.seriesKey();

        // Query data using existing infrastructure
        QueryRunner runner(&tsmFileManager, &walFileManager);
        auto variantResult = co_await runner.runQuery(seriesKey, shardQuery.startTime, shardQuery.endTime);

        // Convert to SeriesResult format
        timestar::SeriesResult seriesResult;
        seriesResult.measurement = meta.measurement;
        seriesResult.tags = meta.tags;

        // Handle different value types (all branches are identical)
        std::visit(
            [&](auto&& result) {
                if (!result.timestamps.empty()) {
                    seriesResult.fields[meta.field] =
                        std::make_pair(std::move(result.timestamps), timestar::FieldValues(std::move(result.values)));
                }
            },
            variantResult);

        // Only add if we got data
        if (!seriesResult.fields.empty()) {
            results.push_back(std::move(seriesResult));
        }
    }

    co_return results;
}

seastar::future<bool> Engine::deleteRange(std::string seriesKey, uint64_t startTime, uint64_t endTime) {
    auto gate_holder = _insertGate.hold();
    ++_metrics.deletes_total;
    co_return co_await deleteRangeImpl(std::move(seriesKey), startTime, endTime);
}

seastar::future<bool> Engine::deleteRangeImpl(std::string seriesKey, uint64_t startTime, uint64_t endTime) {
    // Delete from all TSM files that contain this series in the time range
    bool anyDeleted = false;

    // Compute SeriesId128 once for all lookups (avoids redundant XXH3 hashes)
    SeriesId128 seriesId = SeriesId128::fromSeriesKey(seriesKey);

    // Check if the series exists in memory stores BEFORE deleting.
    // getSeriesType is type-agnostic and scans the memory stores once, replacing
    // the previous four type-templated queryMemoryStores<T> passes.
    bool existsInMemory = walFileManager.getSeriesType(seriesId).has_value();

    // Delete from memory stores and write to WAL
    co_await walFileManager.deleteFromMemoryStores(seriesKey, startTime, endTime);
    if (existsInMemory) {
        anyDeleted = true;
    }

    // Snapshot TSM file pointers to avoid iterator invalidation across co_await
    // (background compaction can mutate getSequencedTsmFiles() during suspension)
    std::vector<seastar::shared_ptr<TSM>> tsmSnapshot;
    for (const auto& [rank, tsmFile] : tsmFileManager.getSequencedTsmFiles()) {
        tsmSnapshot.push_back(tsmFile);
    }
    for (const auto& tsmFile : tsmSnapshot) {
        bool deleted = co_await tsmFile->deleteRange(seriesId, startTime, endTime);
        if (deleted) {
            anyDeleted = true;
        }
    }

    // A delete spanning all of time is how a series is dropped outright, so it
    // releases the value-type binding and the series can be re-created with a
    // different type. A bounded-range delete must NOT release it: the remaining
    // points still have the old type, and re-typing around them is exactly the
    // conflict that wedges compaction.
    if (startTime == 0 && endTime == UINT64_MAX) {
        // The trigger is syntactic, not a proof of emptiness — tombstoned TSM
        // blocks survive until a rewrite materialises them. Record when we
        // release a binding while a source still reports the series, since that
        // is the window in which a re-type could still collide.
        if (walFileManager.getSeriesType(seriesId).has_value() || tsmFileManager.getSeriesType(seriesId).has_value()) {
            timestar::engine_log.warn(
                "Releasing value-type binding for series {} while data is still reported by a storage source; "
                "a re-type before compaction materialises the delete could conflict",
                seriesId.toHex());
        }
        co_await index.removeSeriesValueType(seriesId);
        _seriesTypeCache.erase(seriesId);
    }

    co_return anyDeleted;
}

seastar::future<bool> Engine::deleteRangeBySeries(std::string measurement, std::map<std::string, std::string> tags,
                                                  std::string field, uint64_t startTime, uint64_t endTime) {
    auto gate_holder = _insertGate.hold();
    ++_metrics.deletes_total;
    // Look up series ID without creating it — deleting a non-existent series is a no-op.
    // Each shard has its own index now — look up locally.
    auto seriesIdOpt = co_await index.getSeriesId(measurement, tags, field);

    if (!seriesIdOpt.has_value()) {
        co_return false;  // Series doesn't exist, nothing to delete
    }

    // Use canonical series key construction
    TimeStarInsert<double> temp(measurement, field);
    temp.tags = tags;
    std::string seriesKey = temp.seriesKey();

    // Call the internal impl directly — we already hold the gate
    co_return co_await deleteRangeImpl(seriesKey, startTime, endTime);
}

seastar::future<Engine::DeleteResult> Engine::deleteByPattern(const DeleteRequest& request) {
    auto gate_holder = _insertGate.hold();
    ++_metrics.deletes_total;
    DeleteResult result;

    // Debug logging disabled - uncomment for troubleshooting
    // timestar::engine_log.info("deleteByPattern called on shard {} for measurement: {}",
    //                       shardId, request.measurement);

    // Step 1: Find all series IDs that match the pattern from local index
    // Each shard's index only has its own series
    std::vector<SeriesId128> seriesIds;
    if (request.tags.empty()) {
        auto findResult = co_await index.getAllSeriesForMeasurement(request.measurement);
        if (findResult.has_value())
            seriesIds = std::move(findResult.value());
    } else {
        auto findResult = co_await index.findSeries(request.measurement, request.tags);
        if (findResult.has_value())
            seriesIds = std::move(findResult.value());
    }

    // Step 2: Get metadata for each series to check field filters
    // Batch all metadata lookups into a single RPC to shard 0 to avoid N sequential RPCs.
    std::vector<std::pair<SeriesId128, std::string>> seriesToDelete;  // (seriesId, seriesKey)

    // Convert fields to unordered_set for O(1) lookup (vs O(n) linear search)
    std::unordered_set<std::string> fieldFilter(request.fields.begin(), request.fields.end());

    auto filterAndBuild = [&fieldFilter](const std::vector<SeriesId128>& ids, timestar::index::NativeIndex& idx)
        -> seastar::future<std::vector<std::pair<SeriesId128, std::string>>> {
        std::vector<std::pair<SeriesId128, std::string>> matched;
        size_t processed = 0;
        for (const auto& seriesId : ids) {
            if ((++processed & 0x3FFF) == 0) {
                co_await seastar::coroutine::maybe_yield();
            }
            auto metadata = co_await idx.getSeriesMetadata(seriesId);
            if (!metadata.has_value())
                continue;
            if (!fieldFilter.empty() && fieldFilter.count(metadata->field) == 0)
                continue;
            TimeStarInsert<double> temp(metadata->measurement, metadata->field);
            temp.tags = metadata->tags;
            matched.push_back({seriesId, temp.seriesKey()});
        }
        co_return matched;
    };

    // Metadata is local — each shard's index has only its own series
    seriesToDelete = co_await filterAndBuild(seriesIds, index);

    // Step 3: Delete each matching series
    for (const auto& [seriesId, seriesKey] : seriesToDelete) {
        bool deleted = co_await deleteRangeImpl(seriesKey, request.startTime, request.endTime);
        if (deleted) {
            result.seriesDeleted++;
            result.deletedSeries.push_back(seriesKey);

            // Estimate points deleted (this is rough - actual count would require reading the data)
            // For now, we'll just track that deletion occurred
            result.pointsDeleted++;  // This is a placeholder
        }
    }

    // timestar::engine_log.info("[DELETE_DEBUG] Shard {} deleted {} series",
    //                       shardId, result.seriesDeleted);

    co_return result;
}

seastar::future<> Engine::rolloverMemoryStore() {
    auto gate_holder = _insertGate.hold();
    ++_metrics.wal_rollovers_total;
    timestar::engine_log.debug("[ENGINE] Rolling over memory store on shard {}", shardId);
    co_return co_await walFileManager.rolloverMemoryStore();
}

template seastar::future<> Engine::insert<bool>(TimeStarInsert<bool> insertRequest, bool skipMetadataIndexing);
template seastar::future<> Engine::insert<double>(TimeStarInsert<double> insertRequest, bool skipMetadataIndexing);
template seastar::future<> Engine::insert<std::string>(TimeStarInsert<std::string> insertRequest,
                                                       bool skipMetadataIndexing);
template seastar::future<> Engine::insert<int64_t>(TimeStarInsert<int64_t> insertRequest, bool skipMetadataIndexing);

template seastar::future<WALTimingInfo> Engine::insertBatch<bool>(std::vector<TimeStarInsert<bool>> insertRequests);
template seastar::future<WALTimingInfo> Engine::insertBatch<double>(std::vector<TimeStarInsert<double>> insertRequests);
template seastar::future<WALTimingInfo> Engine::insertBatch<std::string>(
    std::vector<TimeStarInsert<std::string>> insertRequests);
template seastar::future<WALTimingInfo> Engine::insertBatch<int64_t>(
    std::vector<TimeStarInsert<int64_t>> insertRequests);

#define TIMESTAR_INST_ENFORCE(T)                                                            \
    template seastar::future<std::vector<TimeStarInsert<T>>> Engine::enforceSeriesTypes<T>( \
        std::vector<TimeStarInsert<T>>);
TIMESTAR_INSTANTIATE_FOR_VALUE_TYPES(TIMESTAR_INST_ENFORCE)
#undef TIMESTAR_INST_ENFORCE

template seastar::future<SeriesId128> Engine::indexMetadata<bool>(TimeStarInsert<bool> insertRequest);
template seastar::future<SeriesId128> Engine::indexMetadata<double>(TimeStarInsert<double> insertRequest);
template seastar::future<SeriesId128> Engine::indexMetadata<std::string>(TimeStarInsert<std::string> insertRequest);
template seastar::future<SeriesId128> Engine::indexMetadata<int64_t>(TimeStarInsert<int64_t> insertRequest);

// --- Retention policy management ---

void Engine::updateRetentionPolicyCache(const RetentionPolicy& policy) {
    // Normalize on the way in so no consumer below this layer has to know
    // whether the record arrived with a legacy `downsample` object or the
    // canonical tier list. A pre-cascade persisted record reaches us through
    // loadAndBroadcastRetentionPolicies with only the legacy field set.
    auto normalized = policy;
    timestar::retention::normalizeRetentionTiers(normalized);
    _retentionPolicies[normalized.measurement] = std::move(normalized);
    invalidateSeriesMeasurementCache();
}

void Engine::removeRetentionPolicyCache(const std::string& measurement) {
    _retentionPolicies.erase(measurement);
    invalidateSeriesMeasurementCache();
}

void Engine::setRetentionPolicies(std::unordered_map<std::string, RetentionPolicy> policies) {
    _retentionPolicies = std::move(policies);
    for (auto& [measurement, policy] : _retentionPolicies) {
        (void)measurement;
        timestar::retention::normalizeRetentionTiers(policy);
    }
    invalidateSeriesMeasurementCache();
}

std::optional<RetentionPolicy> Engine::getRetentionPolicy(const std::string& measurement) const {
    auto it = _retentionPolicies.find(measurement);
    if (it != _retentionPolicies.end()) {
        return it->second;
    }
    return std::nullopt;
}

bool Engine::hasActionableRetentionPolicy() const {
    // A policy with neither a TTL nor a usable downsample clause is INERT: the
    // compactor's context build would produce an all-zero
    // SeriesRetentionContext and discard it. Treat it as absent, so we never
    // resolve metadata for a policy that cannot change a single stored point.
    for (const auto& [measurement, policy] : _retentionPolicies) {
        (void)measurement;
        if (timestar::retention::policyIsActionable(policy)) {
            return true;
        }
    }
    return false;
}

seastar::future<RetentionCompactionContext> Engine::buildCompactionRetentionContext(
    const std::vector<SeriesId128>& seriesIds) {
    RetentionCompactionContext ctx;

    // FAST PATH: no policy on this shard can affect stored points, so no series
    // needs a measurement name. Returns without a single index read — this is
    // the common case (most deployments have no retention policy at all) and it
    // must cost nothing on the merge path. The compactor also consults
    // hasActionableRetentionPolicy() BEFORE enumerating the plan's series ids,
    // so a no-policy shard does not even pay that O(series) pass; this check
    // stands on its own for direct callers.
    if (!hasActionableRetentionPolicy() || seriesIds.empty()) {
        co_return ctx;
    }

    // Snapshot the policy set (and the generation that identifies it) BEFORE
    // any suspension. Everything below reasons about THIS set: a broadcast can
    // land on the reactor while an index read is outstanding, and a decision
    // half-computed from the old set and half from the new one is wrong in both
    // directions.
    ctx.policies = _retentionPolicies;
    const uint64_t policyGeneration = _retentionPolicyGeneration;

    // Resolve seriesId -> measurement for the plan's series. The cache carries
    // the steady state (the mapping is immutable, so a hit is permanent);
    // only genuinely unseen ids reach the index.
    std::vector<SeriesId128> unresolved;
    for (const auto& sid : seriesIds) {
        auto it = _seriesMeasurementCache.find(sid);
        if (it == _seriesMeasurementCache.end()) {
            unresolved.push_back(sid);
            continue;
        }
        // Only series under a policy need to reach the compactor; anything else
        // (including the empty-string negative sentinel) would just be filtered
        // again in its context build.
        if (!it->second.empty() && _retentionPolicies.contains(it->second)) {
            ctx.seriesMeasurement.emplace(sid, it->second);
        }
    }

    if (unresolved.empty()) {
        co_return co_await attachFieldOverrides(std::move(ctx));
    }

    // Any exception below propagates to executeCompaction() and fails the merge
    // (retried with backoff). Deliberate: a merge that cannot learn which
    // measurement its series belong to must not run, because it would write out
    // a file with retention silently unapplied.
    if (unresolved.size() <= MAX_UNRESOLVED_FOR_PER_ID_LOOKUP) {
        // BY ID: one bloom-filtered point lookup per unresolved series.
        // Cheapest when the set is small, and it learns each series' real
        // measurement name — a permanent fact, cacheable with no invalidation.
        auto batch = co_await index.getSeriesMetadataBatch(unresolved);
        for (auto& [sid, metadata] : batch) {
            if (!metadata.has_value()) {
                // Unknown to the index: no measurement, hence no policy. NOT
                // cached — a later write may index it, and a stale negative
                // would then silently exempt it from retention.
                continue;
            }
            cacheSeriesMeasurement(sid, metadata->measurement);
            // The FIELD arrives in the same lookup, so per-field methods cost
            // this path nothing at all — cache it here and attachFieldOverrides
            // finds it already resolved. (Only for measurements that actually
            // declare fieldMethods: caching every series' field otherwise would
            // be pure memory for no reader.)
            if (auto polIt = ctx.policies.find(metadata->measurement); polIt != ctx.policies.end()) {
                ctx.seriesMeasurement.emplace(sid, metadata->measurement);
                if (timestar::retention::policyHasFieldMethods(polIt->second)) {
                    cacheSeriesField(sid, metadata->field);
                }
            }
        }
        co_return co_await attachFieldOverrides(std::move(ctx));
    }

    // BY MEASUREMENT: one 0x0A (MEASUREMENT_SERIES) prefix scan per
    // policy-bearing measurement.
    //
    // Measured at 100k series: ~40 ms for this whole function versus 6.9 s to
    // resolve the same ids one at a time (and 58 s under I/O contention). The
    // point-lookup path is queue-depth-1 latency (~70 us per bloom-filtered
    // kvGet) and a merge cannot afford seconds of it, so above the threshold
    // the scan wins by two orders of magnitude.
    //
    // Soundness: 0x05 (SERIES_METADATA) and 0x0A (MEASUREMENT_SERIES) are
    // written in the SAME atomic IndexWriteBatch by getOrCreateSeriesId, so
    // membership here is exactly as complete as the per-id lookup above. The
    // two paths cannot disagree about which series a measurement holds.
    std::unordered_set<SeriesId128, SeriesId128::Hash> unresolvedSet(unresolved.begin(), unresolved.end());

    // Iterate the frame-local SNAPSHOT, never the member map. This loop
    // suspends in its body, and _retentionPolicies can be mutated during that
    // suspension by a policy broadcast (invoke_on_all ->
    // updateRetentionPolicyCache / removeRetentionPolicyCache /
    // setRetentionPolicies). An insert can rehash the map, invalidating every
    // iterator; an erase destroys the node `measurement` binds to. Either way
    // the resumed loop is undefined behaviour.
    for (const auto& [measurement, policy] : ctx.policies) {
        if (!timestar::retention::policyIsActionable(policy)) {
            continue;  // inert policy — cannot change any stored point
        }
        auto scan = co_await index.getAllSeriesForMeasurement(measurement);
        if (!scan.has_value()) {
            // The safety cap tripped, so membership is unknown for this
            // measurement. Fail rather than treat the truncated set as
            // complete, which would silently exempt the missing series.
            throw std::runtime_error("retention context: series enumeration for measurement '" + measurement +
                                     "' exceeded the index safety limit (" + std::to_string(scan.error().discovered) +
                                     " > " + std::to_string(scan.error().limit) + ")");
        }
        for (const auto& sid : scan.value()) {
            if (unresolvedSet.erase(sid) > 0) {
                cacheSeriesMeasurement(sid, measurement);
                ctx.seriesMeasurement.emplace(sid, measurement);
            }
        }
    }

    // Whatever is still unresolved belongs to no policy-bearing measurement —
    // a definite answer FOR THE POLICY SET SNAPSHOTTED ABOVE, so record the
    // negative sentinel. It is the only policy-DEPENDENT entry in the cache,
    // which is why every mutator of _retentionPolicies clears it
    // (invalidateSeriesMeasurementCache).
    //
    // Clearing is not enough on its own: the scan above suspends, so a
    // broadcast can clear the cache while this call is in flight and these
    // sentinels would land AFTER that clear — permanently asserting "no policy
    // covers this series" about a policy set that no longer exists, with no
    // further invalidation coming. Drop them instead; the next merge simply
    // resolves again. (The positive entries recorded above are unaffected: a
    // series' measurement is immutable, so they are true under any policy set.)
    if (policyGeneration == _retentionPolicyGeneration) {
        for (const auto& sid : unresolvedSet) {
            cacheSeriesMeasurement(sid, std::string{});
        }
    }

    co_return co_await attachFieldOverrides(std::move(ctx));
}

// ---------------------------------------------------------------------------
// PER-FIELD DOWNSAMPLE METHODS (Phase 4) — the field half of the context.
//
// COST CONTRACT, stated plainly because Phase 2 deliberately moved context
// resolution to PER MEASUREMENT to avoid a per-series charge:
//
//  * No policy declares `fieldMethods` -> this returns on its first line. Not
//    one extra index read, allocation, or map lookup. That is the whole
//    default population, and it is why "a policy without fieldMethods behaves
//    identically" is a structural property here, not a test result.
//  * A policy DOES declare them -> a series' FIELD is needed, and a field is
//    per series, not per measurement. There is no cheaper source: SeriesId128
//    hashes measurement+tags+field and cannot be inverted, and no postings
//    structure maps (measurement, field) -> series. So this costs one 0x05
//    point lookup per series of a declaring measurement, ONCE — the mapping is
//    immutable, so a cache hit is permanent and the steady-state cost returns
//    to zero. On the by-id path (the warm case: only genuinely new series are
//    unresolved) it costs nothing extra at all, because that path already
//    fetched the metadata the field comes from.
//
// The per-MEASUREMENT context build in the compactor is untouched: the context
// table gains one entry per overridden field (bounded by the policy), and a
// series still resolves through exactly one hash lookup.
seastar::future<RetentionCompactionContext> Engine::attachFieldOverrides(RetentionCompactionContext ctx) {
    if (ctx.seriesMeasurement.empty()) {
        co_return ctx;
    }

    // Which measurements in THIS snapshot name per-field methods, and which
    // fields they name. Built once per call; policies hold at most 4 tiers.
    std::unordered_map<std::string, std::unordered_set<std::string>> overriddenFields;
    for (const auto& [measurement, policy] : ctx.policies) {
        if (!timestar::retention::policyHasFieldMethods(policy)) {
            continue;
        }
        auto& fields = overriddenFields[measurement];
        for (const auto& tier : timestar::retention::effectiveTiers(policy)) {
            for (const auto& [field, method] : timestar::retention::fieldMethodsOf(tier)) {
                (void)method;
                fields.insert(field);
            }
        }
    }
    if (overriddenFields.empty()) {
        co_return ctx;  // THE DEFAULT PATH — nothing below runs.
    }

    // Only series whose field is actually OVERRIDDEN reach the compactor's
    // field map. Everything else misses there and takes the measurement's
    // default context, which is exactly the pre-Phase-4 resolution.
    auto record = [&](const SeriesId128& sid, const std::string& measurement, const std::string& field) {
        auto it = overriddenFields.find(measurement);
        if (it != overriddenFields.end() && it->second.contains(field)) {
            ctx.seriesField.emplace(sid, field);
        }
    };

    std::vector<SeriesId128> needField;
    for (const auto& [sid, measurement] : ctx.seriesMeasurement) {
        if (!overriddenFields.contains(measurement)) {
            continue;
        }
        auto cached = _seriesFieldCache.find(sid);
        if (cached != _seriesFieldCache.end()) {
            record(sid, measurement, cached->second);
            continue;
        }
        needField.push_back(sid);
    }

    if (needField.empty()) {
        co_return ctx;
    }

    // A failure here propagates and FAILS the merge, matching the measurement
    // resolution above: folding a totalizer with the tier's default `avg`
    // because its field could not be read is silent data destruction, and
    // exactly what per-field methods exist to prevent.
    auto batch = co_await index.getSeriesMetadataBatch(needField);
    for (auto& [sid, metadata] : batch) {
        if (!metadata.has_value()) {
            // 0x05 and 0x0A are written in one atomic batch, so this should be
            // unreachable for a series the measurement scan just produced. If
            // it ever happens, leaving the series out of ctx.seriesField gives
            // it the measurement default — so a totalizer would be averaged.
            // Drop it from the retention set entirely instead: keeping raw data
            // is the only non-destructive direction. TTL is forfeited with it,
            // which is the lesser loss.
            timestar::engine_log.warn(
                "[RETENTION] Shard {}: series {} has no indexed metadata; excluding it from this merge's retention "
                "context rather than folding it with the wrong per-field method",
                shardId, sid.toHex());
            ctx.seriesMeasurement.erase(sid);
            continue;
        }
        cacheSeriesField(sid, metadata->field);
        record(sid, metadata->measurement, metadata->field);
    }

    co_return ctx;
}

seastar::future<> Engine::loadAndBroadcastRetentionPolicies() {
    if (shardId != 0) {
        co_return;
    }

    if (!shardedRef) {
        co_return;
    }

    auto policies = co_await index.getAllRetentionPolicies();
    std::unordered_map<std::string, RetentionPolicy> policyMap;
    for (auto& p : policies) {
        policyMap[p.measurement] = p;
    }

    timestar::engine_log.info("[RETENTION] Loaded {} retention policies from NativeIndex", policyMap.size());

    // Broadcast to all shards (shared_ptr avoids N deep copies of the map)
    auto sharedPolicies =
        std::make_shared<const std::unordered_map<std::string, RetentionPolicy>>(std::move(policyMap));
    co_await shardedRef->invoke_on_all([sharedPolicies](Engine& engine) {
        engine.setRetentionPolicies(*sharedPolicies);
        return seastar::make_ready_future<>();
    });
}

void Engine::startRetentionSweepTimer() {
    if (shardId != 0)
        return;

    _retentionTimer.set_callback([this] {
        if (!shardedRef)
            return;

        // Use try_with_gate to safely handle the gate being closed during shutdown.
        // This avoids the TOCTOU race between is_closed() check and enter().
        (void)seastar::try_with_gate(_retentionGate, [this] {
            return shardedRef->invoke_on_all([](Engine& engine) {
                // Three stages, in order: whole-file expiry, tombstone
                // reclamation, then age-driven downsampling. Downsampling runs
                // last so it never proposes a rewrite of a file the expiry
                // stage is about to delete outright.
                return engine.sweepExpiredFiles()
                    .then([&engine] { return engine.sweepTombstoneRewrites(); })
                    .then([&engine] { return engine.sweepDownsampleRewrites(); });
            });
        }).handle_exception([](std::exception_ptr ep) {
            try {
                std::rethrow_exception(ep);
            } catch (const seastar::gate_closed_exception&) {
                // Shutdown in progress — expected, ignore.
            } catch (const std::exception& e) {
                timestar::engine_log.warn("[RETENTION] Sweep failed: {}", e.what());
            } catch (...) {
                timestar::engine_log.warn("[RETENTION] Sweep failed with unknown error");
            }
        });
    });

    auto sweepMinutes = timestar::config().engine.retention_sweep_interval_minutes;
    _retentionTimer.arm_periodic(std::chrono::minutes(sweepMinutes));
    timestar::engine_log.info("[RETENTION] Started retention sweep timer ({}min interval)", sweepMinutes);
}

seastar::future<> Engine::sweepExpiredFiles() {
    if (_retentionPolicies.empty()) {
        co_return;
    }

    uint64_t now =
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();

    // Build measurement -> ttlCutoff map from local cache
    std::unordered_map<std::string, uint64_t> ttlCutoffs;
    for (const auto& [measurement, policy] : _retentionPolicies) {
        if (policy.ttlNanos > 0 && now > policy.ttlNanos) {
            ttlCutoffs[measurement] = now - policy.ttlNanos;
        }
    }

    if (ttlCutoffs.empty()) {
        co_return;
    }

    // Build seriesId -> measurement map from local index
    // Each shard's index only has series owned by this shard
    std::unordered_map<SeriesId128, std::string, SeriesId128::Hash> seriesMeasurementMap;
    for (const auto& [measurement, cutoff] : ttlCutoffs) {
        auto result = co_await index.getAllSeriesForMeasurement(measurement);
        std::vector<SeriesId128> seriesIds;
        if (result.has_value()) {
            seriesIds = std::move(result.value());
        }
        for (const auto& sid : seriesIds) {
            seriesMeasurementMap[sid] = measurement;
        }
    }

    if (seriesMeasurementMap.empty()) {
        co_return;
    }

    // Snapshot TSM file pointers — background compaction can mutate the live map
    // between co_await calls above and this iteration.
    std::vector<seastar::shared_ptr<TSM>> tsmSnapshot;
    for (auto& [rank, tsm] : tsmFileManager.getSequencedTsmFiles()) {
        tsmSnapshot.push_back(tsm);
    }

    // Iterate TSM files, check block metadata against TTL cutoffs
    std::vector<seastar::shared_ptr<TSM>> fullyExpiredFiles;

    for (const auto& tsmFile : tsmSnapshot) {
        bool allExpired = true;

        auto allSeriesIds = tsmFile->getSeriesIds();
        for (const auto& seriesId : allSeriesIds) {
            auto it = seriesMeasurementMap.find(seriesId);
            if (it == seriesMeasurementMap.end()) {
                // Series not under TTL policy - file is not fully expired
                allExpired = false;
                continue;
            }

            uint64_t cutoff = ttlCutoffs[it->second];
            // Use sparse index maxTime (always in memory, no I/O) instead of
            // getSeriesBlocks() which only returns data from the LRU cache.
            // A cache miss would return empty blocks, leaving allExpired=true
            // and causing premature file deletion.
            uint64_t maxTime = tsmFile->getSeriesMaxTime(seriesId);
            if (maxTime >= cutoff) {
                allExpired = false;
            }
        }

        if (allExpired && !allSeriesIds.empty()) {
            fullyExpiredFiles.push_back(tsmFile);
        }
        // Partially expired files will be cleaned up during normal compaction
        // (which now applies TTL filtering)
    }

    if (!fullyExpiredFiles.empty()) {
        timestar::engine_log.info("[RETENTION] Shard {}: removing {} fully expired TSM files", shardId,
                                  fullyExpiredFiles.size());
        co_await tsmFileManager.removeTSMFiles(fullyExpiredFiles);
    }

    // Phase 3: Clean up expired day bitmaps from the index
    for (const auto& [measurement, cutoff] : ttlCutoffs) {
        uint32_t cutoffDay = timestar::index::keys::dayBucketFromNs(cutoff);
        co_await index.removeExpiredDayBitmaps(measurement, cutoffDay);
    }
}

seastar::future<> Engine::sweepTombstoneRewrites() {
    const double DEAD_FRACTION_THRESHOLD = timestar::config().engine.tombstone_dead_fraction_threshold;
    const size_t MAX_REWRITES_PER_SWEEP = timestar::config().engine.max_tombstone_rewrites_per_sweep;

    auto* compactor = tsmFileManager.getCompactor();
    if (!compactor) {
        co_return;
    }

    // --- Phase 1: Snapshot ---
    // Snapshot file pointers before any co_await.  The compaction loop runs
    // as a separate coroutine on this shard; during any suspension it may
    // call addTSMFile / removeTSMFiles, which mutate sequencedTsmFiles and
    // would invalidate a live iterator over the map.
    std::vector<seastar::shared_ptr<TSM>> tombstonedFiles;
    for (const auto& [rank, tsmFile] : tsmFileManager.getSequencedTsmFiles()) {
        if (tsmFile->hasTombstones()) {
            tombstonedFiles.push_back(tsmFile);
        }
    }
    // hasTombstones() is O(1), no suspension points — snapshot is consistent.

    if (tombstonedFiles.empty()) {
        co_return;
    }

    // --- Phase 2: Estimate coverage (suspension points here) ---
    struct Candidate {
        seastar::shared_ptr<TSM> file;
        double deadFraction;
    };
    std::vector<Candidate> candidates;

    for (auto& tsmFile : tombstonedFiles) {
        // Skip files currently being compacted (saves the DMA prefetch cost).
        if (compactor->isFileInActiveCompaction(tsmFile)) {
            continue;
        }

        double deadFraction = co_await tsmFile->estimateTombstoneCoverage();
        if (deadFraction > DEAD_FRACTION_THRESHOLD) {
            candidates.push_back({tsmFile, deadFraction});
        }
    }

    if (candidates.empty()) {
        co_return;
    }

    // Sort by dead fraction descending (worst offenders first)
    std::sort(candidates.begin(), candidates.end(),
              [](const Candidate& a, const Candidate& b) { return a.deadFraction > b.deadFraction; });

    // --- Phase 3: Rewrite (at most MAX_REWRITES_PER_SWEEP) ---
    size_t rewriteCount = std::min(candidates.size(), MAX_REWRITES_PER_SWEEP);

    for (size_t i = 0; i < rewriteCount; ++i) {
        auto& candidate = candidates[i];

        // Non-blocking: skip remaining rewrites if both compaction slots are busy.
        // Single-threaded guarantee: no task can acquire the semaphore between
        // this check and the get_units() call inside executeCompaction(), because
        // there are no suspension points in between.
        if (!compactor->hasCompactionCapacity()) {
            break;
        }

        // Staleness guard: the file may have been removed from the file manager
        // by a compaction that completed during one of our estimation co_awaits.
        // The shared_ptr keeps the TSM object alive, but executeCompaction would
        // try to removeTSMFiles + scheduleDelete on an already-deleted file.
        auto rank = candidate.file->rankAsInteger();
        auto it = tsmFileManager.getSequencedTsmFiles().find(rank);
        if (it == tsmFileManager.getSequencedTsmFiles().end() || it->second.get() != candidate.file.get()) {
            continue;
        }

        // Also re-check active compaction: the compaction loop may have picked
        // up this file while we were estimating other files.
        if (compactor->isFileInActiveCompaction(candidate.file)) {
            continue;
        }

        timestar::engine_log.info(
            "[TOMBSTONE-REWRITE] Shard {}: rewriting file (tier {}, seq {}) "
            "with {:.1f}% estimated dead data",
            shardId, candidate.file->tierNum, candidate.file->seqNum, candidate.deadFraction * 100.0);
        try {
            auto stats = co_await compactor->executeTombstoneRewrite(candidate.file);
            timestar::engine_log.info(
                "[TOMBSTONE-REWRITE] Shard {}: rewrite complete, "
                "{} points written in {}ms",
                shardId, stats.pointsWritten, stats.duration.count());
        } catch (const std::exception& e) {
            timestar::engine_log.warn("[TOMBSTONE-REWRITE] Shard {}: rewrite failed: {}", shardId, e.what());
        }
    }
}

// ---------------------------------------------------------------------------
// AGE-DRIVEN DOWNSAMPLE TRIGGER.
//
// The fold otherwise runs only when a tier merge happens, and a merge needs
// files_per_merge files to accumulate. A series that stops receiving writes — a
// decommissioned RTU — generates no new files, is never re-compacted, and stays
// at 1 Hz forever no matter how old its data gets. This stage lets AGE alone
// initiate the work.
//
// Modeled on sweepTombstoneRewrites(): snapshot, estimate, cap, rewrite. That
// function already solves the two hard problems here — a file set that mutates
// across every suspension, and a compactor that must not be handed more work
// than it has slots for.
//
// THE CANDIDATE TEST IS ZERO-I/O, by construction. This runs on the reactor
// that serves queries, at a cadence measured in minutes, over potentially every
// file on the shard; a DMA read per series would be a stall, not a sweep. Every
// input comes from the resident sparse index (SparseIndexEntry::pointCount,
// minTime, maxTime) — see TSM::forEachSeriesDensity.
//
// SELF-LIMITING WITHOUT A PERSISTED WATERMARK. Nothing records "this series has
// been folded through stage k". Instead the test asks whether the series' own
// stored density still exceeds the stage's bucket rate: a series correctly
// folded to stage k holds at most one point per occupied bucket, and the
// estimate's denominator (span/interval + 1) is an upper bound on that count, so
// its ratio is <= 1.0 EXACTLY — below the hysteresis factor, which config
// validation forces above 1.0. When the next stage's threshold passes, the ratio
// climbs TOWARD interval[k+1]/interval[k] and the series folds again, once.
//
// It climbs toward, never to: the estimate counts BUCKETS, so an r-fold step
// yields (m+1)/(floor(m/r)+1) for m spans, strictly below r. That is why the
// hysteresis factor must sit below the SMALLEST value that expression can take
// for the smallest legal r (r == 2, minimum 1.5) and not at r itself — see
// EngineConfig::downsample_rewrite_min_reduction_factor. The plan deliberately
// rejected a persisted watermark (it must survive compaction, delete and
// replication, and cannot fix avg weighting anyway); this is what replaces it.
// ---------------------------------------------------------------------------
seastar::future<> Engine::sweepDownsampleRewrites() {
    const size_t MAX_REWRITES_PER_SWEEP = timestar::config().engine.max_downsample_rewrites_per_sweep;
    const double MIN_REDUCTION_FACTOR = timestar::config().engine.downsample_rewrite_min_reduction_factor;

    if (MAX_REWRITES_PER_SWEEP == 0) {
        co_return;  // stage disabled
    }

    auto* compactor = tsmFileManager.getCompactor();
    if (!compactor) {
        co_return;
    }
    ++_downsampleSweepStats.sweeps;

    // --- Phase 0: is there anything to do AT ALL? ---
    //
    // No policy, or no policy whose downsample cascade has a reachable stage,
    // means zero work: no index scan, no file walk, no allocation beyond the
    // (empty) stage table. Most deployments never install a retention policy,
    // and this stage must cost them nothing every 15 minutes forever.
    if (_retentionPolicies.empty()) {
        co_return;
    }

    const uint64_t now =
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();

    // measurement -> its resolved cascade, finest stage first. Built from the
    // SAME helper the compactor uses, so the sweep can never schedule a rewrite
    // the merge would then decline to fold (an endless rewrite loop) nor miss a
    // stage the merge would have applied.
    //
    // An INVALID policy resolves to zero stages and is skipped here silently:
    // buildDownsampleStages() refuses it, so a rewrite could not change a single
    // point. The compactor already logs the reason (once per merge); repeating
    // it every sweep would turn a misconfiguration into log spam AND, worse,
    // into a file rewritten every sweep for no effect.
    struct MeasurementCascade {
        std::array<timestar::retention::DownsampleStage, timestar::retention::kMaxDownsampleTiers> stages{};
        uint8_t stageCount = 0;
    };
    std::unordered_map<std::string, MeasurementCascade> cascades;
    // Measurements that opted a Boolean/String field into a `latest` fold
    // (Phase 4), and the fields they named. EMPTY for every policy that does
    // not use per-field methods, which is what keeps the extra resolution below
    // off the default sweep entirely.
    std::unordered_map<std::string, std::unordered_set<std::string>> nonNumericFoldFields;
    for (const auto& [measurement, policy] : _retentionPolicies) {
        MeasurementCascade cascade;
        cascade.stageCount = timestar::retention::buildDownsampleStages(policy, now, cascade.stages);
        if (cascade.stageCount > 0) {
            cascades.emplace(measurement, cascade);
            auto fields = timestar::retention::nonNumericFoldFields(policy);
            if (!fields.empty()) {
                nonNumericFoldFields.emplace(measurement,
                                             std::unordered_set<std::string>(fields.begin(), fields.end()));
            }
        }
    }
    if (cascades.empty()) {
        co_return;
    }

    // No files, nothing to rewrite — checked before any index read.
    if (tsmFileManager.getSequencedTsmFiles().empty()) {
        co_return;
    }

    // --- Phase 1: which series carry a cascade? ---
    //
    // One 0x0A prefix scan per policy-bearing measurement, exactly as
    // sweepExpiredFiles() does, and at the same 15-minute cadence — not per
    // file and not per merge.
    //
    // The scan's safety cap is a REAL failure mode (a measurement holding more
    // than the index's series limit answers with an error, not a truncated
    // list). The compaction provider throws there, because a merge that cannot
    // learn its series' measurements would silently write out unretained data.
    // This sweep must NOT: it initiates optional extra work, so an unknown
    // membership means "skip this measurement", never "wedge". Failing here
    // would also compound the known permanent-compaction-wedge failure mode on
    // the very shard already suffering it.
    std::unordered_map<SeriesId128, const MeasurementCascade*, SeriesId128::Hash> seriesCascade;
    // Series whose Boolean/String field opted into a `latest` fold; empty
    // unless some policy declares one.
    std::unordered_set<SeriesId128, SeriesId128::Hash> nonNumericFoldable;
    for (const auto& [measurement, cascade] : cascades) {
        ++_downsampleSweepStats.seriesEnumerations;
        auto scan = co_await index.getAllSeriesForMeasurement(measurement);
        if (!scan.has_value()) {
            timestar::engine_log.warn(
                "[DOWNSAMPLE-SWEEP] Shard {}: skipping measurement '{}' — series enumeration exceeded the index "
                "safety limit ({} > {}); age-driven folding is disabled for it until cardinality drops",
                shardId, measurement, scan.error().discovered, scan.error().limit);
            continue;
        }
        for (const auto& sid : scan.value()) {
            seriesCascade.emplace(sid, &cascade);
        }

        // NON-NUMERIC OPT-IN (Phase 4). A Boolean/String series folds only when
        // its FIELD carries an explicit `latest` override, and 0x0A yields no
        // field — so the eligible set has to be resolved per series.
        //
        // Gated on the measurement having declared such an override, so a sweep
        // over ordinary policies does exactly what it did before. Bounded per
        // sweep: what does not fit is simply resolved on a later sweep, which
        // delays a quiet status word's first fold by one 15-minute period and
        // costs nothing in correctness. Without this, a decommissioned RTU's
        // opted-in status word would never fold — it stops producing files, so
        // no merge ever reconsiders it, which is the exact gap the age-driven
        // trigger exists to close.
        auto optInIt = nonNumericFoldFields.find(measurement);
        if (optInIt == nonNumericFoldFields.end()) {
            continue;
        }
        std::vector<SeriesId128> needField;
        for (const auto& sid : scan.value()) {
            auto cached = _seriesFieldCache.find(sid);
            if (cached != _seriesFieldCache.end()) {
                if (optInIt->second.contains(cached->second)) {
                    nonNumericFoldable.insert(sid);
                }
                continue;
            }
            if (needField.size() < MAX_UNRESOLVED_FOR_PER_ID_LOOKUP) {
                needField.push_back(sid);
            }
        }
        if (needField.empty()) {
            continue;
        }
        auto batch = co_await index.getSeriesMetadataBatch(needField);
        for (auto& [sid, metadata] : batch) {
            if (!metadata.has_value()) {
                continue;  // unknown field: not eligible, retry next sweep
            }
            cacheSeriesField(sid, metadata->field);
            if (optInIt->second.contains(metadata->field)) {
                nonNumericFoldable.insert(sid);
            }
        }
    }
    if (seriesCascade.empty()) {
        co_return;
    }

    // --- Phase 2: snapshot the files, then estimate (no I/O) ---
    //
    // Snapshot before the walk for the same reason the tombstone sweep does:
    // the compaction loop runs as a separate coroutine on this shard and can
    // add/remove files during any suspension, invalidating a live iterator.
    std::vector<seastar::shared_ptr<TSM>> tsmSnapshot;
    tsmSnapshot.reserve(tsmFileManager.getSequencedTsmFiles().size());
    for (const auto& [rank, tsmFile] : tsmFileManager.getSequencedTsmFiles()) {
        tsmSnapshot.push_back(tsmFile);
    }

    struct Candidate {
        seastar::shared_ptr<TSM> file;
        uint64_t pointsRemoved = 0;  // estimated
        uint64_t pointsBefore = 0;
    };
    std::vector<Candidate> candidates;

    // The walk is O(series) of pure hash lookups per file. It runs on the
    // reactor that serves queries, so yield every kSeriesPerYield series
    // examined — a high-cardinality shard must not buy this sweep a stall.
    constexpr size_t kSeriesPerYield = 16'384;
    size_t sinceYield = 0;

    uint64_t pointsBefore = 0;
    uint64_t pointsAfter = 0;

    // The candidate test for ONE series against its measurement's cascade.
    // Accumulates into pointsBefore/pointsAfter for the file being examined.
    // Contains no suspension point, by design (see the header comment).
    auto evaluateSeries = [&](const TSM::SeriesDensity& density, const MeasurementCascade& cascade,
                              bool nonNumericOptedIn) {
        // KNOWN AND ACCEPTED CAVEAT — NaN-heavy Float series under-report.
        //
        // A Float block's stored count is the NON-NaN count (tsm_writer.cpp
        // ~430: NaN is missing everywhere in this engine, docs/nan_policy.md),
        // so a series carrying NaNs looks sparser here than it is stored and
        // may never trip the threshold — an all-NaN series never does. That
        // is deliberate, not a bug to fix: folding NaN points yields nothing
        // but block-count reduction, since every aggregation already skips
        // them and a raw read returns them either way.
        //
        // Consequently pointCount == 0 means UNKNOWN (a V1 non-Float entry
        // carries no count at all; an all-NaN Float series reports zero),
        // never "the series is empty". Acting on it would divide by a
        // fiction, so the sweep declines.
        if (density.pointCount == 0) {
            return;
        }
        // Boolean and String pass through UNFOLDED unless their field carries
        // an explicit `latest` override (Phase 4). Without one, a rewrite
        // returns the file byte-for-byte equivalent and the sweep proposes it
        // again next time — an endless rewrite loop, which is why this must
        // mirror the compactor's own gate exactly rather than approximate it.
        if (isNonNumericValueType(density.type) && !nonNumericOptedIn) {
            return;
        }

        // Only consider a series whose data lies ENTIRELY older than a
        // stage threshold. That restriction is what makes the estimate
        // EXACT rather than an assumption about how points are distributed
        // inside the file:
        //
        //   * TSM files are immutable, so a series' maxTime never grows —
        //     "wholly aged" is a monotone, stable predicate.
        //   * Every one of the series' points therefore folds at the SAME
        //     stage, so the post-fold count is exactly the number of
        //     occupied buckets, bounded by span/interval + 1.
        //
        // A partially-aged series (data straddling the threshold) is left
        // to the normal merge path. Prorating its aged fraction by assuming
        // uniform density is precisely wrong for the file this sweep just
        // produced — a half-folded file looks 30x too dense under that
        // assumption and gets rewritten on every sweep forever.
        //
        // Thresholds are non-increasing in k, so the stages covering the
        // series are a prefix; the LAST of them is the coarsest, and it is
        // the one the fold will actually apply to every point.
        int stage = -1;
        for (uint8_t k = 0; k < cascade.stageCount; ++k) {
            if (density.maxTime < cascade.stages[k].threshold) {
                stage = static_cast<int>(k);
            } else {
                break;
            }
        }
        if (stage < 0) {
            return;  // not wholly aged into any stage
        }

        const uint64_t interval = cascade.stages[static_cast<size_t>(stage)].interval;
        const uint64_t span = density.maxTime - density.minTime;
        // Epoch-aligned buckets: a span of `span` touches at most
        // span/interval + 1 of them, and the fold emits at most one point
        // per occupied bucket.
        const uint64_t foldedPoints = span / interval + 1;
        if (density.pointCount < foldedPoints) {
            return;  // already sparser than the target rate
        }
        const double ratio = static_cast<double>(density.pointCount) / static_cast<double>(foldedPoints);
        if (ratio < MIN_REDUCTION_FACTOR) {
            return;  // hysteresis: not worth a rewrite
        }

        pointsBefore += density.pointCount;
        pointsAfter += foldedPoints;
    };

    for (auto& tsmFile : tsmSnapshot) {
        // Already being merged: whatever it becomes will have retention applied
        // by that merge (Phase 1 wiring), so a rewrite would be redundant.
        if (compactor->isFileInActiveCompaction(tsmFile)) {
            continue;
        }

        ++_downsampleSweepStats.filesExamined;
        pointsBefore = 0;
        pointsAfter = 0;

        // Walk whichever side is SMALLER. A shard can hold a million series in
        // one file with only a handful under a policy, or a hundred policy-bearing
        // series spread over dozens of files; iterating the wrong side turns
        // either case into a needless full scan.
        //
        // The probing direction is also the only one that can yield MID-FILE:
        // forEachSeriesDensity takes a plain callback, so a single enormous file
        // is walked in one go. That is bounded by that file's own cardinality
        // and by the yield after it; the probing direction covers the case where
        // the bound would otherwise be large and the useful work tiny.
        if (seriesCascade.size() < tsmFile->getSeriesCount()) {
            for (const auto& [seriesId, cascade] : seriesCascade) {
                if (auto density = tsmFile->getSeriesDensity(seriesId); density.has_value()) {
                    evaluateSeries(*density, *cascade, nonNumericFoldable.contains(seriesId));
                }
                if (++sinceYield >= kSeriesPerYield) {
                    sinceYield = 0;
                    co_await seastar::yield();
                }
            }
        } else {
            tsmFile->forEachSeriesDensity([&](const SeriesId128& seriesId, const TSM::SeriesDensity& density) {
                auto it = seriesCascade.find(seriesId);
                if (it != seriesCascade.end()) {
                    evaluateSeries(density, *it->second, nonNumericFoldable.contains(seriesId));
                }
            });
            sinceYield += tsmFile->getSeriesCount();
            if (sinceYield >= kSeriesPerYield) {
                sinceYield = 0;
                co_await seastar::yield();
            }
        }

        // A whole-series estimate cannot see an aged prefix in a file that
        // also contains newer resolutions. Inspect timestamps in those files:
        // counting occupied target buckets is exact, works across block seams,
        // and becomes a no-op after the rewrite rather than churning forever.
        if (pointsBefore == 0) {
            for (const auto& [seriesId, cascade] : seriesCascade) {
                auto density = tsmFile->getSeriesDensity(seriesId);
                if (!density || density->pointCount == 0 ||
                    (isNonNumericValueType(density->type) && !nonNumericFoldable.contains(seriesId)))
                    continue;
                bool straddles = false;
                std::vector<std::pair<uint64_t, uint64_t>> stages;
                for (uint8_t k = 0; k < cascade->stageCount; ++k) {
                    const auto& stage = cascade->stages[k];
                    stages.emplace_back(stage.threshold, stage.interval);
                    straddles |= density->minTime < stage.threshold && density->maxTime >= stage.threshold;
                }
                if (!straddles)
                    continue;
                auto [before, after] = co_await tsmFile->estimateRollupDensity(seriesId, stages);
                if (after && static_cast<double>(before) / after >= MIN_REDUCTION_FACTOR) {
                    pointsBefore += before;
                    pointsAfter += after;
                }
            }
        }
        if (pointsBefore > pointsAfter) {
            ++_downsampleSweepStats.candidateFiles;
            candidates.push_back({tsmFile, pointsBefore - pointsAfter, pointsBefore});
        }
    }

    if (candidates.empty()) {
        co_return;
    }

    // Biggest reduction first: a capped sweep should spend its slots where the
    // fold reclaims the most.
    std::sort(candidates.begin(), candidates.end(),
              [](const Candidate& a, const Candidate& b) { return a.pointsRemoved > b.pointsRemoved; });

    // --- Phase 3: rewrite, capped ---
    const size_t rewriteCount = std::min(candidates.size(), MAX_REWRITES_PER_SWEEP);
    for (size_t i = 0; i < rewriteCount; ++i) {
        auto& candidate = candidates[i];

        // Non-blocking: leave the remaining rewrites for the next sweep rather
        // than queueing behind the merge semaphore. This is background
        // housekeeping and must never sit in front of a tier merge or a
        // WAL->TSM conversion. (The rewrite runs in the compaction scheduling
        // group like any other executeCompaction; nothing here changes that.)
        if (!compactor->hasCompactionCapacity()) {
            break;
        }

        // Staleness guard: a compaction that completed during one of our
        // suspensions may already have removed this file. The shared_ptr keeps
        // the object alive, but executeCompaction would try to remove and
        // delete a file that is no longer registered.
        auto rank = candidate.file->rankAsInteger();
        auto it = tsmFileManager.getSequencedTsmFiles().find(rank);
        if (it == tsmFileManager.getSequencedTsmFiles().end() || it->second.get() != candidate.file.get()) {
            continue;
        }
        if (compactor->isFileInActiveCompaction(candidate.file)) {
            continue;
        }

        timestar::engine_log.info(
            "[DOWNSAMPLE-SWEEP] Shard {}: rewriting file (tier {}, seq {}) — {} aged points estimated to fold to {}",
            shardId, candidate.file->tierNum, candidate.file->seqNum, candidate.pointsBefore,
            candidate.pointsBefore - candidate.pointsRemoved);
        ++_downsampleSweepStats.rewrites;
        try {
            // Single file, SAME TIER, straight through executeCompaction —
            // exactly what executeTombstoneRewrite does, which is what makes
            // the Phase 1 retention provider apply the cascade automatically.
            auto stats = co_await compactor->executeDownsampleRewrite(candidate.file);
            timestar::engine_log.info("[DOWNSAMPLE-SWEEP] Shard {}: rewrite complete, {} points written in {}ms",
                                      shardId, stats.pointsWritten, stats.duration.count());
        } catch (const std::exception& e) {
            timestar::engine_log.warn("[DOWNSAMPLE-SWEEP] Shard {}: rewrite failed: {}", shardId, e.what());
        }
    }
}

seastar::future<std::vector<timestar::backup::CapturedFile>> Engine::snapshotShard(const std::string& snapshotRootDir,
                                                                                   bool flush) {
    std::vector<timestar::backup::CapturedFile> captured;
    const std::string shardRel = "shard_" + std::to_string(shardId);
    const std::string shardDst = snapshotRootDir + "/" + shardRel;

    co_await seastar::recursive_touch_directory(shardDst + "/tsm");

    // 1. Pin memory stores FIRST (before snapshotting TSMs) to uphold the
    //    WAL->TSM visibility invariant: any store that finishes converting
    //    concurrently will already have registered its TSM before unlinking its WAL.
    auto pinnedStores = walFileManager.pinMemoryStores();
    for (auto& store : pinnedStores) {
        auto* wal = store->getWAL();
        if (!wal) {
            continue;
        }
        try {
            co_await wal->syncDurable();
        } catch (const std::exception& e) {
            timestar::backup_log.warn("Shard {} WAL seq {} sync during snapshot: {}", shardId, store->sequenceNumber,
                                      e.what());
        }
        std::string srcWal = WAL::sequenceNumberToFilename(store->sequenceNumber);
        if (!co_await seastar::file_exists(srcWal)) {
            // Store finished converting to TSM and unlinked its WAL; its data
            // is already visible in tsmFileManager below.
            continue;
        }
        try {
            uint64_t walSz = co_await seastar::file_size(srcWal);
            if (walSz == 0) {
                continue;
            }
            std::string walBase = std::filesystem::path(srcWal).filename().string();
            uint64_t copied = co_await timestar::backup::copyFileDma(srcWal, shardDst + "/" + walBase, walSz);
            if (copied > 0) {
                captured.push_back(timestar::backup::CapturedFile{
                    .relPath = shardRel + "/" + walBase,
                    .component = "tsdb",
                    .shard = static_cast<int>(shardId),
                    .size = copied,
                    .immutable = false,
                });
            }
        } catch (const std::system_error& e) {
            if (e.code().value() != ENOENT) {
                throw;
            }
        }
    }

    // 2. Hardlink all live TSM files (immutable) and copy any tombstone sidecars
    //    under TSMFileManager's snapshotLinkLock_ so compaction cannot unlink
    //    an input TSM while we link it.
    {
        auto linkGuard = co_await tsmFileManager.acquireSnapshotLinkGuard();
        auto tsmFiles = tsmFileManager.getSequencedTsmFiles();
        for (const auto& [rank, tsm] : tsmFiles) {
            (void)rank;
            const std::string& srcTsm = tsm->getFilePath();
            std::string baseName = std::filesystem::path(srcTsm).filename().string();
            uint64_t sz = co_await timestar::backup::hardlinkOrCopyFile(srcTsm, shardDst + "/tsm/" + baseName);
            captured.push_back(timestar::backup::CapturedFile{
                .relPath = shardRel + "/tsm/" + baseName,
                .component = "tsdb",
                .shard = static_cast<int>(shardId),
                .size = sz,
                .immutable = true,
            });

            std::string tombPath = tsm->tombstoneFilePath();
            if (co_await seastar::file_exists(tombPath)) {
                std::string tombBase = std::filesystem::path(tombPath).filename().string();
                uint64_t tombSz = co_await timestar::backup::copyFileDma(tombPath, shardDst + "/tsm/" + tombBase);
                if (tombSz > 0) {
                    captured.push_back(timestar::backup::CapturedFile{
                        .relPath = shardRel + "/tsm/" + tombBase,
                        .component = "tsdb",
                        .shard = static_cast<int>(shardId),
                        .size = tombSz,
                        .immutable = false,
                    });
                }
            }
        }
    }

    // 3. Snapshot this shard's NativeIndex LSM store.
    auto idxFiles = co_await index.snapshotTo(shardDst + "/native_index", shardRel + "/native_index", flush);
    for (auto& f : idxFiles) {
        captured.push_back(std::move(f));
    }

    co_return captured;
}
