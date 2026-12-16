#include "doc_store.hpp"

#include "doc_canonical.hpp"
#include "doc_raw.hpp"
#include "shard_count.hpp"
#include "table_store.hpp"
#include "timestar_config.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/later.hh>
#include <seastar/util/log.hh>

namespace timestar::docstore {

seastar::logger docstore_log("timestar.docstore");

namespace {

int64_t systemNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
        .count();
}

size_t blockCacheBytesPerShard() {
    const auto total = timestar::config().docstore.block_cache_bytes;
    return std::max<size_t>(1024 * 1024, total / std::max(1u, timestar::shardCount()));
}

void appendDoc(std::string& out, uint64_t& count, std::string_view json) {
    if (count++ > 0) {
        out.push_back(',');
    }
    out.append(json);
}

}  // namespace

DocStore::DocStore() : lsm_(blockCacheBytesPerShard()), clock_(systemNowMs), rng_(std::random_device{}()) {}

DocStore::~DocStore() = default;

seastar::future<> DocStore::start() {
    const auto& cfg = timestar::config().docstore;
    syncAlways_ = cfg.wal_sync_mode == "always";

    index::LsmOptions opts;
    opts.directory =
        std::filesystem::absolute(timestar::shardDataPath(seastar::this_shard_id()) + "/docstore").string();
    opts.name = "docstore";
    opts.shardId = static_cast<int>(seastar::this_shard_id());
    opts.writeBufferSize = [] { return static_cast<size_t>(timestar::config().docstore.write_buffer_size); };
    opts.blockSize = [] { return static_cast<int>(timestar::config().docstore.block_size); };
    opts.bloomBitsPerKey = [] { return static_cast<int>(timestar::config().docstore.bloom_filter_bits); };
    opts.compaction.blockSize = static_cast<int>(cfg.block_size);
    opts.compaction.bloomBitsPerKey = static_cast<int>(cfg.bloom_filter_bits);
    // A tombstone only has to outlive the files that still hold the value it
    // deletes, and a full compaction rewrites all of them, so the index's
    // ten-day grace period has no purpose here.
    opts.compaction.tombstoneGracePeriodMs = 60 * 1000;
    opts.maxWalBytes = cfg.max_wal_bytes;
    // Say so at startup if this store's fixed budgets are large for the shard:
    // a wrong number should be a visible config problem, not a bad_alloc later.
    {
        const size_t shardTotal = seastar::memory::stats().total_memory();
        const size_t committed = blockCacheBytesPerShard() + cfg.write_buffer_size * 2;  // cache + active/immutable
        if (shardTotal > 0 && committed > shardTotal / 4) {
            docstore_log.warn(
                "Shard {} document-store budgets are large relative to its arena: block cache {} MB + memtables "
                "{} MB = {} MB of {} MB. Reduce docstore.block_cache_bytes / docstore.write_buffer_size, or give "
                "the shard more memory.",
                seastar::this_shard_id(), blockCacheBytesPerShard() >> 20, (cfg.write_buffer_size * 2) >> 20,
                committed >> 20, shardTotal >> 20);
        }
    }

    co_await lsm_.open(std::move(opts));

    co_await loadCatalogue();
    tables_ = std::make_unique<table::TableStore>(lsm_, locks_, gate_, [this] { return clock_(); });
    tables_->setSyncAlways(syncAlways_);
    tables_->setMaxItemBytes(cfg.max_item_bytes);
    co_await tables_->load();
    open_ = true;

    // Resume interrupted backfills / drops, and keep the index housekeeping going.
    for (auto it = collections_.begin(); it != collections_.end(); ++it) {
        for (auto& def : it->second->indexes) {
            if (def.state != IndexState::Ready) {
                startIndexTask(it->second, def.id);
            }
        }
    }
    maintenanceTimer_.set_callback([this] {
        (void)seastar::try_with_gate(gate_, [this] {
            return runIndexMaintenance();
        }).handle_exception([](std::exception_ptr ep) { docstore_log.warn("Index maintenance failed: {}", ep); });
    });
    maintenanceTimer_.arm_periodic(std::chrono::minutes(5));

    setupMetrics();
    docstore_log.info("DocStore opened on shard {} at {} ({} SSTables, {} indexed collections)",
                      seastar::this_shard_id(), lsm_.directory(), lsm_.sstableCount(), collections_.size());
}

seastar::future<> DocStore::stop() {
    // Idempotent: seastar::sharded<>::stop() calls stop() on every instance,
    // and the server (like the engine) has already stopped them by then.
    if (!lsm_.isOpen() || stopped_) {
        co_return;
    }
    stopped_ = true;
    open_ = false;
    maintenanceTimer_.cancel();
    metrics_.clear();
    closeSubscribers();
    if (tables_) {
        tables_->shutdown();
    }
    co_await gate_.close();

    co_await lsm_.stopBackgroundSync();
    try {
        co_await lsm_.flushMemTable();
    } catch (const std::exception& e) {
        docstore_log.warn("DocStore flush on stop failed on shard {}: {} — data preserved in WAL",
                          seastar::this_shard_id(), e.what());
    }
    co_await lsm_.closeFiles();
    docstore_log.info("DocStore closed on shard {}", seastar::this_shard_id());
}

seastar::future<> DocStore::flush() {
    return lsm_.flushMemTable();
}

seastar::future<> DocStore::compact() {
    return lsm_.compactAll();
}

seastar::future<std::vector<backup::CapturedFile>> DocStore::snapshotShard(const std::string& snapshotRootDir,
                                                                           bool flush) {
    if (!open_) {
        co_return std::vector<backup::CapturedFile>{};
    }
    const unsigned shard = seastar::this_shard_id();
    const std::string relPrefix = "shard_" + std::to_string(shard) + "/docstore";
    const std::string destDir = snapshotRootDir + "/" + relPrefix;
    co_return co_await lsm_.snapshotTo(destDir, relPrefix, "docstore", static_cast<int>(shard), flush);
}

seastar::future<> DocStore::syncIfConfigured() {
    if (syncAlways_) {
        return lsm_.syncDurable();
    }
    return seastar::make_ready_future<>();
}

std::optional<std::string> DocStore::checkAddr(const ItemAddr& addr, bool requireTable) const {
    if (!validName(addr.ns)) {
        return "Invalid namespace: 1 to 512 bytes, no NUL";
    }
    if (!validName(addr.partition)) {
        return "Invalid partition key: 1 to 512 bytes, no NUL";
    }
    if (!validName(addr.table, !requireTable)) {
        return "Invalid table name: 1 to 512 bytes, no NUL";
    }
    if (!validSortKey(addr.sortKey)) {
        return "Invalid sort key: at most 1024 bytes";
    }
    return std::nullopt;
}

std::string DocStore::newUuid() {
    uint64_t hi = rng_();
    uint64_t lo = rng_();
    hi = (hi & 0xFFFFFFFFFFFF0FFFULL) | 0x0000000000004000ULL;  // version 4
    lo = (lo & 0x3FFFFFFFFFFFFFFFULL) | 0x8000000000000000ULL;  // RFC 4122 variant
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out(36, '-');
    size_t pos = 0;
    auto put = [&](uint64_t v, int nibbles) {
        for (int i = nibbles - 1; i >= 0; --i) {
            out[pos++] = kHex[(v >> (i * 4)) & 0xF];
        }
    };
    put(hi >> 32, 8);
    ++pos;
    put((hi >> 16) & 0xFFFF, 4);
    ++pos;
    put(hi & 0xFFFF, 4);
    ++pos;
    put(lo >> 48, 4);
    ++pos;
    put(lo & 0xFFFFFFFFFFFFULL, 12);
    return out;
}

// ============================================================================
// Keyed items
// ============================================================================

// A stored JSON item against a document query: from the text when the raw
// route can decide, otherwise parsed.
static bool storedDocumentMatches(const Matcher& matcher, std::string_view payload) {
    if (matcher.empty()) {
        return true;
    }
    if (!matcher.mayMatchRaw(payload)) {
        return false;
    }
    if (auto decided = matcher.matchesRaw(payload)) {
        return *decided;
    }
    Json doc;
    return !parseJson(payload, doc) && matcher.matches(doc);
}

static void buildPartitionPrefixInto(std::string& out, std::string_view ns, std::string_view partition) {
    const uint16_t v = vshardOf(ns, partition);
    out.clear();
    out.reserve(2 + ns.size() + 1 + partition.size() + 1);
    out.push_back(static_cast<char>(v >> 8));
    out.push_back(static_cast<char>(v & 0xFF));
    out.append(ns);
    out.push_back('\0');
    out.append(partition);
    out.push_back('\0');
}

static void buildTablePrefixInto(std::string& out, std::string_view prefix, std::string_view table) {
    out.clear();
    out.reserve(prefix.size() + 1 + table.size() + 1);
    out.append(prefix);
    out.push_back(kKindItem);
    out.append(table);
    out.push_back('\0');
}

static void buildPrefixEndInto(std::string& out, std::string_view prefix) {
    out.clear();
    size_t i = prefix.size();
    while (i > 0 && static_cast<unsigned char>(prefix[i - 1]) == 0xFF) {
        --i;
    }
    if (i == 0) {
        return;
    }
    out.assign(prefix.data(), i);
    out.back() = static_cast<char>(static_cast<unsigned char>(out.back()) + 1);
}

static void buildItemKeyInto(std::string& out, std::string_view ns, std::string_view partition, std::string_view table,
                             std::string_view sortKey) {
    const uint16_t v = vshardOf(ns, partition);
    out.clear();
    out.reserve(2 + ns.size() + 1 + partition.size() + 1 + 1 + table.size() + 1 + sortKey.size());
    out.push_back(static_cast<char>(v >> 8));
    out.push_back(static_cast<char>(v & 0xFF));
    out.append(ns);
    out.push_back('\0');
    out.append(partition);
    out.push_back('\0');
    out.push_back(kKindItem);
    out.append(table);
    out.push_back('\0');
    out.append(sortKey);
}

std::optional<Item> DocStore::finishGet(std::optional<std::string> stored) {
    if (!stored) {
        return std::nullopt;
    }
    auto view = decodeValue(*stored);
    if (!view) {
        docstore_log.error("Unreadable item envelope on shard {} ({} bytes)", seastar::this_shard_id(), stored->size());
        return std::nullopt;
    }
    Item item;
    item.format = view->format;
    item.rev = view->rev;
    // Drop the envelope header in place instead of allocating and copying payload.
    stored->erase(0, static_cast<size_t>(view->payload.data() - stored->data()));
    item.payload = std::move(*stored);
    return item;
}

seastar::future<std::optional<Item>> DocStore::getSlow(seastar::future<std::optional<std::string>> fut) {
    auto stored = co_await std::move(fut);
    co_return finishGet(std::move(stored));
}

seastar::future<std::optional<Item>> DocStore::get(ItemAddr addr) {
    if (!open_ || checkAddr(addr, true)) {
        return seastar::make_ready_future<std::optional<Item>>(std::nullopt);
    }
    ++stats_.gets;
    static thread_local std::string tlKey;
    buildItemKeyInto(tlKey, addr.ns, addr.partition, addr.table, addr.sortKey);
    std::string_view rawVal;
    bool found = false;
    if (lsm_.tryGetView(tlKey, rawVal, found)) {
        std::optional<Item> res;
        if (found) {
            if (auto view = decodeValue(rawVal)) {
                Item item;
                item.format = view->format;
                item.rev = view->rev;
                item.payload.assign(view->payload);
                res.emplace(std::move(item));
            } else {
                docstore_log.error("Unreadable item envelope on shard {} ({} bytes)", seastar::this_shard_id(),
                                   rawVal.size());
            }
        }
        if (seastar::need_preempt()) [[unlikely]] {
            return seastar::maybe_yield().then([r = std::move(res)]() mutable { return std::move(r); });
        }
        return seastar::make_ready_future<std::optional<Item>>(std::move(res));
    }
    return getSlow(lsm_.get(tlKey));
}

seastar::future<WriteResult> DocStore::finishWriteResultSlow(PartitionLocks::Holder lock, WriteResult result,
                                                             seastar::future<> wbFut) {
    {
        auto held = std::move(lock);
        co_await std::move(wbFut);
    }
    co_await syncIfConfigured();
    co_return result;
}

seastar::future<WriteResult> DocStore::put(ItemAddr addr, ValueFormat format, std::string_view payload,
                                           Condition condition) {
    if (!open_) {
        WriteResult result;
        result.status = Status::Unavailable;
        return seastar::make_ready_future<WriteResult>(std::move(result));
    }
    if (auto err = checkAddr(addr, true)) {
        WriteResult result;
        result.status = Status::BadRequest;
        result.error = std::move(*err);
        return seastar::make_ready_future<WriteResult>(std::move(result));
    }
    if (payload.size() > timestar::config().docstore.max_item_bytes) {
        WriteResult result;
        result.status = Status::TooLarge;
        result.error = "The item exceeds docstore.max_item_bytes";
        return seastar::make_ready_future<WriteResult>(std::move(result));
    }

    static thread_local std::string tlPrefix;
    static thread_local std::string tlKey;
    buildPartitionPrefixInto(tlPrefix, addr.ns, addr.partition);
    if (!locks_.isLocked(tlPrefix)) {
        buildItemKeyInto(tlKey, addr.ns, addr.partition, addr.table, addr.sortKey);
        std::string_view rawVal;
        bool rawFound = false;
        if (lsm_.tryGetView(tlKey, rawVal, rawFound)) {
            std::string canonical;
            if (format == ValueFormat::JsonDoc && !isCanonicalJson(payload)) {
                if (!canonicalizeJson(payload, canonical)) {
                    Json doc;
                    if (auto err = parseJson(payload, doc)) {
                        WriteResult result;
                        result.status = Status::BadRequest;
                        result.error = "Invalid JSON: " + *err;
                        return seastar::make_ready_future<WriteResult>(std::move(result));
                    }
                    canonical = writeJson(doc);
                }
                payload = canonical;
            }
            std::optional<ValueView> prev = rawFound ? decodeValue(rawVal) : std::nullopt;
            bool ok = true;
            switch (condition.kind) {
                case Condition::Kind::None:
                    break;
                case Condition::Kind::IfAbsent:
                    ok = !prev.has_value();
                    break;
                case Condition::Kind::IfRev:
                    ok = prev.has_value() && prev->rev == condition.rev;
                    break;
                case Condition::Kind::IfDocMatch:
                    ok = prev && prev->format == ValueFormat::JsonDoc && condition.match &&
                         storedDocumentMatches(*condition.match, prev->payload);
                    break;
            }
            WriteResult result;
            if (!ok) {
                ++stats_.conditionFailures;
                result.status = Status::ConditionFailed;
                result.existed = prev.has_value();
                result.rev = prev ? prev->rev : 0;
                return seastar::make_ready_future<WriteResult>(std::move(result));
            }
            result.existed = prev.has_value();
            result.rev = prev ? prev->rev + 1 : 1;
            index::IndexWriteBatch batch;
            batch.put(std::string(tlKey), encodeValue(format, result.rev, payload));
            auto wbFut = lsm_.writeBatch(std::move(batch));
            ++stats_.puts;
            if (wbFut.available() && !wbFut.failed() && !syncAlways_) {
                if (seastar::need_preempt()) [[unlikely]] {
                    return seastar::maybe_yield().then([r = std::move(result)]() mutable { return std::move(r); });
                }
                return seastar::make_ready_future<WriteResult>(std::move(result));
            }
            PartitionLocks::Holder lock;
            if (!wbFut.available()) {
                if (auto acquired = locks_.tryAcquire(tlPrefix)) {
                    lock = std::move(*acquired);
                }
            }
            return finishWriteResultSlow(std::move(lock), std::move(result), std::move(wbFut));
        }
    }
    return putSlow(addr, format, payload, condition);
}

seastar::future<WriteResult> DocStore::putSlow(ItemAddr addr, ValueFormat format, std::string_view payload,
                                               Condition condition) {
    WriteResult result;
    std::string canonical;
    if (format == ValueFormat::JsonDoc && !isCanonicalJson(payload)) {
        // Try single-pass streaming canonicalisation before building a full DOM.
        if (!canonicalizeJson(payload, canonical)) {
            Json doc;
            if (auto err = parseJson(payload, doc)) {
                result.status = Status::BadRequest;
                result.error = "Invalid JSON: " + *err;
                co_return result;
            }
            canonical = writeJson(doc);
        }
        payload = canonical;
    }

    const auto prefix = partitionPrefix(addr.ns, addr.partition);
    auto key = itemKey(prefix, addr.table, addr.sortKey);
    {
        auto lock = co_await locks_.acquire(prefix);
        std::string_view rawVal;
        bool rawFound = false;
        std::optional<std::string> storedOwned;
        if (!lsm_.tryGetView(key, rawVal, rawFound)) {
            storedOwned = co_await lsm_.get(key);
            if (storedOwned) {
                rawVal = *storedOwned;
                rawFound = true;
            }
        }
        std::optional<ValueView> prev = rawFound ? decodeValue(rawVal) : std::nullopt;

        bool ok = true;
        switch (condition.kind) {
            case Condition::Kind::None:
                break;
            case Condition::Kind::IfAbsent:
                ok = !prev.has_value();
                break;
            case Condition::Kind::IfRev:
                ok = prev.has_value() && prev->rev == condition.rev;
                break;
            case Condition::Kind::IfDocMatch:
                ok = prev && prev->format == ValueFormat::JsonDoc && condition.match &&
                     storedDocumentMatches(*condition.match, prev->payload);
                break;
        }
        if (!ok) {
            ++stats_.conditionFailures;
            result.status = Status::ConditionFailed;
            result.existed = prev.has_value();
            result.rev = prev ? prev->rev : 0;
            co_return result;
        }

        result.existed = prev.has_value();
        result.rev = prev ? prev->rev + 1 : 1;
        index::IndexWriteBatch batch;
        batch.put(std::move(key), encodeValue(format, result.rev, payload));
        co_await lsm_.writeBatch(std::move(batch));
        ++stats_.puts;
    }
    co_await syncIfConfigured();
    co_return result;
}

seastar::future<WriteResult> DocStore::remove(ItemAddr addr, Condition condition) {
    if (!open_) {
        WriteResult result;
        result.status = Status::Unavailable;
        return seastar::make_ready_future<WriteResult>(std::move(result));
    }
    if (auto err = checkAddr(addr, true)) {
        WriteResult result;
        result.status = Status::BadRequest;
        result.error = std::move(*err);
        return seastar::make_ready_future<WriteResult>(std::move(result));
    }
    static thread_local std::string tlPrefix;
    static thread_local std::string tlKey;
    buildPartitionPrefixInto(tlPrefix, addr.ns, addr.partition);
    if (!locks_.isLocked(tlPrefix)) {
        buildItemKeyInto(tlKey, addr.ns, addr.partition, addr.table, addr.sortKey);
        std::string_view rawVal;
        bool rawFound = false;
        if (lsm_.tryGetView(tlKey, rawVal, rawFound)) {
            std::optional<ValueView> prev = rawFound ? decodeValue(rawVal) : std::nullopt;
            bool ok = true;
            switch (condition.kind) {
                case Condition::Kind::None:
                    break;
                case Condition::Kind::IfAbsent:
                    ok = !prev.has_value();
                    break;
                case Condition::Kind::IfRev:
                    ok = prev.has_value() && prev->rev == condition.rev;
                    break;
                case Condition::Kind::IfDocMatch:
                    ok = prev && prev->format == ValueFormat::JsonDoc && condition.match &&
                         storedDocumentMatches(*condition.match, prev->payload);
                    break;
            }
            WriteResult result;
            if (!ok) {
                ++stats_.conditionFailures;
                result.status = Status::ConditionFailed;
                result.existed = prev.has_value();
                result.rev = prev ? prev->rev : 0;
                return seastar::make_ready_future<WriteResult>(std::move(result));
            }
            result.existed = prev.has_value();
            if (!prev) {
                return seastar::make_ready_future<WriteResult>(std::move(result));
            }
            result.rev = prev->rev;
            index::IndexWriteBatch batch;
            batch.remove(std::string(tlKey));
            auto wbFut = lsm_.writeBatch(std::move(batch));
            ++stats_.removes;
            if (wbFut.available() && !wbFut.failed() && !syncAlways_) {
                if (seastar::need_preempt()) [[unlikely]] {
                    return seastar::maybe_yield().then([r = std::move(result)]() mutable { return std::move(r); });
                }
                return seastar::make_ready_future<WriteResult>(std::move(result));
            }
            PartitionLocks::Holder lock;
            if (!wbFut.available()) {
                if (auto acquired = locks_.tryAcquire(tlPrefix)) {
                    lock = std::move(*acquired);
                }
            }
            return finishWriteResultSlow(std::move(lock), std::move(result), std::move(wbFut));
        }
    }
    return removeSlow(addr, condition);
}

seastar::future<WriteResult> DocStore::removeSlow(ItemAddr addr, Condition condition) {
    WriteResult result;
    const auto prefix = partitionPrefix(addr.ns, addr.partition);
    auto key = itemKey(prefix, addr.table, addr.sortKey);
    {
        auto lock = co_await locks_.acquire(prefix);
        std::string_view rawVal;
        bool rawFound = false;
        std::optional<std::string> storedOwned;
        if (!lsm_.tryGetView(key, rawVal, rawFound)) {
            storedOwned = co_await lsm_.get(key);
            if (storedOwned) {
                rawVal = *storedOwned;
                rawFound = true;
            }
        }
        std::optional<ValueView> prev = rawFound ? decodeValue(rawVal) : std::nullopt;

        bool ok = true;
        switch (condition.kind) {
            case Condition::Kind::None:
                break;
            case Condition::Kind::IfAbsent:
                ok = !prev.has_value();
                break;
            case Condition::Kind::IfRev:
                ok = prev.has_value() && prev->rev == condition.rev;
                break;
            case Condition::Kind::IfDocMatch:
                ok = prev && prev->format == ValueFormat::JsonDoc && condition.match &&
                     storedDocumentMatches(*condition.match, prev->payload);
                break;
        }
        if (!ok) {
            ++stats_.conditionFailures;
            result.status = Status::ConditionFailed;
            result.existed = prev.has_value();
            result.rev = prev ? prev->rev : 0;
            co_return result;
        }
        result.existed = prev.has_value();
        if (!prev) {
            co_return result;  // nothing there: nothing to write
        }
        result.rev = prev->rev;
        index::IndexWriteBatch batch;
        batch.remove(std::move(key));
        co_await lsm_.writeBatch(std::move(batch));
        ++stats_.removes;
    }
    co_await syncIfConfigured();
    co_return result;
}

seastar::future<RangePage> DocStore::range(std::string_view ns, std::string_view partition, std::string_view table,
                                           std::string_view sortKeyPrefix, std::optional<std::string> after,
                                           uint64_t limitItems, uint64_t limitBytes) {
    if (!open_ || checkAddr(ItemAddr{ns, partition, table, sortKeyPrefix}, true)) {
        return seastar::make_ready_future<RangePage>();
    }
    static thread_local std::string tlPrefix;
    static thread_local std::string tlTp;
    static thread_local std::string tlStart;
    static thread_local std::string tlEnd;
    static thread_local std::string tlResume;
    buildPartitionPrefixInto(tlPrefix, ns, partition);
    buildTablePrefixInto(tlTp, tlPrefix, table);
    tlStart.assign(tlTp);
    tlStart.append(sortKeyPrefix);
    buildPrefixEndInto(tlEnd, tlStart);
    if (after) {
        tlResume.assign(tlTp);
        tlResume.append(*after);
        tlResume.push_back('\0');
        if (tlResume > tlStart) {
            tlStart.swap(tlResume);
        }
    }
    RangePage page;
    uint64_t bytes = 0;
    const size_t tpLen = tlTp.size();
    const bool done = lsm_.tryScanRangeSync(tlStart, tlEnd, [&](std::string_view key, std::string_view value) {
        auto view = decodeValue(value);
        if (!view) {
            return true;
        }
        RangeItem item;
        item.sortKey.assign(key.substr(tpLen));
        item.format = view->format;
        item.rev = view->rev;
        item.payload.assign(view->payload);
        bytes += item.sortKey.size() + item.payload.size();
        page.items.push_back(std::move(item));
        if ((limitItems && page.items.size() >= limitItems) || (limitBytes && bytes >= limitBytes)) {
            page.more = true;
            return false;
        }
        return true;
    });
    if (done) {
        ++stats_.rangeReads;
        if (seastar::need_preempt()) [[unlikely]] {
            return seastar::maybe_yield().then([p = std::move(page)]() mutable { return std::move(p); });
        }
        return seastar::make_ready_future<RangePage>(std::move(page));
    }
    return rangeSlow(ns, partition, table, sortKeyPrefix, std::move(after), limitItems, limitBytes);
}

seastar::future<RangePage> DocStore::rangeSlow(std::string_view ns, std::string_view partition, std::string_view table,
                                               std::string_view sortKeyPrefix, std::optional<std::string> after,
                                               uint64_t limitItems, uint64_t limitBytes) {
    RangePage page;
    ++stats_.rangeReads;
    const auto tp = tablePrefix(partitionPrefix(ns, partition), table);
    std::string start;
    start.reserve(tp.size() + sortKeyPrefix.size());
    start.append(tp);
    start.append(sortKeyPrefix);
    const std::string end = prefixEnd(start);
    if (after) {
        std::string resume;
        resume.reserve(tp.size() + after->size() + 1);
        resume.append(tp);
        resume.append(*after);
        resume.push_back('\0');
        if (resume > start) {
            start = std::move(resume);
        }
    }
    uint64_t bytes = 0;
    co_await lsm_.scanRange(start, end, [&](std::string_view key, std::string_view value) {
        auto view = decodeValue(value);
        if (!view) {
            return true;
        }
        RangeItem item;
        item.sortKey.assign(key.substr(tp.size()));
        item.format = view->format;
        item.rev = view->rev;
        item.payload.assign(view->payload);
        bytes += item.sortKey.size() + item.payload.size();
        page.items.push_back(std::move(item));
        if ((limitItems && page.items.size() >= limitItems) || (limitBytes && bytes >= limitBytes)) {
            page.more = true;
            return false;
        }
        return true;
    });
    co_return page;
}

seastar::future<uint64_t> DocStore::removeRange(std::string_view ns, std::string_view partition,
                                                std::string_view table) {
    if (!open_ || checkAddr(ItemAddr{ns, partition, table, {}}, true)) {
        co_return 0;
    }
    const auto prefix = partitionPrefix(ns, partition);
    const auto tp = tablePrefix(prefix, table);
    const std::string end = prefixEnd(tp);
    uint64_t removed = 0;
    {
        auto lock = co_await locks_.acquire(prefix);
        static constexpr size_t kBatch = 1000;
        while (true) {
            std::vector<std::string> keys;
            co_await lsm_.scanRange(tp, end, [&](std::string_view key, std::string_view) {
                keys.emplace_back(key);
                return keys.size() < kBatch;
            });
            if (keys.empty()) {
                break;
            }
            index::IndexWriteBatch batch;
            batch.reserve(keys.size());
            for (auto& key : keys) {
                batch.remove(std::move(key));
            }
            removed += batch.count();
            const size_t batchCount = batch.count();
            co_await lsm_.writeBatch(std::move(batch));
            if (batchCount < kBatch) {
                break;
            }
            if (seastar::need_preempt()) {
                co_await seastar::coroutine::maybe_yield();
            }
        }
        stats_.removes += removed;
    }
    if (removed > 0) {
        co_await syncIfConfigured();
    }
    co_return removed;
}

// ============================================================================
// Collections
// ============================================================================

// A skip scan. A collection's documents are one contiguous key range, so its
// first key says it exists and the scan then jumps past the rest. Keys sort by
// virtual shard, then namespace: on a key of another namespace the scan jumps
// to where `ns` would be next, so a server full of other namespaces' documents
// costs at most one seek per virtual shard.
seastar::future<CollectionList> DocStore::listCollections(std::string_view ns) {
    CollectionList out;
    if (!open_) {
        out.status = Status::Unavailable;
        co_return out;
    }
    const auto u16be = [](uint16_t v) {
        std::string s;
        s.push_back(static_cast<char>(v >> 8));
        s.push_back(static_cast<char>(v & 0xFF));
        return s;
    };
    // vshard | ns \0
    const auto nsStart = [&](uint16_t vshard) {
        std::string s = u16be(vshard);
        s.append(ns);
        s.push_back('\0');
        return s;
    };
    const std::string end = u16be(kVShardCount);  // before the catalogue
    std::string start = nsStart(0);
    while (start < end) {
        std::string key;
        bool found = false;
        co_await lsm_.scanRange(start, end, [&](std::string_view k, std::string_view) {
            key.assign(k);
            found = true;
            return false;
        });
        if (!found) {
            break;
        }
        const std::string_view view(key);
        const auto vshard = vshardOfKey(view);
        const size_t nsEnd = view.find('\0', 2);
        if (!vshard || nsEnd == std::string_view::npos) {
            // Not a key of this layout: step over it.
            start = key;
            start.push_back('\0');
        } else if (const int order = view.substr(2, nsEnd - 2).compare(ns); order < 0) {
            start = nsStart(*vshard);
        } else if (order > 0) {
            start = nsStart(static_cast<uint16_t>(*vshard + 1));
        } else {
            const size_t nameEnd = view.find('\0', nsEnd + 1);
            if (nameEnd == std::string_view::npos) {
                start = key;
                start.push_back('\0');
            } else {
                const std::string_view name = view.substr(nsEnd + 1, nameEnd - nsEnd - 1);
                // Documents are the items of the unnamed table, which sorts
                // before every other key of the partition.
                const auto rest = view.substr(nameEnd + 1);
                if (rest.size() >= 2 && rest[0] == kKindItem && rest[1] == '\0') {
                    out.names.emplace_back(name);
                }
                start = prefixEnd(view.substr(0, nameEnd + 1));
            }
        }
        co_await seastar::coroutine::maybe_yield();
    }
    co_return out;
}

// ============================================================================
// Documents
// ============================================================================

// Decides whether one stored document matches, parsing it only if it must.
//
// Three routes, cheapest first, all giving the same answer:
//   1. an empty query matches everything — the bytes are never looked at;
//   2. the byte prefilter rules the document out, or the raw route decides the
//      conditions straight from the canonical text;
//   3. the document is parsed and the DOM matcher decides.
// `doc` is filled (and `parsed` set) when route 3 ran or the caller needs the
// parsed document of a match.
static bool evaluateDocument(const Matcher& matcher, std::string_view payload, bool needParsed, Json& doc, bool& parsed,
                             uint64_t& prefiltered) {
    bool matched = false;
    if (matcher.empty()) {
        matched = true;
    } else if (!matcher.mayMatchRaw(payload)) {
        ++prefiltered;
        return false;
    } else if (auto decided = matcher.matchesRaw(payload)) {
        matched = *decided;
    } else {
        if (!parsed && parseJson(payload, doc)) {
            return false;  // unreadable stored document: never a match
        }
        parsed = true;
        matched = matcher.matches(doc);
    }
    if (matched && needParsed && !parsed) {
        if (parseJson(payload, doc)) {
            return false;
        }
        parsed = true;
    }
    return matched;
}

void DocStore::emitFound(FindOutcome& out, const FindSink& sink, std::string_view id, uint64_t rev,
                         std::string_view payload, Json& doc, bool parsed) {
    ++out.matched;
    if (sink.concat) {
        // The query path: the stored bytes go straight into the response.
        appendDoc(*sink.concat, *sink.concatCount, payload);
        return;
    }
    FoundDoc found;
    found.id.assign(id);
    found.rev = rev;
    found.json.assign(payload);
    if (sink.keepParsed && parsed) {
        found.doc = std::move(doc);
    }
    out.docs.push_back(std::move(found));
}

seastar::future<DocStore::FindOutcome> DocStore::findDocuments(const std::string& prefix, const Matcher& matcher,
                                                               const std::optional<std::string>& after,
                                                               FindBudget budget, FindSink sink, bool allowIndex) {
    // A pinned id is one point read, whatever else the query says.
    if (const auto& pinned = matcher.pinnedId()) {
        FindOutcome out;
        out.explain.route = "id";
        const std::string& id = *pinned;
        if (id.empty() || id.size() > kMaxSortKeyBytes || (after && id <= *after)) {
            co_return out;  // no document can have this id / it is before the cursor
        }
        auto stored = co_await lsm_.get(itemKey(prefix, {}, id));
        if (!stored) {
            co_return out;
        }
        auto view = decodeValue(*stored);
        if (!view || view->format != ValueFormat::JsonDoc) {
            co_return out;
        }
        out.explain.examined = 1;
        out.explain.examinedBytes = view->payload.size();
        ++stats_.docsExamined;
        Json doc;
        bool parsed = false;
        uint64_t prefiltered = 0;
        if (evaluateDocument(matcher, view->payload, sink.keepParsed, doc, parsed, prefiltered)) {
            emitFound(out, sink, id, view->rev, view->payload, doc, parsed);
            out.explain.returned = 1;
            ++stats_.docsReturned;
        }
        co_return out;
    }

    auto state = findCollection(prefix);
    if (allowIndex && state) {
        auto viaIndex = co_await findByIndex(prefix, matcher, after, budget, sink, state);
        if (viaIndex) {
            co_return std::move(*viaIndex);
        }
    }
    co_return co_await findByScan(prefix, matcher, after, budget, sink, state.get());
}

seastar::future<DocStore::FindOutcome> DocStore::findByScan(const std::string& prefix, const Matcher& matcher,
                                                            const std::optional<std::string>& after, FindBudget budget,
                                                            FindSink sink, CollectionState* state) {
    FindOutcome out;
    out.explain.route = "scan";
    const auto tp = tablePrefix(prefix, {});
    const std::string end = prefixEnd(tp);
    std::string start = tp;
    if (after) {
        start.append(*after);
        start.push_back('\0');
    }

    // Per-condition selectivity is sampled, and only for collections already
    // known to be large: a sampled document has every condition evaluated on
    // its own (not just until the first that fails), so sampling keeps that
    // overhead to one document in kStatsStride.
    static constexpr uint64_t kStatsStride = 8;
    const bool sample = state != nullptr && timestar::config().docstore.index_mode != "off" && !matcher.empty();
    const size_t conditionCount = matcher.conditions().size();
    std::vector<uint64_t> sampledMatches(sample ? conditionCount : 0, 0);
    uint64_t sampled = 0;

    uint64_t returnedBytes = 0;
    uint64_t skipped = 0;
    if (sink.concat) {
        if (matcher.empty() && state && state->approxBytes > 0) {
            const uint64_t estimate = std::min<uint64_t>(state->approxBytes + state->approxDocs, budget.returnBytes);
            if (estimate > sink.concat->capacity()) {
                sink.concat->reserve(static_cast<size_t>(estimate));
            }
        } else if (sink.concat->capacity() < 4096) {
            sink.concat->reserve(4096);
        }
    }
    co_await lsm_.scanRange(start, end, [&](std::string_view key, std::string_view value) {
        auto view = decodeValue(value);
        if (!view || view->format != ValueFormat::JsonDoc) {
            return true;
        }
        const std::string_view id = key.substr(tp.size());
        ++out.explain.examined;
        out.explain.examinedBytes += view->payload.size();

        Json doc;
        bool parsed = false;
        bool matched = false;
        if (sample && (out.explain.examined % kStatsStride == 0)) {
            ++sampled;
            bool allMatched = true;
            for (size_t i = 0; i < conditionCount; ++i) {
                auto decided = matcher.conditionMatchesRaw(i, view->payload);
                if (!decided) {
                    if (!parsed && parseJson(view->payload, doc)) {
                        allMatched = false;
                        break;
                    }
                    parsed = true;
                    decided = matcher.conditionMatches(i, doc);
                }
                if (*decided) {
                    ++sampledMatches[i];
                } else {
                    allMatched = false;
                }
            }
            if (allMatched && sink.keepParsed && !parsed) {
                if (parseJson(view->payload, doc)) {
                    allMatched = false;
                } else {
                    parsed = true;
                }
            }
            matched = allMatched;
        } else {
            matched = evaluateDocument(matcher, view->payload, sink.keepParsed, doc, parsed, skipped);
        }
        if (matched) {
            returnedBytes += view->payload.size();
            emitFound(out, sink, id, view->rev, view->payload, doc, parsed);
        }

        if ((budget.limit && out.matched >= budget.limit) || returnedBytes >= budget.returnBytes ||
            out.explain.examinedBytes >= budget.scanBytes) {
            out.more = true;
            out.nextAfter.assign(id);  // resume after the last document examined
            return false;
        }
        return true;
    });
    out.explain.returned = out.matched;
    stats_.docsExamined += out.explain.examined;
    stats_.docsReturned += out.matched;
    stats_.docsSkippedByNeedle += skipped;

    // Scale the sample back up to the whole page.
    std::vector<uint64_t> perCondition;
    if (sample && sampled > 0) {
        perCondition.resize(sampledMatches.size());
        for (size_t i = 0; i < sampledMatches.size(); ++i) {
            perCondition[i] = sampledMatches[i] * out.explain.examined / sampled;
        }
    }
    const auto decoded = decodeItemKey(tp);
    if (decoded) {
        recordScan(prefix, decoded->ns, decoded->partition, matcher, out.explain.examined, out.explain.examinedBytes,
                   perCondition, !out.more, !after.has_value());
    }
    co_return out;
}

QueryPage DocStore::finishPinnedQuery(const Matcher& matcher, std::optional<std::string> stored) {
    QueryPage page;
    page.explain.route = "id";
    if (!stored) {
        return page;
    }
    auto view = decodeValue(*stored);
    if (!view || view->format != ValueFormat::JsonDoc) {
        return page;
    }
    page.explain.examined = 1;
    page.explain.examinedBytes = view->payload.size();
    ++stats_.docsExamined;
    Json doc;
    bool parsed = false;
    uint64_t prefiltered = 0;
    if (evaluateDocument(matcher, view->payload, false, doc, parsed, prefiltered)) {
        // Reuse the stored string in place instead of allocating a fresh output buffer.
        stored->erase(0, static_cast<size_t>(view->payload.data() - stored->data()));
        page.documents = std::move(*stored);
        page.count = 1;
        page.explain.returned = 1;
        ++stats_.docsReturned;
    }
    return page;
}

seastar::future<QueryPage> DocStore::queryPinnedSlow(const Matcher& matcher,
                                                     seastar::future<std::optional<std::string>> fut) {
    auto stored = co_await std::move(fut);
    co_return finishPinnedQuery(matcher, std::move(stored));
}

seastar::future<QueryPage> DocStore::queryDocuments(std::string_view ns, std::string_view collection,
                                                    const Matcher& matcher, const QueryOptions& options) {
    if (!open_) {
        QueryPage page;
        page.status = Status::Unavailable;
        return seastar::make_ready_future<QueryPage>(std::move(page));
    }
    if (auto err = checkAddr(ItemAddr{ns, collection, {}, {}}, false)) {
        QueryPage page;
        page.status = Status::BadRequest;
        page.error = std::move(*err);
        return seastar::make_ready_future<QueryPage>(std::move(page));
    }
    ++stats_.docQueries;
    // Fast path for pinned-id point reads: builds the physical key in a reused
    // buffer and avoids allocating two coroutine frames when lsm_.get hits RAM.
    if (const auto& pinned = matcher.pinnedId()) {
        const std::string& id = *pinned;
        if (id.empty() || id.size() > kMaxSortKeyBytes || (options.after && id <= *options.after)) {
            QueryPage page;
            page.explain.route = "id";
            return seastar::make_ready_future<QueryPage>(std::move(page));
        }
        static thread_local std::string tlKey;
        buildItemKeyInto(tlKey, ns, collection, {}, id);
        std::string_view rawVal;
        bool found = false;
        if (lsm_.tryGetView(tlKey, rawVal, found)) {
            QueryPage page;
            page.explain.route = "id";
            if (found) {
                if (auto view = decodeValue(rawVal); view && view->format == ValueFormat::JsonDoc) {
                    page.explain.examined = 1;
                    page.explain.examinedBytes = view->payload.size();
                    ++stats_.docsExamined;
                    Json doc;
                    bool parsed = false;
                    uint64_t prefiltered = 0;
                    if (evaluateDocument(matcher, view->payload, false, doc, parsed, prefiltered)) {
                        page.documents.assign(view->payload);
                        page.count = 1;
                        page.explain.returned = 1;
                        ++stats_.docsReturned;
                    }
                }
            }
            if (seastar::need_preempt()) [[unlikely]] {
                return seastar::maybe_yield().then([p = std::move(page)]() mutable { return std::move(p); });
            }
            return seastar::make_ready_future<QueryPage>(std::move(page));
        }
        return queryPinnedSlow(matcher, lsm_.get(tlKey));
    }

    // Zero-coroutine synchronous scan fast path when no index is eligible, the
    // collection is small/untracked (so preemption won't discard a long scan),
    // and all SSTable blocks hit BlockCache.
    static thread_local std::string tlPrefix;
    static thread_local std::string tlTp;
    static thread_local std::string tlStart;
    static thread_local std::string tlEnd;
    buildPartitionPrefixInto(tlPrefix, ns, collection);
    auto state = findCollection(tlPrefix);
    const bool mayUseIndex = options.allowIndex && state && !state->indexes.empty();
    const bool knownLarge = state && state->approxDocs > 256 && (options.limit == 0 || options.limit > 256);
    if (!mayUseIndex && !knownLarge) {
        buildTablePrefixInto(tlTp, tlPrefix, {});
        buildPrefixEndInto(tlEnd, tlTp);
        tlStart.assign(tlTp);
        if (options.after) {
            tlStart.append(*options.after);
            tlStart.push_back('\0');
        }
        const size_t tpLen = tlTp.size();
        const auto& cfg = timestar::config().docstore;
        const bool sample = state != nullptr && cfg.index_mode != "off" && !matcher.empty();
        const size_t conditionCount = matcher.conditions().size();
        static constexpr uint64_t kStatsStride = 8;
        std::array<uint64_t, 8> inlineSampled{};
        std::vector<uint64_t> overflowSampled;
        uint64_t* sampledMatches = inlineSampled.data();
        if (sample && conditionCount > inlineSampled.size()) {
            overflowSampled.assign(conditionCount, 0);
            sampledMatches = overflowSampled.data();
        }
        uint64_t sampled = 0;

        QueryPage page;
        page.explain.route = "scan";
        if (matcher.empty()) {
            if (state && state->approxBytes > 0) {
                page.documents.reserve(
                    static_cast<size_t>(std::min<uint64_t>(state->approxBytes + state->approxDocs, options.pageBytes)));
            } else {
                page.documents.reserve(2048);
            }
        }
        uint64_t returnedBytes = 0;
        uint64_t skipped = 0;
        const bool done = lsm_.tryScanRangeSync(tlStart, tlEnd, [&](std::string_view key, std::string_view value) {
            auto view = decodeValue(value);
            if (!view || view->format != ValueFormat::JsonDoc) {
                return true;
            }
            const std::string_view id = key.substr(tpLen);
            ++page.explain.examined;
            page.explain.examinedBytes += view->payload.size();

            Json doc;
            bool parsed = false;
            bool matched = false;
            if (sample && (page.explain.examined % kStatsStride == 0)) {
                ++sampled;
                bool allMatched = true;
                for (size_t i = 0; i < conditionCount; ++i) {
                    auto decided = matcher.conditionMatchesRaw(i, view->payload);
                    if (!decided) {
                        if (!parsed && parseJson(view->payload, doc)) {
                            allMatched = false;
                            break;
                        }
                        parsed = true;
                        decided = matcher.conditionMatches(i, doc);
                    }
                    if (*decided) {
                        ++sampledMatches[i];
                    } else {
                        allMatched = false;
                    }
                }
                matched = allMatched;
            } else {
                matched = evaluateDocument(matcher, view->payload, false, doc, parsed, skipped);
            }
            if (matched) {
                returnedBytes += view->payload.size();
                appendDoc(page.documents, page.count, view->payload);
            }
            if ((options.limit && page.count >= options.limit) || returnedBytes >= options.pageBytes ||
                page.explain.examinedBytes >= options.scanBytes) {
                page.more = true;
                page.nextAfter.assign(id);
                return false;
            }
            return true;
        });
        if (done) {
            page.explain.returned = page.count;
            stats_.docsExamined += page.explain.examined;
            stats_.docsReturned += page.count;
            stats_.docsSkippedByNeedle += skipped;
            if (state != nullptr ||
                (!options.after.has_value() && page.explain.examinedBytes >= cfg.index_min_collection_bytes &&
                 cfg.index_mode != "off")) {
                std::vector<uint64_t> perCondition;
                if (sample && sampled > 0) {
                    perCondition.resize(conditionCount);
                    for (size_t i = 0; i < conditionCount; ++i) {
                        perCondition[i] = sampledMatches[i] * page.explain.examined / sampled;
                    }
                }
                recordScan(tlPrefix, ns, collection, matcher, page.explain.examined, page.explain.examinedBytes,
                           perCondition, !page.more, !options.after.has_value());
            }
            if (seastar::need_preempt()) [[unlikely]] {
                return seastar::maybe_yield().then([p = std::move(page)]() mutable { return std::move(p); });
            }
            return seastar::make_ready_future<QueryPage>(std::move(page));
        }
    }
    return queryDocumentsSlow(ns, collection, matcher, options);
}

seastar::future<QueryPage> DocStore::queryDocumentsSlow(std::string_view ns, std::string_view collection,
                                                        const Matcher& matcher, const QueryOptions& options) {
    QueryPage page;
    const auto prefix = partitionPrefix(ns, collection);
    FindBudget budget;
    budget.limit = options.limit;
    budget.returnBytes = options.pageBytes;
    budget.scanBytes = options.scanBytes;
    FindSink sink;
    sink.concat = &page.documents;
    sink.concatCount = &page.count;
    auto found = co_await findDocuments(prefix, matcher, options.after, budget, sink, options.allowIndex);
    page.more = found.more;
    page.nextAfter = std::move(found.nextAfter);
    page.explain = std::move(found.explain);
    co_return page;
}

seastar::future<DocWriteResult> DocStore::finishDocWriteSlow(PartitionLocks::Holder lock, DocWriteResult result,
                                                             seastar::future<> wbFut) {
    {
        auto held = std::move(lock);
        co_await std::move(wbFut);
    }
    if (result.written > 0) {
        co_await syncIfConfigured();
    }
    co_return result;
}

seastar::future<DocWriteResult> DocStore::insertDocuments(std::string_view ns, std::string_view collection,
                                                          std::string_view body) {
    auto failReady = [](Status status, std::string message) {
        DocWriteResult r;
        r.status = status;
        r.error = std::move(message);
        return seastar::make_ready_future<DocWriteResult>(std::move(r));
    };
    if (!open_) {
        return failReady(Status::Unavailable, "The document store is not open");
    }
    if (auto err = checkAddr(ItemAddr{ns, collection, {}, {}}, false)) {
        return failReady(Status::BadRequest, std::move(*err));
    }

    // Zero-coroutine fast path for canonical (or single-pass canonicalised)
    // single-document insert when the partition is uncontended and LSM lookup
    // hits cache/memtable. For multi-doc bodies, pass the already-split spans
    // into insertDocumentsSlow so the body is never scanned twice.
    static thread_local std::vector<std::string_view> tlSpans;
    static thread_local std::string tlCanonArena;
    static thread_local std::vector<std::pair<uint32_t, uint32_t>> tlCanonSpans;
    tlSpans.clear();
    bool bodySplit = splitCanonicalInsertBody(body, tlSpans);
    bool usedCanonArena = false;
    if (!bodySplit) {
        if (splitAndCanonicalizeInsertBody(body, tlCanonArena, tlCanonSpans)) {
            bodySplit = true;
            usedCanonArena = true;
            tlSpans.reserve(tlCanonSpans.size());
            for (const auto& [off, len] : tlCanonSpans) {
                tlSpans.emplace_back(tlCanonArena.data() + off, len);
            }
        }
    }
    if (bodySplit && tlSpans.size() == 1) {
        static const std::vector<std::string> kIdPath = {"\"id\""};
        const std::string_view span = tlSpans[0];
        const raw::Value idValue = raw::lookup(span, kIdPath);
        static thread_local std::string tlIdScratch;
        std::string_view idView;
        std::string mintedIdStr;
        std::string ownedText;
        bool mintedId = false;
        bool usable = false;
        if (idValue.kind == raw::Kind::String && !idValue.text.empty()) {
            if (auto bytes = raw::stringBytes(idValue, tlIdScratch)) {
                idView = *bytes;
                usable = true;
            }
        } else if (idValue.kind == raw::Kind::Missing) {
            mintedIdStr = newUuid();
            mintedId = true;
            idView = mintedIdStr;
            ownedText.reserve(span.size() + 48);
            ownedText.assign(span.substr(0, span.size() - 1));
            if (span.size() > 2) {
                ownedText.push_back(',');
            }
            ownedText.append("\"id\":\"");
            ownedText.append(mintedIdStr);
            ownedText.append("\"}");
            usable = true;
        }
        if (usable) {
            const std::string_view json = ownedText.empty() ? span : std::string_view(ownedText);
            if (idView.size() > kMaxSortKeyBytes) {
                return failReady(Status::BadRequest, "A document id is at most 1024 bytes");
            }
            if (json.size() > timestar::config().docstore.max_item_bytes) {
                return failReady(Status::TooLarge, "A document exceeds docstore.max_item_bytes");
            }
            static thread_local std::string tlPrefix;
            static thread_local std::string tlKey;
            buildPartitionPrefixInto(tlPrefix, ns, collection);
            if (!locks_.isLocked(tlPrefix)) {
                buildItemKeyInto(tlKey, ns, collection, {}, idView);
                std::string_view rawVal;
                bool rawFound = false;
                const bool cacheHit = mintedId || lsm_.tryGetView(tlKey, rawVal, rawFound);
                if (cacheHit) {
                    ++stats_.docInserts;
                    DocWriteResult result;
                    result.count = 1;
                    if (!ownedText.empty()) {
                        result.documents = std::move(ownedText);
                    } else {
                        result.documents.assign(span);
                    }
                    const std::string_view finalJson(result.documents);
                    std::optional<ValueView> prev = rawFound ? decodeValue(rawVal) : std::nullopt;
                    const bool prevIsJson = prev && prev->format == ValueFormat::JsonDoc;
                    if (prevIsJson && prev->payload == finalJson) {
                        return seastar::make_ready_future<DocWriteResult>(std::move(result));
                    }
                    const uint64_t rev = prev ? prev->rev + 1 : 1;
                    auto state = findCollection(tlPrefix);
                    const bool indexed = state && state->hasMaintainedIndexes();
                    const bool watched = feed_.watched(tlPrefix);
                    index::IndexWriteBatch batch;
                    batch.reserve(indexed ? 1 + state->indexes.size() * 2 : 1);
                    if (indexed) {
                        maintainIndexes(*state, tlPrefix, idView,
                                        prevIsJson ? std::optional<std::string_view>(prev->payload) : std::nullopt,
                                        finalJson, batch);
                    }
                    batch.put(std::string(tlKey), encodeValue(ValueFormat::JsonDoc, rev, finalJson));
                    result.written = 1;
                    if (state && !prev) {
                        ++state->approxDocs;
                    }
                    auto wbFut = lsm_.writeBatch(std::move(batch));
                    if (watched) {
                        std::vector<ChangeEvent> events;
                        events.reserve(1);
                        ChangeEvent ev;
                        ev.op = prev ? ChangeOp::Update : ChangeOp::Insert;
                        ev.id.assign(idView);
                        ev.document.assign(finalJson);
                        if (prev) {
                            ev.previous.assign(prev->payload);
                        }
                        events.push_back(std::move(ev));
                        publish(tlPrefix, events);
                    }
                    if (wbFut.available() && !wbFut.failed() && !syncAlways_) {
                        if (seastar::need_preempt()) [[unlikely]] {
                            return seastar::maybe_yield().then(
                                [r = std::move(result)]() mutable { return std::move(r); });
                        }
                        return seastar::make_ready_future<DocWriteResult>(std::move(result));
                    }
                    PartitionLocks::Holder lock;
                    if (!wbFut.available()) {
                        if (auto acquired = locks_.tryAcquire(tlPrefix)) {
                            lock = std::move(*acquired);
                        }
                    }
                    return finishDocWriteSlow(std::move(lock), std::move(result), std::move(wbFut));
                }
            }
        }
    }
    if (bodySplit) {
        if (usedCanonArena) {
            std::string arena = std::move(tlCanonArena);
            tlCanonArena.clear();
            auto arenaSpans = std::move(tlCanonSpans);
            tlCanonSpans.clear();
            return insertDocumentsSlow(ns, collection, body, true, {}, std::move(arena), std::move(arenaSpans));
        }
        return insertDocumentsSlow(ns, collection, body, true, tlSpans);
    }
    return insertDocumentsSlow(ns, collection, body, true);
}

seastar::future<DocWriteResult> DocStore::insertDocumentsSlow(
    std::string_view ns, std::string_view collection, std::string_view body, bool preSplit,
    std::vector<std::string_view> preSpans, std::string preArena,
    std::vector<std::pair<uint32_t, uint32_t>> preArenaSpans) {
    DocWriteResult result;
    auto fail = [&](Status status, std::string message) {
        result.status = status;
        result.error = std::move(message);
        result.documents.clear();
        result.count = 0;
        return result;
    };
    // Each document as it will be stored: its id and its canonical text. The
    // text is a view into the request body (or preArena) when the fast route
    // applies, and owned otherwise (or when an id had to be added).
    struct Pending {
        std::string id;
        std::string_view span;
        std::string owned;
        bool mintedId = false;
        std::string_view text() const { return owned.empty() ? span : std::string_view(owned); }
    };
    std::vector<Pending> pending;
    const auto maxItem = timestar::config().docstore.max_item_bytes;

    // Fast route: a body that is already canonical (or streaming-canonicalised
    // into preArena) is checked in one pass and its documents are stored without
    // building a DOM. Anything the check is not sure of takes the general route
    // below, which is the definition of what an insert stores.
    std::vector<std::string_view> spans;
    bool fastRoute = false;
    if (preSplit) {
        if (!preArenaSpans.empty()) {
            spans.reserve(preArenaSpans.size());
            for (const auto& [off, len] : preArenaSpans) {
                spans.emplace_back(preArena.data() + off, len);
            }
            fastRoute = true;
        } else if (!preSpans.empty()) {
            spans = std::move(preSpans);
            fastRoute = true;
        }
    } else {
        fastRoute = splitCanonicalInsertBody(body, spans);
    }
    if (fastRoute) {
        static const std::vector<std::string> kIdPath = {"\"id\""};
        pending.reserve(spans.size());
        std::string scratch;
        for (const std::string_view span : spans) {
            Pending p;
            const raw::Value idValue = raw::lookup(span, kIdPath);
            if (idValue.kind == raw::Kind::String && !idValue.text.empty()) {
                const auto bytes = raw::stringBytes(idValue, scratch);
                if (!bytes) {
                    fastRoute = false;
                    break;
                }
                p.id.assign(*bytes);
                p.span = span;
            } else if (idValue.kind == raw::Kind::Missing) {
                // No id: the general route appends one as the last member.
                p.id = newUuid();
                p.mintedId = true;
                p.owned.reserve(span.size() + 48);
                p.owned.assign(span.substr(0, span.size() - 1));
                if (span.size() > 2) {
                    p.owned.push_back(',');
                }
                p.owned.append("\"id\":\"");
                p.owned.append(p.id);
                p.owned.append("\"}");
            } else {
                // An id that is present but not a usable string is replaced in
                // place, which moves no other member: leave it to the DOM.
                fastRoute = false;
                break;
            }
            pending.push_back(std::move(p));
            if (seastar::need_preempt()) {
                co_await seastar::coroutine::maybe_yield();
            }
        }
        if (!fastRoute) {
            pending.clear();
        }
    }

    if (!fastRoute) {
        Json root;
        if (auto err = parseJson(body, root)) {
            co_return fail(Status::BadRequest, "Invalid JSON: " + *err);
        }
        auto* rootObj = root.get_if<JsonObject>();
        if (!rootObj) {
            co_return fail(Status::BadRequest, "The request body must be an object");
        }
        std::vector<Json*> docs;
        if (auto it = rootObj->find(std::string_view("documents")); it != rootObj->end()) {
            auto* arr = it->second.get_if<JsonArray>();
            if (!arr) {
                co_return fail(Status::BadRequest, "documents must be an array");
            }
            docs.reserve(arr->size());
            for (auto& d : *arr) {
                docs.push_back(&d);
            }
        } else if (auto one = rootObj->find(std::string_view("document")); one != rootObj->end()) {
            docs.push_back(&one->second);
        } else {
            co_return fail(Status::BadRequest, "document is required");
        }
        pending.reserve(docs.size());
        for (Json* d : docs) {
            auto* obj = d->get_if<JsonObject>();
            if (!obj) {
                co_return fail(Status::BadRequest, "document must be an object");
            }
            Pending p;
            auto idIt = obj->find(std::string_view("id"));
            const std::string* given = idIt == obj->end() ? nullptr : idIt->second.get_if<std::string>();
            if (given && !given->empty()) {
                p.id = *given;
            } else {
                p.id = newUuid();
                p.mintedId = true;
                (*obj)["id"] = p.id;
            }
            p.owned = writeJson(*d);
            pending.push_back(std::move(p));
            if (seastar::need_preempt()) {
                co_await seastar::coroutine::maybe_yield();
            }
        }
    }

    // Keep the LAST copy of a repeated id (the order of the survivors is the
    // order of their last occurrence, as it was when iot-core wrote batches in
    // sequence), and echo every input document back.
    size_t totalOutBytes = 0;
    for (const Pending& p : pending) {
        if (p.id.size() > kMaxSortKeyBytes) {
            co_return fail(Status::BadRequest, "A document id is at most 1024 bytes");
        }
        if (p.text().size() > maxItem) {
            co_return fail(Status::TooLarge, "A document exceeds docstore.max_item_bytes");
        }
        totalOutBytes += p.text().size() + 1;
    }
    result.documents.reserve(totalOutBytes);
    const bool multi = pending.size() > 1;
    tsl::robin_map<std::string_view, size_t> lastIndex;
    if (multi) {
        lastIndex.reserve(pending.size());
    }
    for (size_t i = 0; i < pending.size(); ++i) {
        const Pending& p = pending[i];
        appendDoc(result.documents, result.count, p.text());
        if (multi) {
            lastIndex[std::string_view(p.id)] = i;
        }
    }

    ++stats_.docInserts;
    const auto prefix = partitionPrefix(ns, collection);
    {
        auto lock = co_await locks_.acquire(prefix);
        auto state = findCollection(prefix);
        const bool indexed = state && state->hasMaintainedIndexes();
        const bool watched = feed_.watched(prefix);
        index::IndexWriteBatch batch;
        batch.reserve(multi ? lastIndex.size() : pending.size());
        std::vector<ChangeEvent> events;
        if (watched) {
            events.reserve(multi ? lastIndex.size() : pending.size());
        }
        int64_t docDelta = 0;
        for (size_t i = 0; i < pending.size(); ++i) {
            auto& p = pending[i];
            if (multi && lastIndex[std::string_view(p.id)] != i) {
                continue;  // superseded by a later copy in the same request
            }
            auto key = itemKey(prefix, {}, p.id);
            const std::string_view json = p.text();
            std::string_view rawVal;
            bool rawFound = false;
            std::optional<std::string> stored;
            if (!p.mintedId) {
                if (!lsm_.tryGetView(key, rawVal, rawFound)) {
                    stored = co_await lsm_.get(key);
                    if (stored) {
                        rawVal = *stored;
                        rawFound = true;
                    }
                }
            }
            std::optional<ValueView> prev = rawFound ? decodeValue(rawVal) : std::nullopt;
            const bool prevIsJson = prev && prev->format == ValueFormat::JsonDoc;
            if (prevIsJson && prev->payload == json) {
                continue;  // unchanged: nothing to write, nothing to announce
            }
            const uint64_t rev = prev ? prev->rev + 1 : 1;
            if (indexed) {
                maintainIndexes(*state, prefix, p.id,
                                prevIsJson ? std::optional<std::string_view>(prev->payload) : std::nullopt, json,
                                batch);
            }
            if (watched) {
                ChangeEvent ev;
                ev.op = prev ? ChangeOp::Update : ChangeOp::Insert;
                ev.id = p.id;
                ev.document.assign(json);
                if (prev) {
                    ev.previous.assign(prev->payload);
                }
                events.push_back(std::move(ev));
            }
            if (!prev) {
                ++docDelta;
            }
            batch.put(std::move(key), encodeValue(ValueFormat::JsonDoc, rev, json));
            ++result.written;
            if (seastar::need_preempt()) {
                co_await seastar::coroutine::maybe_yield();
            }
        }
        if (!batch.empty()) {
            co_await lsm_.writeBatch(std::move(batch));
        }
        if (state && docDelta > 0) {
            state->approxDocs += static_cast<uint64_t>(docDelta);
        }
        publish(prefix, events);
    }
    if (result.written > 0) {
        co_await syncIfConfigured();
    }
    co_return result;
}

seastar::future<DocWriteResult> DocStore::updateDocuments(std::string_view ns, std::string_view collection,
                                                          const Matcher& matcher, const Updater& updater) {
    auto failReady = [](Status status, std::string message) {
        DocWriteResult r;
        r.status = status;
        r.error = std::move(message);
        return seastar::make_ready_future<DocWriteResult>(std::move(r));
    };
    if (!open_) {
        return failReady(Status::Unavailable, "The document store is not open");
    }
    if (auto err = checkAddr(ItemAddr{ns, collection, {}, {}}, false)) {
        return failReady(Status::BadRequest, std::move(*err));
    }

    // Zero-coroutine fast path for pinned-id text-capable updates when the
    // partition is uncontended and the document hits MemTable/BlockCache.
    if (const auto& pinned = matcher.pinnedId(); pinned && updater.textCapable()) {
        const std::string& id = *pinned;
        if (id.empty() || id.size() > kMaxSortKeyBytes) {
            ++stats_.docUpdates;
            return seastar::make_ready_future<DocWriteResult>();
        }
        static thread_local std::string tlPrefix;
        static thread_local std::string tlKey;
        buildPartitionPrefixInto(tlPrefix, ns, collection);
        if (!locks_.isLocked(tlPrefix)) {
            buildItemKeyInto(tlKey, ns, collection, {}, id);
            std::string_view rawVal;
            bool rawFound = false;
            if (lsm_.tryGetView(tlKey, rawVal, rawFound)) {
                if (!rawFound) {
                    ++stats_.docUpdates;
                    return seastar::make_ready_future<DocWriteResult>();
                }
                auto view = decodeValue(rawVal);
                if (!view || view->format != ValueFormat::JsonDoc) {
                    ++stats_.docUpdates;
                    return seastar::make_ready_future<DocWriteResult>();
                }
                Json doc;
                bool parsed = false;
                uint64_t prefiltered = 0;
                if (!evaluateDocument(matcher, view->payload, false, doc, parsed, prefiltered)) {
                    ++stats_.docUpdates;
                    ++stats_.docsExamined;
                    return seastar::make_ready_future<DocWriteResult>();
                }
                const int64_t now = nowMs();
                DocWriteResult result;
                result.documents.reserve(view->payload.size() + 64);
                if (updater.applyToText(view->payload, now, result.documents)) {
                    ++stats_.docUpdates;
                    ++stats_.docsExamined;
                    ++stats_.docsReturned;
                    if (result.documents.size() > timestar::config().docstore.max_item_bytes) {
                        return failReady(Status::TooLarge, "An updated document exceeds docstore.max_item_bytes");
                    }
                    result.count = 1;
                    if (result.documents == view->payload) {
                        return seastar::make_ready_future<DocWriteResult>(std::move(result));
                    }
                    auto state = findCollection(tlPrefix);
                    const bool indexed = state && state->hasMaintainedIndexes();
                    const bool watched = feed_.watched(tlPrefix);
                    index::IndexWriteBatch batch;
                    batch.reserve(indexed ? 1 + state->indexes.size() * 2 : 1);
                    if (indexed) {
                        maintainIndexes(*state, tlPrefix, id, view->payload, std::string_view(result.documents), batch);
                    }
                    batch.put(std::string(tlKey), encodeValue(ValueFormat::JsonDoc, view->rev + 1, result.documents));
                    result.written = 1;
                    if (watched) {
                        std::vector<ChangeEvent> events;
                        events.reserve(1);
                        ChangeEvent ev;
                        ev.op = ChangeOp::Update;
                        ev.id = id;
                        ev.document = result.documents;
                        ev.previous.assign(view->payload);
                        events.push_back(std::move(ev));
                        publish(tlPrefix, events);
                    }
                    auto wbFut = lsm_.writeBatch(std::move(batch));
                    if (wbFut.available() && !wbFut.failed() && !syncAlways_) {
                        if (seastar::need_preempt()) [[unlikely]] {
                            return seastar::maybe_yield().then(
                                [r = std::move(result)]() mutable { return std::move(r); });
                        }
                        return seastar::make_ready_future<DocWriteResult>(std::move(result));
                    }
                    PartitionLocks::Holder lock;
                    if (!wbFut.available()) {
                        if (auto acquired = locks_.tryAcquire(tlPrefix)) {
                            lock = std::move(*acquired);
                        }
                    }
                    return finishDocWriteSlow(std::move(lock), std::move(result), std::move(wbFut));
                }
            }
        }
    }
    return updateDocumentsSlow(ns, collection, matcher, updater);
}

seastar::future<DocWriteResult> DocStore::updateDocumentsSlow(std::string_view ns, std::string_view collection,
                                                              const Matcher& matcher, const Updater& updater) {
    DocWriteResult result;
    auto fail = [&](Status status, std::string message) {
        result.status = status;
        result.error = std::move(message);
        result.documents.clear();
        result.count = 0;
        result.written = 0;
        return result;
    };
    ++stats_.docUpdates;
    const auto prefix = partitionPrefix(ns, collection);
    const auto maxItem = timestar::config().docstore.max_item_bytes;
    {
        auto lock = co_await locks_.acquire(prefix);
        const bool tryText = updater.textCapable();
        auto found = co_await findDocuments(prefix, matcher, std::nullopt, FindBudget{}, FindSink{!tryText}, true);
        auto state = findCollection(prefix);
        const bool indexed = state && state->hasMaintainedIndexes();
        const bool watched = feed_.watched(prefix);
        const int64_t now = nowMs();

        index::IndexWriteBatch batch;
        batch.reserve(found.docs.size());
        std::vector<ChangeEvent> events;
        if (watched) {
            events.reserve(found.docs.size());
        }
        size_t estOut = 0;
        for (const auto& d : found.docs) {
            estOut += d.json.size() + 32;
        }
        result.documents.reserve(estOut);
        for (auto& d : found.docs) {
            std::string json;
            if (!tryText || !updater.applyToText(d.json, now, json)) {
                json.clear();
                if (d.doc.holds<Json::null_t>() && parseJson(d.json, d.doc)) {
                    co_return fail(Status::BadRequest, "Stored document is not valid JSON");
                }
                if (auto applied = updater.apply(d.doc, now); !applied) {
                    co_return fail(Status::BadRequest, applied.error());
                }
                // The item key is the id: changing it would write a second
                // document and leave the first behind.
                const auto* obj = d.doc.get_if<JsonObject>();
                const std::string* idAfter = nullptr;
                if (obj) {
                    if (auto it = obj->find(std::string_view("id")); it != obj->end()) {
                        idAfter = it->second.get_if<std::string>();
                    }
                }
                if (!idAfter || *idAfter != d.id) {
                    co_return fail(Status::BadRequest, "A document's id cannot be changed");
                }
                json.reserve(d.json.size() + 64);
                appendJson(json, d.doc);
            }
            if (json.size() > maxItem) {
                co_return fail(Status::TooLarge, "An updated document exceeds docstore.max_item_bytes");
            }
            appendDoc(result.documents, result.count, json);
            if (json == d.json) {
                continue;  // unchanged: nothing to write, nothing to announce
            }
            if (indexed) {
                maintainIndexes(*state, prefix, d.id, std::string_view(d.json), std::string_view(json), batch);
            }
            batch.put(itemKey(prefix, {}, d.id), encodeValue(ValueFormat::JsonDoc, d.rev + 1, json));
            if (watched) {
                ChangeEvent ev;
                ev.op = ChangeOp::Update;
                ev.id = std::move(d.id);
                ev.document = std::move(json);
                ev.previous = std::move(d.json);
                events.push_back(std::move(ev));
            }
            ++result.written;
            if (seastar::need_preempt()) {
                co_await seastar::coroutine::maybe_yield();
            }
        }
        if (!batch.empty()) {
            co_await lsm_.writeBatch(std::move(batch));
        }
        publish(prefix, events);
    }
    if (result.written > 0) {
        co_await syncIfConfigured();
    }
    co_return result;
}

seastar::future<DocWriteResult> DocStore::deleteDocuments(std::string_view ns, std::string_view collection,
                                                          const Matcher& matcher) {
    DocWriteResult result;
    if (!open_) {
        result.status = Status::Unavailable;
        co_return result;
    }
    if (auto err = checkAddr(ItemAddr{ns, collection, {}, {}}, false)) {
        result.status = Status::BadRequest;
        result.error = std::move(*err);
        co_return result;
    }
    ++stats_.docDeletes;
    const auto prefix = partitionPrefix(ns, collection);
    {
        auto lock = co_await locks_.acquire(prefix);
        auto state = findCollection(prefix);
        const bool indexed = state && state->hasMaintainedIndexes();
        const bool watched = feed_.watched(prefix);
        auto found = co_await findDocuments(prefix, matcher, std::nullopt, FindBudget{}, FindSink{}, true);

        index::IndexWriteBatch batch;
        batch.reserve(found.docs.size());
        std::vector<ChangeEvent> events;
        if (watched) {
            events.reserve(found.docs.size());
        }
        size_t estOut = 0;
        for (const auto& d : found.docs) {
            estOut += d.json.size() + 1;
        }
        result.documents.reserve(estOut);
        for (auto& d : found.docs) {
            appendDoc(result.documents, result.count, d.json);
            if (indexed) {
                maintainIndexes(*state, prefix, d.id, std::string_view(d.json), std::nullopt, batch);
            }
            batch.remove(itemKey(prefix, {}, d.id));
            if (watched) {
                ChangeEvent ev;
                ev.op = ChangeOp::Delete;
                ev.id = std::move(d.id);
                ev.previous = std::move(d.json);
                events.push_back(std::move(ev));
            }
            ++result.written;
            if (seastar::need_preempt()) {
                co_await seastar::coroutine::maybe_yield();
            }
        }
        if (!batch.empty()) {
            co_await lsm_.writeBatch(std::move(batch));
        }
        if (state) {
            state->approxDocs = state->approxDocs > result.written ? state->approxDocs - result.written : 0;
        }
        publish(prefix, events);
    }
    if (result.written > 0) {
        co_await syncIfConfigured();
    }
    co_return result;
}

// ============================================================================
// Change feed
// ============================================================================

Status DocStore::subscribe(std::string_view ns, std::string_view collection, unsigned subscriberShard,
                           uint64_t subscriberId) {
    if (!open_) {
        return Status::Unavailable;
    }
    if (checkAddr(ItemAddr{ns, collection, {}, {}}, false)) {
        return Status::BadRequest;
    }
    if (feed_.totalSubscribers() >= timestar::config().docstore.max_subscribers_per_shard) {
        return Status::Unavailable;
    }
    feed_.add(partitionPrefix(ns, collection), ChangeFeedRegistry::Sink{subscriberId, subscriberShard});
    return Status::Ok;
}

void DocStore::unsubscribe(std::string_view ns, std::string_view collection, unsigned subscriberShard,
                           uint64_t subscriberId) {
    feed_.remove(partitionPrefix(ns, collection), ChangeFeedRegistry::Sink{subscriberId, subscriberShard});
}

uint64_t DocStore::registerSubscriber(seastar::lw_shared_ptr<FeedSubscriber> subscriber) {
    const uint64_t id = nextSubscriberId_++;
    localSubscribers_.emplace(id, std::move(subscriber));
    return id;
}

void DocStore::unregisterSubscriber(uint64_t subscriberId) {
    localSubscribers_.erase(subscriberId);
}

void DocStore::closeSubscribers() {
    for (auto it = localSubscribers_.begin(); it != localSubscribers_.end(); ++it) {
        it->second->close();
    }
}

void DocStore::deliverFeed(uint64_t subscriberId, std::string event) {
    auto it = localSubscribers_.find(subscriberId);
    if (it != localSubscribers_.end()) {
        it->second->push(std::move(event));
    }
}

void DocStore::deliverFeedBatch(const std::vector<uint64_t>& subscriberIds, const std::vector<std::string>& events) {
    for (const auto& text : events) {
        for (uint64_t id : subscriberIds) {
            auto it = localSubscribers_.find(id);
            if (it != localSubscribers_.end()) {
                // Allocate on this shard so no long-lived inbox holds foreign memory.
                it->second->push(std::string(text));
            }
        }
    }
}

void DocStore::publish(const std::string& prefix, std::vector<ChangeEvent>& events) {
    if (events.empty()) {
        return;
    }
    auto* collection = feed_.find(prefix);
    if (!collection) {
        return;
    }
    const int64_t now = nowMs();
    const unsigned self = seastar::this_shard_id();
    tsl::robin_map<unsigned, std::vector<uint64_t>> remoteByShard;
    for (const auto& sink : collection->sinks) {
        if (sink.shard != self) {
            remoteByShard[sink.shard].push_back(sink.id);
        }
    }
    std::vector<std::string> remoteTexts;
    if (!remoteByShard.empty()) {
        remoteTexts.reserve(events.size());
    }
    for (const auto& event : events) {
        std::string text = formatChangeEvent(event, ++collection->seq, now);
        ++stats_.feedEvents;
        for (const auto& sink : collection->sinks) {
            if (sink.shard == self) {
                deliverFeed(sink.id, text);
            }
        }
        if (!remoteByShard.empty()) {
            remoteTexts.push_back(std::move(text));
        }
    }
    for (auto it = remoteByShard.begin(); it != remoteByShard.end(); ++it) {
        const unsigned targetShard = it->first;
        auto sinkIds = std::move(it.value());
        auto texts = remoteTexts;  // copied once per remote shard
        (void)seastar::try_with_gate(gate_, [this, targetShard, ids = std::move(sinkIds),
                                             texts = std::move(texts)]() mutable {
            return container().invoke_on(targetShard, [ids = std::move(ids), texts = std::move(texts)](
                                                          DocStore& remote) { remote.deliverFeedBatch(ids, texts); });
        }).handle_exception([](std::exception_ptr) {});
    }
}

// ============================================================================
// Metrics
// ============================================================================

void DocStore::setupMetrics() {
    namespace sm = seastar::metrics;
    metrics_.add_group(
        "timestar_docstore",
        {
            sm::make_counter("gets_total", stats_.gets, sm::description("Keyed item reads")),
            sm::make_counter("puts_total", stats_.puts, sm::description("Keyed item writes")),
            sm::make_counter("removes_total", stats_.removes, sm::description("Keyed item deletes")),
            sm::make_counter("condition_failures_total", stats_.conditionFailures,
                             sm::description("Conditional writes whose condition did not hold")),
            sm::make_counter("doc_queries_total", stats_.docQueries, sm::description("Document query pages served")),
            sm::make_counter("doc_inserts_total", stats_.docInserts, sm::description("Document insert requests")),
            sm::make_counter("doc_updates_total", stats_.docUpdates, sm::description("Document update requests")),
            sm::make_counter("doc_deletes_total", stats_.docDeletes, sm::description("Document delete requests")),
            sm::make_counter("docs_examined_total", stats_.docsExamined,
                             sm::description("Documents read while answering queries")),
            sm::make_counter("docs_returned_total", stats_.docsReturned,
                             sm::description("Documents returned by queries")),
            sm::make_counter("index_queries_total", stats_.indexQueries,
                             sm::description("Queries answered through a secondary index")),
            sm::make_counter("index_fallbacks_total", stats_.indexFallbacks,
                             sm::description("Queries that abandoned an index for a scan")),
            sm::make_counter("indexes_built_total", stats_.indexesBuilt,
                             sm::description("Secondary indexes that finished building")),
            sm::make_counter("indexes_dropped_total", stats_.indexesDropped,
                             sm::description("Secondary indexes removed")),
            sm::make_counter("feed_events_total", stats_.feedEvents, sm::description("Change events published")),
            sm::make_gauge(
                "memtable_bytes", [this] { return static_cast<int64_t>(lsm_.memtableBytes()); },
                sm::description("Bytes in the active docstore memtable")),
            sm::make_gauge(
                "wal_bytes", [this] { return static_cast<int64_t>(lsm_.walBytesSinceRotate()); },
                sm::description("Bytes in the active docstore WAL generation")),
            sm::make_gauge(
                "sstable_count", [this] { return static_cast<int64_t>(lsm_.sstableCount()); },
                sm::description("Docstore SSTables on this shard")),
            sm::make_gauge(
                "sstable_bytes", [this] { return static_cast<int64_t>(lsm_.sstableBytes()); },
                sm::description("Bytes of docstore SSTables on this shard")),
            sm::make_gauge(
                "feed_subscribers", [this] { return static_cast<int64_t>(feed_.totalSubscribers()); },
                sm::description("Change-feed subscribers registered on this shard")),
            sm::make_gauge(
                "tracked_collections", [this] { return static_cast<int64_t>(collections_.size()); },
                sm::description("Collections with index statistics or indexes")),
        });
    metrics_.add_group(
        "timestar_tables",
        {
            sm::make_counter(
                "gets_total", [this] { return tables_ ? tables_->stats().gets : uint64_t{0}; },
                sm::description("Table items read by key")),
            sm::make_counter(
                "writes_total", [this] { return tables_ ? tables_->stats().writes : uint64_t{0}; },
                sm::description("Table puts, updates and deletes")),
            sm::make_counter(
                "condition_failures_total",
                [this] { return tables_ ? tables_->stats().conditionFailures : uint64_t{0}; },
                sm::description("Table writes whose condition did not hold")),
            sm::make_counter(
                "reads_total", [this] { return tables_ ? tables_->stats().reads : uint64_t{0}; },
                sm::description("Table query and scan pages read on this shard")),
            sm::make_counter(
                "items_evaluated_total", [this] { return tables_ ? tables_->stats().itemsEvaluated : uint64_t{0}; },
                sm::description("Items examined by table queries and scans")),
            sm::make_counter(
                "transactions_total", [this] { return tables_ ? tables_->stats().transactions : uint64_t{0}; },
                sm::description("Table transactions prepared on this shard")),
            sm::make_counter(
                "direct_puts_total", [this] { return tables_ ? tables_->stats().directPuts : uint64_t{0}; },
                sm::description("Table puts stored straight from the request text")),
            sm::make_counter(
                "text_updates_total", [this] { return tables_ ? tables_->stats().textUpdates : uint64_t{0}; },
                sm::description("Table updates made on the stored text")),
            sm::make_counter(
                "expired_swept_total", [this] { return tables_ ? tables_->stats().expiredSwept : uint64_t{0}; },
                sm::description("Expired table items removed by the sweep")),
            sm::make_counter(
                "stale_index_entries_total",
                [this] { return tables_ ? tables_->stats().staleIndexEntries : uint64_t{0}; },
                sm::description("Index entries that no longer matched their item")),
        });
    metrics_.add_group(
        "timestar_docstore_compaction",
        {
            sm::make_counter(
                "jobs_total", [this] { return lsm_.compactionStats().jobs; }, sm::description("Compactions run")),
            sm::make_counter(
                "input_bytes_total", [this] { return lsm_.compactionStats().inputBytes; },
                sm::description("SSTable bytes read by compactions")),
            sm::make_gauge(
                "largest_job_bytes", [this] { return lsm_.compactionStats().largestJobBytes; },
                sm::description("Input bytes of the largest compaction since start")),
        });
}

}  // namespace timestar::docstore
