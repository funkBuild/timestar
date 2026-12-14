#include "lsm_store.hpp"

#include <xxhash.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <format>
#include <seastar/core/coroutine.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>
#include <set>
#include <utility>

static seastar::logger lsm_log("timestar.lsm");

namespace timestar::index {

namespace {

// Tombstone sentinel: a single NUL byte distinguishes SSTable tombstones from
// legitimate empty values.
constexpr std::string_view SSTABLE_TOMBSTONE{"\0", 1};

bool isSstableTombstone(std::string_view value) {
    return value.size() == 1 && value[0] == '\0';
}

// Exclusive upper bound for all keys starting with `prefix`: the prefix with
// its last byte incremented (trailing 0xFF bytes are dropped first). Empty
// when unbounded (empty or all-0xFF prefix).
std::string nextPrefixBound(std::string_view prefix) {
    std::string next(prefix);
    while (!next.empty() && static_cast<unsigned char>(next.back()) == 0xFF) {
        next.pop_back();
    }
    if (!next.empty()) {
        next.back() = static_cast<char>(static_cast<unsigned char>(next.back()) + 1);
    }
    return next;
}

// True if an SSTable whose keys span [minKey, maxKey] may hold a key in
// [start, end). Empty `end` = unbounded; an empty maxKey means the file's
// range is unknown and it cannot be pruned.
bool rangeMayIntersect(const SSTableMetadata& meta, std::string_view start, std::string_view end) {
    if (start.empty() || meta.maxKey.empty()) {
        return true;
    }
    // The smallest key the scan can return is `start`: if even that is past
    // maxKey, nothing in the file can match.
    if (start > meta.maxKey) {
        return false;
    }
    if (end.empty()) {
        return true;
    }
    return end > meta.minKey;  // skip when end <= minKey (file entirely above the range)
}

}  // namespace

LsmStore::LsmStore(size_t blockCacheBytes) : blockCache_(blockCacheBytes) {}

LsmStore::~LsmStore() {
    // Stop the periodic WAL sync from firing after destruction (the close
    // sequence also cancels it; this covers destruction-without-close paths).
    walSyncTimer_.cancel();

    // The caller must drain the background flush (flushMemTable() does) before
    // destruction. This must fire in release builds too: the background
    // coroutine holds a raw `this` that would dangle.
    if ((flushFuture_.has_value() && !flushFuture_->available()) ||
        (compacting_.has_value() && !compacting_->available())) {
        lsm_log.error("{} store destroyed with in-flight flush on shard {} — aborting to prevent UB", options_.name,
                      options_.shardId);
        std::abort();
    }
}

std::string LsmStore::sstFilename(uint64_t fileNumber) const {
    return std::format("{}/idx_{:06}.sst", options_.directory, fileNumber);
}

uint64_t LsmStore::sstableBytes() const {
    uint64_t total = 0;
    if (manifest_) {
        for (const auto& f : manifest_->files()) {
            total += f.fileSize;
        }
    }
    return total;
}

seastar::future<> LsmStore::open(LsmOptions options) {
    options_ = std::move(options);
    co_await seastar::async([this] { std::filesystem::create_directories(options_.directory); });

    manifest_ = std::make_unique<Manifest>(co_await Manifest::open(options_.directory));

    // Open WAL and replay into the memtable
    memtable_ = std::make_shared<MemTable>();
    wal_ = std::make_unique<IndexWAL>(co_await IndexWAL::open(options_.directory + "/wal"));
    auto replayed = co_await wal_->replay(*memtable_);
    if (replayed > 0) {
        lsm_log.info("[{}] Replayed {} WAL records into MemTable", options_.name, replayed);
    }

    co_await refreshSSTables();

    options_.compaction.blockReadSemaphore = &blockReadSemaphore_;
    options_.compaction.retireFile = [this](std::string path) { return retireObsoleteFile(std::move(path)); };
    compaction_ = std::make_unique<CompactionEngine>(options_.directory, *manifest_, options_.compaction);

    // Durability: replayed WAL records exist only in the volatile memtable at
    // this point. Make them durable in an SSTable BEFORE the current WAL can
    // be truncated (first append) or the older generations deleted — a crash
    // after either would otherwise lose everything just replayed.
    // flushMemTable() also rotates to a fresh WAL generation and deletes the
    // consumed one once the SSTable is durable.
    if (!memtable_->empty()) {
        co_await flushMemTable();
        lsm_log.info("[{}] Recovered MemTable flushed to SSTable before WAL reuse", options_.name);
    }
    co_await wal_->purgeReplayedFiles();

    // Bound the WAL buffering loss window: append() only buffers in user space,
    // so periodically sync (flush + fsync) when there is unpersisted data.
    if (options_.walSyncInterval.count() > 0) {
        walSyncTimer_.set_callback([this] {
            if (walSyncGate_.is_closed()) {
                return;
            }
            (void)seastar::with_gate(walSyncGate_, [this] {
                return wal_->sync();
            }).handle_exception([this](std::exception_ptr ep) {
                lsm_log.warn("[{}] Background WAL sync failed: {}", options_.name, ep);
            });
        });
        walSyncTimer_.arm_periodic(options_.walSyncInterval);
    }
}

seastar::future<> LsmStore::closeSyncGate() {
    if (!walSyncGate_.is_closed()) {
        co_await walSyncGate_.close();
    }
}

seastar::future<> LsmStore::closeFiles() {
    closing_ = true;  // the job in progress is finished, no other begun
    co_await waitForCompactions();
    for (auto& [fileNum, reader] : sstableReaders_) {
        co_await reader->close();
    }
    sstableReaders_.clear();
    readSet_ = std::make_shared<const ReadSet>();

    // Force-close any deferred readers (no scans can be in flight at shutdown)
    co_await drainPendingCloseReaders(true);

    if (wal_)
        co_await wal_->close();
    if (manifest_) {
        co_await manifest_->writeSnapshot();
        co_await manifest_->close();
    }
}

// Incremental SSTable refresh — only opens new files and retires removed ones.
// Existing readers (with warm block caches) are preserved.
seastar::future<> LsmStore::refreshSSTables() {
    const auto units = co_await seastar::get_units(refreshMutex_, 1);
    // Snapshot the manifest file list: the open loop below suspends on DMA
    // I/O, and a concurrent manifest mutation could reallocate files_ under a
    // live range-for reference.
    auto manifestFileList = manifest_->files();

    std::set<uint64_t> manifestFiles;
    for (const auto& fileMeta : manifestFileList) {
        manifestFiles.insert(fileMeta.fileNumber);
    }

    // Remove readers for files no longer in the manifest. Do NOT close them
    // eagerly: in-flight scans snapshot the shared_ptr, which protects the
    // object but not the fd — closing here would break a suspended scan's next
    // block read. Defer the close until the last external reference is gone.
    for (auto it = sstableReaders_.begin(); it != sstableReaders_.end();) {
        if (manifestFiles.find(it->first) == manifestFiles.end()) {
            pendingCloseReaders_.push_back(std::move(it->second));
            it = sstableReaders_.erase(it);
        } else {
            ++it;
        }
    }

    // Open readers for new files not yet in the reader map
    for (const auto& fileMeta : manifestFileList) {
        if (sstableReaders_.find(fileMeta.fileNumber) != sstableReaders_.end()) {
            continue;  // Already open
        }
        auto path = sstFilename(fileMeta.fileNumber);
        if (co_await seastar::file_exists(path)) {
            auto reader = co_await SSTableReader::open(path, &blockCache_, &blockReadSemaphore_);
            sstableReaders_[fileMeta.fileNumber] = std::shared_ptr<SSTableReader>(std::move(reader));
        } else {
            // Crash edge: the manifest references a file that is missing on
            // disk. Skip it so startup can proceed, but say so LOUDLY — any
            // keys whose newest version lived only in this file are lost.
            lsm_log.error(
                "[{}] Manifest lists SSTable file {} ({}) but it does not exist on disk — skipping "
                "(possible data loss on shard {})",
                options_.name, fileMeta.fileNumber, path, options_.shardId);
        }
    }

    // From the same list: a compaction may have committed since it was taken,
    // and its outputs are not open yet. Its own refresh follows.
    rebuildReadSet(std::move(manifestFileList));

    // Close any deferred readers whose last scan has finished.
    co_await drainPendingCloseReaders(false);
}

void LsmStore::rebuildReadSet(std::vector<SSTableMetadata> files) {
    auto next = std::make_shared<ReadSet>();
    std::sort(files.begin(), files.end(), newerFile);
    for (const auto& file : files) {
        const auto it = sstableReaders_.find(file.fileNumber);
        if (it == sstableReaders_.end()) {
            continue;
        }
        (file.level >= CompactionEngine::kLastLevel ? next->lastLevel : next->overlapping).push_back(it->second);
    }
    auto& run = next->lastLevel;  // still newest first
    std::vector<std::shared_ptr<SSTableReader>> byKey = run;
    std::sort(byKey.begin(), byKey.end(),
              [](const auto& a, const auto& b) { return a->metadata().minKey < b->metadata().minKey; });
    bool disjoint = true;
    for (size_t i = 1; i < byKey.size(); ++i) {
        disjoint = disjoint && byKey[i - 1]->metadata().maxKey < byKey[i]->metadata().minKey;
    }
    if (disjoint) {
        run = std::move(byKey);
    } else {
        // A compaction's manifest write that a crash tore after its first
        // output: old and new files of the last level side by side. The
        // newest-first order is right for them too; the next compaction
        // there puts it in order again.
        next->overlapping.insert(next->overlapping.end(), run.begin(), run.end());
        run.clear();
    }
    readSet_ = std::move(next);
}

const std::shared_ptr<SSTableReader>* LsmStore::ReadSet::lastLevelFileFor(std::string_view key) const {
    const auto it = std::partition_point(lastLevel.begin(), lastLevel.end(), [&](const auto& reader) {
        return std::string_view(reader->metadata().maxKey) < key;
    });
    return it != lastLevel.end() && std::string_view((*it)->metadata().minKey) <= key ? &*it : nullptr;
}

seastar::future<std::optional<std::string>> LsmStore::getFromFiles(std::string_view key) {
    const auto& files = readSet_;
    // Hash the key once for all bloom probes across the reader loop.
    const uint64_t keyHash = XXH3_64bits(key.data(), key.size());
    std::optional<std::string> out;
    size_t missBlock = 0;
    for (size_t i = 0; i < files->overlapping.size(); ++i) {
        if (!files->overlapping[i]->tryGetCached(key, keyHash, out, missBlock)) {
            return getFromFilesSlow(std::string(key), keyHash, files, i, false, missBlock);
        }
        if (out) {
            return seastar::make_ready_future<std::optional<std::string>>(std::move(out));
        }
    }
    if (const auto* reader = files->lastLevelFileFor(key)) {
        if (!(*reader)->tryGetCached(key, keyHash, out, missBlock)) {
            return getFromFilesSlow(std::string(key), keyHash, files, files->overlapping.size(), true, missBlock);
        }
        return seastar::make_ready_future<std::optional<std::string>>(std::move(out));
    }
    return seastar::make_ready_future<std::optional<std::string>>(std::nullopt);
}

seastar::future<std::optional<std::string>> LsmStore::getFromFilesSlow(std::string key, uint64_t keyHash,
                                                                       std::shared_ptr<const ReadSet> files,
                                                                       size_t startOverlap, bool inLastLevel,
                                                                       size_t missBlock) {
    if (!inLastLevel) {
        auto result = co_await files->overlapping[startOverlap]->getFromBlockSlow(key, missBlock);
        if (result) {
            co_return result;
        }
        for (size_t i = startOverlap + 1; i < files->overlapping.size(); ++i) {
            result = co_await files->overlapping[i]->get(key, keyHash);
            if (result) {
                co_return result;
            }
        }
        if (const auto* reader = files->lastLevelFileFor(key)) {
            co_return co_await (*reader)->get(key, keyHash);
        }
        co_return std::nullopt;
    }
    if (const auto* reader = files->lastLevelFileFor(key)) {
        co_return co_await (*reader)->getFromBlockSlow(key, missBlock);
    }
    co_return std::nullopt;
}

// Close deferred readers once no in-flight scan holds them (use_count()==1
// means pendingCloseReaders_ holds the only reference). With force=true all
// remaining readers are closed unconditionally.
seastar::future<> LsmStore::drainPendingCloseReaders(bool force) {
    std::vector<std::shared_ptr<SSTableReader>> toClose;
    for (auto it = pendingCloseReaders_.begin(); it != pendingCloseReaders_.end();) {
        if (force || it->use_count() == 1) {
            toClose.push_back(std::move(*it));
            it = pendingCloseReaders_.erase(it);
        } else {
            ++it;
        }
    }
    for (auto& reader : toClose) {
        co_await reader->close();
    }
}

// Checks MemTable (sync) then SSTables (sync on cache hit, async DMA on miss).
seastar::future<std::optional<std::string>> LsmStore::get(std::string_view key) {
    // 1. Active MemTable first (newest) — single-traversal probe
    std::string value;
    auto probe = memtable_->probe(key, &value);
    if (probe == MemTable::ProbeResult::Live) {
        return seastar::make_ready_future<std::optional<std::string>>(std::move(value));
    }
    if (probe == MemTable::ProbeResult::Tombstone) {
        return seastar::make_ready_future<std::optional<std::string>>(std::nullopt);
    }

    // 2. Immutable MemTable (being flushed)
    if (immutableMemtable_) {
        probe = immutableMemtable_->probe(key, &value);
        if (probe == MemTable::ProbeResult::Live) {
            return seastar::make_ready_future<std::optional<std::string>>(std::move(value));
        }
        if (probe == MemTable::ProbeResult::Tombstone) {
            return seastar::make_ready_future<std::optional<std::string>>(std::nullopt);
        }
    }

    // 3. SSTables, newest to oldest.
    auto fut = getFromFiles(key);
    if (fut.available() && !fut.failed()) {
        auto result = fut.get();
        if (result && isSstableTombstone(*result)) {
            return seastar::make_ready_future<std::optional<std::string>>(std::nullopt);
        }
        return seastar::make_ready_future<std::optional<std::string>>(std::move(result));
    }
    return fut.then([](std::optional<std::string> result) -> std::optional<std::string> {
        if (result && isSstableTombstone(*result)) {
            return std::nullopt;
        }
        return result;
    });
}

bool LsmStore::tryGetView(std::string_view key, std::string_view& out, bool& found) const {
    found = false;
    auto probe = memtable_->probeView(key, &out);
    if (probe == MemTable::ProbeResult::Live) {
        found = true;
        return true;
    }
    if (probe == MemTable::ProbeResult::Tombstone) {
        return true;
    }

    if (immutableMemtable_) {
        probe = immutableMemtable_->probeView(key, &out);
        if (probe == MemTable::ProbeResult::Live) {
            found = true;
            return true;
        }
        if (probe == MemTable::ProbeResult::Tombstone) {
            return true;
        }
    }

    const auto& files = readSet_;
    const uint64_t keyHash = XXH3_64bits(key.data(), key.size());
    size_t missBlock = 0;
    for (size_t i = 0; i < files->overlapping.size(); ++i) {
        if (!files->overlapping[i]->tryGetCachedView(key, keyHash, out, found, missBlock)) {
            return false;
        }
        if (found) {
            if (isSstableTombstone(out)) {
                found = false;
                out = {};
            }
            return true;
        }
    }
    if (const auto* reader = files->lastLevelFileFor(key)) {
        if (!(*reader)->tryGetCachedView(key, keyHash, out, found, missBlock)) {
            return false;
        }
        if (found && isSstableTombstone(out)) {
            found = false;
            out = {};
        }
    }
    return true;
}

// Existence check without copying the value.
seastar::future<bool> LsmStore::exists(std::string_view key) {
    std::string_view ignored;
    bool found = false;
    if (tryGetView(key, ignored, found)) {
        return seastar::make_ready_future<bool>(found);
    }

    auto fut = getFromFiles(key);
    if (fut.available() && !fut.failed()) {
        const auto result = fut.get();
        return seastar::make_ready_future<bool>(result && !isSstableTombstone(*result));
    }
    return fut.then([](std::optional<std::string> result) { return result && !isSstableTombstone(*result); });
}

// Keep WAL generation and memtable ownership paired across I/O suspension.
// Ordering the two writes alone is insufficient: an insert arriving AFTER
// the memtable swap but DURING rotate() can still land in the old WAL, which
// will be deleted without its new-memtable record ever reaching an SSTable.
seastar::future<> LsmStore::put(const std::string& key, const std::string& value) {
    try {
        IndexWriteBatch batch;
        batch.put(key, value);
        return writeBatch(std::move(batch));
    } catch (...) {
        return seastar::make_exception_future<>(std::current_exception());
    }
}

seastar::future<> LsmStore::remove(const std::string& key) {
    try {
        IndexWriteBatch batch;
        batch.remove(key);
        return writeBatch(std::move(batch));
    } catch (...) {
        return seastar::make_exception_future<>(std::current_exception());
    }
}

seastar::future<> LsmStore::writeBatch(const IndexWriteBatch& batch) {
    try {
        IndexWriteBatch copy(batch);
        return writeBatch(std::move(copy));
    } catch (...) {
        return seastar::make_exception_future<>(std::current_exception());
    }
}

seastar::future<> LsmStore::writeBatch(IndexWriteBatch&& batch) {
    static_assert(std::is_nothrow_move_constructible_v<IndexWriteBatch>,
                  "writeBatch fast path relies on noexcept move into pendingWrite_ on OOM");
    // Uncontended synchronous fast path: zero coroutine frames allocated when
    // no recovery is pending, flushMutex_ is free, and no flush threshold fires.
    if (!needsWriteRecovery()) {
        if (auto units = seastar::try_get_units(flushMutex_, 1)) {
            bool needBackpressure = false;
            try {
                needBackpressure = !wal_->tryAppend(batch);
            } catch (...) {
                return seastar::make_exception_future<>(std::current_exception());
            }
            if (needBackpressure) {
                // Record is already in WAL buffer, not yet applied to memtable.
                // Stash in pendingWrite_ (noexcept) BEFORE allocating the coroutine
                // frame so even OOM during frame creation preserves recovery state.
                pendingWrite_.emplace(std::move(batch));
                return finishBackpressureWrite(std::move(*units));
            }
            try {
                batch.applyToMove(*memtable_);
            } catch (...) {
                pendingWrite_.emplace(std::move(batch));
                return seastar::make_exception_future<>(std::current_exception());
            }
            units.reset();
            if (!wal_->flushBufferDue() && !flushDue()) {
                return seastar::make_ready_future<>();
            }
            return postWriteFlush();
        }
    }
    return writeBatchSlow(std::move(batch));
}

seastar::future<> LsmStore::writeBatchSlow(IndexWriteBatch batch) {
    {
        auto units = co_await seastar::get_units(flushMutex_, 1);
        co_await appendAndApplyLocked(std::move(batch));
    }
    // Outside the mutex: the writer that filled the WAL buffer waits for it
    // to be written out, the writers behind it do not.
    co_await wal_->flushIfDue();
    co_await maybeFlushMemTable();
}

seastar::future<> LsmStore::finishBackpressureWrite(seastar::semaphore_units<> units) {
    {
        auto held = std::move(units);
        co_await wal_->flushBackpressure();
        if (pendingWrite_) {
            pendingWrite_->applyToMove(*memtable_);
            pendingWrite_.reset();
        }
    }
    co_await wal_->flushIfDue();
    co_await maybeFlushMemTable();
}

seastar::future<> LsmStore::postWriteFlush() {
    co_await wal_->flushIfDue();
    co_await maybeFlushMemTable();
}

seastar::future<> LsmStore::syncDurable() {
    // IndexWAL::sync() is already a group commit: callers queue on its write
    // semaphore, the first one flushes and fsyncs everything buffered, and each
    // later one finds nothing left to do unless a record arrived meanwhile.
    return wal_->sync();
}

seastar::future<> LsmStore::recoverWriteStateLocked() {
    if (rotationPending_)
        co_await beginMemtableFlush();
    if (pendingWrite_) {
        // Duplicate puts/deletes are idempotent. Keep the owned batch until
        // BOTH WAL staging and complete memtable application have succeeded.
        co_await wal_->append(*pendingWrite_);
        pendingWrite_->applyToMove(*memtable_);
        pendingWrite_.reset();
    }
}

seastar::future<> LsmStore::appendAndApplyLocked(const IndexWriteBatch& batch) {
    co_await recoverWriteStateLocked();
    pendingWrite_.emplace(batch);  // allocate the retry record before mutating anything
    co_await recoverWriteStateLocked();
}

seastar::future<> LsmStore::appendAndApplyLocked(IndexWriteBatch&& batch) {
    co_await recoverWriteStateLocked();
    pendingWrite_.emplace(std::move(batch));  // the retry record is the caller's batch itself
    co_await recoverWriteStateLocked();
}

// prefixScan is a coroutine so `end` lives in a frame that outlives the scan.
seastar::future<> LsmStore::prefixScan(const std::string& prefix, ScanCallback fn) {
    const std::string end = nextPrefixBound(prefix);
    co_await scanImpl(
        prefix, end,
        [&prefix](std::string_view key) {
            return key.size() >= prefix.size() && std::memcmp(key.data(), prefix.data(), prefix.size()) == 0;
        },
        std::move(fn));
}

// Non-coroutine forwarder: `start` and `end` are already owned by the caller
// for the lifetime of the returned future, avoiding a second coroutine frame.
seastar::future<> LsmStore::scanRange(const std::string& start, const std::string& end, ScanCallback fn) {
    return scanImpl(
        start, end,
        [endPtr = &end](std::string_view key) { return endPtr->empty() || key < std::string_view(*endPtr); },
        std::move(fn));
}

// Async streaming ascending scan with inline-stored iterators (no MergeIterator,
// no per-source unique_ptr, and no heap vector for <= 8 active sources).
// SSTable readers are kept alive by the local `files` ReadSet shared_ptr.
template <class InRange>
seastar::future<> LsmStore::scanImpl(const std::string& start, const std::string& end, InRange inRange,
                                     ScanCallback fn) {
    const bool memtableEmpty = memtable_->empty();
    const bool immutableEmpty = !immutableMemtable_ || immutableMemtable_->empty();
    const auto files = readSet_;  // keeps every reader open for the whole scan

    // Find the contiguous slice of lastLevel files intersecting [start, end).
    size_t lastFirst = files->lastLevel.size();
    size_t lastEnd = 0;
    for (size_t i = 0; i < files->lastLevel.size(); ++i) {
        if (rangeMayIntersect(files->lastLevel[i]->metadata(), start, end)) {
            if (lastFirst == files->lastLevel.size()) {
                lastFirst = i;
            }
            lastEnd = i + 1;
        }
    }

    // Count exact surviving sources so inline storage or a single allocation suffices.
    size_t totalSources = (memtableEmpty ? 0 : 1) + (immutableEmpty ? 0 : 1) + (lastFirst < lastEnd ? 1 : 0);
    for (const auto& reader : files->overlapping) {
        if (rangeMayIntersect(reader->metadata(), start, end)) {
            ++totalSources;
        }
    }
    if (totalSources == 0) {
        co_return;
    }

    struct Source {
        // Memtables take shared ownership because a background flush may reset
        // immutableMemtable_ or swap memtable_ while suspended on block I/O.
        // SSTables are borrowed from `files` (held in the enclosing frame).
        std::shared_ptr<const MemTable> memtable;
        MemTable::Iterator memIter;
        std::optional<SSTableReader::Iterator> sstIter;
        const std::vector<std::shared_ptr<SSTableReader>>* lastLevel = nullptr;
        size_t runIdx = 0;
        size_t runEnd = 0;
        int priority = 0;

        seastar::future<> seek(std::string_view target) {
            auto fut = sstIter->seek(target);
            if (fut.available() && !fut.failed() && (sstIter->valid() || runIdx + 1 >= runEnd)) {
                return fut;
            }
            return fut.then([this] { return skipEmpty(); });
        }
        bool tryNext() {
            if (!sstIter->tryNextCached()) {
                return false;
            }
            return sstIter->valid() || runIdx + 1 >= runEnd;
        }
        seastar::future<> next() {
            auto fut = sstIter->next();
            if (fut.available() && !fut.failed() && (sstIter->valid() || runIdx + 1 >= runEnd)) {
                return fut;
            }
            return fut.then([this] { return skipEmpty(); });
        }
        seastar::future<> skipEmpty() {
            while (!sstIter->valid() && runIdx + 1 < runEnd) {
                ++runIdx;
                sstIter.emplace((*lastLevel)[runIdx].get());
                co_await sstIter->seekToFirst();
            }
        }

        bool valid() const { return sstIter ? sstIter->valid() : memIter.valid(); }
        std::string_view key() const { return sstIter ? sstIter->key() : memIter.key(); }
        std::string_view value() const { return sstIter ? sstIter->value() : memIter.value(); }
        bool isTombstone() const { return sstIter ? isSstableTombstone(sstIter->value()) : memIter.isTombstone(); }
    };

    static constexpr size_t kInlineSources = 8;
    std::array<Source, kInlineSources> inlineSources;
    std::unique_ptr<Source[]> overflowSources;
    Source* const src = totalSources <= kInlineSources
                            ? inlineSources.data()
                            : (overflowSources = std::make_unique<Source[]>(totalSources)).get();
    size_t numSources = 0;

    if (!memtableEmpty) {
        auto& s = src[numSources++];
        s.memtable = memtable_;
        s.memIter = s.memtable->newIterator();
        s.priority = 0;
    }
    int nextPriority = 1;
    if (!immutableEmpty) {
        auto& s = src[numSources++];
        s.memtable = immutableMemtable_;
        s.memIter = s.memtable->newIterator();
        s.priority = nextPriority++;
    }
    for (const auto& reader : files->overlapping) {
        if (rangeMayIntersect(reader->metadata(), start, end)) {
            auto& s = src[numSources++];
            s.sstIter.emplace(reader.get());
            s.priority = nextPriority;
        }
        ++nextPriority;
    }
    if (lastFirst < lastEnd) {
        auto& s = src[numSources++];
        s.lastLevel = &files->lastLevel;
        s.runIdx = lastFirst;
        s.runEnd = lastEnd;
        s.sstIter.emplace(files->lastLevel[lastFirst].get());
        s.priority = nextPriority;
    }

    // Fast path: single surviving source after range pruning — no merge loop or key copy.
    if (numSources == 1) {
        auto& only = src[0];
        if (!only.sstIter) {
            only.memIter.seek(start);
            size_t steps = 0;
            while (only.memIter.valid()) {
                const auto key = only.memIter.key();
                if (!inRange(key)) {
                    break;
                }
                if (!only.memIter.isTombstone()) {
                    if (!fn(key, only.memIter.value())) {
                        break;
                    }
                }
                only.memIter.next();
                if ((++steps & 31) == 0 && seastar::need_preempt()) {
                    co_await seastar::coroutine::maybe_yield();
                }
            }
            co_return;
        }
        co_await only.seek(start);
        size_t steps = 0;
        while (only.valid()) {
            const auto key = only.key();
            if (!inRange(key)) {
                break;
            }
            const auto val = only.value();
            if (!isSstableTombstone(val)) {
                if (!fn(key, val)) {
                    break;
                }
            }
            if (((++steps & 31) == 0 && seastar::need_preempt()) || !only.tryNext()) {
                co_await only.next();
            }
        }
        co_return;
    }

    for (size_t i = 0; i < numSources; ++i) {
        if (src[i].sstIter) {
            co_await src[i].seek(start);
        } else {
            src[i].memIter.seek(start);
        }
    }

    std::string current;
    while (true) {
        Source* winner = nullptr;
        for (size_t i = 0; i < numSources; ++i) {
            auto& source = src[i];
            if (!source.valid()) {
                continue;
            }
            if (!winner) {
                winner = &source;
                continue;
            }
            const int c = source.key().compare(winner->key());
            if (c < 0 || (c == 0 && source.priority < winner->priority)) {
                winner = &source;
            }
        }
        if (!winner) {
            break;
        }
        const std::string_view winKey = winner->key();
        if (!inRange(winKey)) {
            break;
        }
        if (!winner->isTombstone() && !fn(winKey, winner->value())) {
            break;
        }
        current.assign(winKey);
        for (size_t i = 0; i < numSources; ++i) {
            auto& source = src[i];
            if (source.valid() && source.key() == current) {
                if (source.sstIter) {
                    if (!source.tryNext()) {
                        co_await source.next();
                    }
                } else {
                    source.memIter.next();
                }
            }
        }
        if (seastar::need_preempt()) {
            co_await seastar::coroutine::maybe_yield();
        }
    }
}

// Descending scan. Each source walks backwards; at every step the largest
// current key wins, and among sources holding that key the newest (lowest
// priority number) decides whether it is live. Sources are few (two memtables
// and a handful of SSTables), so the maximum is found by a linear pass.
seastar::future<> LsmStore::scanRangeReverse(const std::string& start, const std::string& end, ScanCallback fn) {
    const bool memtableEmpty = memtable_->empty();
    const bool immutableEmpty = !immutableMemtable_ || immutableMemtable_->empty();
    const auto files = readSet_;

    // Find the contiguous slice of lastLevel files intersecting [start, end).
    size_t lastFirst = files->lastLevel.size();
    size_t lastEnd = 0;
    for (size_t i = 0; i < files->lastLevel.size(); ++i) {
        if (rangeMayIntersect(files->lastLevel[i]->metadata(), start, end)) {
            if (lastFirst == files->lastLevel.size()) {
                lastFirst = i;
            }
            lastEnd = i + 1;
        }
    }

    size_t totalSources = (memtableEmpty ? 0 : 1) + (immutableEmpty ? 0 : 1) + (lastFirst < lastEnd ? 1 : 0);
    for (const auto& reader : files->overlapping) {
        if (rangeMayIntersect(reader->metadata(), start, end)) {
            ++totalSources;
        }
    }
    if (totalSources == 0) {
        co_return;
    }

    struct Source {
        std::shared_ptr<const MemTable> memtable;
        MemTable::Iterator memIter;
        std::optional<SSTableReader::ReverseIterator> sstIter;
        const std::vector<std::shared_ptr<SSTableReader>>* lastLevel = nullptr;
        size_t runIdx = 0;
        size_t runStart = 0;
        int priority = 0;

        seastar::future<> seekBefore(std::string_view bound) {
            auto fut = sstIter->seekBefore(bound);
            if (fut.available() && !fut.failed() && (sstIter->valid() || runIdx <= runStart)) {
                return fut;
            }
            return fut.then([this] { return skipEmpty(); });
        }
        bool tryPrev() {
            if (!sstIter->tryPrev()) {
                return false;
            }
            return sstIter->valid() || runIdx <= runStart;
        }
        // Not a coroutine: a frame per row is most of what a short descending
        // read costs. Only the end of a file waits.
        seastar::future<> prev() {
            auto stepped = sstIter->prev();
            if (stepped.available() && !stepped.failed() && (sstIter->valid() || runIdx <= runStart)) {
                return stepped;
            }
            return stepped.then([this] { return skipEmpty(); });
        }
        seastar::future<> skipEmpty() {
            while (!sstIter->valid() && runIdx > runStart) {
                --runIdx;
                sstIter.emplace((*lastLevel)[runIdx].get());
                co_await sstIter->seekBefore(std::string_view());
            }
        }

        bool valid() const { return sstIter ? sstIter->valid() : memIter.valid(); }
        std::string_view key() const { return sstIter ? sstIter->key() : memIter.key(); }
        std::string_view value() const { return sstIter ? sstIter->value() : memIter.value(); }
        bool isTombstone() const { return sstIter ? isSstableTombstone(sstIter->value()) : memIter.isTombstone(); }
    };

    static constexpr size_t kInlineSources = 6;
    std::array<Source, kInlineSources> inlineSources;
    std::unique_ptr<Source[]> overflowSources;
    Source* const src = totalSources <= kInlineSources
                            ? inlineSources.data()
                            : (overflowSources = std::make_unique<Source[]>(totalSources)).get();
    size_t numSources = 0;

    if (!memtableEmpty) {
        auto& s = src[numSources++];
        s.memtable = memtable_;
        s.memIter = s.memtable->newIterator();
        s.priority = 0;
    }
    int nextPriority = 1;
    if (!immutableEmpty) {
        auto& s = src[numSources++];
        s.memtable = immutableMemtable_;
        s.memIter = s.memtable->newIterator();
        s.priority = nextPriority++;
    }
    for (const auto& reader : files->overlapping) {
        if (rangeMayIntersect(reader->metadata(), start, end)) {
            auto& s = src[numSources++];
            s.sstIter.emplace(reader.get());
            s.priority = nextPriority;
        }
        ++nextPriority;
    }
    if (lastFirst < lastEnd) {
        auto& s = src[numSources++];
        s.lastLevel = &files->lastLevel;
        s.runStart = lastFirst;
        s.runIdx = lastEnd - 1;
        s.sstIter.emplace(files->lastLevel[s.runIdx].get());
        s.priority = nextPriority;
    }

    // Fast path: single surviving source after range pruning — no merge loop or key copy.
    if (numSources == 1) {
        auto& only = src[0];
        if (!only.sstIter) {
            only.memIter.seekBefore(end);
            while (only.memIter.valid()) {
                const auto key = only.memIter.key();
                if (key < std::string_view(start)) {
                    break;
                }
                if (!only.memIter.isTombstone()) {
                    if (!fn(key, only.memIter.value())) {
                        break;
                    }
                }
                only.memIter.prev();
                if (seastar::need_preempt()) {
                    co_await seastar::coroutine::maybe_yield();
                }
            }
            co_return;
        }
        co_await only.seekBefore(end);
        while (only.valid()) {
            const auto key = only.key();
            if (key < std::string_view(start)) {
                break;
            }
            const auto val = only.value();
            if (!isSstableTombstone(val)) {
                if (!fn(key, val)) {
                    break;
                }
            }
            if (seastar::need_preempt() || !only.tryPrev()) {
                co_await only.prev();
            }
        }
        co_return;
    }

    for (size_t i = 0; i < numSources; ++i) {
        if (src[i].sstIter) {
            co_await src[i].seekBefore(end);
        } else {
            src[i].memIter.seekBefore(end);
        }
    }

    std::string current;
    while (true) {
        Source* winner = nullptr;
        for (size_t i = 0; i < numSources; ++i) {
            auto& source = src[i];
            if (!source.valid()) {
                continue;
            }
            if (!winner) {
                winner = &source;
                continue;
            }
            const int c = source.key().compare(winner->key());
            if (c > 0 || (c == 0 && source.priority < winner->priority)) {
                winner = &source;
            }
        }
        if (!winner) {
            break;
        }
        const std::string_view winKey = winner->key();
        if (winKey < std::string_view(start)) {
            break;
        }
        if (!winner->isTombstone() && !fn(winKey, winner->value())) {
            break;
        }
        current.assign(winKey);
        for (size_t i = 0; i < numSources; ++i) {
            auto& source = src[i];
            if (source.valid() && source.key() == current) {
                if (source.sstIter) {
                    if (!source.tryPrev()) {
                        co_await source.prev();
                    }
                } else {
                    source.memIter.prev();
                }
            }
        }
        if (seastar::need_preempt()) {
            co_await seastar::coroutine::maybe_yield();
        }
    }
}

seastar::future<> LsmStore::waitForFlush() {
    // All callers hold flushMutex_: no other caller can consume/replace this
    // future while we wait. The background task never takes this mutex.
    bool failed = false;
    if (flushFuture_) {
        try {
            co_await flushFuture_->get_future();
        } catch (...) {
            failed = true;
            lsm_log.warn("[{}] Retrying failed background flush on shard {}", options_.name, options_.shardId);
        }
        flushFuture_.reset();
    }
    if (rotationPending_)
        co_await beginMemtableFlush();
    if (immutableMemtable_) {
        co_await finishImmutableFlush();
    } else if (failed) {
        // The data was safely retired; only opening the new file failed.
        co_await refreshSSTables();
        scheduleCompaction();
    }
}

seastar::future<> LsmStore::beginMemtableFlush() {
    assert(!immutableMemtable_ && !immutableWalPath_);
    auto fresh = std::make_shared<MemTable>();
    // A failed rotate must be retried before any append: flushTail may already
    // have finalized the old WAL's partial block. Until rotate succeeds the
    // original active memtable remains readable and paired with that WAL.
    rotationPending_ = true;
    auto path = co_await wal_->rotate();
    immutableWalPath_.emplace(std::move(path));
    immutableMemtable_ = std::exchange(memtable_, std::move(fresh));
    rotationPending_ = false;
}

seastar::future<> LsmStore::finishImmutableFlush() {
    assert(immutableMemtable_ && immutableWalPath_);
    co_await doFlushImmutableMemTable();
    co_await retireObsoleteFile(*immutableWalPath_);
    immutableWalPath_.reset();
    immutableMemtable_.reset();
    scheduleCompaction();
}

seastar::future<> LsmStore::retireObsoleteFile(std::string path) {
    if (snapshotPinCount_ > 0) {
        deferredFileDeletes_.push_back(std::move(path));
        co_return;
    }
    if (co_await seastar::file_exists(path)) {
        try {
            co_await seastar::remove_file(path);
        } catch (const std::system_error& e) {
            if (e.code().value() != ENOENT) {
                throw;
            }
        }
    }
}

seastar::future<> LsmStore::releaseSnapshotPin() {
    if (snapshotPinCount_ == 0) {
        co_return;
    }
    if (--snapshotPinCount_ > 0) {
        co_return;
    }
    auto pending = std::move(deferredFileDeletes_);
    deferredFileDeletes_.clear();
    for (const auto& path : pending) {
        if (co_await seastar::file_exists(path)) {
            try {
                co_await seastar::remove_file(path);
            } catch (const std::exception& e) {
                lsm_log.warn("[{}] Deferred delete of '{}' failed: {}", options_.name, path, e.what());
            }
        }
    }
}

void LsmStore::scheduleCompaction() {
    compactionWanted_ = true;
    if (closing_ || (compacting_ && !compacting_->available())) {
        return;  // the fiber looks at compactionWanted_ last thing
    }
    compacting_.emplace(compactionLoop());
}

// Never fails: what could not be compacted now is tried again after the next
// flush, and by flushMemTable(), which reports it.
seastar::future<> LsmStore::compactionLoop() {
    while (std::exchange(compactionWanted_, false)) {
        try {
            co_await runDueCompactions();
        } catch (...) {
            lsm_log.warn("[{}] Compaction failed on shard {} ({}); it is retried after the next flush", options_.name,
                         options_.shardId, std::current_exception());
        }
        compactionDone_.broadcast();
    }
}

seastar::future<> LsmStore::runDueCompactions() {
    while (!closing_) {
        const auto units = co_await seastar::get_units(compactionMutex_, 1);
        if (!co_await compaction_->compactOnce()) {
            co_return;
        }
        co_await refreshSSTables();
        compactionDone_.broadcast();
    }
}

seastar::future<> LsmStore::waitForCompactions() {
    while (compacting_ && !compacting_->available()) {
        co_await compacting_->get_future();
    }
}

bool LsmStore::flushDue() const {
    if (memtable_->approximateMemoryUsage() >= options_.writeBufferSize())
        return true;
    return options_.maxWalBytes > 0 && wal_->bytesSinceRotate() >= options_.maxWalBytes;
}

bool LsmStore::flushOverdue() const {
    // Both memtables together: two write buffers is what an owner budgets for
    // at start-up (the active one and the one being flushed).
    const size_t flushing = immutableMemtable_ ? immutableMemtable_->approximateMemoryUsage() : 0;
    if (memtable_->approximateMemoryUsage() + flushing >= 2 * options_.writeBufferSize())
        return true;
    return options_.maxWalBytes > 0 && wal_->bytesSinceRotate() >= 2 * options_.maxWalBytes;
}

seastar::future<> LsmStore::maybeFlushMemTable() {
    if (!flushDue()) {
        return seastar::make_ready_future<>();
    }
    // The previous flush may still be writing its file, or another writer may
    // be about to start this one. Neither is a reason to stop writing: the
    // memtable takes a little more than its limit instead, and a later write
    // starts the flush — until the memtables or the log hold twice the limit
    // (flushOverdue), where writers do wait.
    if (!flushOverdue() && (flushStarting_ || (flushFuture_ && !flushFuture_->available()))) {
        return seastar::make_ready_future<>();
    }
    return maybeFlushMemTableSlow();
}

seastar::future<> LsmStore::maybeFlushMemTableSlow() {
    const bool starter = !std::exchange(flushStarting_, true);
    const auto started = seastar::defer([this, starter]() noexcept {
        if (starter)
            flushStarting_ = false;
    });

    // Rotating the WAL ends its generation with an fsync, and that happens
    // under the flush mutex, where every writer waits for it. When the log has
    // not been synced for a while (wal_sync_mode "interval": megabytes of
    // records) that fsync measured at 30 ms, a stall for all writes at every
    // rotation. Syncing here first, while writers can still append, leaves
    // the rotation only the records that arrive in between.
    co_await wal_->sync();

    // Serialize the entire check -> swap -> rotate -> schedule region: without
    // this, two coroutines crossing the threshold both swapped memtable_ into
    // immutableMemtable_ — the second swap destroyed the first's unflushed
    // memtable and its WAL was deleted after flushing the wrong data.
    auto flushUnits = co_await seastar::get_units(flushMutex_, 1);

    co_await recoverWriteStateLocked();

    // Re-check after acquiring — another coroutine may have flushed already.
    if (!flushDue())
        co_return;

    lsm_log.info("[{}] Flushing MemTable: {} bytes (threshold {}), WAL {} bytes", options_.name,
                 memtable_->approximateMemoryUsage(), options_.writeBufferSize(), wal_->bytesSinceRotate());

    // Let the owner stage derived state into this memtable before it freezes.
    if (preFlushHook_) {
        co_await preFlushHook_();
    }

    // If a previous flush is still in progress, wait for it
    co_await waitForFlush();
    while (manifest_->filesAtLevel(0).size() >= kMaxL0Files && compacting_ && !compacting_->available()) {
        co_await compactionDone_.wait();
    }

    if (memtable_->empty())
        co_return;
    co_await beginMemtableFlush();

    // Schedule the flush asynchronously — the writer is NOT blocked.
    // The store owns the immutable/WAL pair even if this future fails.
    flushFuture_.emplace(finishImmutableFlush());
}

// Blocking flush — used by close and compactAll, where completion is required.
seastar::future<> LsmStore::flushMemTable() {
    // Same serialization as maybeFlushMemTable — the swap/rotate region must
    // never run concurrently with another flush.
    auto flushUnits = co_await seastar::get_units(flushMutex_, 1);
    co_await recoverWriteStateLocked();
    co_await waitForFlush();

    // Stage the owner's derived state BEFORE checking empty: it may be the
    // only thing there is to flush.
    if (preFlushHook_) {
        co_await preFlushHook_();
    }

    if (!memtable_->empty()) {
        co_await beginMemtableFlush();
        co_await finishImmutableFlush();
    }
    // An explicit flush leaves the store settled, and is where a compaction
    // that cannot be done is reported.
    co_await waitForCompactions();
    co_await runDueCompactions();
}

// Writes the immutable memtable to an SSTable. Does NOT touch the active memtable.
seastar::future<> LsmStore::doFlushImmutableMemTable() {
    if (!immutableMemtable_ || immutableMemtable_->empty())
        co_return;

    lsm_log.info("[{}] Flushing immutable MemTable: {} entries, {} approx bytes", options_.name,
                 immutableMemtable_->size(), immutableMemtable_->approximateMemoryUsage());

    uint64_t fileNum = manifest_->nextFileNumber();
    auto path = sstFilename(fileNum);
    auto writer = co_await SSTableWriter::create(path, options_.blockSize(), options_.bloomBitsPerKey());

    auto it = immutableMemtable_->newIterator();
    it.seekToFirst();
    while (it.valid()) {
        // Tombstones are written with a sentinel value to suppress older
        // values in lower-level SSTables until compaction GC.
        if (it.isTombstone()) {
            writer.add(it.key(), SSTABLE_TOMBSTONE);
        } else {
            writer.add(it.key(), it.value());
        }
        if (writer.flushAdvised()) {
            co_await writer.flushPending();
        }
        it.next();
    }
    co_await writer.flushPending();

    lsm_log.info("[{}] SSTable write starting for file {}", options_.name, fileNum);
    auto meta = co_await writer.finish();
    lsm_log.info("[{}] SSTable write complete: {} entries, {} bytes", options_.name, meta.entryCount, meta.fileSize);
    meta.fileNumber = fileNum;
    meta.level = 0;
    co_await manifest_->addFile(meta);
    ++flushCount_;

    // Refresh SSTable readers so queries see the new file
    co_await refreshSSTables();
}

seastar::future<> LsmStore::compactAll() {
    // Wait for any in-flight background flush, then flush the active memtable
    if (memtable_) {
        co_await flushMemTable();
    }

    // Reads go on through the compaction: a reader holds its file open, so
    // deleting the file takes nothing from it. The refresh below retires the
    // readers of the files that are gone.
    const auto units = co_await seastar::get_units(compactionMutex_, 1);
    co_await compaction_->compactAll();
    co_await refreshSSTables();
}

seastar::future<std::vector<backup::CapturedFile>> LsmStore::snapshotTo(const std::string& destDir,
                                                                        const std::string& relPrefix,
                                                                        const std::string& component, int shardId,
                                                                        bool flush) {
    std::vector<backup::CapturedFile> captured;
    if (!isOpen() || !manifest_) {
        co_return captured;
    }

    co_await seastar::recursive_touch_directory(destDir);
    co_await seastar::recursive_touch_directory(destDir + "/wal");

    // Non-blocking flush: rotate memtable briefly under flushMutex_ (<1ms),
    // then wait for SSTable creation OUTSIDE flushMutex_ so concurrent writers
    // and compactions are never paused.
    if (flush) {
        if (flushFuture_ && !flushFuture_->available()) {
            try {
                co_await flushFuture_->get_future();
            } catch (...) {}
        }
        if (wal_) {
            co_await wal_->sync();
        }
        std::optional<seastar::future<>> bgFlush;
        {
            auto flushUnits = co_await seastar::get_units(flushMutex_, 1);
            co_await recoverWriteStateLocked();
            co_await waitForFlush();
            if (preFlushHook_) {
                co_await preFlushHook_();
            }
            if (!memtable_->empty()) {
                co_await beginMemtableFlush();
                flushFuture_.emplace(finishImmutableFlush());
                bgFlush.emplace(flushFuture_->get_future());
            }
        }
        if (bgFlush) {
            co_await std::move(*bgFlush);
        }
    }

    // Pre-sync the active WAL outside flushMutex_ so the critical section below
    // does almost zero I/O.
    if (wal_) {
        co_await wal_->sync();
    }

    // Minimal critical section under flushMutex_ ONLY (never acquires compactionMutex_):
    //   1. Pin all live SSTables and any rotated immutable WAL against unlinking
    //      via snapshotPinCount_.
    //   2. Snapshot in-memory MANIFEST bytes + live SSTable list.
    //   3. Copy any active WAL bytes (typically 0 bytes or a few KiB after the
    //      non-blocking rotation above) so IndexWAL's partial DMA tail block
    //      cannot be rewritten mid-copy.
    // All SSTable hardlinking, MANIFEST fsync/dir-sync, and immutable WAL copying
    // run AFTER flushMutex_ is released!
    std::string manifestBytes;
    std::vector<SSTableMetadata> liveFiles;
    std::optional<std::string> immWalPath;
    bool pinned = false;
    std::exception_ptr err;

    try {
        {
            auto flushUnits = co_await seastar::get_units(flushMutex_, 1);
            co_await recoverWriteStateLocked();
            if (preFlushHook_ && !flush) {
                co_await preFlushHook_();
            }
            if (wal_) {
                co_await wal_->sync();
            }

            // Under heavy concurrent writes, the active WAL can accumulate several MiB
            // while the first SSTable flush ran above. If flush is enabled and no
            // immutable memtable is active, do a <1ms WAL rotation so the large WAL
            // becomes an immutable file copied completely OUTSIDE flushMutex_.
            if (flush && wal_ && !immutableMemtable_ && !flushFuture_ && !memtable_->empty()) {
                const std::string curWal = wal_->currentPath();
                if (!curWal.empty() && co_await seastar::file_exists(curWal) &&
                    co_await seastar::file_size(curWal) > 64ULL * 1024) {
                    co_await beginMemtableFlush();
                    flushFuture_.emplace(finishImmutableFlush());
                }
            }

            ++snapshotPinCount_;
            pinned = true;

            manifestBytes = manifest_->serializeSnapshotFileBytes();
            liveFiles = manifest_->files();
            immWalPath = immutableWalPath_;
            const std::string activeWalPath = wal_ ? wal_->currentPath() : std::string{};

            if (!activeWalPath.empty() && co_await seastar::file_exists(activeWalPath)) {
                uint64_t walSz = co_await seastar::file_size(activeWalPath);
                if (walSz > 0) {
                    std::string walBase = std::filesystem::path(activeWalPath).filename().string();
                    uint64_t copied = co_await backup::copyFileDma(activeWalPath, destDir + "/wal/" + walBase, walSz);
                    if (copied > 0) {
                        captured.push_back(backup::CapturedFile{
                            .relPath = relPrefix + "/wal/" + walBase,
                            .component = component,
                            .shard = shardId,
                            .size = copied,
                            .immutable = false,
                        });
                    }
                }
            }
        }
        // --- flushMutex_ is RELEASED here: writers and compactions run at 100% speed! ---

        for (const auto& meta : liveFiles) {
            std::string srcSst = sstFilename(meta.fileNumber);
            std::string baseName = std::filesystem::path(srcSst).filename().string();
            std::string dstSst = destDir + "/" + baseName;
            uint64_t sz = co_await backup::hardlinkOrCopyFile(srcSst, dstSst);
            captured.push_back(backup::CapturedFile{
                .relPath = relPrefix + "/" + baseName,
                .component = component,
                .shard = shardId,
                .size = sz,
                .immutable = true,
            });
        }

        co_await backup::writeFileAtomicDma(destDir + "/MANIFEST", manifestBytes);
        captured.push_back(backup::CapturedFile{
            .relPath = relPrefix + "/MANIFEST",
            .component = component,
            .shard = shardId,
            .size = manifestBytes.size(),
            .immutable = false,
        });

        if (immWalPath && co_await seastar::file_exists(*immWalPath)) {
            uint64_t immSz = co_await seastar::file_size(*immWalPath);
            if (immSz > 0) {
                std::string immBase = std::filesystem::path(*immWalPath).filename().string();
                uint64_t copied = co_await backup::copyFileDma(*immWalPath, destDir + "/wal/" + immBase, immSz);
                if (copied > 0) {
                    captured.push_back(backup::CapturedFile{
                        .relPath = relPrefix + "/wal/" + immBase,
                        .component = component,
                        .shard = shardId,
                        .size = copied,
                        .immutable = false,
                    });
                }
            }
        }
    } catch (...) {
        err = std::current_exception();
    }

    if (pinned) {
        co_await releaseSnapshotPin();
    }
    if (err) {
        std::rethrow_exception(err);
    }

    co_return captured;
}

}  // namespace timestar::index
