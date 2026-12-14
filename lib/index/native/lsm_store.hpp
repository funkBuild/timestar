#pragma once

#include "block_cache.hpp"
#include "compaction.hpp"
#include "index_wal.hpp"
#include "manifest.hpp"
#include "memtable.hpp"
#include "merge_iterator.hpp"
#include "snapshot_io.hpp"
#include "sstable.hpp"
#include "write_batch.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/timer.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::index {

// Everything one LSM instance needs to know about where it lives and how big
// it may grow. The size knobs are callables because the index's are read from
// the global config at use time, and tests change that config while a store
// is open.
struct LsmOptions {
    std::string directory;     // absolute; holds the manifest, *.sst and wal/
    std::string name = "lsm";  // log label
    int shardId = 0;
    std::function<size_t()> writeBufferSize;  // memtable bytes that trigger a flush
    std::function<int()> blockSize;
    std::function<int()> bloomBitsPerKey;
    CompactionConfig compaction;
    // Flush once the active WAL generation holds this many record bytes, even
    // when the memtable is far below writeBufferSize. 0 = disabled.
    //
    // A memtable only grows with NEW keys (an overwrite replaces the value in
    // place), so a small keyspace rewritten continuously never reaches the
    // memtable threshold: the WAL would grow without bound and take that long
    // to replay. This bounds it.
    //
    // Both limits are where a flush STARTS. While the previous one (with the
    // compaction behind it) is still running, writers carry on until the log
    // holds twice its limit, or both memtables together two write buffers.
    uint64_t maxWalBytes = 0;
    std::chrono::milliseconds walSyncInterval{100};  // background durability bound; 0 = no timer
};

// A sorted, durable key-value store: memtable + WAL + SSTables + manifest +
// compaction, on Seastar DMA I/O, single shard.
//
// This is the engine NativeIndex was built around, extracted so a second,
// fully separate instance (the document store) can run on the same shard. Two
// instances share nothing: each has its own directory, memtables, WAL, block
// cache, read limiter and compaction engine.
//
// Deletes are tombstones; a value of exactly one NUL byte is the on-disk
// tombstone sentinel, so callers must never store that as a value.
class LsmStore {
public:
    // fn receives (key, value) and returns true to continue, false to stop.
    using ScanCallback = std::function<bool(std::string_view key, std::string_view value)>;
    // Runs with the flush mutex held, immediately before a memtable is frozen.
    // The owner stages whatever derived state must ride in that memtable via
    // appendAndApplyLocked().
    using PreFlushHook = std::function<seastar::future<>()>;

    explicit LsmStore(size_t blockCacheBytes);
    ~LsmStore();

    LsmStore(const LsmStore&) = delete;
    LsmStore& operator=(const LsmStore&) = delete;

    // Replays the WAL, opens SSTables, makes replayed data durable, arms the
    // background sync timer.
    seastar::future<> open(LsmOptions options);
    bool isOpen() const { return static_cast<bool>(memtable_); }

    // Shutdown is three steps so an owner can interleave its own (the index
    // writes a clean-shutdown marker between the flush and the file close):
    //   stopBackgroundSync(); flushMemTable(); closeFiles();
    void cancelSyncTimer() { walSyncTimer_.cancel(); }
    seastar::future<> closeSyncGate();
    seastar::future<> stopBackgroundSync() {
        cancelSyncTimer();
        return closeSyncGate();
    }
    seastar::future<> closeFiles();

    void setPreFlushHook(PreFlushHook hook) { preFlushHook_ = std::move(hook); }

    // --- Reads ---
    seastar::future<std::optional<std::string>> get(std::string_view key);
    // Synchronous zero-copy lookup when resolved from MemTables or cached
    // SSTable blocks. Returns true when resolved (with `found` set and `out`
    // pointing into MemTable/BlockCache storage until the next mutation or
    // suspension); returns false on block cache miss (caller falls back to get()).
    bool tryGetView(std::string_view key, std::string_view& out, bool& found) const;
    seastar::future<bool> exists(std::string_view key);
    // All live keys starting with `prefix`, in key order.
    seastar::future<> prefixScan(const std::string& prefix, ScanCallback fn);
    // All live keys in [start, end), in key order. Empty `end` = unbounded.
    // Resumable: to continue after a stop, call again with the last key seen
    // plus one NUL byte as `start`.
    seastar::future<> scanRange(const std::string& start, const std::string& end, ScanCallback fn);
    // The same keys, [start, end), in DESCENDING order. Empty `end` =
    // unbounded above. Resumable: continue with the last key seen as `end`.
    seastar::future<> scanRangeReverse(const std::string& start, const std::string& end, ScanCallback fn);

    // Zero-coroutine synchronous ascending scan over [start, end) when all
    // intersecting SSTable blocks are in BlockCache and preemption does not
    // interrupt the scan. Returns true when complete (or `fn` returned false);
    // returns false on cache miss, >8 sources, or preemption so caller falls
    // back to async scanRange() (discarding any partial output).
    template <class Fn>
    bool tryScanRangeSync(std::string_view start, std::string_view end, Fn&& fn) const {
        const bool memtableEmpty = memtable_->empty();
        const bool immutableEmpty = !immutableMemtable_ || immutableMemtable_->empty();
        const ReadSet& files = *readSet_;

        auto mayIntersect = [&](const SSTableMetadata& meta) {
            if (!end.empty() && !meta.minKey.empty() && meta.minKey >= end) {
                return false;
            }
            if (!start.empty() && !meta.maxKey.empty() && meta.maxKey < start) {
                return false;
            }
            return true;
        };

        size_t lastFirst = files.lastLevel.size();
        size_t lastEnd = 0;
        for (size_t i = 0; i < files.lastLevel.size(); ++i) {
            if (mayIntersect(files.lastLevel[i]->metadata())) {
                if (lastFirst == files.lastLevel.size()) {
                    lastFirst = i;
                }
                lastEnd = i + 1;
            }
        }

        size_t totalSources = (memtableEmpty ? 0 : 1) + (immutableEmpty ? 0 : 1) + (lastFirst < lastEnd ? 1 : 0);
        for (const auto& reader : files.overlapping) {
            if (mayIntersect(reader->metadata())) {
                ++totalSources;
            }
        }
        if (totalSources == 0) {
            return true;
        }
        static constexpr size_t kMaxSyncSources = 8;
        if (totalSources > kMaxSyncSources) {
            return false;
        }

        struct SyncSource {
            MemTable::Iterator memIter;
            std::optional<SSTableReader::Iterator> sstIter;
            const std::vector<std::shared_ptr<SSTableReader>>* lastLevel = nullptr;
            size_t runIdx = 0;
            size_t runEnd = 0;
            int priority = 0;

            bool trySkipEmpty() {
                while (!sstIter->valid() && runIdx + 1 < runEnd) {
                    ++runIdx;
                    sstIter.emplace((*lastLevel)[runIdx].get());
                    if (!sstIter->trySeekToFirst()) {
                        return false;
                    }
                }
                return true;
            }
            bool trySeek(std::string_view target) {
                if (!sstIter->trySeek(target)) {
                    return false;
                }
                return sstIter->valid() || runIdx + 1 >= runEnd || trySkipEmpty();
            }
            bool tryNext() {
                if (!sstIter->tryNextCached()) {
                    return false;
                }
                return sstIter->valid() || runIdx + 1 >= runEnd || trySkipEmpty();
            }
            bool valid() const { return sstIter ? sstIter->valid() : memIter.valid(); }
            std::string_view key() const { return sstIter ? sstIter->key() : memIter.key(); }
            std::string_view value() const { return sstIter ? sstIter->value() : memIter.value(); }
            bool isTombstone() const {
                if (sstIter) {
                    const auto v = sstIter->value();
                    return v.size() == 1 && v[0] == '\0';
                }
                return memIter.isTombstone();
            }
        };

        std::array<SyncSource, kMaxSyncSources> src;
        size_t numSources = 0;
        if (!memtableEmpty) {
            auto& s = src[numSources++];
            s.memIter = memtable_->newIterator();
            s.priority = 0;
        }
        int nextPriority = 1;
        if (!immutableEmpty) {
            auto& s = src[numSources++];
            s.memIter = immutableMemtable_->newIterator();
            s.priority = nextPriority++;
        }
        for (const auto& reader : files.overlapping) {
            if (mayIntersect(reader->metadata())) {
                auto& s = src[numSources++];
                s.sstIter.emplace(reader.get());
                s.priority = nextPriority;
            }
            ++nextPriority;
        }
        if (lastFirst < lastEnd) {
            auto& s = src[numSources++];
            s.lastLevel = &files.lastLevel;
            s.runIdx = lastFirst;
            s.runEnd = lastEnd;
            s.sstIter.emplace(files.lastLevel[lastFirst].get());
            s.priority = nextPriority;
        }

        auto inRange = [&](std::string_view key) { return end.empty() || key < end; };
        size_t steps = 0;

        if (numSources == 1) {
            auto& only = src[0];
            if (!only.sstIter) {
                only.memIter.seek(start);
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
                    if ((++steps & 31) == 0 && seastar::need_preempt()) [[unlikely]] {
                        return false;
                    }
                }
                return true;
            }
            if (!only.trySeek(start)) {
                return false;
            }
            while (only.valid()) {
                const auto key = only.key();
                if (!inRange(key)) {
                    break;
                }
                const auto val = only.value();
                if (!(val.size() == 1 && val[0] == '\0')) {
                    if (!fn(key, val)) {
                        break;
                    }
                }
                if (!only.tryNext()) {
                    return false;
                }
                if ((++steps & 31) == 0 && seastar::need_preempt()) [[unlikely]] {
                    return false;
                }
            }
            return true;
        }

        for (size_t i = 0; i < numSources; ++i) {
            if (src[i].sstIter) {
                if (!src[i].trySeek(start)) {
                    return false;
                }
            } else {
                src[i].memIter.seek(start);
            }
        }

        static thread_local std::string tlCurrentKey;
        while (true) {
            SyncSource* winner = nullptr;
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
                return true;
            }
            const std::string_view winKey = winner->key();
            if (!inRange(winKey)) {
                return true;
            }
            if (!winner->isTombstone() && !fn(winKey, winner->value())) {
                return true;
            }
            tlCurrentKey.assign(winKey);
            for (size_t i = 0; i < numSources; ++i) {
                auto& source = src[i];
                if (source.valid() && source.key() == tlCurrentKey) {
                    if (source.sstIter) {
                        if (!source.tryNext()) {
                            return false;
                        }
                    } else {
                        source.memIter.next();
                    }
                }
            }
            if ((++steps & 31) == 0 && seastar::need_preempt()) [[unlikely]] {
                return false;
            }
        }
    }

    // Zero-coroutine synchronous descending scan over [start, end).
    template <class Fn>
    bool tryScanRangeReverseSync(std::string_view start, std::string_view end, Fn&& fn) const {
        const bool memtableEmpty = memtable_->empty();
        const bool immutableEmpty = !immutableMemtable_ || immutableMemtable_->empty();
        const ReadSet& files = *readSet_;

        auto mayIntersect = [&](const SSTableMetadata& meta) {
            if (!end.empty() && !meta.minKey.empty() && meta.minKey >= end) {
                return false;
            }
            if (!start.empty() && !meta.maxKey.empty() && meta.maxKey < start) {
                return false;
            }
            return true;
        };

        size_t lastFirst = files.lastLevel.size();
        size_t lastEnd = 0;
        for (size_t i = 0; i < files.lastLevel.size(); ++i) {
            if (mayIntersect(files.lastLevel[i]->metadata())) {
                if (lastFirst == files.lastLevel.size()) {
                    lastFirst = i;
                }
                lastEnd = i + 1;
            }
        }

        size_t totalSources = (memtableEmpty ? 0 : 1) + (immutableEmpty ? 0 : 1) + (lastFirst < lastEnd ? 1 : 0);
        for (const auto& reader : files.overlapping) {
            if (mayIntersect(reader->metadata())) {
                ++totalSources;
            }
        }
        if (totalSources == 0) {
            return true;
        }
        static constexpr size_t kMaxSyncSources = 8;
        if (totalSources > kMaxSyncSources) {
            return false;
        }

        struct SyncRevSource {
            MemTable::Iterator memIter;
            std::optional<SSTableReader::ReverseIterator> sstIter;
            const std::vector<std::shared_ptr<SSTableReader>>* lastLevel = nullptr;
            size_t runFirst = 0;
            size_t runIdx = 0;
            int priority = 0;

            bool trySkipEmpty() {
                while (!sstIter->valid() && runIdx > runFirst) {
                    --runIdx;
                    sstIter.emplace((*lastLevel)[runIdx].get());
                    if (!sstIter->trySeekBefore({})) {
                        return false;
                    }
                }
                return true;
            }
            bool trySeekBefore(std::string_view bound) {
                if (!sstIter->trySeekBefore(bound)) {
                    return false;
                }
                return sstIter->valid() || runIdx <= runFirst || trySkipEmpty();
            }
            bool tryPrev() {
                if (!sstIter->tryPrev()) {
                    return false;
                }
                return sstIter->valid() || runIdx <= runFirst || trySkipEmpty();
            }
            bool valid() const { return sstIter ? sstIter->valid() : memIter.valid(); }
            std::string_view key() const { return sstIter ? sstIter->key() : memIter.key(); }
            std::string_view value() const { return sstIter ? sstIter->value() : memIter.value(); }
            bool isTombstone() const {
                if (sstIter) {
                    const auto v = sstIter->value();
                    return v.size() == 1 && v[0] == '\0';
                }
                return memIter.isTombstone();
            }
        };

        std::array<SyncRevSource, kMaxSyncSources> src;
        size_t numSources = 0;
        if (!memtableEmpty) {
            auto& s = src[numSources++];
            s.memIter = memtable_->newIterator();
            s.priority = 0;
        }
        int nextPriority = 1;
        if (!immutableEmpty) {
            auto& s = src[numSources++];
            s.memIter = immutableMemtable_->newIterator();
            s.priority = nextPriority++;
        }
        for (const auto& reader : files.overlapping) {
            if (mayIntersect(reader->metadata())) {
                auto& s = src[numSources++];
                s.sstIter.emplace(reader.get());
                s.priority = nextPriority;
            }
            ++nextPriority;
        }
        if (lastFirst < lastEnd) {
            auto& s = src[numSources++];
            s.lastLevel = &files.lastLevel;
            s.runFirst = lastFirst;
            s.runIdx = lastEnd - 1;
            s.sstIter.emplace(files.lastLevel[lastEnd - 1].get());
            s.priority = nextPriority;
        }

        size_t steps = 0;
        if (numSources == 1) {
            auto& only = src[0];
            if (!only.sstIter) {
                only.memIter.seekBefore(end);
                while (only.memIter.valid()) {
                    const auto key = only.memIter.key();
                    if (key < start) {
                        break;
                    }
                    if (!only.memIter.isTombstone()) {
                        if (!fn(key, only.memIter.value())) {
                            break;
                        }
                    }
                    only.memIter.prev();
                    if ((++steps & 31) == 0 && seastar::need_preempt()) [[unlikely]] {
                        return false;
                    }
                }
                return true;
            }
            if (!only.trySeekBefore(end)) {
                return false;
            }
            while (only.valid()) {
                const auto key = only.key();
                if (key < start) {
                    break;
                }
                const auto val = only.value();
                if (!(val.size() == 1 && val[0] == '\0')) {
                    if (!fn(key, val)) {
                        break;
                    }
                }
                if (!only.tryPrev()) {
                    return false;
                }
                if ((++steps & 31) == 0 && seastar::need_preempt()) [[unlikely]] {
                    return false;
                }
            }
            return true;
        }

        for (size_t i = 0; i < numSources; ++i) {
            if (src[i].sstIter) {
                if (!src[i].trySeekBefore(end)) {
                    return false;
                }
            } else {
                src[i].memIter.seekBefore(end);
            }
        }

        static thread_local std::string tlCurrentRevKey;
        while (true) {
            SyncRevSource* winner = nullptr;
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
                return true;
            }
            const std::string_view winKey = winner->key();
            if (winKey < start) {
                return true;
            }
            if (!winner->isTombstone() && !fn(winKey, winner->value())) {
                return true;
            }
            tlCurrentRevKey.assign(winKey);
            for (size_t i = 0; i < numSources; ++i) {
                auto& source = src[i];
                if (source.valid() && source.key() == tlCurrentRevKey) {
                    if (source.sstIter) {
                        if (!source.tryPrev()) {
                            return false;
                        }
                    } else {
                        source.memIter.prev();
                    }
                }
            }
            if ((++steps & 31) == 0 && seastar::need_preempt()) [[unlikely]] {
                return false;
            }
        }
    }

    // --- Writes ---
    // A batch is atomic: one WAL record, applied to the memtable as a unit.
    // Returns once the batch is staged in the WAL buffer and visible to reads;
    // call syncDurable() to wait for it to reach disk.
    seastar::future<> put(const std::string& key, const std::string& value);
    seastar::future<> remove(const std::string& key);
    seastar::future<> writeBatch(const IndexWriteBatch& batch);
    // The same, taking the batch over instead of copying it (a batch carries
    // its values, so the copy is the size of the write).
    seastar::future<> writeBatch(IndexWriteBatch&& batch);

    // Wait until everything appended so far is durable. Concurrent callers
    // share fsync rounds: one round is in flight at a time, and a caller that
    // arrives during it is covered by the next one, however many are waiting.
    seastar::future<> syncDurable();

    // --- Flush / compaction ---
    seastar::future<> maybeFlushMemTable();  // background SSTable write; returns after the swap
    seastar::future<> flushMemTable();       // blocks until the memtable is in an SSTable
    seastar::future<> compactAll();

    // --- For an owner that stages derived state under the flush mutex ---
    seastar::semaphore& flushMutex() { return flushMutex_; }
    bool needsWriteRecovery() const { return pendingWrite_.has_value() || rotationPending_; }
    seastar::future<> recoverWriteStateLocked();                           // flushMutex_ held
    seastar::future<> appendAndApplyLocked(const IndexWriteBatch& batch);  // flushMutex_ held
    seastar::future<> appendAndApplyLocked(IndexWriteBatch&& batch);       // flushMutex_ held

    // --- Introspection ---
    const std::string& directory() const { return options_.directory; }
    std::string sstFilename(uint64_t fileNumber) const;
    size_t sstableCount() const { return manifest_ ? manifest_->files().size() : 0; }
    uint64_t sstableBytes() const;
    size_t memtableEntries() const { return memtable_ ? memtable_->size() : 0; }
    size_t memtableBytes() const { return memtable_ ? memtable_->approximateMemoryUsage() : 0; }
    uint64_t walBytesSinceRotate() const { return wal_ ? wal_->bytesSinceRotate() : 0; }
    uint64_t flushCount() const { return flushCount_; }
    const BlockCache& blockCache() const { return blockCache_; }
    const CompactionEngine::Stats& compactionStats() const {
        static const CompactionEngine::Stats kNone;
        return compaction_ ? compaction_->stats() : kNone;
    }
    // Every live file, for tests.
    const std::vector<SSTableMetadata>& files() const { return manifest_->files(); }

    // Create an online, point-in-time consistent snapshot in destDir.
    // Hardlinks immutable SSTables, writes a clean v2 MANIFEST, and copies any
    // active WAL records while holding flushMutex_ -> compactionMutex_ briefly.
    seastar::future<std::vector<backup::CapturedFile>> snapshotTo(const std::string& destDir,
                                                                  const std::string& relPrefix,
                                                                  const std::string& component, int shardId,
                                                                  bool flush = true);

private:
    friend struct NativeIndexTestAccess;
    friend struct LsmStoreTestAccess;

    template <class InRange>
    seastar::future<> scanImpl(const std::string& start, const std::string& end, InRange inRange, ScanCallback fn);

    seastar::future<> doFlushImmutableMemTable();  // background flush work
    seastar::future<> beginMemtableFlush();        // flushMutex_ held; rotate before swapping
    seastar::future<> finishImmutableFlush();      // sole owner, or flushMutex_ held after waiting
    seastar::future<> waitForFlush();              // flushMutex_ held; retries a failed flush
    seastar::future<> maybeFlushMemTableSlow();
    seastar::future<> writeBatchSlow(IndexWriteBatch batch);
    seastar::future<> finishBackpressureWrite(seastar::semaphore_units<> units);
    seastar::future<> postWriteFlush();
    bool flushDue() const;
    // The memtables together, or the log, hold twice their limit: past this a
    // writer waits for the previous flush instead of letting them grow.
    bool flushOverdue() const;

    // Incremental: opens new files, retires removed ones.
    seastar::future<> refreshSSTables();
    seastar::future<> drainPendingCloseReaders(bool force);

    LsmOptions options_;
    PreFlushHook preFlushHook_;

    // shared_ptr: scan sources co-own the memtables so a background flush
    // completing (immutableMemtable_.reset()) or a concurrent swap can't
    // destroy the map under a suspended scan.
    std::shared_ptr<MemTable> memtable_;
    std::shared_ptr<MemTable> immutableMemtable_;  // being flushed to an SSTable in the background
    // Retained through SST/manifest/unlink failures; never replace this pair
    // until its WAL has been durably retired.
    std::optional<std::string> immutableWalPath_;
    bool rotationPending_ = false;
    // An append can fail after buffering its record, or application can fail
    // after only some map allocations. Replay this batch before later writes.
    std::optional<IndexWriteBatch> pendingWrite_;

    // shared_future: several coroutines may wait on the same in-flight flush.
    // Guarded by flushMutex_ for the swap/rotate/schedule region.
    std::optional<seastar::shared_future<>> flushFuture_;
    // A writer is on its way to swapping the memtable (maybeFlushMemTable).
    bool flushStarting_ = false;

    // Compactions run beside the flushes, in one fiber of their own, so that a
    // chain of them never holds up a memtable. compacting_ is that fiber;
    // compactionMutex_ is held for each job, by it or by an explicit
    // compactAll(). Safe because which file is newer is decided by level
    // (newerFile()): a flush that finishes during a compaction adds to L0,
    // above everything the compaction touches.
    std::optional<seastar::shared_future<>> compacting_;
    seastar::semaphore compactionMutex_{1};
    bool compactionWanted_ = false;  // a flush finished since the fiber last looked
    bool closing_ = false;
    void scheduleCompaction();
    seastar::future<> compactionLoop();
    seastar::future<> runDueCompactions();  // in the caller's fiber; failures are the caller's
    seastar::future<> waitForCompactions();
    // Flushes faster than L0 is compacted leave more and more files for every
    // read to look in. At this many a flush waits for the compactor.
    static constexpr size_t kMaxL0Files = 24;
    seastar::condition_variable compactionDone_;
    // One refresh at a time: each opens files, and replaces the read set.
    seastar::semaphore refreshMutex_{1};

    // Serializes the check -> swap -> rotate -> schedule region. Two coroutines
    // crossing the threshold concurrently would both swap memtable_ into
    // immutableMemtable_, destroying unflushed data and double-rotating the WAL.
    seastar::semaphore flushMutex_{1};

    // append() only buffers, so without this an acknowledged write could sit
    // in user-space memory indefinitely. The gate drains an in-flight sync
    // before the files close.
    seastar::timer<> walSyncTimer_;
    seastar::gate walSyncGate_;

    std::unique_ptr<IndexWAL> wal_;
    std::unique_ptr<Manifest> manifest_;
    std::unique_ptr<CompactionEngine> compaction_;
    // shared_ptr for lifetime safety across co_await in get/exists/scan.
    std::map<uint64_t, std::shared_ptr<SSTableReader>> sstableReaders_;
    // The same readers as a read looks at them. Replaced, never changed, so
    // a read keeps one by copying one pointer.
    struct ReadSet {
        // Files that may overlap each other, newest first (newerFile()).
        std::vector<std::shared_ptr<SSTableReader>> overlapping;
        // The last level: no two overlap, in key order, older than the rest.
        std::vector<std::shared_ptr<SSTableReader>> lastLevel;
        // The one file of the last level that can hold `key`, or nullptr.
        const std::shared_ptr<SSTableReader>* lastLevelFileFor(std::string_view key) const;
        size_t size() const { return overlapping.size() + lastLevel.size(); }
    };
    std::shared_ptr<const ReadSet> readSet_ = std::make_shared<const ReadSet>();
    void rebuildReadSet(std::vector<SSTableMetadata> files);
    // The newest version of `key` in the files, tombstones included.
    // Synchronous fast path when every checked file resolves from range/bloom/cache.
    seastar::future<std::optional<std::string>> getFromFiles(std::string_view key);
    seastar::future<std::optional<std::string>> getFromFilesSlow(std::string key, uint64_t keyHash,
                                                                 std::shared_ptr<const ReadSet> files,
                                                                 size_t startOverlap, bool inLastLevel,
                                                                 size_t missBlock);
    // Readers dropped from sstableReaders_ that in-flight scans may still hold.
    // Snapshotting the shared_ptr protects the object but an eager close()
    // would pull the fd out from under a suspended scan; these are closed only
    // once the last external reference is gone.
    std::vector<std::shared_ptr<SSTableReader>> pendingCloseReaders_;

    BlockCache blockCache_;
    // Limits concurrent cache-miss block reads (DMA I/O) for THIS store.
    seastar::semaphore blockReadSemaphore_{16};

    // Online snapshot file-pinning: while snapshotPinCount_ > 0, obsolete
    // SSTables and rotated WALs are queued in deferredFileDeletes_ instead of
    // unlinked immediately, allowing snapshotTo() to hardlink SSTables and copy
    // immutable WALs completely outside flushMutex_ and compactionMutex_.
    uint32_t snapshotPinCount_ = 0;
    std::vector<std::string> deferredFileDeletes_;
    seastar::future<> retireObsoleteFile(std::string path);
    seastar::future<> releaseSnapshotPin();

    uint64_t flushCount_ = 0;
};

}  // namespace timestar::index
