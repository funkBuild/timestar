#pragma once

#include "write_batch.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <string>
#include <vector>

namespace timestar::index {

class MemTable;

// Write-ahead log for the native index. Ensures MemTable durability.
//
// Record format:
//   record_length   (uint32_t, LE)  - length of CRC + sequence + payload
//   crc32           (uint32_t, LE)  - CRC32 of sequence + payload
//   sequence_number (uint64_t, LE)  - monotonically increasing
//   payload         (variable)      - serialized WriteBatch
//
// Uses Seastar-native DMA I/O with manual alignment for writes.
// No thread-pool crossings (unlike the old seastar::async + std::ofstream pattern).
class IndexWAL {
public:
    ~IndexWAL();
    IndexWAL(IndexWAL&&) noexcept = default;
    IndexWAL& operator=(IndexWAL&&) noexcept = default;

    // Open or create a WAL file in the given directory.
    static seastar::future<IndexWAL> open(std::string directory);

    // Append a write batch to the WAL buffer. Data is made durable by the
    // owner's periodic sync() (bounded window), by rotate(), and by close() —
    // NOT on every append. Callers needing immediate durability call sync().
    seastar::future<> append(const IndexWriteBatch& batch);

    // Synchronous fast path: serializes `batch` into the WAL buffer and updates
    // sequence/accounting. Returns true when complete, or false if the buffer
    // reached BACKPRESSURE_BYTES and the caller must co_await flushBackpressure().
    bool tryAppend(const IndexWriteBatch& batch);
    seastar::future<> flushBackpressure();
    bool flushBufferDue() const { return buffer_.size() >= BUFFER_CAPACITY; }

    // Make everything appended so far durable (flush buffer + padded tail +
    // fsync) without disturbing append state. Cheap no-op when clean.
    //
    // A group commit: one round is in flight at a time, it covers every record
    // appended before it started, and a caller whose records were covered by a
    // round returns without running another. However many writers are waiting,
    // they share the next round.
    seastar::future<> sync();
    // Rounds of sync() that reached the disk (tests, metrics).
    uint64_t syncRounds() const { return syncRounds_; }
    // Test seam: off, a round never waits for the writers of the last one.
    void setGatherEnabled(bool enabled) { gatherEnabled_ = enabled; }

    // Writes the buffer to the file if it has filled (no fsync). The owner
    // calls this after each append, outside whatever serialises its writers.
    seastar::future<> flushIfDue();

    // Replay all records into a MemTable. Used during recovery.
    // Does NOT delete replayed files — the caller must first make the replayed
    // data durable (flush to SSTable), then call purgeReplayedFiles().
    seastar::future<uint64_t> replay(MemTable& target);

    // Delete older WAL generations consumed by replay(). Only call after the
    // replayed data has been made durable elsewhere (e.g. SSTable flush).
    seastar::future<> purgeReplayedFiles();

    // Rotate: close current WAL, start a new file.
    // Returns the path of the old WAL file (caller can delete after flush).
    seastar::future<std::string> rotate();

    // Delete a WAL file by path (after MemTable has been flushed to SSTable).
    static seastar::future<> deleteFile(const std::string& path);

    seastar::future<> close();

    uint64_t sequenceNumber() const { return sequence_; }

    // Record bytes appended to the current generation since it began (the last
    // rotate(), or open()). Lets the owner bound WAL growth for workloads that
    // overwrite the same keys and so never fill a memtable.
    uint64_t bytesSinceRotate() const { return bytesSinceRotate_; }
    const std::string& currentPath() const { return currentPath_; }

private:
    friend struct NativeIndexTestAccess;
    IndexWAL() = default;

    // Open/reopen the Seastar DMA file for the current WAL.
    seastar::future<> openFile();

    std::string directory_;
    std::string currentPath_;
    std::vector<std::string> oldWalPaths_;  // Older WAL generations found on open(), replayed before current
    uint64_t sequence_ = 0;
    uint64_t walGeneration_ = 0;

    // Seastar DMA file handle and write positions
    std::optional<seastar::file> walFile_;
    uint64_t writePos_ = 0;     // Logical bytes written (for truncate)
    uint64_t dmaWritePos_ = 0;  // Physical DMA-aligned write offset
    // sync() zero-fills a stretch of the file ahead of the log so that the
    // rounds after it overwrite written blocks instead of growing the file
    // (see sync()). The file holds written blocks up to zeroedEnd_.
    uint64_t zeroedEnd_ = 0;
    uint64_t posAtLastRound_ = 0;  // dmaWritePos_ at the previous sync round
    static constexpr size_t ZERO_AHEAD_MIN_BYTES = 1024 * 1024;
    static constexpr size_t ZERO_AHEAD_MAX_BYTES = 4 * 1024 * 1024;
    size_t dmaAlignment_ = 4096;

    // Write buffer — accumulates records, flushed on sync()/rotate()/close() or when full.
    // WAL files are typically small (< 4MB before MemTable flush triggers rotation).
    // Large buffer minimizes DMA write frequency during bulk insert bursts.
    std::string buffer_;
    std::string flushing_;  // The records a flush in progress took from buffer_ (swapped, not copied)
    std::string tailBuf_;   // Partial DMA block from previous flush (avoids disk read-back)
    static constexpr size_t BUFFER_CAPACITY = 1024 * 1024;  // 1 MB
    // A full buffer is written out by flushIfDue(); an append itself waits for
    // the disk only once this much has piled up.
    static constexpr size_t BACKPRESSURE_BYTES = 8 * BUFFER_CAPACITY;

    // Serializes flushBuffer/flushTail/sync/rotate/close against each other.
    // Coroutines interleave at every co_await on the same shard; two in-flight
    // flushes would both compute write offsets from a stale dmaWritePos_ and
    // corrupt the log (unique_ptr keeps IndexWAL movable).
    std::unique_ptr<seastar::semaphore> writeSem_ = std::make_unique<seastar::semaphore>(1);
    bool needsSync_ = false;     // Set on append; cleared when a sync/rotate/close makes data durable
    uint64_t appendCount_ = 0;   // records appended since open()
    uint64_t durableCount_ = 0;  // of those, how many a completed sync() round has covered
    uint64_t syncRounds_ = 0;

    // Gathering (see gatherWriters()). Heap-held so IndexWAL stays movable.
    struct Gather {
        size_t waiting = 0;                      // callers inside sync()
        size_t expected = 0;                     // how many there were when the last round ended
        std::optional<seastar::promise<>> full;  // set while a round waits for them
        std::chrono::steady_clock::duration lastRound{};
        uint32_t skip = 0;     // rounds still to run without waiting
        uint32_t backoff = 0;  // how many the last fruitless wait cost
    };
    std::unique_ptr<Gather> gather_ = std::make_unique<Gather>();
    bool gatherEnabled_ = true;
    static constexpr std::chrono::microseconds GATHER_TICK_MIN{50};
    static constexpr std::chrono::microseconds GATHER_TICK_MAX{500};
    seastar::future<> gatherWriters();
    uint64_t bytesSinceRotate_ = 0;

    seastar::future<> flushBuffer();
    seastar::future<> flushTail();  // Write remaining partial DMA block before close/rotate
    seastar::future<> flushIfDueSlow();

    // Replay a single WAL file into the target MemTable. Returns records replayed.
    seastar::future<uint64_t> replayOneFile(const std::string& path, MemTable& target);

    static uint32_t computeCrc32(const char* data, size_t len);
    static std::string walFileName(const std::string& dir, uint64_t generation);
};

}  // namespace timestar::index
