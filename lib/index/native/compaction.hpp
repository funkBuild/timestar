#pragma once

#include "manifest.hpp"
#include "sstable.hpp"

#include <cstdint>
#include <functional>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <string>
#include <vector>

namespace timestar::index {

// Configuration for the compaction engine.
struct CompactionConfig {
    uint32_t level0Threshold = 4;  // Trigger L0 compaction when this many L0 files exist
    // Tiered policy for L1: when it accumulates this many files, they are
    // merged into the next level. L2 moves into L3 a column at a time,
    // where this many of its files cover one key.
    uint32_t levelThreshold = 8;
    // L3, the last level, is one sorted run: files that do not overlap. A job
    // into it rewrites only the part of L3 beneath the L2 files it takes, so
    // that a large store is not rewritten whole each time. An output is cut
    // when its data reaches maxFileBytes; a job stops taking files when its
    // inputs would pass maxJobBytes (it always takes one, with whatever lies
    // beneath it).
    uint64_t maxFileBytes = 64ULL * 1024 * 1024;
    uint64_t maxJobBytes = 256ULL * 1024 * 1024;
    int blockSize = 16384;
    int bloomBitsPerKey = 15;
    uint32_t rateLimitMBps = 0;  // Max compaction write throughput (MB/s). 0 = unlimited.
    uint64_t tombstoneGracePeriodMs =
        10ULL * 24 * 3600 * 1000;  // Drop tombstones older than this (default 10 days). 0 = keep forever.
    // The owning store's block-read limiter, shared with its query readers so
    // compaction input reads are bounded by the same budget. May be null.
    seastar::semaphore* blockReadSemaphore = nullptr;
    // Optional callback to unlink (or defer unlinking) retired input SSTables
    // while an online snapshot is hardlinking live files.
    std::function<seastar::future<>(std::string)> retireFile;
};

// Compaction engine: merges multiple SSTables into fewer, larger SSTables.
// Runs as a Seastar coroutine in the background.
class CompactionEngine {
public:
    static constexpr int kLastLevel = 3;
    struct Stats {
        uint64_t jobs = 0;
        uint64_t inputBytes = 0;       // of all jobs, as files on disk
        uint64_t largestJobBytes = 0;  // inputs of the largest one
    };
    const Stats& stats() const { return stats_; }

    CompactionEngine(std::string dataDir, Manifest& manifest, CompactionConfig config = {});

    // Runs every compaction that is due, one after another.
    seastar::future<> maybeCompact();
    // Runs the most urgent one. False if none was due.
    seastar::future<bool> compactOnce();

    // Force compaction of all data (e.g., for manual compaction).
    seastar::future<> compactAll();

private:
    struct CompactionJob {
        int inputLevel = 0;
        int outputLevel = 1;
        std::vector<SSTableMetadata> inputFiles;
    };

    // Pick files for compaction. Returns nullopt if no compaction needed.
    std::optional<CompactionJob> pickCompaction();
    std::optional<CompactionJob> pickIntoLastLevel();
    // The key that most L2 files cover, and how many do.
    struct Deepest {
        size_t depth = 0;
        std::string point;
    };
    Deepest deepestInL2() const;

    // Execute a compaction job: merge input files, write output, update manifest.
    seastar::future<> doCompaction(CompactionJob job);

    // Build the SSTable filename from a file number.
    std::string sstFilename(uint64_t fileNumber);

    std::string dataDir_;
    Manifest& manifest_;
    CompactionConfig config_;
    Stats stats_;
};

}  // namespace timestar::index
