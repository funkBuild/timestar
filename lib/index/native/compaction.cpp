#include "compaction.hpp"

#include "merge_iterator.hpp"
#include "sstable.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <format>
#include <memory>
#include <seastar/core/coroutine.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/util/log.hh>

namespace timestar::index {

static seastar::logger compaction_log("timestar.compaction");

// Adapts a synchronous SSTableReader::Iterator to the async IteratorSource interface.
// Borrows the reader (via its iterator) — doCompaction owns the readers so it
// can close() them after the merge finishes (they were previously leaked open).
class SSTableIteratorSource : public IteratorSource {
public:
    SSTableIteratorSource(std::unique_ptr<SSTableReader::Iterator> iter, int priority)
        : iter_(std::move(iter)), priority_(priority) {}

    seastar::future<> seek(std::string_view target) override { co_await iter_->seek(target); }
    seastar::future<> seekToFirst() override { co_await iter_->seekToFirst(); }
    seastar::future<> next() override { return iter_->next(); }
    bool tryNext() override { return iter_->tryNext(); }

    bool valid() const override { return iter_->valid(); }
    std::string_view key() const override { return iter_->key(); }
    std::string_view value() const override { return iter_->value(); }
    // Return false so tombstones pass through to the compaction writer.
    // Compaction handles tombstone GC directly via sentinel value check.
    bool isTombstone() const override { return false; }
    int priority() const override { return priority_; }

private:
    std::unique_ptr<SSTableReader::Iterator> iter_;
    int priority_;
};

CompactionEngine::CompactionEngine(std::string dataDir, Manifest& manifest, CompactionConfig config)
    : dataDir_(std::move(dataDir)), manifest_(manifest), config_(config) {}

std::string CompactionEngine::sstFilename(uint64_t fileNumber) {
    return std::format("{}/idx_{:06}.sst", dataDir_, fileNumber);
}

std::optional<CompactionEngine::CompactionJob> CompactionEngine::pickCompaction() {
    // The level furthest past its threshold, the lower one first when equal.
    // Always taking L0 first starved the rest: while flushes kept it busy L1
    // grew without limit, to be merged in the end by one enormous job.
    const auto urgency = [](size_t files, uint32_t threshold) {
        return static_cast<double>(files) / std::max<uint32_t>(threshold, 1);
    };
    auto l0Files = manifest_.filesAtLevel(0);
    auto l1Files = manifest_.filesAtLevel(1);
    const double l0 = urgency(l0Files.size(), config_.level0Threshold);
    const double l1 = urgency(l1Files.size(), config_.levelThreshold);
    const double l2 = urgency(deepestInL2().depth, config_.levelThreshold);

    // Files leave a level oldest first, so nothing left behind is older than
    // what moved below it, and no more at a time than twice (L0) or once (L1)
    // the threshold: a backlog is worked off in jobs of the usual size.
    const auto oldest = [](std::vector<SSTableMetadata> files, size_t most) {
        std::sort(files.begin(), files.end(),
                  [](const SSTableMetadata& a, const SSTableMetadata& b) { return a.fileNumber < b.fileNumber; });
        files.resize(std::min(files.size(), most));
        return files;
    };
    if (l0 >= 1 && l0 >= l1 && l0 >= l2) {
        return CompactionJob{0, 1, oldest(std::move(l0Files), 2 * static_cast<size_t>(config_.level0Threshold))};
    }
    if (l1 >= 1 && l1 >= l2) {
        return CompactionJob{1, 2, oldest(std::move(l1Files), config_.levelThreshold)};
    }
    if (l2 >= 1) {
        return pickIntoLastLevel();
    }
    return std::nullopt;
}

CompactionEngine::Deepest CompactionEngine::deepestInL2() const {
    const auto files = manifest_.filesAtLevel(2);
    Deepest out;
    // The deepest point is the first key of some file.
    for (const auto& at : files) {
        size_t here = 0;
        for (const auto& file : files) {
            here += file.minKey <= at.minKey && at.minKey <= file.maxKey;
        }
        if (here > out.depth) {
            out.depth = here;
            out.point = at.minKey;
        }
    }
    return out;
}

// L2 is a stack of sorted runs, each cut into files where it has enough of L3
// beneath it (see doCompaction), so the files of successive runs line up in
// columns. When some key is covered by levelThreshold files, that column goes
// down into the part of L3 it covers. A small store has one column, and the
// job is everything.
std::optional<CompactionEngine::CompactionJob> CompactionEngine::pickIntoLastLevel() {
    auto files = manifest_.filesAtLevel(2);
    std::sort(files.begin(), files.end(),
              [](const SSTableMetadata& a, const SSTableMetadata& b) { return a.fileNumber < b.fileNumber; });
    const size_t n = files.size();
    const std::string point = deepestInL2().point;
    const auto covers = [&](size_t i, const std::string& key) {
        return files[i].minKey <= key && key <= files[i].maxKey;
    };

    // A file may only go down together with every older L2 file it overlaps:
    // left behind, that one would sit above newer versions of its keys.
    const auto withOlder = [&](std::vector<char> chosen, size_t i) {
        std::vector<size_t> todo{i};
        while (!todo.empty()) {
            const size_t at = todo.back();
            todo.pop_back();
            if (chosen[at]) {
                continue;
            }
            chosen[at] = 1;
            for (size_t k = 0; k < at; ++k) {
                if (!chosen[k] && files[k].minKey <= files[at].maxKey && files[at].minKey <= files[k].maxKey) {
                    todo.push_back(k);
                }
            }
        }
        return chosen;
    };
    // What a choice costs: its files, and every L3 file between their smallest
    // and largest key — not only those that share a range with one of them,
    // because the outputs may span the gaps and L3 must stay free of overlaps.
    const auto lastLevel = manifest_.filesAtLevel(kLastLevel);
    const auto job = [&](const std::vector<char>& chosen) {
        CompactionJob out{2, kLastLevel, {}};
        const std::string* low = nullptr;
        const std::string* high = nullptr;
        uint64_t bytes = 0;
        for (size_t i = 0; i < n; ++i) {
            if (chosen[i]) {
                low = !low || files[i].minKey < *low ? &files[i].minKey : low;
                high = !high || files[i].maxKey > *high ? &files[i].maxKey : high;
                bytes += files[i].fileSize;
                out.inputFiles.push_back(files[i]);
            }
        }
        for (const auto& below : lastLevel) {
            if (low && below.maxKey >= *low && below.minKey <= *high) {
                bytes += below.fileSize;
                out.inputFiles.push_back(below);
            }
        }
        return std::pair(std::move(out), bytes);
    };

    // The column from its oldest file up, as much of it as the budget allows
    // and at least one file.
    std::vector<char> chosen(n, 0);
    std::optional<CompactionJob> best;
    for (size_t i = 0; i < n; ++i) {
        if (chosen[i] || !covers(i, point)) {
            continue;
        }
        auto more = withOlder(chosen, i);
        auto [candidate, bytes] = job(more);
        if (best && bytes > config_.maxJobBytes) {
            break;
        }
        chosen = std::move(more);
        best = std::move(candidate);
    }
    return best;
}

seastar::future<bool> CompactionEngine::compactOnce() {
    auto job = pickCompaction();
    if (!job) {
        co_return false;
    }
    co_await doCompaction(std::move(*job));
    co_return true;
}

seastar::future<> CompactionEngine::maybeCompact() {
    // Loop until no compaction is picked: a flush can cascade L0→L1, which
    // pushes L1 over its threshold and triggers L1→L2, and so on. Rate
    // limiting applies inside doCompaction for each job.
    while (co_await compactOnce()) {}
}

seastar::future<> CompactionEngine::compactAll() {
    // Merge everything into the last level.
    auto allFiles = manifest_.files();
    if (allFiles.size() <= 1)
        co_return;

    CompactionJob job;
    job.outputLevel = kLastLevel;
    job.inputFiles = std::move(allFiles);
    co_await doCompaction(std::move(job));
}

seastar::future<> CompactionEngine::doCompaction(CompactionJob job) {
    if (job.inputFiles.empty())
        co_return;

    const int outputLevel = job.outputLevel;
    uint64_t jobBytes = 0;
    for (const auto& f : job.inputFiles) {
        jobBytes += f.fileSize;
    }
    ++stats_.jobs;
    stats_.inputBytes += jobBytes;
    stats_.largestJobBytes = std::max(stats_.largestJobBytes, jobBytes);

    // Oldest first.
    std::sort(job.inputFiles.begin(), job.inputFiles.end(),
              [](const SSTableMetadata& a, const SSTableMetadata& b) { return newerFile(b, a); });

    // Open all input SSTables and create iterator sources.
    // Lower priority = newer = wins. Assign decreasing priority so the LAST file
    // (the newest) gets priority 0 and wins duplicate key resolution.
    // Readers are owned here (not by the sources) so they can be close()d after
    // the merge — previously they were never closed, leaking one fd per input
    // file per compaction.
    std::vector<std::unique_ptr<SSTableReader>> inputReaders;
    std::vector<std::unique_ptr<IteratorSource>> sources;
    std::exception_ptr openError;
    try {
        int priority = static_cast<int>(job.inputFiles.size()) - 1;
        for (const auto& fileMeta : job.inputFiles) {
            auto reader =
                co_await SSTableReader::open(sstFilename(fileMeta.fileNumber), nullptr, config_.blockReadSemaphore);
            auto iter = reader->newIterator();
            sources.push_back(std::make_unique<SSTableIteratorSource>(std::move(iter), priority--));
            inputReaders.push_back(std::move(reader));
        }
    } catch (...) {
        openError = std::current_exception();
    }
    if (openError) {
        for (auto& reader : inputReaders) {
            co_await reader->close();
        }
        std::rethrow_exception(openError);
    }

    // Create merge iterator
    MergeIterator merger(std::move(sources));
    co_await merger.seekToFirst();  // SSTable iterators are async (DMA I/O)

    if (!merger.valid()) {
        // All inputs were empty — remove from manifest and delete physical files
        for (auto& reader : inputReaders) {
            co_await reader->close();
        }
        std::vector<uint64_t> toRemove;
        for (const auto& f : job.inputFiles)
            toRemove.push_back(f.fileNumber);
        co_await manifest_.removeFiles(toRemove);
        for (const auto& f : job.inputFiles) {
            auto path = sstFilename(f.fileNumber);
            if (config_.retireFile) {
                co_await config_.retireFile(std::move(path));
            } else if (co_await seastar::file_exists(path)) {
                co_await seastar::remove_file(path);
            }
        }
        co_return;
    }

    // Write the merged output to new SSTables, a new one each time the current
    // one is full. Use higher zstd compression level for compacted output
    // (L1+) — better ratio, acceptable speed.
    const int compressionLevel = (outputLevel >= 1) ? 3 : 1;
    std::vector<SSTableMetadata> outputs;  // finished
    std::vector<std::string> outputPaths;  // begun
    uint64_t outputFileNum = 0;
    std::optional<SSTableWriter> writer;

    // Tombstone GC: determine if tombstones from these input files can be dropped.
    // A tombstone is ONLY safe to drop when:
    //   1. ALL SSTables are included in this compaction (no non-input files exist
    //      that could still contain the key the tombstone deletes), AND
    //   2. All input files were written more than tombstoneGracePeriodMs ago.
    // Without condition (1), dropping a tombstone during partial (L0-only) compaction
    // allows deleted data in L1+ files to "resurrect."
    bool canDropTombstones = false;
    size_t tombstonesDropped = 0;
    // A job into the last level satisfies (1) by itself: it takes every L3 file
    // in its key range, and files it leaves above L3 are newer.
    const bool nothingOlderLeft = outputLevel == kLastLevel || job.inputFiles.size() == manifest_.files().size();
    if (nothingOlderLeft && config_.tombstoneGracePeriodMs > 0) {
        auto nowNs = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
                .count());
        uint64_t graceNs = static_cast<uint64_t>(config_.tombstoneGracePeriodMs) * 1'000'000ULL;
        uint64_t cutoffNs = (nowNs > graceNs) ? nowNs - graceNs : 0;
        canDropTombstones = true;
        for (const auto& f : job.inputFiles) {
            if (f.writeTimestamp == 0 || f.writeTimestamp > cutoffNs) {
                canDropTombstones = false;
                break;
            }
        }
    }

    size_t addCount = 0;
    size_t bytesWritten = 0;
    auto rateStart = std::chrono::steady_clock::now();
    const size_t rateLimitBytesPerSec = static_cast<size_t>(config_.rateLimitMBps) * 1024 * 1024;

    // A file written to L2 is also cut once half a job's worth of L3 lies
    // beneath it, however little it holds itself: taking it down later means
    // rewriting all of that.
    std::vector<SSTableMetadata> beneath;
    if (outputLevel == kLastLevel - 1) {
        beneath = manifest_.filesAtLevel(kLastLevel);
        std::sort(beneath.begin(), beneath.end(),
                  [](const SSTableMetadata& a, const SSTableMetadata& b) { return a.minKey < b.minKey; });
    }
    size_t nextBeneath = 0;
    uint64_t beneathBytes = 0;  // of L3 passed since the current output began

    const auto finishOutput = [&]() -> seastar::future<> {
        co_await writer->flushPending();
        auto meta = co_await writer->finish();
        meta.fileNumber = outputFileNum;
        meta.level = outputLevel;
        outputs.push_back(std::move(meta));
        writer.reset();
    };

    // Wrap the merge/write/manifest section so we can clean up the partial
    // output file if any step fails (no co_await in catch blocks in C++20).
    std::exception_ptr compactionError;
    try {
        while (merger.valid()) {
            auto mergedVal = merger.value();
            if (canDropTombstones && mergedVal.size() == 1 && mergedVal[0] == '\0') {
                ++tombstonesDropped;
                if (seastar::need_preempt() || !merger.tryNext()) {
                    co_await merger.next();
                }
                continue;
            }

            while (nextBeneath < beneath.size() && std::string_view(beneath[nextBeneath].maxKey) < merger.key()) {
                beneathBytes += beneath[nextBeneath++].fileSize;
            }
            if (writer && (writer->dataBytes() >= config_.maxFileBytes || beneathBytes >= config_.maxJobBytes / 2)) {
                co_await finishOutput();
            }
            if (!writer) {
                beneathBytes = 0;
            }
            if (!writer) {
                outputFileNum = manifest_.nextFileNumber();
                outputPaths.push_back(sstFilename(outputFileNum));
                writer.emplace(co_await SSTableWriter::create(outputPaths.back(), config_.blockSize,
                                                              config_.bloomBitsPerKey, compressionLevel));
            }
            bytesWritten += merger.key().size() + merger.value().size();
            writer->add(merger.key(), merger.value());
            ++addCount;
            if (writer->flushAdvised()) {
                co_await writer->flushPending();

                if (rateLimitBytesPerSec > 0) {
                    auto elapsed = std::chrono::steady_clock::now() - rateStart;
                    auto elapsedSec = std::chrono::duration<double>(elapsed).count();
                    if (elapsedSec > 0) {
                        double currentRate = static_cast<double>(bytesWritten) / elapsedSec;
                        if (currentRate > static_cast<double>(rateLimitBytesPerSec)) {
                            double targetSec =
                                static_cast<double>(bytesWritten) / static_cast<double>(rateLimitBytesPerSec);
                            double sleepSec = targetSec - elapsedSec;
                            if (sleepSec > 0.001) {
                                co_await seastar::sleep(
                                    std::chrono::microseconds(static_cast<int64_t>(sleepSec * 1'000'000)));
                            }
                        }
                    }
                }
            }
            if (seastar::need_preempt() || !merger.tryNext()) {
                co_await merger.next();
            }
        }
        if (writer) {
            co_await finishOutput();
        }

        // Oldest first, as the inputs are sorted: should a crash tear the
        // manifest write between records, the inputs still listed are then
        // the newest ones, and a key found in one of them is at its newest
        // version. (Removed newest first, an older input would be left above
        // the output, and hide it.) Outputs are listed before any removal.
        std::vector<uint64_t> toRemove;
        for (const auto& f : job.inputFiles) {
            toRemove.push_back(f.fileNumber);
        }
        co_await manifest_.atomicReplaceFiles(outputs, toRemove);

        for (const auto& f : job.inputFiles) {
            auto path = sstFilename(f.fileNumber);
            if (config_.retireFile) {
                co_await config_.retireFile(std::move(path));
            } else if (co_await seastar::file_exists(path)) {
                co_await seastar::remove_file(path);
            }
        }

        compaction_log.info(
            "Compaction L{} -> L{}: merged {} files ({} bytes) into {}, {} keys written, {} tombstones dropped, {} "
            "bytes",
            job.inputLevel, outputLevel, job.inputFiles.size(), jobBytes, outputs.size(), addCount, tombstonesDropped,
            bytesWritten);
    } catch (...) {
        compactionError = std::current_exception();
    }

    // Close input readers on both success and failure paths (fd leak otherwise).
    // The merger's iterators are not touched after this point.
    for (auto& reader : inputReaders) {
        co_await reader->close();
    }

    // Clean up partial output file on failure
    if (compactionError) {
        for (const auto& path : outputPaths) {
            if (co_await seastar::file_exists(path)) {
                co_await seastar::remove_file(path);
            }
        }
        std::rethrow_exception(compactionError);
    }
}

}  // namespace timestar::index
