#pragma once

#include "tsm_result.hpp"
#include "util.hpp"

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <queue>
#include <type_traits>
#include <variant>
#include <vector>

template <class T>
class QueryResult {
private:
    struct TSMIterationState {
        size_t tsmResultIndex;
        TSMBlock<T>* block;
        size_t blockIdx;
        size_t blockOffset;
        size_t blockSize;
        uint64_t currentTimestamp;
        uint64_t rank;
    };

    // Heap entry: references an iterator by index into blockIterState.
    // Stored values are denormalized from the iterator for fast comparison
    // without pointer chasing during heap operations.
    struct HeapEntry {
        uint64_t timestamp;
        uint64_t rank;
        size_t iterIndex;  // index into blockIterState vector

        // Min-heap by timestamp, then max by rank for tie-breaking.
        // std::priority_queue is a max-heap, so we invert the comparison:
        //   - higher timestamp => lower priority (comes later)
        //   - for equal timestamps, lower rank => lower priority (higher rank wins)
        bool operator>(const HeapEntry& other) const {
            if (timestamp != other.timestamp)
                return timestamp > other.timestamp;
            return rank < other.rank;
        }
    };

public:
    std::vector<uint64_t> timestamps;
    std::vector<T> values;
    std::vector<RollupState> rollups;

    QueryResult() = default;

    // Rollups at the same label are contributions, not duplicate raw writes.
    // Keep raw LWW ordering, then fold contributions using their persisted state.
    static QueryResult fromRollupResults(std::vector<TSMResult<T>>& inputs) {
        struct Cursor {
            size_t source, block = 0, point = 0;
        };
        std::vector<Cursor> cursors;
        auto normalize = [&](Cursor& c) {
            while (c.block < inputs[c.source].blocks.size() &&
                   c.point >= inputs[c.source].blocks[c.block]->timestamps.size()) {
                ++c.block;
                c.point = 0;
            }
            return c.block < inputs[c.source].blocks.size();
        };
        for (size_t i = 0; i < inputs.size(); ++i) {
            Cursor c{i};
            if (normalize(c))
                cursors.push_back(c);
        }
        RollupStream<T> fold;
        bool seenRaw = false;
        uint64_t lastRaw = 0;
        auto stateOf = [&](const Cursor& c) {
            const auto& b = inputs[c.source].blocks[c.block];
            return b->rollups.empty() ? RollupState{} : b->rollups[c.point];
        };
        while (!cursors.empty()) {
            size_t winner = 0;
            for (size_t i = 1; i < cursors.size(); ++i) {
                const auto& a = cursors[i];
                const auto& b = cursors[winner];
                const uint64_t ta = inputs[a.source].blocks[a.block]->timestamps[a.point];
                const uint64_t tb = inputs[b.source].blocks[b.block]->timestamps[b.point];
                const auto wa = stateOf(a).interval, wb = stateOf(b).interval;
                if (ta < tb || (ta == tb && (wa > wb || (wa == wb && inputs[a.source].rank > inputs[b.source].rank))))
                    winner = i;
            }
            auto& c = cursors[winner];
            const auto state = stateOf(c);
            const uint64_t ts = inputs[c.source].blocks[c.block]->timestamps[c.point];
            T value = inputs[c.source].blocks[c.block]->values[c.point];
            ++c.point;
            bool more = normalize(c);
            // Last raw copy within one source wins, including block seams.
            while (!state.folded() && more && inputs[c.source].blocks[c.block]->timestamps[c.point] == ts &&
                   !stateOf(c).folded()) {
                value = inputs[c.source].blocks[c.block]->values[c.point];
                ++c.point;
                more = normalize(c);
            }
            if (state.folded() || !seenRaw || ts != lastRaw)
                fold.add(ts, value, state);
            if (!state.folded()) {
                seenRaw = true;
                lastRaw = ts;
            }
            if (!more)
                cursors.erase(cursors.begin() + winner);
        }
        fold.finish();
        QueryResult result;
        result.timestamps = std::move(fold.timestamps);
        result.values = std::move(fold.values);
        result.rollups = std::move(fold.states);
        return result;
    }

    static QueryResult fromTsmResults(std::vector<TSMResult<T>>& tsmResults) {
        for (const auto& source : tsmResults)
            for (const auto& block : source.blocks) {
                if (!block->rollups.empty())
                    return fromRollupResults(tsmResults);
            }
        QueryResult<T> results;
        results.mergeTsmResults(tsmResults);
        return results;
    }

    // Single-source fast path: move single block directly, or concatenate blocks.
    static QueryResult fromTsmResults(TSMResult<T>& singleResult) {
        QueryResult<T> results;
        if (singleResult.blocks.size() == 1) {
            auto& block = singleResult.blocks[0];
            results.timestamps = std::move(block->timestamps);
            if constexpr (std::is_same_v<T, bool>) {
                results.values.reserve(block->values.size());
                for (size_t i = 0; i < block->values.size(); ++i) {
                    results.values.push_back(block->values[i]);
                }
            } else {
                results.values = std::move(block->values);
            }
            results.dedupAdjacentKeepLast();
            return results;
        }
        size_t totalPoints = 0;
        for (const auto& block : singleResult.blocks) {
            totalPoints += block->size();
        }
        results.timestamps.reserve(totalPoints);
        results.values.reserve(totalPoints);
        for (auto& block : singleResult.blocks) {
            results.timestamps.insert(results.timestamps.end(), block->timestamps.begin(), block->timestamps.end());
            if constexpr (std::is_same_v<T, bool>) {
                // vector<bool> is a bitset proxy; range insert may be inefficient
                for (size_t i = 0; i < block->values.size(); ++i) {
                    results.values.push_back(block->values[i]);
                }
            } else {
                results.values.insert(results.values.end(), block->values.begin(), block->values.end());
            }
        }
        results.dedupAdjacentKeepLast();
        return results;
    }

    // Advance an iterator by exactly one point.
    // Returns true if the iterator still has data, false if exhausted.
    static bool advanceOne(TSMIterationState& state, std::vector<TSMResult<T>>& tsmResults) {
        state.blockOffset++;

        if (state.blockOffset >= state.blockSize) {
            // Advance to next non-empty block (skip empty blocks from
            // time-range filtering or tombstone removal)
            while (true) {
                state.blockIdx++;
                state.blockOffset = 0;
                state.block = tsmResults[state.tsmResultIndex].getBlock(state.blockIdx);

                if (state.block == nullptr)
                    return false;  // No more blocks: source exhausted

                state.blockSize = state.block->size();
                if (state.blockSize > 0)
                    break;  // Found a non-empty block
            }
        }

        state.currentTimestamp = state.block->timestampAt(state.blockOffset);
        return true;
    }

    // Advance an iterator past all positions with timestamp <= targetTimestamp.
    // Returns true if the iterator still has data, false if exhausted.
    static bool advanceIteratorPast(TSMIterationState& state, uint64_t targetTimestamp,
                                    std::vector<TSMResult<T>>& tsmResults) {
        while (state.block != nullptr && state.currentTimestamp <= targetTimestamp) {
            if (!advanceOne(state, tsmResults))
                return false;
        }
        return state.block != nullptr;
    }

    // Take the LAST value of the source's run at its current timestamp and
    // advance past the run.  Within one file, a later position is a later
    // write (append order), so the last copy is the newest — last-write-wins
    // for legacy intra-file duplicates.  Files written after ingest dedup
    // never contain such runs, so the loop body normally runs zero times.
    static T takeLastOfRun(TSMIterationState& state, std::vector<TSMResult<T>>& tsmResults) {
        const uint64_t ts = state.currentTimestamp;
        T value = state.block->valueAt(state.blockOffset);
        while (advanceOne(state, tsmResults) && state.currentTimestamp == ts) {
            value = state.block->valueAt(state.blockOffset);
        }
        return value;
    }

    // In-place collapse of equal-timestamp runs keeping the LAST value
    // (last-write-wins for legacy intra-file duplicates).  Used by the
    // single-source concatenation paths, which bypass the merge loops.
    void dedupAdjacentKeepLast() {
        const size_t n = timestamps.size();
        if (n < 2)
            return;
        if (std::adjacent_find(timestamps.begin(), timestamps.end()) == timestamps.end()) [[likely]]
            return;
        size_t w = 0;
        for (size_t r = 1; r < n; ++r) {
            if (timestamps[r] == timestamps[w]) {
                values[w] = std::move(values[r]);
            } else {
                ++w;
                if (w != r) {
                    timestamps[w] = timestamps[r];
                    values[w] = std::move(values[r]);
                }
            }
        }
        ++w;
        timestamps.resize(w);
        values.resize(w);
    }

    // Single-source fast path: concatenate all blocks' data directly, then
    // collapse legacy equal-timestamp runs (keep-last).
    void mergeSingleSource(TSMIterationState& state, std::vector<TSMResult<T>>& tsmResults) {
        auto& result = tsmResults[state.tsmResultIndex];
        for (size_t b = 0;; ++b) {
            TSMBlock<T>* block = result.getBlock(b);
            if (block == nullptr)
                break;
            timestamps.insert(timestamps.end(), block->timestamps.begin(), block->timestamps.end());
            if constexpr (std::is_same_v<T, bool>) {
                // vector<bool> is a bitset proxy; range insert may be inefficient
                for (size_t i = 0; i < block->values.size(); ++i) {
                    values.push_back(block->values[i]);
                }
            } else {
                values.insert(values.end(), block->values.begin(), block->values.end());
            }
        }
        dedupAdjacentKeepLast();
    }

    // Two-way merge: direct comparison between two iterators, no heap overhead.
    // For each step, compare the two current timestamps and emit the smaller.
    // On equal timestamps, the higher-rank source wins (dedup).
    void mergeTwoWay(std::vector<TSMIterationState>& iters, std::vector<TSMResult<T>>& tsmResults) {
        auto& s0 = iters[0];
        auto& s1 = iters[1];

        while (s0.block != nullptr && s1.block != nullptr) {
            const uint64_t ts0 = s0.currentTimestamp;
            const uint64_t ts1 = s1.currentTimestamp;

            if (ts0 < ts1) {
                // Source 0 has the smaller timestamp -- emit it and advance
                timestamps.push_back(ts0);
                values.push_back(takeLastOfRun(s0, tsmResults));
            } else if (ts1 < ts0) {
                // Source 1 has the smaller timestamp -- emit it and advance
                timestamps.push_back(ts1);
                values.push_back(takeLastOfRun(s1, tsmResults));
            } else {
                // Equal timestamps -- higher rank (newer data) wins, both
                // sources advance past the timestamp (dedup, last-write-wins)
                timestamps.push_back(ts0);
                if (s0.rank >= s1.rank) {
                    values.push_back(takeLastOfRun(s0, tsmResults));
                    advanceIteratorPast(s1, ts1, tsmResults);
                } else {
                    values.push_back(takeLastOfRun(s1, tsmResults));
                    advanceIteratorPast(s0, ts0, tsmResults);
                }
            }
        }

        // Drain whichever source still has data
        auto drainRemaining = [&](TSMIterationState& s) {
            while (s.block != nullptr) {
                timestamps.push_back(s.currentTimestamp);
                values.push_back(takeLastOfRun(s, tsmResults));
            }
        };

        drainRemaining(s0);
        drainRemaining(s1);
    }

    // N-way merge for small N (3-4 sources): linear scan to find minimum.
    // For N <= 4, a linear scan with branch-free comparison is faster than
    // any heap or tournament tree due to cache locality and low overhead.
    void mergeSmallN(std::vector<TSMIterationState>& iters, const size_t numIters,
                     std::vector<TSMResult<T>>& tsmResults) {
        size_t activeCount = numIters;

        while (activeCount > 0) {
            // Find the source with minimum timestamp (highest rank breaks ties).
            // Linear scan over at most 4 elements.
            size_t bestIdx = SIZE_MAX;
            uint64_t bestTs = UINT64_MAX;
            uint64_t bestRank = 0;

            for (size_t i = 0; i < numIters; ++i) {
                if (iters[i].block == nullptr)
                    continue;

                const uint64_t ts = iters[i].currentTimestamp;
                const uint64_t rk = iters[i].rank;

                if (ts < bestTs || (ts == bestTs && rk > bestRank)) {
                    bestTs = ts;
                    bestRank = rk;
                    bestIdx = i;
                }
            }

            // Emit the winning point (last copy of the winner's run — LWW)
            if (bestIdx == SIZE_MAX) [[unlikely]]
                break;
            timestamps.push_back(bestTs);
            values.push_back(takeLastOfRun(iters[bestIdx], tsmResults));
            if (iters[bestIdx].block == nullptr) {
                --activeCount;
            }

            // Advance all OTHER sources that share the same timestamp (dedup).
            for (size_t i = 0; i < numIters; ++i) {
                if (i == bestIdx)
                    continue;
                if (iters[i].block != nullptr && iters[i].currentTimestamp == bestTs) {
                    if (!advanceIteratorPast(iters[i], bestTs, tsmResults)) {
                        --activeCount;
                    }
                }
            }
        }
    }

    void mergeTsmResults(std::vector<TSMResult<T>>& tsmResults) {
        const size_t tsmResultSize = tsmResults.size();

        // Pre-calculate total points for efficient reservation
        size_t totalPoints = 0;
        for (size_t i = 0; i < tsmResultSize; i++) {
            for (const auto& block : tsmResults[i].blocks) {
                totalPoints += block->size();
            }
        }
        timestamps.reserve(totalPoints);
        values.reserve(totalPoints);

        // Initialize iteration state for each non-empty TSMResult
        std::vector<TSMIterationState> blockIterState;

        for (size_t i = 0; i < tsmResultSize; i++) {
            TSMBlock<T>* firstBlock = tsmResults[i].getBlock(0);
            if (firstBlock == nullptr)
                continue;

            TSMIterationState state = {i, firstBlock, 0, 0, firstBlock->size(), 0, tsmResults[i].rank};

            state.currentTimestamp = state.block->timestampAt(state.blockOffset);

            blockIterState.push_back(state);
        }

        if (blockIterState.empty())
            return;

        const size_t numSources = blockIterState.size();

        // Dispatch to specialized merge based on source count.
        // The common case is 1-4 TSM files per series; specialized paths
        // eliminate heap overhead for these cases.
        if (numSources == 1) {
            // Single source: direct copy, no merge or dedup needed.
            mergeSingleSource(blockIterState[0], tsmResults);
            return;
        }

        if (numSources == 2) {
            // Two-way merge: direct comparison, no heap.
            mergeTwoWay(blockIterState, tsmResults);
            return;
        }

        if (numSources <= 4) {
            // 3-4 way merge: linear scan for minimum, no heap.
            mergeSmallN(blockIterState, numSources, tsmResults);
            return;
        }

        // 5+ sources: heap-based k-way merge (general case).
        // Build min-heap: ordered by (timestamp ASC, rank DESC).
        // Using std::greater<> with our operator> gives min-heap behavior.
        std::priority_queue<HeapEntry, std::vector<HeapEntry>, std::greater<HeapEntry>> heap;

        for (size_t i = 0; i < blockIterState.size(); i++) {
            heap.push({blockIterState[i].currentTimestamp, blockIterState[i].rank, i});
        }

        // Temporary buffer for collecting all entries at the same timestamp.
        // Pre-allocated once to avoid repeated allocation inside the loop.
        std::vector<HeapEntry> sameTimestampEntries;
        sameTimestampEntries.reserve(blockIterState.size());

        while (!heap.empty()) {
            // The top of the heap has the smallest timestamp. Due to our comparator,
            // among entries with the same timestamp, the highest rank comes first.
            HeapEntry best = heap.top();
            heap.pop();

            const uint64_t currentTs = best.timestamp;

            // Collect all other heap entries that share the same timestamp.
            // We need to drain them so each timestamp is output exactly once.
            sameTimestampEntries.clear();

            while (!heap.empty() && heap.top().timestamp == currentTs) {
                sameTimestampEntries.push_back(heap.top());
                heap.pop();
            }

            // Output the winning point. 'best' already has the highest rank for
            // this timestamp because the heap orders by (timestamp ASC, rank DESC).
            // takeLastOfRun keeps the last copy of the winner's run (LWW) and
            // advances past currentTs.
            auto& winnerState = blockIterState[best.iterIndex];
            timestamps.push_back(currentTs);
            values.push_back(takeLastOfRun(winnerState, tsmResults));

            // Re-push the winning iterator if it has more data
            if (winnerState.block != nullptr) {
                heap.push({winnerState.currentTimestamp, winnerState.rank, best.iterIndex});
            }

            // Advance all other iterators that had the same timestamp (deduplication)
            for (auto& entry : sameTimestampEntries) {
                auto& state = blockIterState[entry.iterIndex];
                if (advanceIteratorPast(state, currentTs, tsmResults)) {
                    heap.push({state.currentTimestamp, state.rank, entry.iterIndex});
                }
            }
        }
    }
};

using VariantQueryResult =
    std::variant<QueryResult<double>, QueryResult<bool>, QueryResult<std::string>, QueryResult<int64_t>>;
