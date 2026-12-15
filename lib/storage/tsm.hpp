#pragma once

#include "block_aggregator.hpp"
#include "bloom_filter.hpp"
#include "lru_cache.hpp"
#include "query_result.hpp"
#include "series_id.hpp"
#include "timestar_config.hpp"
#include "tsm_result.hpp"
#include "tsm_tombstone.hpp"

#include <tsl/robin_map.h>

#include <limits>
#include <list>
#include <memory>
#include <optional>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/semaphore.hh>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

// Forward declarations
class Slice;

enum class TSMValueType { Float = 0, Boolean, String, Integer };

// Canonical definition of "non-numeric" — the single source of truth for the
// rule in CLAUDE.md "Non-Numeric Fields in Queries": String and Boolean never
// aggregate arithmetically.  They pass through raw without an
// aggregationInterval, reduce to LATEST-per-bucket with one, and are always
// returned in the type they were written in.
//
// Every gate that keeps these types off a numeric path MUST call this rather
// than spell out the list, so a new value type cannot be numeric on one path
// and non-numeric on another.  (Callers that flatten a FieldValues variant
// rather than a TSMValueType should mirror this exactly.)
[[nodiscard]] inline constexpr bool isNonNumericValueType(TSMValueType type) {
    return type == TSMValueType::String || type == TSMValueType::Boolean;
}

struct TSMIndexBlock {
    // Field order groups all 8-byte members first, then 4-byte, then 1-byte, to
    // minimise alignment padding (104 -> 88 bytes). This struct is in-memory only
    // and cached per-block in the TSM full-index LRU; the on-disk format writes
    // each field individually (see tsm_writer writeIndexBlock), so member order
    // here is independent of the serialized layout.
    uint64_t minTime;
    uint64_t maxTime;
    uint64_t offset;
    // Block-level statistics (all types in V2; Float-only in V1)
    // For Float: native double values.
    // For Integer: int64 values stored as double (lossless up to 2^53).
    // For Boolean: blockSum = trueCount, blockMin/blockMax = 0.0/1.0 or unused.
    // For String: only blockCount is meaningful.
    double blockSum = 0.0;
    double blockMin = std::numeric_limits<double>::max();
    double blockMax = std::numeric_limits<double>::lowest();
    // Extended statistics (Float/Integer in V2)
    double blockM2 = 0.0;           // Welford's M2 accumulator for STDDEV/STDVAR (Float only)
    double blockFirstValue = 0.0;   // Value at earliest timestamp (for FIRST)
    double blockLatestValue = 0.0;  // Value at latest timestamp (for LATEST)
    // 4-byte fields grouped together
    uint32_t size;
    uint32_t rollupSize = 0;     // V4: compressed metadata immediately following the value block
    uint32_t blockCount = 0;     // 0 means stats not available
    uint32_t boolTrueCount = 0;  // Number of true values in block (Boolean)
    // 1-byte fields grouped together
    bool hasExtendedStats = false;  // true when first/latest are populated
    bool boolFirstValue = false;    // Value at earliest timestamp (Boolean)
    bool boolLatestValue = false;   // Value at latest timestamp (Boolean)
};

// Batch of contiguous blocks for optimized I/O.
// `blocks` is a zero-copy view into the caller's block vector (batches are
// always consecutive runs of the input), so the input passed to
// groupContiguousBlocks() must outlive the returned batches.
struct BlockBatch {
    uint64_t startOffset = 0;               // Offset of first block in batch
    uint64_t totalSize = 0;                 // Sum of all block sizes (uint64_t to avoid overflow)
    std::span<const TSMIndexBlock> blocks;  // Blocks in this batch (view, not owned)
};

// Sparse index entry for lazy loading
struct SparseIndexEntry {
    SeriesId128 seriesId;  // 16 bytes - for hash map key
    uint64_t fileOffset;   // 8 bytes - where to read in file
    // In-memory only (not serialized). uint64 so it cannot become the real
    // ceiling now that blockCount is uint32: as a uint32 it capped a series at
    // UINT32_MAX/80 = ~53.7M blocks per file, 80x below what the widened
    // blockCount field can express.
    uint64_t entrySize;
    TSMValueType seriesType;  // series value type (captured during sparse index parse)
    // Total points this file holds for the series: the sum of every block's
    // count, accumulated during readSparseIndex() while the index region is
    // already resident. In-memory only; the on-disk format is unchanged.
    //
    // Deliberately uint32 and deliberately HERE, immediately after the 4-byte
    // seriesType: that slot is otherwise pure alignment padding, so this field
    // is FREE. As a uint64 placed below it grew SparseIndexEntry from 80 to 88
    // bytes — a 10% increase in the resident sparse index, which is per series
    // PER OPEN FILE and is exactly the memory this engine is built to conserve
    // (8 MB per million series per file). Saturating: 4.29e9 points for one
    // series in one file is ~136 years at 1 Hz, and saturation reads as "very
    // dense", which is the safe direction for the sweep.
    //
    // Exists so the age-driven downsample sweep can estimate a series' STORED
    // POINT DENSITY with no I/O at all. The alternative — reading each series'
    // full index entry — is a DMA read per series on the same reactor that
    // serves queries, which is exactly the stall the sweep must not cause.
    //
    // CAVEAT, inherited from the writer (tsm_writer.cpp ~430): for Float
    // series a block's count is the NON-NaN count, so a NaN-heavy series
    // reports a lower density than it stores. It may therefore never trip the
    // sweep's threshold. Accepted: folding NaN points yields nothing but block
    // -count reduction, since NaN is missing everywhere else in the engine
    // (docs/nan_policy.md). An all-NaN Float series therefore reports 0, which
    // the sweep must read as "unknown, do not act" — never "empty".
    uint32_t pointCount = 0;
    // Per-series time bounds (parsed from first/last block during sparse index load).
    // Enables skipping entire files for time-filtered queries without loading the
    // full index entry — critical for narrow-range queries with many TSM files.
    uint64_t minTime = 0;
    uint64_t maxTime = 0;
    // Block-level stats cached from first/last block for zero-I/O LATEST/FIRST.
    // Populated during readSparseIndex() for Float and Integer series (V2).
    double firstValue = 0.0;   // blockFirstValue from the first block
    double latestValue = 0.0;  // blockLatestValue from the last block
    bool hasExtendedStats = false;
    // Boolean sparse stats for zero-I/O LATEST/FIRST
    bool boolFirstValue = false;
    bool boolLatestValue = false;
    bool hasRollups = false;
};

// The sparse index is resident for every open file, so its per-series footprint
// is a first-order memory cost at high cardinality. pointCount lives in
// seriesType's alignment padding to keep this at 80; a widened or relocated
// field silently costs 8 MB per million series per open file.
static_assert(sizeof(SparseIndexEntry) == 80, "SparseIndexEntry grew: check field packing before accepting this");

struct TSMIndexEntry {
    SeriesId128 seriesId;
    TSMValueType seriesType;
    std::vector<TSMIndexBlock> indexBlocks;
    // String dictionary (Phase 3): populated for dictionary-encoded String series.
    // When non-null, string blocks use varint IDs referencing this dictionary.
    // Shared + immutable: readers bump the refcount (keeps the dictionary alive
    // across co_await suspensions even if the LRU entry is evicted) instead of
    // deep-copying every string per read call.
    std::shared_ptr<const std::vector<std::string>> stringDictionary;
};

namespace timestar {

// A block whose decoded value count does not match its timestamp count.
//
// THE CONTRACT, in one place: a block declares how many points it holds, the
// timestamp decoder is trimmed to that count, and every value decoder is then
// asked for exactly as many values as timestamps survived the time filter.
//   produced > expected -> benign, truncate (a decoder that works in fixed-size
//                          groups can legitimately overshoot the tail)
//   produced < expected -> the block is corrupt or a decoder regressed. There is
//                          no safe repair: pairing values[i] with timestamps[i]
//                          past the shortfall MISPAIRS real data, which is worse
//                          than returning nothing.
//
// Raised rather than silently dropping the block, because a short read that
// still reports success is the silent-partial-answer failure this codebase
// already rejects elsewhere (see QUERY_INCOMPLETE).
class BlockDecodeError : public std::runtime_error {
public:
    explicit BlockDecodeError(const std::string& what) : std::runtime_error(what) {}
};

// Heap-size estimate for the byte-budgeted full-index LRU cache. Counts the
// index-block array and any string-dictionary strings (the generic LRUCache
// adds its own list-node/map overhead on top).
template <>
struct CacheSizeEstimator<::TSMIndexEntry> {
    static size_t estimate(const ::TSMIndexEntry& entry) {
        size_t bytes = sizeof(::TSMIndexEntry) + entry.indexBlocks.size() * sizeof(::TSMIndexBlock);
        if (entry.stringDictionary) {
            for (const auto& s : *entry.stringDictionary) {
                bytes += sizeof(std::string) + s.capacity();
            }
        }
        return bytes;
    }
};
}  // namespace timestar

// TSM file format version.
// V1: Float blocks have stats (80 bytes), non-Float blocks are base-only (28 bytes).
// V2: All types have block stats (Float=80, Integer=72, Boolean=40, String=32).
// V3: per-series index block count widened from uint16 to uint32.
static constexpr uint8_t TSM_VERSION = 4;
// Oldest version we can READ. Dropping V2 readability would orphan every
// pre-V3 file on upgrade (data invisible to queries, file never compacted or
// reclaimed) — V2 files stay readable and are rewritten as V3 by compaction.
static constexpr uint8_t TSM_VERSION_MIN = 2;

// Fixed part of an index entry: SeriesId128 (16) + type (1) + block count.
// Blocks and the optional string dictionary follow. V3 widened the block
// count from uint16 to uint32; readers must size and parse by file version.
static constexpr uint32_t TSM_INDEX_ENTRY_HEADER_SIZE = 16 + 1 + 4;
static constexpr uint32_t TSM_INDEX_ENTRY_HEADER_SIZE_V2 = 16 + 1 + 2;
inline uint32_t tsmIndexEntryHeaderSize(uint8_t fileVersion) {
    return fileVersion >= 3 ? TSM_INDEX_ENTRY_HEADER_SIZE : TSM_INDEX_ENTRY_HEADER_SIZE_V2;
}

// Per-type index block byte size for V2 files.
// V1 files: Float=80, all others=28 (no stats).
// V2 files: Float=80, Integer=72, Boolean=40, String=32.
inline size_t indexBlockBytesV2(TSMValueType type) {
    switch (type) {
        case TSMValueType::Float:
            return 80;  // 28 base + 52 stats
        case TSMValueType::Integer:
            return 72;  // 28 base + 4 count + 40 (sum/min/max/first/latest as int64)
        case TSMValueType::Boolean:
            return 40;  // 28 base + 4 count + 4 trueCount + 1 first + 1 latest + 2 pad
        case TSMValueType::String:
            return 32;  // 28 base + 4 count
        default:
            return 28;
    }
}

// Byte offset of a block's point count WITHIN a serialized index block, or
// nullopt when that (type, version) pair carries none.
//
// Float packs sum/min/max ahead of the count (28 base + 24); every other type
// puts the count first, immediately after the 28-byte base. Layouts are
// identical in V2 and V3 (V3 only widened the per-SERIES block count in the
// entry header — docs/tsm_format.md "V1/V2 Compatibility").
//
// The version < 2 arm is defence, not a live path: TSM_VERSION_MIN is 2, so
// readSparseIndex() — this function's only caller — never sees a V1 file. It is
// kept so a future widening of the supported range cannot silently misparse.
inline std::optional<size_t> indexBlockCountOffset(TSMValueType type, uint8_t version) {
    if (type == TSMValueType::Float) {
        return 52;  // minTime(8) maxTime(8) offset(8) size(4) sum(8) min(8) max(8)
    }
    if (version >= 2) {
        return 28;  // minTime(8) maxTime(8) offset(8) size(4)
    }
    return std::nullopt;
}

inline size_t indexBlockBytes(TSMValueType type, uint8_t version) {
    if (version < 2) {
        // V1: only Float has stats
        return (type == TSMValueType::Float) ? 80 : 28;
    }
    return indexBlockBytesV2(type) + (version >= 4 ? 4 : 0);
}

class TSM {
public:
    // Path of the backing file. Exposed so diagnostics can name the specific
    // files involved in a fault (e.g. a type conflict between two inputs to a
    // compaction) rather than leaving an operator to guess.
    const std::string& getFilePath() const { return filePath; }

private:
    std::string filePath;
    seastar::file tsmFile;
    uint64_t length = 0;
    // Defaults to the current version: a truncated header must never leave this
    // at 1 and silently select the V1 index-block layout.
    uint8_t fileVersion = TSM_VERSION;
    std::vector<uint64_t> replacedFileRanks_;
    // Set by scheduleDelete(): the on-disk file was unlinked but the fd must
    // stay open for in-flight snapshot readers; the destructor closes it.
    bool deferCloseOnDestroy_ = false;

    // Lazy loading: sparse index + bloom filter for memory efficiency
    tsl::robin_map<SeriesId128, SparseIndexEntry, SeriesId128::Hash> sparseIndex;
    bloom_filter seriesBloomFilter;

    // Full index cache with byte-budgeted LRU eviction for hot series.
    // Budget limits total memory instead of entry count, preventing large series
    // (many blocks) from consuming disproportionate memory. Backed by the generic
    // byte-budgeted LRUCache (previously a hand-rolled list+map+byte-counter with
    // a duplicated, O(blocks)-per-eviction loop; LRUCache stores per-entry size
    // for O(1) eviction).
    mutable timestar::LRUCache<SeriesId128, TSMIndexEntry, SeriesId128::Hash> fullIndexCache{maxCacheBytes()};

    // Shared helper: parse index blocks (and optional string dictionary) from a Slice
    // into a TSMIndexEntry.  The Slice must be positioned just after the series type
    // and block-count fields have already been read.  On return the Slice offset is
    // advanced past all block data and the optional string dictionary.
    void parseIndexBlocksFromSlice(Slice& indexSlice, TSMIndexEntry& entry, uint32_t blockCount) const;

    // Value-type dispatch for pushdown aggregation: decode one block as the
    // series' runtime type (Float/Integer/Boolean) and hand the decoded points
    // to `fold(timestamps, getValue)`, where getValue(j) returns the j-th value
    // converted to double. `fold` is invoked only when the block decodes to at
    // least one in-range point. Callers must exclude String series (no numeric
    // pushdown). Defined in tsm.cpp; all instantiations live there.
    //
    // decodeBlockAndFold: synchronous decode from an in-memory slice — used by
    // the aggregateSeries batch path, which must not suspend while folding
    // (see the shared-mutable-state contract in aggregateSeries).
    template <typename Fold>
    void decodeBlockAndFold(Slice& blockSlice, TSMValueType seriesType, uint32_t blockSize, uint64_t startTime,
                            uint64_t endTime, Fold fold);
    // readBlockAndFold: per-block DMA read + decode — used by the selective and
    // bucketed LATEST/FIRST paths.
    template <typename Fold>
    seastar::future<> readBlockAndFold(const TSMIndexBlock& block, TSMValueType seriesType, uint64_t startTime,
                                       uint64_t endTime, Fold fold);

    // Configuration for bloom filter and cache (read from TOML config)
    static double bloomFpr() { return timestar::config().storage.tsm_bloom_fpr; }
    // Byte budget per TSM file (default: 4096 entries * ~200 bytes ≈ 800KB)
    static size_t maxCacheBytes() { return timestar::config().storage.tsm_cache_entries * 200; }

    // Tombstone support
    std::unique_ptr<timestar::TSMTombstone> tombstones;

    // Helper to get tombstone file path
    std::string getTombstonePath() const;

    // Rethrow the in-flight exception with this file's path appended, so a
    // read/decode failure names the file it came from — without this, a
    // corrupt-block error (e.g. "CompressedSlice - attempted to read beyond
    // buffer bounds") reaches the query drop log with no way to identify
    // which TSM file to pull for investigation.  bad_alloc passes through
    // untouched: recovery paths key on its exact type (see
    // queryNonNumericBucketedChunked).  Idempotent — a message that already
    // carries a "[tsm " marker is rethrown unchanged, so nested annotated
    // entry points (aggregateSeriesSelective over readSingleBlock) do not
    // stack file suffixes.
    [[noreturn]] void rethrowWithFilePath() const;

    // --- Cross-series DMA read coalescing (the read elevator) ---
    // A many-series query runs up to 64 series concurrently, and each
    // (series, file) pair issues its own data-block DMA read — thousands of
    // small random reads per query on IOPS-billed storage, even though the
    // wanted ranges are frequently adjacent in the file (series regions are
    // laid out back to back).  coalescedDmaRead() queues the request and
    // defers ONE dispatcher to the end of the current task-queue run: every
    // read requested by concurrently-running series in that window is sorted
    // by offset, merged across small gaps, and issued as a few large reads;
    // each requester gets a zero-copy share() view of the merged buffer.
    // Single-request rounds degenerate to exactly one read plus a yield hop.
    //
    // Lifetime: every pending request has a caller co_awaiting its future,
    // and query callers hold shared_ptr<TSM> across that await, so `this`
    // cannot die while the detached dispatch continuation is outstanding.
    // The dispatcher resolves EVERY pending promise (value or exception).
    struct PendingDmaRead {
        uint64_t offset = 0;
        uint64_t size = 0;
        seastar::promise<seastar::temporary_buffer<uint8_t>> done;
    };
    std::vector<std::unique_ptr<PendingDmaRead>> _pendingDmaReads;
    bool _dmaDispatchScheduled = false;
    seastar::future<seastar::temporary_buffer<uint8_t>> coalescedDmaRead(uint64_t offset, uint64_t size);
    seastar::future<> dispatchPendingDmaReads();

    // Un-annotated bodies of the public read entry points below.  The public
    // methods are thin wrappers that route any failure through
    // rethrowWithFilePath(); keeping the bodies separate avoids wrapping
    // hundreds of coroutine lines in try/catch.
    template <class T>
    seastar::future<std::unique_ptr<TSMBlock<T>>> readSingleBlockImpl(const TSMIndexBlock& indexBlock,
                                                                      uint64_t startTime, uint64_t endTime,
                                                                      const std::vector<std::string>* stringDict);
    seastar::future<size_t> aggregateSeriesImpl(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime,
                                                timestar::BlockAggregator& aggregator, seastar::semaphore* ioSem);
    seastar::future<size_t> aggregateSeriesSelectiveImpl(const SeriesId128& seriesId, uint64_t startTime,
                                                         uint64_t endTime, timestar::BlockAggregator& aggregator,
                                                         bool reverse, size_t maxPoints);
    seastar::future<size_t> aggregateSeriesBucketedImpl(const SeriesId128& seriesId, uint64_t startTime,
                                                        uint64_t endTime, timestar::BlockAggregator& aggregator,
                                                        bool reverse, uint64_t interval,
                                                        std::unordered_set<uint64_t>& filledBuckets,
                                                        size_t totalBuckets);

public:
    uint64_t tierNum;
    uint64_t seqNum;
    // Newest write generation contained in this file (last-write-wins dedup).
    // Flush-created files: == seqNum, reserved at ROLLOVER time (the last
    // point where store write order is serialized) rather than at write time
    // -- conversions run concurrently and finish out of order, so a
    // write-time seq would let an older store outrank a newer one. See
    // TSMFileManager::reserveSequenceId().
    // Compaction outputs: max(dataSeq) of the inputs, carried in the filename
    // as a `_d<N>` suffix — a fresh seqNum would wrongly outrank newer
    // tier-0 files whose data was written later.  Legacy files without the
    // suffix fall back to seqNum.
    uint64_t dataSeq;

    TSM(std::string _absoluteFilePath);
    // Deferred-close support: when scheduleDelete() ran while readers may
    // still hold snapshot references, the fd close is deferred to the
    // destructor (fires when the last shared_ptr drops).
    ~TSM();
    TSM(const TSM&) = delete;
    TSM& operator=(const TSM&) = delete;
    seastar::future<> open();
    seastar::future<> close();
    // Unique file identity for file-manager maps and file ordering.
    // NOT a dedup priority — use dataRank() for last-write-wins decisions.
    uint64_t rankAsInteger();
    // Duplicate-resolution priority: on equal timestamps the file with the
    // higher dataRank holds the newer write. dataSeq-dominant (write
    // recency); tier breaks ties (a compacted file at the same dataSeq is a
    // dedup superset of its inputs).
    uint64_t dataRank();

    // Schedule async deletion — unlinks the file from disk.  The fd stays
    // open until the last shared_ptr reference drops (queries that
    // snapshotted the TSM file list before compaction removed this file may
    // still issue DMA reads through it); the destructor then closes it.
    seastar::future<> scheduleDelete();

    // Lazy loading index methods
    seastar::future<> readSparseIndex();
    seastar::future<const TSMIndexEntry*> getFullIndexEntry(const SeriesId128& seriesId);
    // Bulk prefetch: warm the full index cache for multiple series in parallel
    seastar::future<> prefetchFullIndexEntries(const std::vector<SeriesId128>& seriesIds, uint64_t startTime = 0,
                                               uint64_t endTime = UINT64_MAX);

    template <class T>
    seastar::future<> readSeries(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime,
                                 TSMResult<T>& results);
    template <class T>
    seastar::future<> readSeriesBatched(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime,
                                        TSMResult<T>& results);
    template <class T>
    seastar::future<> readBlockBatch(const BlockBatch& batch, uint64_t startTime, uint64_t endTime,
                                     TSMResult<T>& results, const std::vector<std::string>* stringDict = nullptr);
    std::optional<TSMValueType> getSeriesType(const SeriesId128& seriesId);

    // Check if a series in this file could overlap a time range using sparse
    // index bounds (no I/O).  Returns false if the series is absent or its
    // time range is entirely outside [startTime, endTime].
    bool seriesMayOverlapTime(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime) const {
        if (!seriesBloomFilter.contains(seriesId.getRawData()))
            return false;
        auto it = sparseIndex.find(seriesId);
        if (it == sparseIndex.end())
            return false;
        // Inclusive endTime (matches the memory-store filter and the decode
        // time filter): a series whose data starts exactly at endTime overlaps.
        return it->second.minTime <= endTime && startTime <= it->second.maxTime;
    }

    // Sparse index time bound accessors (no I/O — used for LATEST/FIRST file ordering)
    uint64_t getSeriesMaxTime(const SeriesId128& seriesId) const {
        auto it = sparseIndex.find(seriesId);
        return (it != sparseIndex.end()) ? it->second.maxTime : 0;
    }
    uint64_t getSeriesMinTime(const SeriesId128& seriesId) const {
        auto it = sparseIndex.find(seriesId);
        return (it != sparseIndex.end()) ? it->second.minTime : std::numeric_limits<uint64_t>::max();
    }

    // Zero-I/O LATEST/FIRST from sparse index stats.
    // Returns the latest or first (timestamp, value) for a series without any disk reads.
    // Returns nullopt if series not found or stats unavailable.
    struct PointResult {
        uint64_t timestamp;
        double value;
    };
    std::optional<PointResult> getLatestFromSparse(const SeriesId128& seriesId) const {
        auto it = sparseIndex.find(seriesId);
        if (it == sparseIndex.end() || !it->second.hasExtendedStats)
            return std::nullopt;
        return PointResult{it->second.maxTime, it->second.latestValue};
    }
    std::optional<PointResult> getFirstFromSparse(const SeriesId128& seriesId) const {
        auto it = sparseIndex.find(seriesId);
        if (it == sparseIndex.end() || !it->second.hasExtendedStats)
            return std::nullopt;
        return PointResult{it->second.minTime, it->second.firstValue};
    }

    // Block batching utilities.  Returned batches are zero-copy views into
    // `blocks`, which must therefore outlive them.
    std::vector<BlockBatch> groupContiguousBlocks(std::span<const TSMIndexBlock> blocks) const;
    template <class T>
    std::unique_ptr<TSMBlock<T>> decodeBlock(Slice& blockSlice, uint32_t blockSize, uint64_t startTime,
                                             uint64_t endTime, const std::vector<std::string>* stringDict = nullptr);

    // Phase 1.1: New methods for streaming block access
    // Get index blocks for a series without reading data (for lazy loading)
    const std::vector<TSMIndexBlock>& getSeriesBlocks(const SeriesId128& seriesId) const;

    // Read a single block and return it (for on-demand loading).
    // For dictionary-encoded string blocks, pass the string dictionary via stringDict.
    // The dictionary is obtained from the TSMIndexEntry returned by getFullIndexEntry().
    template <class T>
    seastar::future<std::unique_ptr<TSMBlock<T>>> readSingleBlock(const TSMIndexBlock& indexBlock, uint64_t startTime,
                                                                  uint64_t endTime,
                                                                  const std::vector<std::string>* stringDict = nullptr);

    // Phase 2: Read compressed block bytes directly (zero-copy transfer)
    seastar::future<seastar::temporary_buffer<uint8_t>> readCompressedBlock(const TSMIndexBlock& indexBlock);

    // Get all series IDs in this file (for compaction)
    std::vector<SeriesId128> getSeriesIds() const {
        std::vector<SeriesId128> ids;
        ids.reserve(sparseIndex.size());
        for (const auto& [id, entry] : sparseIndex) {
            ids.push_back(id);
        }
        return ids;
    }

    // Series count without materializing the id list (compaction sizing).
    size_t getSeriesCount() const { return sparseIndex.size(); }

    // Everything the age-driven downsample sweep needs about one series in this
    // file, straight out of the resident sparse index — NO I/O, no allocation,
    // no suspension point.
    struct SeriesDensity {
        uint64_t minTime = 0;
        uint64_t maxTime = 0;
        // Sum of every block's point count. 0 means "unknown" (a V1 non-Float
        // entry, or a Float series whose blocks are entirely NaN), never
        // "empty" — see SparseIndexEntry::pointCount.
        uint64_t pointCount = 0;
        TSMValueType type = TSMValueType::Float;
    };

    // Visit every series in this file with its density stats. Callers that scan
    // whole files must yield between files themselves; this walk is
    // O(series in file) with no suspension point inside it, so the sparse index
    // cannot be mutated underneath it.
    template <typename Fn>
    void forEachSeriesDensity(Fn&& fn) const {
        for (const auto& [id, entry] : sparseIndex) {
            fn(id, SeriesDensity{entry.minTime, entry.maxTime, entry.pointCount, entry.seriesType});
        }
    }

    // Density stats for one series, or nullopt when this file does not hold it.
    seastar::future<std::pair<uint64_t, uint64_t>> estimateRollupDensity(
        const SeriesId128& seriesId, const std::vector<std::pair<uint64_t, uint64_t>>& stages);

    const std::vector<uint64_t>& replacedFileRanks() const { return replacedFileRanks_; }

    bool hasRollups(const SeriesId128& id) const {
        auto it = sparseIndex.find(id);
        return it != sparseIndex.end() && it->second.hasRollups;
    }

    std::optional<SeriesDensity> getSeriesDensity(const SeriesId128& seriesId) const {
        auto it = sparseIndex.find(seriesId);
        if (it == sparseIndex.end()) {
            return std::nullopt;
        }
        return SeriesDensity{it->second.minTime, it->second.maxTime, it->second.pointCount, it->second.seriesType};
    }

    // Visit every series id without copying the list. At high cardinality
    // getSeriesIds() is a 16 B x series allocation per call — the compaction
    // set-union path used to pay it twice per file (once just for .size()).
    template <typename Fn>
    void forEachSeriesId(Fn&& fn) const {
        for (const auto& [id, entry] : sparseIndex) {
            fn(id);
        }
    }

    // Get file size for compaction planning
    uint64_t getFileSize() const { return length; }

    template <class T>
    static constexpr TSMValueType getValueType() {
        if constexpr (std::is_same_v<T, double>) {
            return TSMValueType::Float;
        } else if constexpr (std::is_same_v<T, bool>) {
            return TSMValueType::Boolean;
        } else if constexpr (std::is_same_v<T, std::string>) {
            return TSMValueType::String;
        } else if constexpr (std::is_same_v<T, int64_t>) {
            return TSMValueType::Integer;
        } else {
            static_assert(sizeof(T) == 0, "Unsupported TSM value type");
        }
    }

    // Tombstone support methods
    seastar::future<> loadTombstones();

    // Delete range with verification
    seastar::future<bool> deleteRange(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime);

    // Query with tombstone filtering
    template <class T>
    seastar::future<TSMResult<T>> queryWithTombstones(const SeriesId128& seriesId, uint64_t startTime,
                                                      uint64_t endTime);

    // Get tombstone manager (for compaction)
    timestar::TSMTombstone* getTombstones() { return tombstones.get(); }
    bool hasTombstones() const { return tombstones && tombstones->getEntryCount() > 0; }
    std::string tombstoneFilePath() const { return getTombstonePath(); }

    // Pushdown aggregation: decode blocks and fold directly into BlockAggregator
    // instead of materialising TSMResult. Returns the number of points aggregated.
    // Works for Float, Integer, and Boolean series; returns 0 for String.
    // Optional ioSem: when non-null, each DMA read acquires a unit to bound
    // concurrent disk I/O across all series on this shard.
    seastar::future<size_t> aggregateSeries(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime,
                                            timestar::BlockAggregator& aggregator, seastar::semaphore* ioSem = nullptr);

    // Selective block reading for LATEST/FIRST without bucketing (interval=0).
    // Reads blocks in forward (reverse=false) or reverse (reverse=true) order,
    // stopping after collecting maxPoints non-tombstoned points.
    // Returns the number of points aggregated.
    seastar::future<size_t> aggregateSeriesSelective(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime,
                                                     timestar::BlockAggregator& aggregator, bool reverse,
                                                     size_t maxPoints);

    // Bucketed block reading for LATEST/FIRST with time buckets (interval>0).
    // Reads blocks in forward/reverse order, skipping blocks whose buckets are
    // already filled. Stops when all buckets in [startTime, endTime] are filled.
    // filledBuckets is shared across files for cross-file early termination.
    // Returns the number of points aggregated.
    seastar::future<size_t> aggregateSeriesBucketed(const SeriesId128& seriesId, uint64_t startTime, uint64_t endTime,
                                                    timestar::BlockAggregator& aggregator, bool reverse,
                                                    uint64_t interval, std::unordered_set<uint64_t>& filledBuckets,
                                                    size_t totalBuckets);

    // Estimate fraction of file data covered by tombstones (metadata-only, no data reads)
    // Returns value in [0.0, 1.0] representing estimated dead bytes / file size
    seastar::future<double> estimateTombstoneCoverage();

    // Delete tombstone file after compaction
    seastar::future<> deleteTombstoneFile();
};
