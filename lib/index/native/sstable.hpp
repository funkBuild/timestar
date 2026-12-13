#pragma once

#include "block.hpp"
#include "block_cache.hpp"
#include "bloom_filter.hpp"

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/temporary_buffer.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::index {

// SSTable file format:
//   [Data Block 0] [Data Block 1] ... [Data Block N]
//     Each block: [uncompressed_size(4)] [compressed_data(N)] [crc32(4)]
//   [Bloom Filter Block]
//   [Index Block]
//   [Footer (64 bytes)]
//
// Footer layout (64 bytes):
//   bloom_offset       (uint64_t)  offset 0
//   bloom_size         (uint64_t)  offset 8
//   index_offset       (uint64_t)  offset 16
//   index_size         (uint64_t)  offset 24
//   entry_count        (uint64_t)  offset 32
//   write_timestamp_ns (uint64_t)  offset 40  — wall-clock ns when SSTable was created
//   reserved           (uint64_t)  offset 48  — for future use
//   magic              (uint32_t)  offset 56  0x54534958 = "TSIX"
//   version            (uint32_t)  offset 60  1

static constexpr uint32_t SSTABLE_MAGIC = 0x54534958;  // "TSIX"
static constexpr uint32_t SSTABLE_VERSION = 1;
static constexpr size_t SSTABLE_FOOTER_SIZE = 64;

struct SSTableMetadata {
    uint64_t fileNumber = 0;
    uint64_t entryCount = 0;
    uint64_t fileSize = 0;
    std::string minKey;
    std::string maxKey;
    int level = 0;
    uint64_t writeTimestamp = 0;  // Wall-clock nanoseconds when SSTable was created
};

// Which of two files holds the newer version of a key they share: the one at
// the lower level, and within a level the one with the higher number. The
// number alone does not say: a compaction's output is numbered when it is
// written and holds data as old as its inputs, while newer versions may be
// waiting in files above it.
inline bool newerFile(const SSTableMetadata& a, const SSTableMetadata& b) {
    return a.level != b.level ? a.level < b.level : a.fileNumber > b.fileNumber;
}

struct IndexEntry {
    std::string firstKey;  // First key in the data block
    uint64_t offset;       // File offset of the data block
    uint32_t size;         // Compressed size of the data block
};

// Writes a sorted sequence of key-value pairs to an SSTable file.
// Step 3: Streaming writes — opens file at create(), flushes blocks to disk
// as the write buffer fills, bounding memory to ~256KB instead of unbounded.
class SSTableWriter {
public:
    // Create a writer for a new SSTable file. Opens the file handle.
    // compressionLevel: zstd level (1=fast for L0 flushes, 3=better ratio for compacted L1+).
    static seastar::future<SSTableWriter> create(std::string filename, int blockSize = 16384, int bloomBitsPerKey = 15,
                                                 int compressionLevel = 1);

    // Add a key-value pair. Keys MUST be added in sorted order.
    // Synchronous — buffers data in memory. Call flushPending() periodically
    // to stream accumulated data to disk when the buffer exceeds the threshold.
    void add(std::string_view key, std::string_view value);

    // Stream-flush pending data to disk if the write buffer exceeds the threshold,
    // and let other tasks run. Call between add() calls whenever flushAdvised().
    seastar::future<> flushPending();
    // True once enough has been added since the last flushPending() that the
    // caller should call it again. Counted in input BYTES: compressing is what
    // takes the time, and a thousand entries can be 50 KB or 250 MB.
    bool flushAdvised() const { return bytesSinceFlush_ >= FLUSH_ADVISED_BYTES; }

    // Finalize the SSTable: flush remaining block, write bloom filter,
    // index block, and footer. Returns metadata about the written file.
    seastar::future<SSTableMetadata> finish();

    // Abort without finishing (deletes the partial file).
    seastar::future<> abort();

    size_t entryCount() const { return entryCount_; }
    // Bytes of finished (compressed) data blocks so far.
    uint64_t dataBytes() const { return fileOffset_; }

private:
    SSTableWriter() = default;

    void flushBlock();
    seastar::future<> maybeStreamFlush();
    seastar::future<> streamFlush();

    std::string filename_;
    BlockBuilder currentBlock_;
    BloomFilter bloom_;
    std::vector<IndexEntry> index_;
    std::string pendingData_;   // Bounded write buffer (~256KB)
    size_t pendingOffset_ = 0;  // Offset into pendingData_ (avoids erase(0,N) copies)
    uint64_t fileOffset_ = 0;   // Logical data offset (for index entries)
    uint64_t diskOffset_ = 0;   // Physical write position on disk
    size_t entryCount_ = 0;
    size_t bytesSinceFlush_ = 0;  // input added since the last flushPending()
    int blockSize_;
    int compressionLevel_;
    std::string firstKey_;
    std::string lastKey_;
    std::string currentBlockFirstKey_;
    uint64_t writeTimestampNs_ = 0;  // Captured at create() time

    // Step 3: Streaming I/O
    seastar::file file_;
    bool fileOpen_ = false;
    size_t dmaAlign_ = 0;
    static constexpr size_t STREAM_FLUSH_THRESHOLD = 256 * 1024;
    // A quarter megabyte compresses in about half a millisecond, the
    // reactor's task quota.
    static constexpr size_t FLUSH_ADVISED_BYTES = 256 * 1024;
};

// Move-only container for a raw (compressed) block read from disk.
// Holds the DMA temporary_buffer and the on-disk block size.
struct RawBlock {
    seastar::temporary_buffer<char> data;
    uint32_t size;

    RawBlock() = default;
    RawBlock(seastar::temporary_buffer<char> d, uint32_t s) : data(std::move(d)), size(s) {}

    // Move-only (temporary_buffer is move-only)
    RawBlock(const RawBlock&) = delete;
    RawBlock& operator=(const RawBlock&) = delete;
    RawBlock(RawBlock&&) noexcept = default;
    RawBlock& operator=(RawBlock&&) noexcept = default;
};

// Reads an SSTable file and provides point lookups and range iteration.
// Step 1: Lazy block loading — only footer, index, and bloom filter are parsed
// at open(). Data blocks are decompressed on demand.
// Step 2: Optional shared block cache avoids repeated decompression of hot blocks.
class SSTableReader {
public:
    ~SSTableReader();

    // Non-copyable, non-movable (fd ownership)
    SSTableReader(const SSTableReader&) = delete;
    SSTableReader& operator=(const SSTableReader&) = delete;
    SSTableReader(SSTableReader&&) = delete;
    SSTableReader& operator=(SSTableReader&&) = delete;

    // Open an existing SSTable file. Reads entire file into memory,
    // parses footer/index/bloom, but does NOT decompress data blocks.
    //
    // blockReadSemaphore (optional) bounds concurrent cache-miss block reads.
    // It belongs to whichever store opened this reader and must outlive it.
    // It is per reader on purpose: it used to be one thread-local pointer for
    // the whole shard, which a second store on the same shard would overwrite
    // (and leave dangling once either store closed).
    static seastar::future<std::unique_ptr<SSTableReader>> open(std::string filename, BlockCache* cache = nullptr,
                                                                seastar::semaphore* blockReadSemaphore = nullptr);

    // Point lookup: returns the value for a key, or nullopt if not found.
    // Uses bloom filter to skip unnecessary block reads.
    // Reads compressed block from disk on demand (cached if block cache provided).
    seastar::future<std::optional<std::string>> get(std::string_view key);

    // Overload with a pre-computed XXH3_64bits key hash for the bloom probe —
    // callers checking many SSTables for the same key hash it once.
    seastar::future<std::optional<std::string>> get(std::string_view key, uint64_t keyHash);

    // Synchronous cache-hit fast path for get(). Returns true when resolved
    // without I/O (either definite miss via range/bloom/block-search, or hit
    // stored in `out`). Returns false on a block cache miss, placing the target
    // block index in `missBlockIndex` so the caller can invoke getFromBlockSlow().
    bool tryGetCached(std::string_view key, uint64_t keyHash, std::optional<std::string>& out,
                      size_t& missBlockIndex) const;
    // Zero-copy variant returning a string_view into the cached block buffer.
    // Valid until the next cache mutation or suspension.
    bool tryGetCachedView(std::string_view key, uint64_t keyHash, std::string_view& out, bool& found,
                          size_t& missBlockIndex) const;
    seastar::future<std::optional<std::string>> getFromBlockSlow(std::string_view key, size_t blockIndex);

    // Range iteration.
    class Iterator {
    public:
        seastar::future<> seek(std::string_view target);
        seastar::future<> seekToFirst();
        seastar::future<> next();
        // Synchronous cache-hit variants. Return true when resolved from
        // BlockCache (or EOF), false without side effects on a cache miss.
        bool trySeek(std::string_view target);
        bool trySeekToFirst();
        bool tryNextCached();
        // next() without a coroutine, for the nine hundred and ninety-odd
        // steps in a thousand that stay inside the current block. False means
        // nothing was done: the next entry is in another block, call next().
        bool tryNext() {
            if (!valid_) {
                return true;
            }
            if (!blockIter_.hasNext()) {
                return false;
            }
            blockIter_.next();
            updateFromBlockIter();
            return true;
        }

        bool valid() const { return valid_; }
        std::string_view key() const { return blockIter_.key(); }
        std::string_view value() const { return blockIter_.value(); }

    public:
        explicit Iterator(SSTableReader* reader);

    private:
        SSTableReader* reader_;
        bool valid_ = false;
        size_t blockIndex_ = 0;                                   // Current index entry
        seastar::lw_shared_ptr<const std::string> blockDataPtr_;  // Keeps decompressed data alive
        BlockReader blockReader_;
        BlockReader::Iterator blockIter_;

        bool tryLoadBlockCached(size_t idx);
        seastar::future<> loadBlock(size_t idx);
        seastar::future<> loadBlockSlow(size_t idx);
        seastar::future<> seekSlow(std::string_view target, size_t lo);
        seastar::future<> loadNextBlockFirstSlow(size_t idx);
        seastar::future<> seekToFirstSlow();
        seastar::future<> nextSlow();
        void updateFromBlockIter() { valid_ = blockIter_.valid(); }
    };

    std::unique_ptr<Iterator> newIterator();

    // Descending iteration. Entries are prefix-compressed against their
    // predecessors and can only be decoded forwards, but every sixteenth one
    // (a restart point) holds its full key: the entries from one restart point
    // to the next are decoded into a vector and walked from its end, then
    // those of the restart point before.
    class ReverseIterator {
    public:
        explicit ReverseIterator(SSTableReader* reader);

        // Position at the last key strictly below `bound` (the last key of the
        // file when `bound` is empty).
        seastar::future<> seekBefore(std::string_view bound);
        bool trySeekBefore(std::string_view bound);
        seastar::future<> prev();
        // Synchronous reverse step when the previous entry is in this block or
        // in an earlier cached block. Returns false only on a block-cache miss
        // requiring async I/O via prev().
        bool tryPrev();

        bool valid() const { return valid_; }
        std::string_view key() const {
            const RegionEntry& e = entryAt(pos_ - 1);
            return std::string_view(keyArena_.data() + e.keyOff, e.keyLen);
        }
        std::string_view value() const { return entryAt(pos_ - 1).value; }

    private:
        struct RegionEntry {
            uint32_t keyOff = 0;
            uint32_t keyLen = 0;
            std::string_view value;
        };
        static constexpr size_t kInlineEntries = 16;

        const RegionEntry& entryAt(size_t i) const {
            return i < kInlineEntries ? inlineEntries_[i] : overflowEntries_[i - kInlineEntries];
        }

        // Synchronous cache-hit block load. Returns true on cache hit.
        bool tryLoadBlockCached(size_t idx);
        // Makes `idx` the current block, positioned after its last region.
        seastar::future<> loadBlock(size_t idx);
        seastar::future<> loadBlockSlow(size_t idx);
        seastar::future<> seekBeforeSlow(std::string_view bound, size_t blockIdx);
        // Steps to the region before the current one, crossing into earlier
        // blocks as needed, until one has entries. False at the start of the file.
        seastar::future<bool> previousRegion();
        seastar::future<bool> previousRegionSlow();
        void decodeRegion(size_t region, std::string_view bound = {});

        SSTableReader* reader_;
        bool valid_ = false;
        size_t blockIndex_ = 0;
        seastar::lw_shared_ptr<const std::string> blockDataPtr_;  // keeps the values alive
        BlockReader blockReader_;
        size_t region_ = 0;  // entries hold regions [region_, ...)
        // Packed flat key arena + inline entry slots eliminate up to 16
        // per-entry heap strings and vector growth reallocs per region decode.
        std::string keyArena_;
        std::array<RegionEntry, kInlineEntries> inlineEntries_{};
        std::vector<RegionEntry> overflowEntries_;
        size_t pos_ = 0;  // current entry is entryAt(pos_ - 1)
    };

    std::unique_ptr<ReverseIterator> newReverseIterator();

    const SSTableMetadata& metadata() const { return metadata_; }
    const std::string& filename() const { return filename_; }

    // Step 1: close() releases raw file data.
    // Step 2: Proactively evicts blocks from the shared cache.
    seastar::future<> close();

    // Decompress a single block from the raw file data. Returns the
    // decompressed block content. Does NOT consult the block cache.
    seastar::future<std::string> decompressBlock(size_t blockIndex);

    size_t blockCount() const { return index_.size(); }
    uint64_t cacheId() const { return cacheId_; }

private:
    SSTableReader() = default;

    // I/O-only: read the raw (compressed) block from disk via DMA.
    seastar::future<RawBlock> readRawBlock(size_t blockIndex);

    // CPU-only: verify CRC and decompress a raw block. Pure function, no I/O.
    static std::string decompressRawBlock(const RawBlock& raw, std::string_view filename, size_t blockIndex);

    // Find the block index for a key via binary search on the index.
    // Uses two-phase lookup when summary index is available:
    //   Phase 1: Binary search compact summary_ (~N/64 entries) to narrow range
    //   Phase 2: Binary search within the narrowed range of index_ (~64 entries)
    size_t findBlock(std::string_view key) const;

    // Build the summary index from index_ entries. Called once during open().
    void buildSummary();

    // Get decompressed block data, checking cache first.
    // On cache hit, returns the cached shared_ptr (zero-copy, no coroutine frame).
    // On cache miss, reads and decompresses from disk asynchronously,
    // wraps in a shared_ptr, caches it, and returns it.
    seastar::future<seastar::lw_shared_ptr<const std::string>> getDecompressedBlock(size_t idx);
    seastar::future<seastar::lw_shared_ptr<const std::string>> getDecompressedBlockSlow(size_t idx);

    std::string filename_;
    SSTableMetadata metadata_;
    BloomFilter bloom_;
    std::vector<IndexEntry> index_;

    // Two-level summary index for faster block lookups at high cardinality.
    // Samples every SUMMARY_INTERVAL-th entry from index_ to narrow binary search.
    // SummaryEntry::key is a string_view into index_[i].firstKey — safe because
    // index_ is immutable after open() and outlives summary_.
    static constexpr size_t SUMMARY_INTERVAL = 64;

    struct SummaryEntry {
        std::string_view key;  // Points into index_[indexPos].firstKey
        size_t indexPos;       // Position in index_ array
    };
    std::vector<SummaryEntry> summary_;

    // On-disk streaming: keep a Seastar DMA file open for async reads of data blocks.
    // Only metadata (bloom + index) is held in memory — data blocks are read on demand
    // and cached via the block cache. This bounds per-SSTable memory to O(bloom + index)
    // instead of O(file_size).
    seastar::file readFile_;
    bool readFileOpen_ = false;

    // Step 2: Block cache (optional, shared across SSTables on this shard)
    BlockCache* blockCache_ = nullptr;
    uint64_t cacheId_ = 0;

    // Limits concurrent cache-miss block reads (DMA I/O) for the owning store.
    seastar::semaphore* blockReadSemaphore_ = nullptr;
};

}  // namespace timestar::index
