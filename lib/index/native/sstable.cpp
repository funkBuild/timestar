#include "sstable.hpp"

#include "crc32.hpp"

#include <xxhash.h>
#include <zstd.h>

#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <stdexcept>

// Thread-local zstd contexts for SSTable block compress/decompress.
namespace {
struct ZstdCCtxDeleter {
    void operator()(ZSTD_CCtx* p) const { ZSTD_freeCCtx(p); }
};
struct ZstdDCtxDeleter {
    void operator()(ZSTD_DCtx* p) const { ZSTD_freeDCtx(p); }
};

static ZSTD_CCtx* getSstCCtx() {
    static thread_local std::unique_ptr<ZSTD_CCtx, ZstdCCtxDeleter> ctx(ZSTD_createCCtx());
    return ctx.get();
}
static ZSTD_DCtx* getSstDCtx() {
    static thread_local std::unique_ptr<ZSTD_DCtx, ZstdDCtxDeleter> ctx(ZSTD_createDCtx());
    return ctx.get();
}
}  // namespace

namespace timestar::index {

// --- SSTableReader static members ---

// --- SSTableReader destructor ---
// The seastar::file is ref-counted; no explicit close needed here.
// Block cache eviction is handled by close() — NOT here, because with
// shared_ptr the reader can outlive the NativeIndex that owns the BlockCache.
SSTableReader::~SSTableReader() = default;

// --- Helper: encode/decode fixed integers ---

static void encodeFixed32(char* buf, uint32_t v) {
    buf[0] = static_cast<char>(v & 0xff);
    buf[1] = static_cast<char>((v >> 8) & 0xff);
    buf[2] = static_cast<char>((v >> 16) & 0xff);
    buf[3] = static_cast<char>((v >> 24) & 0xff);
}

static void encodeFixed64(char* buf, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        buf[i] = static_cast<char>((v >> (i * 8)) & 0xff);
    }
}

static uint32_t decodeFixed32(const char* p) {
    return static_cast<uint32_t>(static_cast<uint8_t>(p[0])) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 8) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 16) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[3])) << 24);
}

static uint64_t decodeFixed64(const char* p) {
    uint64_t result = 0;
    for (int i = 0; i < 8; ++i) {
        result |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (i * 8);
    }
    return result;
}

// --- SSTableWriter (Step 3: streaming writes) ---

seastar::future<SSTableWriter> SSTableWriter::create(std::string filename, int blockSize, int bloomBitsPerKey,
                                                     int compressionLevel) {
    SSTableWriter writer;
    writer.filename_ = filename;
    writer.blockSize_ = blockSize;
    writer.compressionLevel_ = compressionLevel;
    writer.bloom_ = BloomFilter(bloomBitsPerKey);
    writer.currentBlock_ = BlockBuilder(16);
    writer.writeTimestampNs_ = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count());

    // Step 3: Open file at creation time for streaming writes
    std::string_view filenameView{filename};
    writer.file_ = co_await seastar::open_file_dma(
        filenameView, seastar::open_flags::wo | seastar::open_flags::create | seastar::open_flags::truncate);
    writer.dmaAlign_ = writer.file_.disk_write_dma_alignment();
    writer.fileOpen_ = true;

    co_return std::move(writer);
}

void SSTableWriter::add(std::string_view key, std::string_view value) {
    if (entryCount_ == 0) {
        firstKey_.assign(key.data(), key.size());
        pendingData_.reserve(STREAM_FLUSH_THRESHOLD + STREAM_FLUSH_THRESHOLD / 4);
    }

    if (currentBlock_.empty()) {
        currentBlockFirstKey_.assign(key.data(), key.size());
    }

    bloom_.addKey(key);
    currentBlock_.add(key, value);
    ++entryCount_;
    bytesSinceFlush_ += key.size() + value.size();

    // Flush block to in-memory buffer when it exceeds the target size
    if (currentBlock_.currentSize() >= static_cast<size_t>(blockSize_)) {
        flushBlock();
    }
}

seastar::future<> SSTableWriter::flushPending() {
    bytesSinceFlush_ = 0;
    co_await maybeStreamFlush();
    co_await seastar::coroutine::maybe_yield();
}

void SSTableWriter::flushBlock() {
    if (currentBlock_.empty())
        return;

    const auto blkLast = currentBlock_.lastKey();
    lastKey_.assign(blkLast.data(), blkLast.size());
    const std::string_view rawBlock = currentBlock_.finishView();

    // Compress with zstd (level configured at create time: 1=fast for L0, 3=better for L1+)
    static thread_local std::string tlSstCompBuf;
    const size_t maxCompressed = ZSTD_compressBound(rawBlock.size());
    if (tlSstCompBuf.size() < maxCompressed) {
        tlSstCompBuf.resize_and_overwrite(maxCompressed, [maxCompressed](char*, size_t) { return maxCompressed; });
    }
    const size_t compressedSize = ZSTD_compressCCtx(getSstCCtx(), tlSstCompBuf.data(), maxCompressed, rawBlock.data(),
                                                    rawBlock.size(), compressionLevel_);
    if (ZSTD_isError(compressedSize)) {
        throw std::runtime_error(std::string("SSTable zstd compression failed: ") + ZSTD_getErrorName(compressedSize));
    }
    const std::string_view compressed(tlSstCompBuf.data(), compressedSize);

    // Prepend uncompressed size as fixed32 so reader can allocate decompression buffer
    char sizeBuf[4];
    encodeFixed32(sizeBuf, static_cast<uint32_t>(rawBlock.size()));

    // Compute CRC32 over the block content (size prefix + compressed data)
    uint32_t crc = CRC32::update(CRC32::INIT, sizeBuf, 4);
    crc = CRC32::finalize(CRC32::update(crc, compressed.data(), compressed.size()));
    char crcBuf[4];
    encodeFixed32(crcBuf, crc);

    // Record index entry (offset is within the logical data stream)
    IndexEntry entry;
    entry.firstKey = std::move(currentBlockFirstKey_);
    entry.offset = fileOffset_;
    entry.size = static_cast<uint32_t>(4 + compressed.size() + 4);  // size_prefix + data + crc
    index_.push_back(std::move(entry));

    // Append to write buffer
    pendingData_.append(sizeBuf, 4);
    pendingData_.append(compressed);
    pendingData_.append(crcBuf, 4);
    fileOffset_ += 4 + compressed.size() + 4;

    currentBlock_.reset();
}

seastar::future<> SSTableWriter::maybeStreamFlush() {
    if ((pendingData_.size() - pendingOffset_) >= STREAM_FLUSH_THRESHOLD) {
        co_await streamFlush();
    }
}

seastar::future<> SSTableWriter::streamFlush() {
    size_t available = pendingData_.size() - pendingOffset_;
    if (available == 0 || !fileOpen_)
        co_return;

    // Round down to DMA alignment boundary — write only complete aligned chunks.
    // Remaining bytes stay in pendingData_ for the next flush or finish().
    size_t chunkSize = available & ~(dmaAlign_ - 1);
    if (chunkSize == 0)
        co_return;

    auto buf = seastar::temporary_buffer<char>::aligned(dmaAlign_, chunkSize);
    std::memcpy(buf.get_write(), pendingData_.data() + pendingOffset_, chunkSize);

    size_t written = 0;
    while (written < chunkSize) {
        auto n = co_await file_.dma_write(diskOffset_ + written, buf.get() + written, chunkSize - written);
        if (n == 0)
            throw std::runtime_error("SSTable dma_write returned 0");
        written += n;
    }

    diskOffset_ += chunkSize;
    pendingOffset_ += chunkSize;

    // Compact when offset exceeds half the buffer to avoid unbounded growth
    if (pendingOffset_ > pendingData_.size() / 2) {
        pendingData_.erase(0, pendingOffset_);
        pendingOffset_ = 0;
    }
}

seastar::future<SSTableMetadata> SSTableWriter::finish() {
    // Flush any remaining entries to buffer
    flushBlock();

    // Build bloom filter and append to buffer
    bloom_.build();
    std::string bloomData;
    bloom_.serializeTo(bloomData);
    uint64_t bloomOffset = fileOffset_;
    pendingData_.append(bloomData);
    fileOffset_ += bloomData.size();

    // Build index block and append to buffer
    uint64_t indexOffset = fileOffset_;
    {
        char buf[4];
        encodeFixed32(buf, static_cast<uint32_t>(index_.size()));
        pendingData_.append(buf, 4);
        fileOffset_ += 4;

        for (const auto& entry : index_) {
            encodeFixed32(buf, static_cast<uint32_t>(entry.firstKey.size()));
            pendingData_.append(buf, 4);
            pendingData_.append(entry.firstKey);

            char buf8[8];
            encodeFixed64(buf8, entry.offset);
            pendingData_.append(buf8, 8);

            encodeFixed32(buf, entry.size);
            pendingData_.append(buf, 4);

            fileOffset_ += 4 + entry.firstKey.size() + 8 + 4;
        }
    }
    uint64_t indexSize = fileOffset_ - indexOffset;

    // Build footer (64 bytes) and append to buffer
    char footer[SSTABLE_FOOTER_SIZE];
    std::memset(footer, 0, SSTABLE_FOOTER_SIZE);
    encodeFixed64(footer + 0, bloomOffset);
    encodeFixed64(footer + 8, bloomData.size());
    encodeFixed64(footer + 16, indexOffset);
    encodeFixed64(footer + 24, indexSize);
    encodeFixed64(footer + 32, entryCount_);
    encodeFixed64(footer + 40, writeTimestampNs_);
    // footer + 48: reserved (8 bytes, zeroed)
    encodeFixed32(footer + 56, SSTABLE_MAGIC);
    encodeFixed32(footer + 60, SSTABLE_VERSION);
    pendingData_.append(footer, SSTABLE_FOOTER_SIZE);
    fileOffset_ += SSTABLE_FOOTER_SIZE;

    if (fileOffset_ == 0 || !fileOpen_) {
        if (fileOpen_) {
            co_await file_.close();
            fileOpen_ = false;
        }
        co_return SSTableMetadata{};
    }

    // Compact any offset before the final write
    if (pendingOffset_ > 0) {
        pendingData_.erase(0, pendingOffset_);
        pendingOffset_ = 0;
    }

    // Final DMA write of remaining buffer (bloom + index + footer + any leftover data blocks)
    std::exception_ptr err;
    try {
        const size_t dataSize = pendingData_.size();
        const size_t paddedSize = (diskOffset_ + dataSize + dmaAlign_ - 1) & ~(dmaAlign_ - 1);
        const size_t writeSize = paddedSize - diskOffset_;

        auto buf = seastar::temporary_buffer<char>::aligned(dmaAlign_, writeSize);
        std::memset(buf.get_write(), 0, writeSize);
        std::memcpy(buf.get_write(), pendingData_.data(), dataSize);

        size_t written = 0;
        while (written < writeSize) {
            auto n = co_await file_.dma_write(diskOffset_ + written, buf.get() + written, writeSize - written);
            if (n == 0)
                throw std::runtime_error("SSTable dma_write returned 0");
            written += n;
        }

        if (paddedSize != fileOffset_) {
            co_await file_.truncate(fileOffset_);
        }
        co_await file_.flush();
    } catch (...) {
        err = std::current_exception();
    }

    co_await file_.close();
    fileOpen_ = false;
    if (err)
        std::rethrow_exception(err);

    // Crash-edge hardening: fsync the parent directory so the new file's
    // directory entry is durable before the manifest references it. Without
    // this, a crash after the manifest fsync could leave a manifest entry
    // pointing at a file whose directory entry was lost.
    {
        auto parentDir = std::filesystem::path(filename_).parent_path().string();
        if (!parentDir.empty()) {
            co_await seastar::sync_directory(parentDir);
        }
    }

    // Free the buffer
    pendingData_.clear();
    pendingData_.shrink_to_fit();

    SSTableMetadata meta;
    meta.entryCount = entryCount_;
    meta.fileSize = fileOffset_;
    meta.minKey = firstKey_;
    meta.maxKey = lastKey_;
    meta.writeTimestamp = writeTimestampNs_;
    co_return meta;
}

seastar::future<> SSTableWriter::abort() {
    if (fileOpen_) {
        co_await file_.close();
        fileOpen_ = false;
    }
    // Remove the partial file to avoid orphaned SSTables accumulating on disk.
    if (!filename_.empty()) {
        try {
            co_await seastar::remove_file(filename_);
        } catch (...) {
            // Best-effort removal — file may not exist if create() partially failed.
        }
    }
}

// --- SSTableReader (Step 1: lazy block loading, Step 2: block cache) ---

seastar::future<std::unique_ptr<SSTableReader>> SSTableReader::open(std::string filename, BlockCache* cache,
                                                                    seastar::semaphore* blockReadSemaphore) {
    // Cannot use std::make_unique here: SSTableReader() constructor is private
    // (factory pattern — callers must use SSTableReader::open()).
    auto reader = std::unique_ptr<SSTableReader>(new SSTableReader());
    reader->filename_ = filename;
    reader->blockCache_ = cache;
    reader->cacheId_ = cache ? BlockCache::nextCacheId() : 0;
    reader->blockReadSemaphore_ = blockReadSemaphore;

    auto file = co_await seastar::open_file_dma(filename, seastar::open_flags::ro);

    auto fileSize = co_await file.size();
    if (fileSize < SSTABLE_FOOTER_SIZE) {
        co_await file.close();
        throw std::runtime_error("SSTable file too small: " + filename);
    }

    // Read the 64-byte footer from the end of the file.
    const size_t dmaAlign = file.disk_read_dma_alignment();
    const size_t footerReadOffset = fileSize - SSTABLE_FOOTER_SIZE;
    const size_t alignedFooterOffset = footerReadOffset & ~(dmaAlign - 1);
    const size_t footerReadSize = ((fileSize - alignedFooterOffset) + dmaAlign - 1) & ~(dmaAlign - 1);
    auto footerBuf = seastar::temporary_buffer<char>::aligned(dmaAlign, footerReadSize);
    size_t footerRead = 0;
    while (footerRead < footerReadSize) {
        auto n = co_await file.dma_read(alignedFooterOffset + footerRead, footerBuf.get_write() + footerRead,
                                        footerReadSize - footerRead);
        if (n == 0)
            break;
        footerRead += n;
    }
    // Validate we read enough bytes to cover the actual footer data.
    // footerReadSize is DMA-aligned and may extend past EOF, so check against
    // the real byte count needed: from alignedFooterOffset to end of file.
    const size_t footerBytesNeeded = fileSize - alignedFooterOffset;
    if (footerRead < footerBytesNeeded) {
        co_await file.close();
        throw std::runtime_error("SSTable truncated footer read (" + std::to_string(footerRead) + " of " +
                                 std::to_string(footerBytesNeeded) + " bytes): " + filename);
    }

    const char* fp = footerBuf.get() + (footerReadOffset - alignedFooterOffset);
    uint32_t magic = decodeFixed32(fp + 56);
    uint32_t version = decodeFixed32(fp + 60);

    if (magic != SSTABLE_MAGIC) {
        co_await file.close();
        throw std::runtime_error("SSTable bad magic: " + filename);
    }
    if (version != SSTABLE_VERSION) {
        co_await file.close();
        throw std::runtime_error("SSTable unsupported version " + std::to_string(version) + ": " + filename);
    }

    uint64_t bloomOffset = decodeFixed64(fp + 0);
    uint64_t bloomSize = decodeFixed64(fp + 8);
    uint64_t indexOffset = decodeFixed64(fp + 16);
    uint64_t indexSize = decodeFixed64(fp + 24);
    uint64_t entryCount = decodeFixed64(fp + 32);
    uint64_t writeTimestampNs = decodeFixed64(fp + 40);

    reader->metadata_.entryCount = entryCount;
    reader->metadata_.fileSize = fileSize;
    reader->metadata_.writeTimestamp = writeTimestampNs;

    // Read bloom + index in a single DMA read (they're contiguous at the end of the file).
    uint64_t metaStart = std::min(bloomOffset, indexOffset);
    uint64_t metaEnd = fileSize - SSTABLE_FOOTER_SIZE;
    if (metaStart < metaEnd) {
        size_t alignedMetaOffset = metaStart & ~(dmaAlign - 1);
        size_t alignedMetaSize = ((metaEnd - alignedMetaOffset) + dmaAlign - 1) & ~(dmaAlign - 1);
        auto metaBuf = seastar::temporary_buffer<char>::aligned(dmaAlign, alignedMetaSize);
        size_t metaRead = 0;
        while (metaRead < alignedMetaSize) {
            auto n = co_await file.dma_read(alignedMetaOffset + metaRead, metaBuf.get_write() + metaRead,
                                            alignedMetaSize - metaRead);
            if (n == 0)
                break;
            metaRead += n;
        }
        // Validate we read enough bytes to cover the actual metadata region.
        // alignedMetaSize is DMA-aligned and may extend past EOF, so check
        // against the real byte count: from alignedMetaOffset to metaEnd.
        const size_t metaBytesNeeded = metaEnd - alignedMetaOffset;
        if (metaRead < metaBytesNeeded) {
            co_await file.close();
            throw std::runtime_error("SSTable truncated metadata read (" + std::to_string(metaRead) + " of " +
                                     std::to_string(metaBytesNeeded) + " bytes): " + filename);
        }

        const char* metaBase = metaBuf.get() + (metaStart - alignedMetaOffset);

        // Parse bloom filter
        if (bloomSize > 0 && bloomOffset >= metaStart && bloomOffset + bloomSize <= metaEnd) {
            reader->bloom_ =
                BloomFilter::deserializeFrom(std::string_view(metaBase + (bloomOffset - metaStart), bloomSize));
        } else {
            reader->bloom_ = BloomFilter::createNull();
        }

        // Parse index block
        if (indexSize > 0 && indexOffset >= metaStart && indexOffset + indexSize <= metaEnd) {
            const char* ip = metaBase + (indexOffset - metaStart);
            const char* iend = ip + indexSize;

            if (ip + 4 > iend)
                throw std::runtime_error("SSTable index truncated");
            uint32_t numEntries = decodeFixed32(ip);
            ip += 4;

            // Guard against corrupt index claiming more entries than the data can hold.
            // Each entry needs at minimum 16 bytes (4 keyLen + 8 offset + 4 size).
            size_t remainingBytes = static_cast<size_t>(iend - ip);
            if (numEntries > remainingBytes / 16) {
                throw std::runtime_error("SSTable index claims " + std::to_string(numEntries) + " entries but only " +
                                         std::to_string(remainingBytes) + " bytes remain");
            }
            reader->index_.reserve(numEntries);
            for (uint32_t i = 0; i < numEntries; ++i) {
                if (ip + 4 > iend)
                    throw std::runtime_error("SSTable index entry truncated");
                uint32_t keyLen = decodeFixed32(ip);
                ip += 4;

                if (ip + keyLen > iend)
                    throw std::runtime_error("SSTable index key truncated");
                std::string firstKey(ip, keyLen);
                ip += keyLen;

                if (ip + 12 > iend)
                    throw std::runtime_error("SSTable index offset truncated");
                uint64_t offset = decodeFixed64(ip);
                ip += 8;
                uint32_t size = decodeFixed32(ip);
                ip += 4;

                reader->index_.push_back({std::move(firstKey), offset, size});
            }

            if (!reader->index_.empty()) {
                reader->metadata_.minKey = reader->index_.front().firstKey;
            }
        }
    } else {
        reader->bloom_ = BloomFilter::createNull();
    }

    // A file that holds entries but produced no index would answer "not found"
    // for every key in it — silently, for the life of the file, with nothing in
    // the log. Every other corruption path here throws; this one must too, so
    // the file surfaces as unreadable rather than as an authoritative empty.
    if (entryCount > 0 && reader->index_.empty()) {
        throw std::runtime_error("SSTable metadata region unreadable (no index for " + std::to_string(entryCount) +
                                 " entries): " + filename);
    }

    // Build two-level summary index for faster block lookups
    reader->buildSummary();

    // Keep the Seastar DMA file handle open for async block reads on cache miss.
    reader->readFile_ = std::move(file);
    reader->readFileOpen_ = true;

    // Populate the key range: minKey comes from the index (first key of the
    // first block, set above); maxKey requires reading the last data block —
    // the index only stores each block's FIRST key. One extra block read at
    // open() enables range-based pruning in kvGet/kvExists/kvPrefixScan.
    if (!reader->index_.empty() && reader->metadata_.maxKey.empty()) {
        auto lastBlockData = co_await reader->decompressBlock(reader->index_.size() - 1);
        BlockReader lastBlock(lastBlockData);
        if (lastBlock.valid()) {
            auto blockIt = lastBlock.newIterator();
            blockIt.seekToFirst();
            std::string lastKey;
            while (blockIt.valid()) {
                lastKey.assign(blockIt.key().data(), blockIt.key().size());
                blockIt.next();
            }
            reader->metadata_.maxKey = std::move(lastKey);
        }
    }

    co_return std::move(reader);
}

seastar::future<RawBlock> SSTableReader::readRawBlock(size_t blockIndex) {
    if (blockIndex >= index_.size()) {
        throw std::runtime_error("SSTable block index out of range");
    }
    const auto& entry = index_[blockIndex];
    if (entry.size < 8) {  // Need at least: 4 (size prefix) + 0 (data) + 4 (crc)
        throw std::runtime_error("SSTable block too small");
    }

    // Acquire concurrency semaphore if configured (limits concurrent DMA reads per shard).
    std::optional<seastar::semaphore_units<>> units;
    if (blockReadSemaphore_) {
        units.emplace(co_await seastar::get_units(*blockReadSemaphore_, 1));
    }

    // Read the full block including CRC from disk using async DMA read.
    // dma_read<char> handles DMA alignment internally — reads the enclosing
    // aligned region and returns only the requested bytes.
    auto buf = co_await readFile_.dma_read<char>(entry.offset, entry.size);
    if (buf.size() < entry.size) {
        throw std::runtime_error("SSTable dma_read short for block " + std::to_string(blockIndex) + " in " + filename_);
    }

    co_return RawBlock{std::move(buf), entry.size};
}

std::string SSTableReader::decompressRawBlock(const RawBlock& raw, std::string_view filename, size_t blockIndex) {
    const char* data = raw.data.get();

    // Verify CRC32 (covers size prefix + compressed data, excludes trailing CRC itself)
    uint32_t storedCrc = decodeFixed32(data + raw.size - 4);
    uint32_t computedCrc = CRC32::compute(data, raw.size - 4);
    if (storedCrc != computedCrc) {
        throw std::runtime_error(std::string("SSTable block CRC32 mismatch in ") + std::string(filename) + " block " +
                                 std::to_string(blockIndex));
    }

    // Decompress (skip size prefix, exclude CRC)
    uint32_t uncompressedSize = decodeFixed32(data);
    static constexpr uint32_t MAX_BLOCK_SIZE = 64 * 1024 * 1024;  // 64MB sanity limit
    if (uncompressedSize > MAX_BLOCK_SIZE) {
        throw std::runtime_error("SSTable block uncompressed size too large: " + std::to_string(uncompressedSize) +
                                 " bytes (max " + std::to_string(MAX_BLOCK_SIZE) + ")");
    }
    std::string result;
    size_t decompSize = 0;
    result.resize_and_overwrite(uncompressedSize, [&](char* dst, size_t n) noexcept {
        decompSize = ZSTD_decompressDCtx(getSstDCtx(), dst, n, data + 4, raw.size - 4 - 4);
        return ZSTD_isError(decompSize) ? 0 : decompSize;
    });
    if (ZSTD_isError(decompSize)) {
        throw std::runtime_error(std::string("SSTable zstd decompression failed: ") + ZSTD_getErrorName(decompSize));
    }
    if (decompSize != uncompressedSize) {
        throw std::runtime_error("SSTable block decompressed size mismatch: expected " +
                                 std::to_string(uncompressedSize) + ", got " + std::to_string(decompSize));
    }
    return result;
}

seastar::future<std::string> SSTableReader::decompressBlock(size_t blockIndex) {
    auto raw = co_await readRawBlock(blockIndex);
    co_return decompressRawBlock(raw, filename_, blockIndex);
}

void SSTableReader::buildSummary() {
    // Only build summary when there are enough blocks to benefit.
    // With fewer than SUMMARY_INTERVAL * 2 blocks, the full binary search is already
    // fast enough (< 8 comparisons) and the summary overhead isn't worthwhile.
    if (index_.size() <= SUMMARY_INTERVAL * 2) {
        return;
    }

    summary_.reserve(index_.size() / SUMMARY_INTERVAL + 1);
    for (size_t i = 0; i < index_.size(); i += SUMMARY_INTERVAL) {
        summary_.push_back({std::string_view(index_[i].firstKey), i});
    }
}

size_t SSTableReader::findBlock(std::string_view key) const {
    size_t lo = 0, hi = index_.size();

    // Phase 1: If summary exists, narrow the search range via the compact summary.
    // This reduces the search space from O(log N) over all blocks to
    // O(log(N/64)) + O(log 64) = O(log N) same asymptotic, but with much
    // better cache locality — the summary fits in 1-2 cache lines.
    if (!summary_.empty()) {
        size_t slo = 0, shi = summary_.size();
        while (slo + 1 < shi) {
            size_t mid = slo + (shi - slo) / 2;
            if (summary_[mid].key <= key) {
                slo = mid;
            } else {
                shi = mid;
            }
        }
        lo = summary_[slo].indexPos;
        hi = (slo + 1 < summary_.size()) ? summary_[slo + 1].indexPos + 1 : index_.size();
    }

    // Phase 2: Binary search within the narrowed range
    while (lo + 1 < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (index_[mid].firstKey <= std::string_view(key)) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    return lo;
}

seastar::future<seastar::lw_shared_ptr<const std::string>> SSTableReader::getDecompressedBlock(size_t idx) {
    if (blockCache_) {
        if (auto cached = blockCache_->get(cacheId_, idx)) {
            return seastar::make_ready_future<seastar::lw_shared_ptr<const std::string>>(std::move(cached));
        }
    }
    return getDecompressedBlockSlow(idx);
}

seastar::future<seastar::lw_shared_ptr<const std::string>> SSTableReader::getDecompressedBlockSlow(size_t idx) {
    auto block = co_await decompressBlock(idx);
    if (blockCache_) {
        co_return blockCache_->put(cacheId_, idx, std::move(block));
    }
    co_return seastar::make_lw_shared<const std::string>(std::move(block));
}

seastar::future<std::optional<std::string>> SSTableReader::get(std::string_view key) {
    return get(key, XXH3_64bits(key.data(), key.size()));
}

bool SSTableReader::tryGetCachedView(std::string_view key, uint64_t keyHash, std::string_view& out, bool& found,
                                     size_t& missBlockIndex) const {
    found = false;
    if (index_.empty()) {
        return true;
    }

    // Key-range check: skip the bloom probe and block read entirely when the
    // key falls outside [minKey, maxKey]. maxKey is populated at open().
    if (key < metadata_.minKey || (!metadata_.maxKey.empty() && key > metadata_.maxKey)) {
        return true;
    }

    // Bloom filter check
    if (!bloom_.mayContainHash(keyHash)) {
        return true;
    }

    // Binary search index to find the right data block.
    const size_t lo = findBlock(key);
    if (!blockCache_) {
        missBlockIndex = lo;
        return false;
    }
    const std::string* blockDataPtr = blockCache_->getPtr(cacheId_, lo);
    if (!blockDataPtr) {
        missBlockIndex = lo;
        return false;
    }
    BlockReader blockReader(*blockDataPtr);
    if (!blockReader.valid()) {
        return true;
    }
    if (blockReader.findExact(key, out)) {
        found = true;
    }
    return true;
}

bool SSTableReader::tryGetCached(std::string_view key, uint64_t keyHash, std::optional<std::string>& out,
                                 size_t& missBlockIndex) const {
    std::string_view val;
    bool found = false;
    if (!tryGetCachedView(key, keyHash, val, found, missBlockIndex)) {
        return false;
    }
    if (found) {
        out.emplace(val);
    }
    return true;
}

seastar::future<std::optional<std::string>> SSTableReader::getFromBlockSlow(std::string_view key, size_t blockIndex) {
    auto blockDataPtr = co_await getDecompressedBlockSlow(blockIndex);
    BlockReader blockReader(*blockDataPtr);
    if (!blockReader.valid()) {
        co_return std::nullopt;
    }
    std::string_view val;
    if (blockReader.findExact(key, val)) {
        co_return std::string(val);
    }
    co_return std::nullopt;
}

seastar::future<std::optional<std::string>> SSTableReader::get(std::string_view key, uint64_t keyHash) {
    std::optional<std::string> out;
    size_t missBlock = 0;
    if (tryGetCached(key, keyHash, out, missBlock)) {
        return seastar::make_ready_future<std::optional<std::string>>(std::move(out));
    }
    return getFromBlockSlow(key, missBlock);
}

seastar::future<> SSTableReader::close() {
    // Step 2: Proactively evict this reader's blocks from the shared cache
    if (blockCache_ && cacheId_ != 0) {
        blockCache_->evict(cacheId_);
    }
    // Close the Seastar DMA file used for async block reads
    if (readFileOpen_) {
        co_await readFile_.close();
        readFileOpen_ = false;
    }
}

// --- SSTableReader::Iterator ---

SSTableReader::Iterator::Iterator(SSTableReader* reader) : reader_(reader) {}

bool SSTableReader::Iterator::tryLoadBlockCached(size_t idx) {
    if (idx >= reader_->index_.size()) {
        valid_ = false;
        return true;
    }
    if (!reader_->blockCache_) {
        return false;
    }
    auto cached = reader_->blockCache_->get(reader_->cacheId_, idx);
    if (!cached) {
        return false;
    }
    blockIndex_ = idx;
    blockDataPtr_ = std::move(cached);
    blockReader_ = BlockReader(*blockDataPtr_);
    if (!blockReader_.valid()) {
        valid_ = false;
        return true;
    }
    blockIter_ = blockReader_.newIterator();
    return true;
}

seastar::future<> SSTableReader::Iterator::loadBlock(size_t idx) {
    if (tryLoadBlockCached(idx)) {
        return seastar::make_ready_future<>();
    }
    return loadBlockSlow(idx);
}

seastar::future<> SSTableReader::Iterator::loadBlockSlow(size_t idx) {
    blockIndex_ = idx;
    blockDataPtr_ = co_await reader_->getDecompressedBlockSlow(idx);
    blockReader_ = BlockReader(*blockDataPtr_);
    if (!blockReader_.valid()) {
        valid_ = false;
        co_return;
    }
    blockIter_ = blockReader_.newIterator();
}

bool SSTableReader::Iterator::trySeekToFirst() {
    if (reader_->index_.empty()) {
        valid_ = false;
        return true;
    }
    if (!tryLoadBlockCached(0)) {
        return false;
    }
    if (blockReader_.valid()) {
        blockIter_.seekToFirst();
        updateFromBlockIter();
    }
    return true;
}

bool SSTableReader::Iterator::trySeek(std::string_view target) {
    if (reader_->index_.empty()) {
        valid_ = false;
        return true;
    }
    const size_t lo = reader_->findBlock(target);
    if (!tryLoadBlockCached(lo)) {
        return false;
    }
    if (!blockReader_.valid()) {
        valid_ = false;
        return true;
    }
    blockIter_.seek(target);
    updateFromBlockIter();
    if (!valid_ && lo + 1 < reader_->index_.size()) {
        if (!tryLoadBlockCached(lo + 1)) {
            return false;
        }
        if (blockReader_.valid()) {
            blockIter_.seekToFirst();
            updateFromBlockIter();
        }
    }
    return true;
}

bool SSTableReader::Iterator::tryNextCached() {
    if (!valid_) {
        return true;
    }
    if (blockIter_.hasNext()) {
        blockIter_.next();
        updateFromBlockIter();
        return true;
    }
    if (blockIndex_ + 1 >= reader_->index_.size()) {
        valid_ = false;
        return true;
    }
    if (!tryLoadBlockCached(blockIndex_ + 1)) {
        return false;
    }
    if (blockReader_.valid()) {
        blockIter_.seekToFirst();
        updateFromBlockIter();
    }
    return true;
}

seastar::future<> SSTableReader::Iterator::seekToFirst() {
    if (reader_->index_.empty()) {
        valid_ = false;
        return seastar::make_ready_future<>();
    }
    if (tryLoadBlockCached(0)) {
        if (blockReader_.valid()) {
            blockIter_.seekToFirst();
            updateFromBlockIter();
        }
        return seastar::make_ready_future<>();
    }
    return seekToFirstSlow();
}

seastar::future<> SSTableReader::Iterator::seekToFirstSlow() {
    co_await loadBlockSlow(0);
    if (blockReader_.valid()) {
        blockIter_.seekToFirst();
        updateFromBlockIter();
    }
}

seastar::future<> SSTableReader::Iterator::seek(std::string_view target) {
    if (reader_->index_.empty()) {
        valid_ = false;
        return seastar::make_ready_future<>();
    }

    // Binary search for the right block
    const size_t lo = reader_->findBlock(target);
    if (tryLoadBlockCached(lo)) {
        if (!blockReader_.valid()) {
            valid_ = false;
            return seastar::make_ready_future<>();
        }
        blockIter_.seek(target);
        updateFromBlockIter();
        if (!valid_ && lo + 1 < reader_->index_.size()) {
            if (tryLoadBlockCached(lo + 1)) {
                if (blockReader_.valid()) {
                    blockIter_.seekToFirst();
                    updateFromBlockIter();
                }
                return seastar::make_ready_future<>();
            }
            return loadNextBlockFirstSlow(lo + 1);
        }
        return seastar::make_ready_future<>();
    }
    return seekSlow(target, lo);
}

seastar::future<> SSTableReader::Iterator::loadNextBlockFirstSlow(size_t idx) {
    co_await loadBlockSlow(idx);
    if (blockReader_.valid()) {
        blockIter_.seekToFirst();
        updateFromBlockIter();
    }
}

seastar::future<> SSTableReader::Iterator::seekSlow(std::string_view target, size_t lo) {
    co_await loadBlockSlow(lo);
    if (!blockReader_.valid()) {
        valid_ = false;
        co_return;
    }
    blockIter_.seek(target);
    updateFromBlockIter();

    // If not found in this block, try the next block
    if (!valid_ && lo + 1 < reader_->index_.size()) {
        co_await loadBlock(lo + 1);
        if (blockReader_.valid()) {
            blockIter_.seekToFirst();
            updateFromBlockIter();
        }
    }
}

seastar::future<> SSTableReader::Iterator::next() {
    if (!valid_) {
        return seastar::make_ready_future<>();
    }

    blockIter_.next();
    updateFromBlockIter();

    // If current block exhausted, move to next block
    if (!valid_ && blockIndex_ + 1 < reader_->index_.size()) {
        if (tryLoadBlockCached(blockIndex_ + 1)) {
            if (blockReader_.valid()) {
                blockIter_.seekToFirst();
                updateFromBlockIter();
            }
            return seastar::make_ready_future<>();
        }
        return nextSlow();
    }
    return seastar::make_ready_future<>();
}

seastar::future<> SSTableReader::Iterator::nextSlow() {
    co_await loadBlockSlow(blockIndex_ + 1);
    if (blockReader_.valid()) {
        blockIter_.seekToFirst();
        updateFromBlockIter();
    }
}

std::unique_ptr<SSTableReader::Iterator> SSTableReader::newIterator() {
    return std::make_unique<Iterator>(this);
}

SSTableReader::ReverseIterator::ReverseIterator(SSTableReader* reader) : reader_(reader) {}

bool SSTableReader::ReverseIterator::tryLoadBlockCached(size_t idx) {
    if (!reader_->blockCache_) {
        return false;
    }
    auto cached = reader_->blockCache_->get(reader_->cacheId_, idx);
    if (!cached) {
        return false;
    }
    blockIndex_ = idx;
    keyArena_.clear();
    overflowEntries_.clear();
    pos_ = 0;
    blockDataPtr_ = std::move(cached);
    blockReader_ = BlockReader(*blockDataPtr_);
    region_ = blockReader_.valid() ? blockReader_.restartCount() : 0;
    return true;
}

seastar::future<> SSTableReader::ReverseIterator::loadBlock(size_t idx) {
    if (tryLoadBlockCached(idx)) {
        return seastar::make_ready_future<>();
    }
    return loadBlockSlow(idx);
}

seastar::future<> SSTableReader::ReverseIterator::loadBlockSlow(size_t idx) {
    blockIndex_ = idx;
    keyArena_.clear();
    overflowEntries_.clear();
    pos_ = 0;
    region_ = 0;
    blockReader_ = BlockReader();
    blockDataPtr_ = co_await reader_->getDecompressedBlock(idx);
    blockReader_ = BlockReader(*blockDataPtr_);
    region_ = blockReader_.valid() ? blockReader_.restartCount() : 0;
}

void SSTableReader::ReverseIterator::decodeRegion(size_t region, std::string_view bound) {
    region_ = region;
    keyArena_.clear();
    if (keyArena_.capacity() < 512) {
        keyArena_.reserve(512);
    }
    overflowEntries_.clear();
    size_t n = 0;
    blockReader_.forEachInRegionUntil(region, [&](std::string_view key, std::string_view value) {
        if (!bound.empty() && key >= bound) {
            return false;
        }
        const uint32_t off = static_cast<uint32_t>(keyArena_.size());
        keyArena_.append(key);
        const RegionEntry entry{off, static_cast<uint32_t>(key.size()), value};
        if (n < kInlineEntries) {
            inlineEntries_[n] = entry;
        } else {
            overflowEntries_.push_back(entry);
        }
        ++n;
        return true;
    });
    pos_ = n;
}

seastar::future<bool> SSTableReader::ReverseIterator::previousRegion() {
    while (true) {
        while (region_ > 0) {
            decodeRegion(region_ - 1);
            if (pos_ > 0) {
                return seastar::make_ready_future<bool>(true);
            }
        }
        if (blockIndex_ == 0) {
            return seastar::make_ready_future<bool>(false);
        }
        if (!tryLoadBlockCached(blockIndex_ - 1)) {
            return previousRegionSlow();
        }
    }
}

seastar::future<bool> SSTableReader::ReverseIterator::previousRegionSlow() {
    while (true) {
        co_await loadBlockSlow(blockIndex_ - 1);
        while (region_ > 0) {
            decodeRegion(region_ - 1);
            if (pos_ > 0) {
                co_return true;
            }
        }
        if (blockIndex_ == 0) {
            co_return false;
        }
    }
}

bool SSTableReader::ReverseIterator::trySeekBefore(std::string_view bound) {
    valid_ = false;
    if (reader_->index_.empty()) {
        return true;
    }
    const size_t targetBlock = bound.empty() ? reader_->index_.size() - 1 : reader_->findBlock(bound);
    if (!tryLoadBlockCached(targetBlock)) {
        return false;
    }
    if (!bound.empty() && region_ > 0) {
        region_ = blockReader_.restartsBelow(bound);
        if (region_ > 0) {
            decodeRegion(region_ - 1, bound);
        }
    }
    if (pos_ > 0) {
        valid_ = true;
        return true;
    }
    while (true) {
        while (region_ > 0) {
            decodeRegion(region_ - 1);
            if (pos_ > 0) {
                valid_ = true;
                return true;
            }
        }
        if (blockIndex_ == 0) {
            return true;
        }
        if (!tryLoadBlockCached(blockIndex_ - 1)) {
            return false;
        }
    }
}

seastar::future<> SSTableReader::ReverseIterator::seekBefore(std::string_view bound) {
    valid_ = false;
    if (reader_->index_.empty()) {
        return seastar::make_ready_future<>();
    }
    // findBlock gives the last block whose first key is <= bound: the only
    // block that can hold keys just below it. If none of its keys are below
    // the bound, the answer is the last key of the block before.
    const size_t targetBlock = bound.empty() ? reader_->index_.size() - 1 : reader_->findBlock(bound);
    if (tryLoadBlockCached(targetBlock)) {
        if (!bound.empty() && region_ > 0) {
            region_ = blockReader_.restartsBelow(bound);
            if (region_ > 0) {
                decodeRegion(region_ - 1, bound);
            }
        }
        if (pos_ > 0) {
            valid_ = true;
            return seastar::make_ready_future<>();
        }
        auto fut = previousRegion();
        if (fut.available() && !fut.failed()) {
            valid_ = fut.get();
            return seastar::make_ready_future<>();
        }
        return fut.then([this](bool found) { valid_ = found; });
    }
    return seekBeforeSlow(bound, targetBlock);
}

seastar::future<> SSTableReader::ReverseIterator::seekBeforeSlow(std::string_view bound, size_t targetBlock) {
    co_await loadBlockSlow(targetBlock);
    if (!bound.empty() && region_ > 0) {
        // The regions from the first restart key >= bound on hold nothing below it.
        region_ = blockReader_.restartsBelow(bound);
        if (region_ > 0) {
            decodeRegion(region_ - 1, bound);
        }
    }
    valid_ = pos_ > 0 || co_await previousRegion();
}

bool SSTableReader::ReverseIterator::tryPrev() {
    if (!valid_) {
        return true;
    }
    if (--pos_ > 0) {
        return true;
    }
    while (true) {
        while (region_ > 0) {
            decodeRegion(region_ - 1);
            if (pos_ > 0) {
                return true;
            }
        }
        if (blockIndex_ == 0) {
            valid_ = false;
            return true;
        }
        if (!tryLoadBlockCached(blockIndex_ - 1)) {
            // Caller will invoke prev() which sees pos_ == 0 and enters previousRegionSlow().
            pos_ = 1;  // prev() decrements pos_ back to 0 before calling previousRegion().
            return false;
        }
    }
}

seastar::future<> SSTableReader::ReverseIterator::prev() {
    if (!valid_ || --pos_ > 0) {
        return seastar::make_ready_future<>();
    }
    auto fut = previousRegion();
    if (fut.available() && !fut.failed()) {
        valid_ = fut.get();
        return seastar::make_ready_future<>();
    }
    return fut.then([this](bool found) { valid_ = found; });
}

std::unique_ptr<SSTableReader::ReverseIterator> SSTableReader::newReverseIterator() {
    return std::make_unique<ReverseIterator>(this);
}

}  // namespace timestar::index
