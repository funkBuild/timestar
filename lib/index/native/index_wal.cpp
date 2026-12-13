#include "index_wal.hpp"

#include "memtable.hpp"

#include <fcntl.h>
#include <fmt/core.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cinttypes>
#include <cstring>
#include <filesystem>
#include <seastar/core/coroutine.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/timer.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>
#include <stdexcept>

namespace timestar::index {

static seastar::logger index_wal_log("timestar.index_wal");

// CRC32C using SSE 4.2 hardware intrinsics (Castagnoli polynomial).
// Falls back to software table for non-x86 platforms.
#if defined(__x86_64__) || defined(_M_X64)
    #include <nmmintrin.h>  // SSE 4.2 CRC32C intrinsics

namespace {

using Gf2Mat = std::array<uint32_t, 32>;
using ShiftTable = std::array<std::array<uint32_t, 256>, 4>;

constexpr uint32_t gf2MatVec(const Gf2Mat& mat, uint32_t vec) noexcept {
    uint32_t sum = 0;
    for (int i = 0; i < 32; ++i) {
        if ((vec >> i) & 1U) {
            sum ^= mat[i];
        }
    }
    return sum;
}

constexpr Gf2Mat gf2MatSquare(const Gf2Mat& mat) noexcept {
    Gf2Mat sq{};
    for (int i = 0; i < 32; ++i) {
        sq[i] = gf2MatVec(mat, mat[i]);
    }
    return sq;
}

constexpr Gf2Mat makeCrc32cShiftMatPow2(int log2Bits) noexcept {
    // 1 zero bit shift for reflected Castagnoli polynomial 0x82F63B78.
    Gf2Mat m{};
    m[0] = 0x82F63B78U;
    for (int i = 1; i < 32; ++i) {
        m[i] = 1U << (i - 1);
    }
    for (int s = 0; s < log2Bits; ++s) {
        m = gf2MatSquare(m);
    }
    return m;
}

constexpr ShiftTable makeShiftTable(const Gf2Mat& mat) noexcept {
    ShiftTable t{};
    for (int b = 0; b < 4; ++b) {
        for (int v = 0; v < 256; ++v) {
            t[b][v] = gf2MatVec(mat, static_cast<uint32_t>(v) << (b * 8));
        }
    }
    return t;
}

// 256 bytes = 2048 bits = 2^11 bits; 512 bytes = 4096 bits = 2^12 bits.
constexpr ShiftTable kCrcShift256 = makeShiftTable(makeCrc32cShiftMatPow2(11));
constexpr ShiftTable kCrcShift512 = makeShiftTable(makeCrc32cShiftMatPow2(12));

inline uint32_t applyShiftTable(const ShiftTable& t, uint32_t crc) noexcept {
    return t[0][crc & 0xFFU] ^ t[1][(crc >> 8) & 0xFFU] ^ t[2][(crc >> 16) & 0xFFU] ^ t[3][(crc >> 24) & 0xFFU];
}

}  // namespace

__attribute__((target("sse4.2"))) uint32_t IndexWAL::computeCrc32(const char* data, size_t len) {
    uint64_t crc = 0xFFFFFFFF;
    const auto* p = reinterpret_cast<const uint8_t*>(data);

    // 3-way parallel hardware CRC32C (768 bytes = 3 x 256-byte lanes).
    // Hides the 3-cycle latency of _mm_crc32_u64 behind its 1-cycle throughput.
    while (len >= 768) {
        uint64_t crc0 = crc;
        uint64_t crc1 = 0;
        uint64_t crc2 = 0;
        const uint8_t* p0 = p;
        const uint8_t* p1 = p + 256;
        const uint8_t* p2 = p + 512;
        for (size_t i = 0; i < 256; i += 8) {
            uint64_t v0, v1, v2;
            std::memcpy(&v0, p0 + i, 8);
            std::memcpy(&v1, p1 + i, 8);
            std::memcpy(&v2, p2 + i, 8);
            crc0 = _mm_crc32_u64(crc0, v0);
            crc1 = _mm_crc32_u64(crc1, v1);
            crc2 = _mm_crc32_u64(crc2, v2);
        }
        crc = applyShiftTable(kCrcShift512, static_cast<uint32_t>(crc0)) ^
              applyShiftTable(kCrcShift256, static_cast<uint32_t>(crc1)) ^ static_cast<uint32_t>(crc2);
        p += 768;
        len -= 768;
    }

    // Process remaining 8 bytes at a time
    while (len >= 8) {
        uint64_t val;
        std::memcpy(&val, p, 8);
        crc = _mm_crc32_u64(crc, val);
        p += 8;
        len -= 8;
    }

    // Process remaining bytes
    while (len-- > 0) {
        crc = _mm_crc32_u8(static_cast<uint32_t>(crc), *p++);
    }

    return static_cast<uint32_t>(crc ^ 0xFFFFFFFF);
}

#else
// Software fallback: CRC32C with Castagnoli polynomial (0x82F63B78 reflected)
// Must match the x86 hardware intrinsics (_mm_crc32) for WAL portability.
static constexpr auto makeCrc32cTable() {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int j = 0; j < 8; ++j) {
            c = (c >> 1) ^ (0x82F63B78 & (-(c & 1)));
        }
        table[i] = c;
    }
    return table;
}

static constexpr auto crc32c_table = makeCrc32cTable();

uint32_t IndexWAL::computeCrc32(const char* data, size_t len) {
    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < len; ++i) {
        crc = crc32c_table[(crc ^ static_cast<uint8_t>(data[i])) & 0xFF] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFF;
}
#endif

static void encodeFixed32(char* buf, uint32_t v) {
    buf[0] = static_cast<char>(v & 0xff);
    buf[1] = static_cast<char>((v >> 8) & 0xff);
    buf[2] = static_cast<char>((v >> 16) & 0xff);
    buf[3] = static_cast<char>((v >> 24) & 0xff);
}

static void encodeFixed64(char* buf, uint64_t v) {
    for (int i = 0; i < 8; ++i)
        buf[i] = static_cast<char>((v >> (i * 8)) & 0xff);
}

static uint32_t decodeFixed32(const char* p) {
    return static_cast<uint32_t>(static_cast<uint8_t>(p[0])) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 8) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 16) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[3])) << 24);
}

static uint64_t decodeFixed64(const char* p) {
    uint64_t r = 0;
    for (int i = 0; i < 8; ++i)
        r |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (i * 8);
    return r;
}

std::string IndexWAL::walFileName(const std::string& dir, uint64_t generation) {
    char buf[32];
    snprintf(buf, sizeof(buf), "idx_%06" PRIu64 ".wal", generation);
    return dir + "/" + buf;
}

IndexWAL::~IndexWAL() {
    // Safety net: flush unflushed data via non-blocking POSIX write.
    // close() should be called before destruction in normal shutdown.
    // Avoiding ::fsync() here — it can block for seconds and stall the reactor.
    // The data is durable enough via write() + OS page cache; WAL replay will
    // handle any incomplete records on next startup.
    if ((!buffer_.empty() || !flushing_.empty() || !tailBuf_.empty()) && !currentPath_.empty()) {
        int fd = ::open(currentPath_.c_str(), O_WRONLY | O_CREAT, 0644);
        if (fd >= 0) {
            // Seek to dmaWritePos_ so we overwrite any zero-filled region
            // left by truncate, rather than appending after it (O_APPEND
            // would write past the zeros, creating a gap that breaks replay).
            ::lseek(fd, static_cast<off_t>(dmaWritePos_), SEEK_SET);
            if (!tailBuf_.empty()) {
                auto r = ::write(fd, tailBuf_.data(), tailBuf_.size());
                (void)r;
            }
            if (!flushing_.empty()) {  // a flush that never finished: these precede buffer_
                auto r = ::write(fd, flushing_.data(), flushing_.size());
                (void)r;
            }
            if (!buffer_.empty()) {
                auto r = ::write(fd, buffer_.data(), buffer_.size());
                (void)r;
            }
            ::close(fd);
        }
    }
    if (walFile_) {
        // Fire-and-forget by design: this is the synchronous emergency-close
        // path; exceptions are swallowed and the handle is dropped immediately.
        (void)walFile_->close().handle_exception([](auto) {});
        walFile_.reset();
    }
}

// Open Seastar DMA file handle for the current WAL path.
// Truncates any existing file — safe because NativeIndex::open() flushes all
// replayed data to an SSTable (and rotates to a fresh generation) before the
// first append can reach here.
seastar::future<> IndexWAL::openFile() {
    walFile_.emplace(co_await seastar::open_file_dma(
        currentPath_, seastar::open_flags::rw | seastar::open_flags::create | seastar::open_flags::truncate));
    // Crash-edge hardening: make the new WAL file's directory entry durable.
    // Cheap — this runs once per WAL generation, not per append.
    co_await seastar::sync_directory(directory_);
    dmaAlignment_ = walFile_->disk_write_dma_alignment();
    writePos_ = 0;
    dmaWritePos_ = 0;
    zeroedEnd_ = 0;
    posAtLastRound_ = 0;
    buffer_.reserve(BUFFER_CAPACITY);
    // NOTE: buffer_ and tailBuf_ are intentionally NOT cleared — the file is
    // opened lazily, so callers reach here with records already buffered
    // (tailBuf_ is always empty at this point: flushTail() drains it before
    // any rotate/close, and a fresh WAL has never produced a tail).
}

// Flush the write buffer to disk using DMA.
// Uses a tail buffer to avoid reading existing data back from disk.
// Only writes new aligned blocks; keeps the partial tail in memory.
seastar::future<> IndexWAL::flushBuffer() {
    if (buffer_.empty())
        co_return;

    // Take the buffered records by swapping buffers: appends that arrive
    // during the I/O go to the other one, and neither is reallocated.
    // `flushing_` holds the only copy of these records until every I/O step
    // has succeeded (a failed DMA write must not lose them).
    flushing_.clear();
    std::swap(buffer_, flushing_);

    // What goes to disk is the partial block left by the previous flush
    // (tailBuf_, which sits at dmaWritePos_) followed by these records.
    const size_t tailBefore = tailBuf_.size();
    const size_t totalSize = tailBefore + flushing_.size();
    const size_t alignedSize = totalSize & ~(dmaAlignment_ - 1);  // round down
    const size_t tailSize = totalSize - alignedSize;

    std::exception_ptr failure;
    try {
        // Write full aligned blocks
        if (alignedSize > 0) {
            auto buf = seastar::temporary_buffer<char>::aligned(dmaAlignment_, alignedSize);
            std::memcpy(buf.get_write(), tailBuf_.data(), tailBefore);
            std::memcpy(buf.get_write() + tailBefore, flushing_.data(), alignedSize - tailBefore);

            // DMA write offset must be aligned — dmaWritePos_ is always aligned
            size_t written = 0;
            while (written < alignedSize) {
                auto n =
                    co_await walFile_->dma_write(dmaWritePos_ + written, buf.get() + written, alignedSize - written);
                if (n == 0)
                    throw std::runtime_error("IndexWAL dma_write returned 0");
                written += n;
            }
        }

        // Do not truncate here: a previous sync may have made the partial
        // tail durable. Until its replacement is written, shortening the file
        // to the full-block boundary would destroy acknowledged records.
        // sync()/flushTail() remove padding only AFTER writing the new tail.
        //
        // No fsync here either. Durability is the business of sync(), rotate()
        // and close(), each of which ends with one; a flush because the
        // buffer filled only has to get the bytes out of memory. It used to
        // fsync, which made sync() pay for two and stalled every writer for an
        // fsync each time a megabyte had been appended.

        // Keep the partial tail in memory for the next flush
        if (alignedSize > 0) {
            tailBuf_.assign(flushing_.data() + flushing_.size() - tailSize, tailSize);
        } else {
            tailBuf_.append(flushing_);  // still less than a block in all
        }
        flushing_.clear();

        // writePos_ is the logical end of all data written so far.
        // It equals the DMA-written bytes + any pending tail bytes.
        dmaWritePos_ += alignedSize;
        writePos_ = dmaWritePos_ + tailSize;
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        // Everything that was to be written goes back to the front of the
        // buffer, the old tail included (it is rewritten from dmaWritePos_);
        // appends made during the I/O suspension belong AFTER it.
        std::string restored;
        restored.reserve(tailBuf_.size() + flushing_.size() + buffer_.size());
        restored.append(tailBuf_);
        restored.append(flushing_);
        restored.append(buffer_);
        buffer_ = std::move(restored);
        flushing_.clear();
        tailBuf_.clear();
        needsSync_ = true;
        std::rethrow_exception(failure);
    }
}

seastar::future<IndexWAL> IndexWAL::open(std::string directory) {
    // Wrap blocking filesystem calls in seastar::async to avoid reactor stalls.
    auto [dir, allGens] = co_await seastar::async([directory] {
        std::filesystem::create_directories(directory);

        std::vector<uint64_t> gens;
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            if (entry.path().extension() == ".wal") {
                auto name = entry.path().stem().string();
                if (name.starts_with("idx_")) {
                    try {
                        uint64_t g = std::stoull(name.substr(4));
                        gens.push_back(g);
                    } catch (...) {}
                }
            }
        }
        std::sort(gens.begin(), gens.end());
        return std::make_pair(directory, std::move(gens));
    });

    IndexWAL wal;
    wal.directory_ = dir;

    if (allGens.empty()) {
        wal.walGeneration_ = 0;
        wal.currentPath_ = walFileName(dir, 0);
    } else {
        wal.walGeneration_ = allGens.back();
        wal.currentPath_ = walFileName(dir, allGens.back());
        // All generations except the latest are old WAL files to replay first
        for (size_t i = 0; i + 1 < allGens.size(); ++i) {
            wal.oldWalPaths_.push_back(walFileName(dir, allGens[i]));
        }
    }

    co_return std::move(wal);
}

bool IndexWAL::tryAppend(const IndexWriteBatch& batch) {
    // Serialize batch directly into the WAL buffer — no intermediate payload string.
    // Record layout: length(4) + CRC(4) + sequence(8) + payload(variable)
    // This section is fully synchronous (no co_await), so concurrent appends
    // cannot interleave inside it.

    size_t headerOffset = buffer_.size();
    // Reserve space for header: length(4) + CRC(4) + sequence(8) = 16 bytes
    try {
        buffer_.resize(headerOffset + 16);
        // Do not leave a partial frame behind if serialization allocates and fails.
        batch.serializeTo(buffer_);
    } catch (...) {
        buffer_.resize(headerOffset);
        throw;
    }

    // Fill in the header (all pointer arithmetic done after final buffer_ state)
    size_t payloadSize = buffer_.size() - headerOffset - 16;
    uint32_t innerLen = static_cast<uint32_t>(4 + 8 + payloadSize);
    char* hdr = buffer_.data() + headerOffset;

    encodeFixed32(hdr, innerLen);       // record length at offset 0
    encodeFixed64(hdr + 8, sequence_);  // sequence number at offset 8

    // Compute CRC over sequence(8) + payload (starts at offset 8)
    uint32_t crc = computeCrc32(hdr + 8, 8 + payloadSize);
    encodeFixed32(hdr + 4, crc);  // CRC at offset 4

    // Advance the sequence BEFORE any suspension — incrementing after the
    // flush let a concurrent append serialize a duplicate sequence number.
    ++sequence_;
    ++appendCount_;
    needsSync_ = true;
    bytesSinceRotate_ += buffer_.size() - headerOffset;

    return buffer_.size() < BACKPRESSURE_BYTES;
}

seastar::future<> IndexWAL::flushBackpressure() {
    auto units = co_await seastar::get_units(*writeSem_, 1);
    if (!walFile_) {
        co_await openFile();
    }
    co_await flushBuffer();
}

seastar::future<> IndexWAL::append(const IndexWriteBatch& batch) {
    try {
        if (tryAppend(batch)) {
            return seastar::make_ready_future<>();
        }
    } catch (...) {
        return seastar::make_exception_future<>(std::current_exception());
    }
    // A full buffer is written out by flushIfDue(), which the store calls
    // once it has released its write path. Only when the disk is not keeping
    // up, or the caller never calls it, does an append wait here, so that the
    // buffer cannot grow without bound.
    return flushBackpressure();
}

// Writes the buffer out once it has filled. Called by the store AFTER it has
// let go of its write path, so the one writer whose record filled the buffer
// waits for the disk and nobody queues behind it; with the flush inside
// append(), every writer stalled for the length of a megabyte write. Durability
// is not involved (that is sync()'s business): this only gets the bytes out of
// memory.
seastar::future<> IndexWAL::flushIfDue() {
    if (buffer_.size() < BUFFER_CAPACITY) {
        return seastar::make_ready_future<>();
    }
    return flushIfDueSlow();
}

seastar::future<> IndexWAL::flushIfDueSlow() {
    auto units = co_await seastar::get_units(*writeSem_, 1);
    if (buffer_.size() < BUFFER_CAPACITY) {
        co_return;  // a sync, a rotation or another writer wrote it out meanwhile
    }
    if (!walFile_) {
        co_await openFile();
    }
    co_await flushBuffer();
}

// Gives the writers the last round released a moment to come back before the
// next round starts.
//
// Clients that each wait for one write before sending the next settle into
// two groups: while one group's round is on the disk the other group's writes
// arrive, so the next round starts the instant the first ends, without the
// first group — and every write waits for two rounds. Measured with 32
// connections, latency was twice the disk's and throughput half of what it
// can be. The released writers are back within a network round trip, a
// fraction of a round: waiting that long puts everybody in one round.
//
// How long that takes depends on the load (released requests queue for this
// very shard's CPU), so the wait follows the arrivals: it goes on while each
// sixteenth of a round brings at least an eighth more writers, ends when two
// in a row do not, when everybody who was here last time is here again (so a
// lone writer never waits), or at half a round. A wait that brought almost
// nobody — writers that do not come back — is not repeated for a number of
// rounds that doubles each time.
//
// writeSem_ is held. Appends do not need it.
seastar::future<> IndexWAL::gatherWriters() {
    using Duration = std::chrono::steady_clock::duration;
    Gather& gather = *gather_;
    if (!gatherEnabled_ || gather.waiting >= gather.expected) {
        co_return;
    }
    if (gather.skip > 0) {
        --gather.skip;
        co_return;
    }
    const Duration tick = std::clamp<Duration>(gather.lastRound / 16, GATHER_TICK_MIN, GATHER_TICK_MAX);
    const size_t before = gather.waiting;
    int quiet = 0;
    for (int ticks = 0; ticks < 8 && quiet < 2 && gather.waiting < gather.expected; ++ticks) {
        const size_t had = gather.waiting;
        gather.full.emplace();
        auto full = gather.full->get_future();
        seastar::timer<> deadline([&gather] {
            if (gather.full) {
                std::exchange(gather.full, std::nullopt)->set_value();
            }
        });
        deadline.arm(tick);
        co_await std::move(full);
        const size_t arrived = gather.waiting > had ? gather.waiting - had : 0;
        quiet = arrived * 8 >= had ? 0 : quiet + 1;
    }
    if (gather.waiting >= before + std::max<size_t>(1, before / 4)) {
        gather.backoff = 0;
    } else {
        gather.backoff = std::clamp<uint32_t>(gather.backoff * 2, 4, 256);
        gather.skip = gather.backoff;
    }
}

// Make everything appended so far durable without disturbing append state.
// Unlike flushTail(), the padded tail block is written WITHOUT advancing
// dmaWritePos_ or clearing tailBuf_ — the next flush simply rewrites the same
// block in place, so appends can continue seamlessly after a sync.
seastar::future<> IndexWAL::sync() {
    // What this caller needs durable: everything appended before it asked.
    const uint64_t target = appendCount_;
    Gather& gather = *gather_;
    ++gather.waiting;
    const auto leave = seastar::defer([&gather]() noexcept { --gather.waiting; });
    if (gather.full && gather.waiting >= gather.expected) {
        std::exchange(gather.full, std::nullopt)->set_value();
    }
    // Even when needsSync_ is false, another sync may still be writing the
    // bytes it claimed. Wait for that operation before acknowledging them.
    auto units = co_await seastar::get_units(*writeSem_, 1);
    if (!needsSync_) {  // another sync/rotate/close won the race
        co_return;
    }
    // Group commit. A round that STARTED after this caller's append has
    // already made it durable, even though later appends have set needsSync_
    // again. Without this check every waiter ran a round of its own whenever
    // appends kept arriving: N concurrent writers cost N fsyncs each instead
    // of sharing one, and the store managed a few hundred writes a second.
    if (durableCount_ >= target) {
        co_return;
    }
    // Clear the flag BEFORE flushing: an append that lands during the flush
    // suspension re-sets it, guaranteeing the next sync picks it up even if
    // this flush already carried its bytes.
    co_await gatherWriters();
    const auto roundStart = std::chrono::steady_clock::now();
    needsSync_ = false;
    try {
        if (!walFile_) {
            if (buffer_.empty()) {
                co_return;
            }
            co_await openFile();
        }
        // flushBuffer() takes the buffer before its first suspension, so this
        // round covers exactly the records appended up to here.
        const uint64_t covering = appendCount_;
        co_await flushBuffer();  // writes aligned blocks, leaves partial tail in tailBuf_

        // The partial block, zero-padded, goes out at dmaWritePos_ — and with
        // it, when this round has reached the end of the file, a run of zeros
        // AHEAD of the log.
        //
        // The zeros are there for the rounds that follow. A write past the end
        // of the file changes its size, and an fdatasync after that has to
        // commit the filesystem's journal: on ext4 that measured at 9 ms a
        // round against 3.6 ms for a round that only overwrites blocks the
        // file already has (reserving the space with fallocate does not help;
        // the blocks have to have been written). With records of a few
        // kilobytes every round crossed a block boundary, so every round was
        // the slow kind. Zero-filling a stretch ahead makes one round slow and
        // the next many fast. Replay stops at the zeros, and rotate()/close()
        // cut them off.
        //
        // A log growing by more than a megabyte between rounds (interval mode
        // under load) would run over the zeros before the next round came, so
        // none are written then.
        const size_t tailSize = tailBuf_.size();
        const size_t paddedSize = (tailSize + dmaAlignment_ - 1) & ~(dmaAlignment_ - 1);
        const uint64_t dataEnd = dmaWritePos_ + paddedSize;
        const uint64_t grown = dmaWritePos_ - posAtLastRound_;
        posAtLastRound_ = dmaWritePos_;
        size_t ahead = 0;
        if (dataEnd >= zeroedEnd_ && grown <= ZERO_AHEAD_MIN_BYTES) {
            // Enough for some sixteen rounds like the last one.
            ahead = std::clamp<size_t>(static_cast<size_t>(grown) * 16, ZERO_AHEAD_MIN_BYTES, ZERO_AHEAD_MAX_BYTES);
        }
        if (paddedSize + ahead > 0) {
            const size_t writeSize = paddedSize + ahead;
            auto buf = seastar::temporary_buffer<char>::aligned(dmaAlignment_, writeSize);
            std::memset(buf.get_write(), 0, writeSize);
            std::memcpy(buf.get_write(), tailBuf_.data(), tailSize);

            size_t written = 0;
            while (written < writeSize) {
                auto n = co_await walFile_->dma_write(dmaWritePos_ + written, buf.get() + written, writeSize - written);
                if (n == 0)
                    throw std::runtime_error("IndexWAL sync dma_write returned 0");
                written += n;
            }
            if (ahead > 0) {
                zeroedEnd_ = dataEnd + ahead;
            }
            // dmaWritePos_ and tailBuf_ intentionally untouched — the tail block
            // will be rewritten at the same offset by the next flush.
        }
        // For the same reason the file is NOT truncated back to its logical
        // size here: the padding stays until the next flush rewrites that
        // block, and replay stops at it (a record cannot have length zero).
        // Truncating changed the file's size twice a round — down here, up
        // again at the next write. rotate() and close() trim the file, once
        // per generation.
        co_await walFile_->flush();
        ++syncRounds_;
        durableCount_ = std::max(durableCount_, covering);
        gather.lastRound = std::chrono::steady_clock::now() - roundStart;
        gather.expected = gather.waiting;
    } catch (...) {
        needsSync_ = true;
        throw;
    }
}

seastar::future<uint64_t> IndexWAL::replay(MemTable& target) {
    uint64_t recordsReplayed = 0;

    // Flush any buffered writes (including tail) before reading. The file is
    // opened lazily, so records may be buffered without a file yet.
    if (!buffer_.empty() || walFile_) {
        auto units = co_await seastar::get_units(*writeSem_, 1);
        if (!walFile_ && !buffer_.empty()) {
            co_await openFile();
        }
        co_await flushBuffer();
        co_await flushTail();
    }

    // Replay older WAL generations first (ascending order) — these are from
    // pre-crash rotations where deleteFile() never completed.
    for (const auto& oldPath : oldWalPaths_) {
        recordsReplayed += co_await replayOneFile(oldPath, target);
    }

    // Replay the current (latest) generation
    recordsReplayed += co_await replayOneFile(currentPath_, target);

    // NOTE: replayed files are NOT deleted here. The replayed data exists only
    // in the volatile MemTable at this point — the caller must first make it
    // durable (flush to SSTable), then call purgeReplayedFiles(). Deleting (or
    // truncating) the WAL before that flush would lose everything replayed if
    // the process crashed again.
    co_return recordsReplayed;
}

seastar::future<> IndexWAL::purgeReplayedFiles() {
    for (const auto& oldPath : oldWalPaths_) {
        co_await deleteFile(oldPath);
    }
    oldWalPaths_.clear();
}

seastar::future<uint64_t> IndexWAL::replayOneFile(const std::string& path, MemTable& target) {
    uint64_t recordsReplayed = 0;

    if (!co_await seastar::file_exists(path)) {
        co_return 0;
    }

    auto fileSize = co_await seastar::file_size(path);
    if (fileSize == 0) {
        co_return 0;
    }

    // Read WAL file using Seastar DMA I/O
    auto f = co_await seastar::open_file_dma(path, seastar::open_flags::ro);
    auto is = seastar::make_file_input_stream(f);
    auto buf = co_await is.read_exactly(fileSize);
    co_await is.close();
    co_await f.close();

    std::string data(buf.get(), buf.size());
    const char* p = data.data();
    const char* end = p + data.size();

    const char* unread = p;  // where the records that were applied end
    while (p + 4 <= end) {
        uint32_t innerLen = decodeFixed32(p);
        p += 4;

        if (p + innerLen > end)
            break;
        if (innerLen < 12)
            break;

        uint32_t storedCrc = decodeFixed32(p);
        p += 4;

        size_t crcDataLen = innerLen - 4;
        uint32_t computedCrc = computeCrc32(p, crcDataLen);
        if (storedCrc != computedCrc)
            break;

        uint64_t seq = decodeFixed64(p);
        p += 8;

        size_t payloadLen = crcDataLen - 8;
        std::string_view payload(p, payloadLen);
        p += payloadLen;

        try {
            auto batchData = IndexWriteBatch::deserializeFrom(payload);
            batchData.applyTo(target);
            sequence_ = seq + 1;
            ++recordsReplayed;
        } catch (...) {
            break;
        }
        unread = p;
    }

    // Replay stopped before consuming the whole file: torn tail from a crash
    // mid-append (normal) or corruption (CRC mismatch / bad record). Either
    // way the remaining bytes are discarded — say so instead of silence.
    //
    // Zeros to the end of the file are neither: they are the padding of the
    // last block written by a sync (see sync()), left there by a process
    // that did not get to rotate or close the log.
    bool onlyPadding = true;
    for (const char* q = unread; onlyPadding && q < end; ++q) {
        onlyPadding = *q == '\0';
    }
    if (unread < end && !onlyPadding) {
        index_wal_log.warn(
            "WAL replay of {} stopped with {} of {} bytes unconsumed ({} records replayed) — "
            "torn tail or corrupt record, remaining bytes discarded",
            path, static_cast<size_t>(end - unread), data.size(), recordsReplayed);
    }

    co_return recordsReplayed;
}

seastar::future<std::string> IndexWAL::rotate() {
    auto units = co_await seastar::get_units(*writeSem_, 1);
    // Allocate names before finalizing the file. After close succeeds the
    // generation transition below must not fail half-way through allocation.
    auto oldPath = currentPath_;
    auto nextPath = walFileName(directory_, walGeneration_ + 1);

    // Materialize buffered records that never hit the flush threshold —
    // append() opens the file lazily only when the buffer fills.
    if (!walFile_ && !buffer_.empty()) {
        co_await openFile();
    }

    // Flush everything (including tail) and close current file
    if (walFile_) {
        // One fsync and no truncate: the owner's writers wait for this, and
        // the file is deleted as soon as its memtable is an SSTable. Should
        // it be replayed first, the zeros after the last record end the
        // replay as they do after any sync.
        co_await flushBuffer();
        if (!tailBuf_.empty()) {
            const size_t paddedSize = (tailBuf_.size() + dmaAlignment_ - 1) & ~(dmaAlignment_ - 1);
            auto buf = seastar::temporary_buffer<char>::aligned(dmaAlignment_, paddedSize);
            std::memset(buf.get_write(), 0, paddedSize);
            std::memcpy(buf.get_write(), tailBuf_.data(), tailBuf_.size());
            size_t written = 0;
            while (written < paddedSize) {
                auto n =
                    co_await walFile_->dma_write(dmaWritePos_ + written, buf.get() + written, paddedSize - written);
                if (n == 0)
                    throw std::runtime_error("IndexWAL rotate dma_write returned 0");
                written += n;
            }
        }
        co_await walFile_->flush();
        co_await walFile_->close();
        tailBuf_.clear();  // kept until here: a rotation that failed is retried from it
        walFile_.reset();
    }
    // An append may have arrived after flushBuffer took its snapshot. Those
    // bytes belong to the next file and still require a durability barrier.
    needsSync_ = !buffer_.empty();
    bytesSinceRotate_ = buffer_.size();

    ++walGeneration_;
    currentPath_ = std::move(nextPath);

    // File opened lazily on next append()

    co_return oldPath;
}

seastar::future<> IndexWAL::deleteFile(const std::string& path) {
    const auto directory = std::filesystem::path(path).parent_path().string();
    if (co_await seastar::file_exists(path)) {
        co_await seastar::remove_file(path);
    }
    // An older WAL must not reappear after a newer memtable has been flushed:
    // replay would put its stale values over the newer SST. Also retry the
    // directory barrier if a previous unlink succeeded but its fsync failed.
    co_await seastar::sync_directory(directory);
}

// Write the remaining tail buffer (partial DMA block) to disk.
// Called before close/rotate to ensure all data is persisted.
seastar::future<> IndexWAL::flushTail() {
    if (tailBuf_.empty())
        co_return;

    const size_t tailSize = tailBuf_.size();
    const size_t paddedSize = (tailSize + dmaAlignment_ - 1) & ~(dmaAlignment_ - 1);

    auto buf = seastar::temporary_buffer<char>::aligned(dmaAlignment_, paddedSize);
    std::memset(buf.get_write(), 0, paddedSize);
    std::memcpy(buf.get_write(), tailBuf_.data(), tailSize);

    size_t written = 0;
    while (written < paddedSize) {
        auto n = co_await walFile_->dma_write(dmaWritePos_ + written, buf.get() + written, paddedSize - written);
        if (n == 0)
            throw std::runtime_error("IndexWAL flushTail dma_write returned 0");
        written += n;
    }
    // Truncate to logical size (remove DMA padding)
    co_await walFile_->truncate(writePos_);
    co_await walFile_->flush();
    dmaWritePos_ += paddedSize;
    tailBuf_.clear();
}

seastar::future<> IndexWAL::close() {
    auto units = co_await seastar::get_units(*writeSem_, 1);
    if (syncRounds_ > 0) {
        index_wal_log.debug("WAL closed: {} records in {} sync rounds", appendCount_, syncRounds_);
    }
    if (!walFile_ && !buffer_.empty()) {
        co_await openFile();
    }
    if (walFile_) {
        co_await flushBuffer();
        co_await flushTail();
        co_await walFile_->truncate(writePos_);  // the zeros sync() wrote ahead of the log
        co_await walFile_->flush();
        co_await walFile_->close();
        walFile_.reset();
    }
    needsSync_ = false;
}

}  // namespace timestar::index
