#include "string_encoder.hpp"

#include <tsl/robin_map.h>
#include <tsl/robin_set.h>
#include <zstd.h>

#include <algorithm>
#include <cassert>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

// Maximum decompressed size we'll allocate for string decoding (256MB).
// Prevents OOM from a crafted payload that claims a multi-GB uncompressed size.
static constexpr uint32_t MAX_UNCOMPRESSED_SIZE = 256 * 1024 * 1024;

// Single shared thread-local decompression buffer for all decode functions.
// Previously each function declared its own, consuming 6x memory. Safe because
// Seastar is single-threaded per shard and no function holds a reference across calls.
static thread_local std::vector<uint8_t> tlDecompBuf;
// zstd compression output staging, shared by compressStrings() and
// encodeDictionaryInto() (never live simultaneously — a block is either raw or
// dict-encoded). Previously two separate function-local thread_locals.
static thread_local std::vector<char> tlCompBuf;
// Uncompressed varint-prefixed input staging for compressStrings(). Reused across
// calls to avoid a fresh 4KB-page-aligned AlignedBuffer per encode; zstd reads a
// raw pointer, so no DMA alignment is required.
static thread_local std::vector<uint8_t> tlUncompBuf;

// Magics for the two on-disk string block formats (also defined in the
// dictionary section below; hoisted here so the raw decoder can produce a
// precise diagnostic when a dictionary-encoded block reaches it).
static constexpr uint32_t STRG_MAGIC_V = 0x53545247;  // "STRG" raw zstd blocks
static constexpr uint32_t STR2_MAGIC_V = 0x53545232;  // "STR2" dictionary-ID blocks

// A STR2 block reaching the raw decoder means its TSM index entry carries no
// string dictionary — historically caused by compaction dropping the
// dictionary. Emit a precise error instead of a generic magic mismatch.
[[noreturn]] static void throwBadStringMagic(uint32_t magic) {
    if (magic == STR2_MAGIC_V) {
        throw std::runtime_error(
            "Dictionary-encoded (STR2) string block has no dictionary in its TSM index entry — "
            "file written by a compaction that dropped the string dictionary (corrupt block)");
    }
    throw std::runtime_error("Invalid magic number in string encoding");
}

// Validate zstd decompression result: check for errors and size mismatch.
// A truncated or corrupted compressed stream may decompress fewer bytes than
// the header claims, leaving stale data in the reused thread-local buffer.
static void validateDecompress(size_t ret, size_t expectedSize) {
    if (ZSTD_isError(ret)) {
        throw std::runtime_error(std::string("Failed to decompress string data: ") + ZSTD_getErrorName(ret));
    }
    if (ret != expectedSize) {
        throw std::runtime_error("String decoder: decompressed size mismatch (expected " +
                                 std::to_string(expectedSize) + ", got " + std::to_string(ret) + ")");
    }
}

// Thread-local zstd contexts — eliminates ~200KB alloc per compress and ~130KB
// per decompress.  Seastar's shard-per-core model means one thread per shard,
// so thread_local is safe with no synchronization overhead.
// RAII wrappers ensure cleanup at thread exit.
struct ZstdCCtxDeleter {
    void operator()(ZSTD_CCtx* p) const { ZSTD_freeCCtx(p); }
};
struct ZstdDCtxDeleter {
    void operator()(ZSTD_DCtx* p) const { ZSTD_freeDCtx(p); }
};

static ZSTD_CCtx* getThreadCCtx() {
    static thread_local std::unique_ptr<ZSTD_CCtx, ZstdCCtxDeleter> ctx(ZSTD_createCCtx());
    if (!ctx) [[unlikely]]
        throw std::runtime_error("Failed to allocate ZSTD compression context");
    return ctx.get();
}

static ZSTD_DCtx* getThreadDCtx() {
    static thread_local std::unique_ptr<ZSTD_DCtx, ZstdDCtxDeleter> ctx(ZSTD_createDCtx());
    if (!ctx) [[unlikely]]
        throw std::runtime_error("Failed to allocate ZSTD decompression context");
    return ctx.get();
}

void StringEncoder::writeVarInt(AlignedBuffer& buffer, uint32_t value) {
    while (value >= 0x80) {
        buffer.write(static_cast<uint8_t>((value & 0x7F) | 0x80));
        value >>= 7;
    }
    buffer.write(static_cast<uint8_t>(value & 0x7F));
}

// Inline pointer-based varint decoder with a 1-byte fast path (< 128 covers
// almost all string lengths and dictionary IDs).
static inline uint32_t readVarIntFast(const uint8_t*& p, const uint8_t* end) {
    if (p >= end) [[unlikely]] {
        throw std::runtime_error("Unexpected end of data while reading varint");
    }
    uint8_t byte = *p++;
    if (byte < 0x80) [[likely]] {
        return byte;
    }
    uint32_t value = byte & 0x7F;
    uint32_t shift = 7;
    do {
        if (p >= end) [[unlikely]] {
            throw std::runtime_error("Unexpected end of data while reading varint");
        }
        byte = *p++;
        value |= (uint32_t(byte & 0x7F) << shift);
        shift += 7;
        if (shift > 28) {
            if ((byte & 0x80) || (byte & 0x70)) {
                throw std::runtime_error("VarInt too large for uint32_t");
            }
            break;
        }
    } while (byte & 0x80);
    return value;
}

uint32_t StringEncoder::readVarInt(Slice& slice) {
    const uint8_t* p = slice.data + slice.offset;
    const uint8_t* const end = slice.data + slice.length_;
    uint32_t value = readVarIntFast(p, end);
    slice.offset = static_cast<size_t>(p - slice.data);
    return value;
}

// Shared encode implementation: validates input, builds varint-prefixed
// uncompressed buffer, compresses with zstd, and returns the compressed
// payload with metadata. Both encode() and encodeInto() delegate here.
StringEncoder::CompressedPayload StringEncoder::compressStrings(std::span<const std::string> values,
                                                                int compressionLevel) {
    if (values.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::overflow_error("String encoder: count " + std::to_string(values.size()) +
                                  " exceeds uint32_t maximum");
    }

    // Calculate uncompressed size with varint length prefixes
    size_t uncompSize = 0;
    for (const auto& str : values) {
        if (str.size() > std::numeric_limits<uint32_t>::max()) {
            throw std::overflow_error("String encoder: individual string length " + std::to_string(str.size()) +
                                      " exceeds uint32_t maximum");
        }
        uint32_t len = static_cast<uint32_t>(str.size());
        size_t varintSize = 1;
        while (len >= 0x80) {
            varintSize++;
            len >>= 7;
        }
        uncompSize += varintSize + str.size();
    }

    if (uncompSize > std::numeric_limits<uint32_t>::max()) {
        throw std::overflow_error("String encoder: total uncompressed size " + std::to_string(uncompSize) +
                                  " exceeds uint32_t maximum");
    }

    // Build uncompressed buffer (varint-prefixed strings) into reused thread-local
    // staging instead of a fresh page-aligned AlignedBuffer per call.
    std::vector<uint8_t>& uncompressed = tlUncompBuf;
    uncompressed.resize(uncompSize);
    uint8_t* dst = uncompressed.data();
    uint8_t* const dstStart = dst;
    for (const auto& str : values) {
        uint32_t len = static_cast<uint32_t>(str.size());
        if (len < 0x80) [[likely]] {
            *dst++ = static_cast<uint8_t>(len);
        } else {
            do {
                *dst++ = static_cast<uint8_t>((len & 0x7F) | 0x80);
                len >>= 7;
            } while (len >= 0x80);
            *dst++ = static_cast<uint8_t>(len);
        }
        if (!str.empty()) {
            std::memcpy(dst, str.data(), str.size());
            dst += str.size();
        }
    }
    const size_t writePos = static_cast<size_t>(dst - dstStart);
    if (writePos != uncompSize) [[unlikely]] {
        throw std::runtime_error("String encoder: varint size mismatch (wrote " + std::to_string(writePos) +
                                 " expected " + std::to_string(uncompSize) + ")");
    }

    // Compress with zstd — reuse thread-local buffer to avoid per-call allocation
    size_t compressedMaxSize = ZSTD_compressBound(writePos);
    tlCompBuf.resize(compressedMaxSize);
    auto& compressed = tlCompBuf;
    size_t compressedSize =
        ZSTD_compressCCtx(getThreadCCtx(), compressed.data(), compressedMaxSize,
                          reinterpret_cast<const char*>(uncompressed.data()), writePos, compressionLevel);
    if (ZSTD_isError(compressedSize)) {
        throw std::runtime_error(std::string("String encoder: zstd compression failed: ") +
                                 ZSTD_getErrorName(compressedSize));
    }
    if (compressedSize > std::numeric_limits<uint32_t>::max()) {
        throw std::overflow_error("String encoder: compressed size " + std::to_string(compressedSize) +
                                  " exceeds uint32_t maximum");
    }

    // Return a pointer into the thread-local `tlCompBuf` (no per-block heap
    // allocation or payload copy — callers write the bytes straight out).
    // Never std::move the thread-local: that would leave it empty and defeat
    // its reuse purpose.
    return {compressed.data(), static_cast<uint32_t>(writePos), static_cast<uint32_t>(compressedSize),
            static_cast<uint32_t>(values.size())};
}

// Write the standard STRG header into an AlignedBuffer.
static void writeStringHeader(AlignedBuffer& buf, uint32_t uncompSize, uint32_t compSize, uint32_t count) {
    static constexpr uint32_t STRG_MAGIC = 0x53545247;
    buf.write(STRG_MAGIC);
    buf.write(uncompSize);
    buf.write(compSize);
    buf.write(count);
}

AlignedBuffer StringEncoder::encode(std::span<const std::string> values, int compressionLevel) {
    AlignedBuffer result;
    if (values.empty()) [[unlikely]] {
        writeStringHeader(result, 0, 0, 0);
        return result;
    }
    auto payload = compressStrings(values, compressionLevel);
    writeStringHeader(result, payload.uncompressedSize, payload.compressedSize, payload.count);
    result.write_bytes(payload.data, payload.compressedSize);
    return result;
}

size_t StringEncoder::encodeInto(std::span<const std::string> values, AlignedBuffer& target, int compressionLevel) {
    const size_t startPos = target.size();

    if (values.empty()) [[unlikely]] {
        writeStringHeader(target, 0, 0, 0);
        return target.size() - startPos;
    }

    auto payload = compressStrings(values, compressionLevel);
    writeStringHeader(target, payload.uncompressedSize, payload.compressedSize, payload.count);
    target.write_bytes(payload.data, payload.compressedSize);
    return target.size() - startPos;
}

// Test-only convenience overload: wrap the buffer in a Slice and delegate.
void StringEncoder::decode(AlignedBuffer& encoded, size_t count, std::vector<std::string>& out) {
    Slice slice(encoded.data.data(), encoded.size());
    decode(slice, count, out);
}

void StringEncoder::decode(Slice& encoded, size_t count, std::vector<std::string>& out) {
    if (encoded.offset > encoded.length_) {
        throw std::runtime_error("String decoder: slice offset past end");
    }
    if (encoded.length_ - encoded.offset < 16) {
        throw std::runtime_error("Invalid encoded string buffer: too small for header");
    }

    // Read header
    uint32_t magic;
    std::memcpy(&magic, encoded.data + encoded.offset, 4);
    if (magic != STRG_MAGIC_V) {
        throwBadStringMagic(magic);
    }
    encoded.offset += 4;

    uint32_t uncompressedSize;
    std::memcpy(&uncompressedSize, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    uint32_t compressedSize;
    std::memcpy(&compressedSize, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    uint32_t storedCount;
    std::memcpy(&storedCount, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    if (storedCount < count) {
        throw std::runtime_error("String block has fewer entries than requested: header=" +
                                 std::to_string(storedCount) + " requested=" + std::to_string(count));
    }

    if (encoded.length_ - encoded.offset < compressedSize) {
        throw std::runtime_error("Invalid encoded buffer: size mismatch");
    }

    // Empty block: nothing to decompress — advance past compressed data and return.
    if (uncompressedSize == 0) {
        encoded.offset += compressedSize;
        out.clear();
        return;
    }

    // Decompress (guard against crafted payloads claiming excessive uncompressed size)
    if (uncompressedSize > MAX_UNCOMPRESSED_SIZE) {
        throw std::runtime_error("String block uncompressedSize (" + std::to_string(uncompressedSize) +
                                 ") exceeds limit");
    }
    // Reuse thread-local buffer — grows to high-water mark, no alloc after warmup.
    tlDecompBuf.resize(uncompressedSize);
    auto& uncompressed = tlDecompBuf;

    {
        size_t ret =
            ZSTD_decompressDCtx(getThreadDCtx(), reinterpret_cast<char*>(uncompressed.data()), uncompressedSize,
                                reinterpret_cast<const char*>(encoded.data + encoded.offset), compressedSize);
        validateDecompress(ret, uncompressedSize);
    }
    encoded.offset += compressedSize;

    // Decode strings
    const uint8_t* p = uncompressed.data();
    const uint8_t* const end = p + uncompressedSize;
    out.clear();
    // `count` reaches here from a client-supplied protobuf field, so it must not
    // be trusted to size an allocation: at 32 bytes per std::string a uint32 max
    // asks for ~137 GB. The decoded data cannot contain more strings than the
    // uncompressed buffer has room for -- each needs at least a 1-byte varint
    // length -- so clamp to that. The loop below already stops at the real end of
    // the buffer, so a too-large `count` simply yields fewer strings.
    out.reserve(std::min(static_cast<size_t>(count), static_cast<size_t>(uncompressedSize)));

    for (size_t i = 0; i < count && p < end; ++i) {
        uint32_t strLen = readVarIntFast(p, end);

        if (strLen > static_cast<size_t>(end - p)) [[unlikely]] {
            throw std::runtime_error("Invalid string length in encoded data");
        }

        out.emplace_back(reinterpret_cast<const char*>(p), strLen);
        p += strLen;
    }
}

// ==================== Dictionary Encoding (Phase 3) ====================

static constexpr uint32_t STR2_MAGIC = STR2_MAGIC_V;  // "STR2"

StringEncoder::Dictionary StringEncoder::buildDictionary(std::span<const std::string> values) {
    Dictionary dict;
    dict.entries.reserve(MAX_DICT_ENTRIES);
    // Views point into `values` (valid for the entire function), avoiding
    // duplicate string copies and std::unordered_map node allocations.
    tsl::robin_set<std::string_view> seen;
    seen.reserve(std::min(values.size(), MAX_DICT_ENTRIES + 1));

    size_t totalBytes = 4;  // count(4)
    for (const auto& s : values) {
        if (!seen.insert(std::string_view(s)).second)
            continue;
        if (dict.entries.size() >= MAX_DICT_ENTRIES) {
            return dict;  // valid=false
        }
        // varint size of string length + string data
        size_t varintSize = 1;
        uint32_t len = static_cast<uint32_t>(s.size());
        while (len >= 0x80) {
            varintSize++;
            len >>= 7;
        }
        totalBytes += varintSize + s.size();
        if (totalBytes > MAX_DICT_BYTES) {
            return dict;  // valid=false
        }
        dict.entries.push_back(s);
    }
    dict.totalBytes = totalBytes;
    dict.valid = true;
    return dict;
}

AlignedBuffer StringEncoder::serializeDictionary(const Dictionary& dict) {
    AlignedBuffer buf;
    buf.write(static_cast<uint32_t>(dict.entries.size()));
    for (const auto& s : dict.entries) {
        writeVarInt(buf, static_cast<uint32_t>(s.size()));
        buf.write_bytes(s.data(), s.size());
    }
    return buf;
}

StringEncoder::Dictionary StringEncoder::deserializeDictionary(Slice& encoded, size_t dictSize) {
    Dictionary dict;
    if (dictSize < 4)
        return dict;

    size_t startOffset = encoded.offset;
    uint32_t count;
    std::memcpy(&count, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    // Guard against crafted payloads with absurdly large count
    if (count > MAX_DICT_ENTRIES || count > dictSize) {
        throw std::runtime_error("Dictionary entry count too large: " + std::to_string(count));
    }

    dict.entries.reserve(count);
    for (uint32_t i = 0; i < count && encoded.offset < startOffset + dictSize; ++i) {
        uint32_t strLen = readVarInt(encoded);
        if (strLen > encoded.length_ - encoded.offset) {
            throw std::runtime_error("Invalid string length in dictionary");
        }
        dict.entries.emplace_back(reinterpret_cast<const char*>(encoded.data + encoded.offset), strLen);
        encoded.offset += strLen;
    }
    dict.totalBytes = dictSize;
    dict.valid = true;
    return dict;
}

size_t StringEncoder::encodeDictionaryInto(std::span<const std::string> values, const Dictionary& dict,
                                           AlignedBuffer& target, int compressionLevel) {
    if (values.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::runtime_error("encodeDictionary: values.size() (" + std::to_string(values.size()) +
                                 ") exceeds uint32_t max");
    }
    const size_t startPos = target.size();

    // Build string -> ID map from dictionary
    tsl::robin_map<std::string_view, uint32_t> idMap;
    idMap.reserve(dict.entries.size());
    for (uint32_t i = 0; i < dict.entries.size(); ++i) {
        idMap.emplace(std::string_view(dict.entries[i]), i);
    }

    // Encode values as varint IDs into the reused thread-local staging buffer
    // (no fresh page-aligned AlignedBuffer per block).
    // A uint32_t varint is at most 5 bytes, so values.size() * 5 is the safe upper bound.
    const size_t maxBufSize = values.size() * 5;
    std::vector<uint8_t>& uncompressed = tlUncompBuf;
    uncompressed.resize(maxBufSize);
    uint8_t* dst = uncompressed.data();
    uint8_t* const dstStart = dst;
    for (const auto& s : values) {
        auto it = idMap.find(std::string_view(s));
        if (it == idMap.end()) [[unlikely]] {
            throw std::runtime_error("String not found in dictionary during encoding");
        }
        uint32_t id = it->second;
        if (id < 0x80) [[likely]] {
            *dst++ = static_cast<uint8_t>(id);
        } else {
            do {
                *dst++ = static_cast<uint8_t>((id & 0x7F) | 0x80);
                id >>= 7;
            } while (id >= 0x80);
            *dst++ = static_cast<uint8_t>(id);
        }
    }
    const size_t writePos = static_cast<size_t>(dst - dstStart);
    assert(writePos <= maxBufSize);

    // Compress the ID stream with zstd
    size_t compressedMaxSize = ZSTD_compressBound(writePos);
    tlCompBuf.resize(compressedMaxSize);
    size_t compressedSize =
        ZSTD_compressCCtx(getThreadCCtx(), tlCompBuf.data(), compressedMaxSize,
                          reinterpret_cast<const char*>(uncompressed.data()), writePos, compressionLevel);
    if (ZSTD_isError(compressedSize)) {
        throw std::runtime_error(std::string("String dict encoder: zstd compression failed: ") +
                                 ZSTD_getErrorName(compressedSize));
    }

    // Write header + compressed data straight into the target buffer
    target.write(STR2_MAGIC);                             // magic
    target.write(static_cast<uint32_t>(writePos));        // uncompressed size
    target.write(static_cast<uint32_t>(compressedSize));  // compressed size
    target.write(static_cast<uint32_t>(values.size()));   // count
    target.write_bytes(tlCompBuf.data(), compressedSize);
    return target.size() - startPos;
}

size_t StringEncoder::decodeDictionary(Slice& encoded, size_t totalCount, size_t skipCount, size_t limitCount,
                                       const std::vector<std::string>& dictEntries, std::vector<std::string>& out) {
    if (encoded.offset > encoded.length_) {
        throw std::runtime_error("String decoder: slice offset past end");
    }
    if (encoded.length_ - encoded.offset < 16) {
        throw std::runtime_error("Invalid dictionary-encoded string buffer: too small for header");
    }

    uint32_t magic;
    std::memcpy(&magic, encoded.data + encoded.offset, 4);
    if (magic != STR2_MAGIC) {
        throw std::runtime_error("Invalid magic in dictionary-encoded string block");
    }
    encoded.offset += 4;

    uint32_t uncompressedSize;
    std::memcpy(&uncompressedSize, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    uint32_t compressedSize;
    std::memcpy(&compressedSize, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    uint32_t storedCount;
    std::memcpy(&storedCount, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    if (encoded.length_ - encoded.offset < compressedSize) {
        throw std::runtime_error("Dictionary-encoded string buffer: size mismatch");
    }
    if (uncompressedSize > MAX_UNCOMPRESSED_SIZE) {
        throw std::runtime_error("Dictionary-encoded block uncompressedSize exceeds limit");
    }

    // Empty block: nothing to decompress — advance past compressed data and
    // return. APPENDS, so `out` must be left exactly as it was found.
    if (uncompressedSize == 0) {
        encoded.offset += compressedSize;
        return 0;
    }

    tlDecompBuf.resize(uncompressedSize);
    size_t ret = ZSTD_decompressDCtx(getThreadDCtx(), reinterpret_cast<char*>(tlDecompBuf.data()), uncompressedSize,
                                     reinterpret_cast<const char*>(encoded.data + encoded.offset), compressedSize);
    validateDecompress(ret, uncompressedSize);
    encoded.offset += compressedSize;

    const uint8_t* p = tlDecompBuf.data();
    const uint8_t* const end = p + uncompressedSize;
    const std::string* const dictPtr = dictEntries.data();
    const size_t dictSize = dictEntries.size();

    const size_t skipTarget = std::min(skipCount, totalCount);
    size_t i = 0;
    for (; i < skipTarget && p < end; ++i) {
        uint32_t id = readVarIntFast(p, end);
        if (id >= dictSize) [[unlikely]] {
            throw std::runtime_error("Dictionary ID out of range");
        }
    }

    const size_t remaining = totalCount - i;
    const size_t emitTarget = std::min(limitCount, remaining);
    out.reserve(out.size() + std::min(emitTarget, static_cast<size_t>(end - p)));
    size_t produced = 0;
    for (; produced < emitTarget && p < end; ++produced) {
        uint32_t id = readVarIntFast(p, end);
        if (id >= dictSize) [[unlikely]] {
            throw std::runtime_error("Dictionary ID out of range");
        }
        out.push_back(dictPtr[id]);
    }
    return produced;
}

bool StringEncoder::isDictionaryEncoded(Slice& slice) {
    if (slice.offset > slice.length_ || slice.length_ - slice.offset < 4)
        return false;
    uint32_t magic;
    std::memcpy(&magic, slice.data + slice.offset, 4);
    return magic == STR2_MAGIC;
}

size_t StringEncoder::decode(Slice& encoded, size_t totalCount, size_t skipCount, size_t limitCount,
                             std::vector<std::string>& out) {
    if (encoded.offset > encoded.length_) {
        throw std::runtime_error("String decoder: slice offset past end");
    }
    if (encoded.length_ - encoded.offset < 16) {
        throw std::runtime_error("Invalid encoded string buffer: too small for header");
    }

    // Read header
    uint32_t magic;
    std::memcpy(&magic, encoded.data + encoded.offset, 4);
    if (magic != STRG_MAGIC_V) {
        throwBadStringMagic(magic);
    }
    encoded.offset += 4;

    uint32_t uncompressedSize;
    std::memcpy(&uncompressedSize, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    uint32_t compressedSize;
    std::memcpy(&compressedSize, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    uint32_t storedCount;
    std::memcpy(&storedCount, encoded.data + encoded.offset, 4);
    encoded.offset += 4;

    if (encoded.length_ - encoded.offset < compressedSize) {
        throw std::runtime_error("Invalid encoded buffer: size mismatch");
    }

    // Empty block: nothing to decompress — advance past compressed data and
    // return. APPENDS, so `out` must be left exactly as it was found.
    if (uncompressedSize == 0) {
        encoded.offset += compressedSize;
        return 0;
    }

    // Decompress (zstd doesn't support random access, so we must decompress the full block)
    if (uncompressedSize > MAX_UNCOMPRESSED_SIZE) {
        throw std::runtime_error("String block uncompressedSize (" + std::to_string(uncompressedSize) +
                                 ") exceeds limit");
    }
    // Reuse thread-local buffer — grows to high-water mark, no alloc after warmup.
    tlDecompBuf.resize(uncompressedSize);
    auto& uncompressed = tlDecompBuf;

    {
        size_t ret =
            ZSTD_decompressDCtx(getThreadDCtx(), reinterpret_cast<char*>(uncompressed.data()), uncompressedSize,
                                reinterpret_cast<const char*>(encoded.data + encoded.offset), compressedSize);
        validateDecompress(ret, uncompressedSize);
    }
    encoded.offset += compressedSize;

    // Decode strings with skip/limit: skip the first skipCount strings without allocating,
    // then collect the next limitCount strings.
    // APPENDS to `out` -- it must NOT be cleared. decodeBlockFlat() decodes every
    // block of a series into ONE shared flat vector (exactly as the float, bool
    // and integer decoders do), so clearing here destroyed every previously
    // decoded block's values while their timestamps remained. TSM now rejects a
    // decoder that shrinks the output, so this would fail the query loudly rather
    // than corrupt memory -- but the contract still belongs here.
    const uint8_t* p = uncompressed.data();
    const uint8_t* const end = p + uncompressedSize;

    const size_t skipTarget = std::min(skipCount, totalCount);
    size_t i = 0;
    for (; i < skipTarget && p < end; ++i) {
        uint32_t strLen = readVarIntFast(p, end);
        if (strLen > static_cast<size_t>(end - p)) [[unlikely]] {
            throw std::runtime_error("Invalid string length in encoded data");
        }
        p += strLen;
    }

    const size_t remaining = totalCount - i;
    const size_t emitTarget = std::min(limitCount, remaining);
    out.reserve(out.size() + std::min(emitTarget, static_cast<size_t>(end - p)));
    size_t produced = 0;
    for (; produced < emitTarget && p < end; ++produced) {
        uint32_t strLen = readVarIntFast(p, end);
        if (strLen > static_cast<size_t>(end - p)) [[unlikely]] {
            throw std::runtime_error("Invalid string length in encoded data");
        }
        out.emplace_back(reinterpret_cast<const char*>(p), strLen);
        p += strLen;
    }
    return produced;
}