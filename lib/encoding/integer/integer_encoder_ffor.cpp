// CRITICAL: foreach_target.h MUST be the first include after HWY_TARGET_INCLUDE.
// Highway re-includes this entire file once per SIMD target (SSE4, AVX2, etc.).
// If other headers appear before foreach_target.h, Highway only compiles the
// baseline target and silently drops all higher ISAs — causing a ~10% perf regression
// with no build errors. clang-format will try to alphabetize this; the guards prevent it.
// clang-format off
#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "encoding/integer/integer_encoder_ffor.cpp"
#include "hwy/foreach_target.h"
// clang-format on

#include "integer_encoder_ffor.hpp"

#include "../alp/alp_ffor.hpp"
#include "../zigzag.hpp"

#include "hwy/highway.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <vector>

// =============================================================================
// SIMD kernels (compiled once per target ISA by foreach_target)
// =============================================================================
HWY_BEFORE_NAMESPACE();
namespace ffor_enc {
namespace HWY_NAMESPACE {

namespace hn = hwy::HWY_NAMESPACE;

// Fused delta-of-delta + ZigZag encode + unsigned min/max tracking.
//
// The delta-of-delta is a 3-point stencil with NO sequential dependency:
//   dod[i] = v[i+2] - 2*v[i+1] + v[i]        (base points at values[start-2])
// so it vectorizes with three unaligned loads per iteration.  This removes
// the scalar delta pass + 8KB scratch round-trip the encoder used to do.
//
// Arithmetic is performed on uint64_t lanes: two's-complement wrap-around
// subtraction produces bit-identical results to the signed formulation.
// `base` must have count+2 readable elements; out must not alias base.
void DoDZigZagEncodeAndMinMax(const uint64_t* HWY_RESTRICT base, uint64_t* HWY_RESTRICT out, size_t count,
                              uint64_t* HWY_RESTRICT min_out, uint64_t* HWY_RESTRICT max_out) {
    const hn::ScalableTag<int64_t> di;
    const hn::ScalableTag<uint64_t> du;
    const size_t N = hn::Lanes(du);

    auto vmin0 = hn::Set(du, *min_out);
    auto vmax0 = hn::Set(du, *max_out);
    auto vmin1 = vmin0;
    auto vmax1 = vmax0;

    size_t i = 0;
    for (; i + 2 * N <= count; i += 2 * N) {
        auto v0a = hn::LoadU(du, &base[i]);
        auto v1a = hn::LoadU(du, &base[i + 1]);
        auto v2a = hn::LoadU(du, &base[i + 2]);
        auto v0b = hn::LoadU(du, &base[i + N]);
        auto v1b = hn::LoadU(du, &base[i + N + 1]);
        auto v2b = hn::LoadU(du, &base[i + N + 2]);

        // dod = v2 + v0 - 2*v1 (wrap-around uint64_t == signed two's complement)
        auto doda = hn::Sub(hn::Add(v2a, v0a), hn::ShiftLeft<1>(v1a));
        auto dodb = hn::Sub(hn::Add(v2b, v0b), hn::ShiftLeft<1>(v1b));

        auto xa = hn::BitCast(di, doda);
        auto xb = hn::BitCast(di, dodb);
        auto zza = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(xa), hn::ShiftRight<63>(xa)));
        auto zzb = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(xb), hn::ShiftRight<63>(xb)));

        hn::StoreU(zza, du, &out[i]);
        hn::StoreU(zzb, du, &out[i + N]);

        vmin0 = hn::Min(vmin0, zza);
        vmax0 = hn::Max(vmax0, zza);
        vmin1 = hn::Min(vmin1, zzb);
        vmax1 = hn::Max(vmax1, zzb);
    }
    auto vmin = hn::Min(vmin0, vmin1);
    auto vmax = hn::Max(vmax0, vmax1);
    for (; i + N <= count; i += N) {
        auto v0 = hn::LoadU(du, &base[i]);
        auto v1 = hn::LoadU(du, &base[i + 1]);
        auto v2 = hn::LoadU(du, &base[i + 2]);

        auto dod = hn::Sub(hn::Add(v2, v0), hn::ShiftLeft<1>(v1));
        auto x = hn::BitCast(di, dod);
        auto zz = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(x), hn::ShiftRight<63>(x)));

        hn::StoreU(zz, du, &out[i]);
        vmin = hn::Min(vmin, zz);
        vmax = hn::Max(vmax, zz);
    }

    // Horizontal reduction of SIMD accumulators
    uint64_t cur_min = hn::ReduceMin(du, vmin);
    uint64_t cur_max = hn::ReduceMax(du, vmax);

    // Scalar tail: process remaining elements that don't fill a full vector
    for (; i < count; ++i) {
        const int64_t x = std::bit_cast<int64_t>((base[i + 2] - base[i + 1]) - (base[i + 1] - base[i]));
        uint64_t zz = (static_cast<uint64_t>(x) << 1) ^ static_cast<uint64_t>(x >> 63);
        out[i] = zz;
        if (zz < cur_min)
            cur_min = zz;
        if (zz > cur_max)
            cur_max = zz;
    }

    *min_out = cur_min;
    *max_out = cur_max;
}

}  // namespace HWY_NAMESPACE
}  // namespace ffor_enc
HWY_AFTER_NAMESPACE();

// =============================================================================
// Non-SIMD code + dispatch table (compiled once)
// =============================================================================
#if HWY_ONCE

// Block header field width guards: block_count is 11 bits (max 2047),
// exception_count is 10 bits (max 1023 = kBlockSize/4 max).
// If kBlockSize is ever increased, these static_asserts will fire.
static_assert(IntegerEncoderFFOR::kBlockSize <= 2047, "kBlockSize exceeds block_count header field capacity (11 bits)");
static_assert(IntegerEncoderFFOR::kBlockSize / 4 <= 1023,
              "max exception_count exceeds header field capacity (10 bits)");

namespace ffor_enc {
HWY_EXPORT(DoDZigZagEncodeAndMinMax);

// Wrapper callable from outside ffor_enc namespace (HWY_DYNAMIC_DISPATCH
// must resolve the dispatch table in the same namespace as HWY_EXPORT).
inline void dispatchDoDZigZagEncodeAndMinMax(const uint64_t* base, uint64_t* out, size_t count, uint64_t* min_out,
                                             uint64_t* max_out) {
    HWY_DYNAMIC_DISPATCH(DoDZigZagEncodeAndMinMax)(base, out, count, min_out, max_out);
}
}  // namespace ffor_enc

namespace {

// Thread-local scratch buffers for FFOR encoding/decoding.
// Since Seastar uses a shard-per-core model (one thread per shard, no sharing),
// thread_local is safe and avoids any synchronization overhead.
// After the first few encode/decode calls, all buffers reach their maximum needed
// capacity and subsequent calls are allocation-free.
struct FFORScratchBuffers {
    // Encode path
    std::vector<uint64_t> zigzag;         // up to kBlockSize (1024) - filled per-block
    std::vector<uint64_t> clean;          // up to kBlockSize (1024)
    std::vector<uint16_t> exc_positions;  // up to kBlockSize/4
    std::vector<uint64_t> exc_values;     // up to kBlockSize/4

    // Decode path: no scratch buffers needed - decode uses a stack-allocated
    // block buffer (8KB) that stays hot in L1 cache.

    FFORScratchBuffers() {
        zigzag.reserve(1024);
        clean.reserve(1024);
        exc_positions.reserve(256);
        exc_values.reserve(256);
    }
};

static FFORScratchBuffers& getScratch() {
    static thread_local FFORScratchBuffers scratch;
    return scratch;
}

// Number of bits needed to represent the range [0, range].
inline uint8_t bitsForRange(uint64_t range) {
    if (range == 0)
        return 0;
    return static_cast<uint8_t>(64 - __builtin_clzll(range));
}

// Encode the block header into two uint64_t words.
//   Word 0: [0:10] block_count, [11:17] bit_width, [18:27] exception_count
//   Word 1: base (FOR reference)
inline void writeBlockHeader(AlignedBuffer& buf, uint16_t block_count, uint8_t bw, uint16_t exc_count, uint64_t base) {
    uint64_t w0 = static_cast<uint64_t>(block_count) | (static_cast<uint64_t>(bw) << 11) |
                  (static_cast<uint64_t>(exc_count) << 18);
    buf.write(w0);
    buf.write(base);
}

// Read a block header from a Slice.
struct BlockHeader {
    uint16_t block_count;
    uint8_t bw;
    uint16_t exc_count;
    uint64_t base;
};

inline BlockHeader readBlockHeader(Slice& s) {
    // Direct pointer read: 2 x uint64_t = 16 bytes, one bounds check + advance
    const size_t hdr_bytes = 2 * sizeof(uint64_t);
    if (s.offset + hdr_bytes > s.length_) [[unlikely]] {
        throw std::runtime_error("FFOR decode: insufficient data for block header");
    }
    const uint8_t* ptr = s.data + s.offset;
    s.offset += hdr_bytes;

    uint64_t w0, base;
    std::memcpy(&w0, ptr, sizeof(uint64_t));
    std::memcpy(&base, ptr + sizeof(uint64_t), sizeof(uint64_t));

    return {static_cast<uint16_t>(w0 & 0x7FF), static_cast<uint8_t>((w0 >> 11) & 0x7F),
            static_cast<uint16_t>((w0 >> 18) & 0x3FF), base};
}

// ---- FFOR packing helpers (delegates to timestar::alp::ffor for the heavy lifting) ----

// Encode one block of zigzag values into the AlignedBuffer.
// min_val and max_val are pre-computed by the caller during zigzag encoding,
// eliminating a redundant min/max scan over the block.
void encodeBlock(const uint64_t* values, size_t count, AlignedBuffer& buf, uint64_t min_val, uint64_t max_val) {
    // ---- Fast path: all values identical (min == max) ----
    // This is the most common case for constant-interval TimeStar timestamps,
    // where delta-of-delta produces all zeros from index 2 onward.
    // Skip histogram, suffix sum, bit-width search, clean array, and FFOR pack.
    // Just emit a 2-word header: bw=0, exc_count=0, base=min_val.
    if (min_val == max_val) {
        writeBlockHeader(buf, static_cast<uint16_t>(count), /*bw=*/0, /*exc_count=*/0, min_val);
        return;
    }

    uint8_t bw_full = bitsForRange(max_val - min_val);

    // 2. Build per-value bit-width histogram (relative to min) using 4 independent
    //    banks to eliminate store-to-load forwarding stalls when adjacent deltas
    //    share the same bit-width (common for sorted timestamps).
    std::array<uint16_t, 65> h0{}, h1{}, h2{}, h3{};
    size_t hi = 0;
    for (; hi + 4 <= count; hi += 4) {
        h0[static_cast<uint8_t>(std::bit_width(values[hi] - min_val))]++;
        h1[static_cast<uint8_t>(std::bit_width(values[hi + 1] - min_val))]++;
        h2[static_cast<uint8_t>(std::bit_width(values[hi + 2] - min_val))]++;
        h3[static_cast<uint8_t>(std::bit_width(values[hi + 3] - min_val))]++;
    }
    for (; hi < count; ++hi) {
        h0[static_cast<uint8_t>(std::bit_width(values[hi] - min_val))]++;
    }
    std::array<uint16_t, 65> bw_hist;
    for (size_t k = 0; k < 65; ++k) {
        bw_hist[k] = static_cast<uint16_t>(h0[k] + h1[k] + h2[k] + h3[k]);
    }

    // 3. Suffix sum: suffix[k] = number of values needing > k bits.
    //    A value needing k bits fits in a field of width w iff w >= k.
    //    So exceptions for candidate width `cand` = suffix[cand].
    std::array<uint16_t, 65> suffix{};
    suffix[64] = 0;  // no value needs > 64 bits
    for (int k = 63; k >= 0; --k) {
        suffix[k] = static_cast<uint16_t>(suffix[k + 1] + bw_hist[k + 1]);
    }

    // 4. Find the bit-width that minimizes total encoded size
    const size_t HEADER_BYTES = 16;                             // 2 x uint64_t
    const uint32_t max_exc = static_cast<uint32_t>(count / 4);  // cap at 25%

    size_t best_size = SIZE_MAX;
    uint8_t best_bw = bw_full;

    for (uint8_t cand = 0; cand <= bw_full; ++cand) {
        uint32_t exc = suffix[cand];  // values that don't fit in `cand` bits
        if (exc > max_exc)
            continue;

        size_t ffor_bytes = timestar::alp::ffor_packed_words(count, cand) * 8;
        size_t exc_pos_bytes = (exc > 0) ? (static_cast<size_t>(exc + 3) / 4) * 8 : 0;
        size_t exc_val_bytes = static_cast<size_t>(exc) * 8;
        size_t total = HEADER_BYTES + ffor_bytes + exc_pos_bytes + exc_val_bytes;

        if (total < best_size) {
            best_size = total;
            best_bw = cand;
        }
    }

    // ---- No-exception fast path (common case for well-behaved data) ----
    // When all values fit in best_bw bits, skip the clean array copy entirely
    // and pass the original values pointer directly to ffor_pack_u64.
    // This avoids an 8KB memcpy per 1024-element block in the common case.
    if (suffix[best_bw] == 0) {
        // 5a. Write header with exc_count=0
        writeBlockHeader(buf, static_cast<uint16_t>(count), best_bw, /*exc_count=*/0, min_val);

        // 6a. FFOR pack directly from input values (no clean array needed).
        // ffor_pack_u64 writes every output word (register-accumulator stream),
        // so the destination needs no pre-zeroing.
        size_t packed_words = timestar::alp::ffor_packed_words(count, best_bw);
        if (packed_words > 0) {
            size_t packed_bytes = packed_words * sizeof(uint64_t);
            uint8_t* dest = buf.grow_uninit(packed_bytes);
            timestar::alp::ffor_pack_u64(values, count, min_val, best_bw, dest);
        }
        return;
    }

    // ---- Exception path (rare: some values don't fit in best_bw bits) ----

    // 5b. Identify exceptions and build the clean array for FFOR packing.
    //     Exceptions are values whose (value - min_val) doesn't fit in best_bw bits.
    //     Replace them with min_val (base) so they contribute 0 delta.
    uint64_t threshold = (best_bw >= 64) ? UINT64_MAX : (best_bw == 0) ? 0 : (1ULL << best_bw) - 1;

    auto& s = getScratch();
    auto& exc_positions = s.exc_positions;
    auto& exc_values = s.exc_values;
    auto& clean = s.clean;
    exc_positions.clear();
    exc_values.clear();
    clean.resize(count);

    for (size_t i = 0; i < count; ++i) {
        uint64_t delta = values[i] - min_val;
        if (delta > threshold) {
            exc_positions.push_back(static_cast<uint16_t>(i));
            exc_values.push_back(values[i]);
            clean[i] = min_val;
        } else {
            clean[i] = values[i];
        }
    }

    const uint16_t actual_exc = static_cast<uint16_t>(exc_positions.size());

    // 6b. Write block header (with actual exception count)
    writeBlockHeader(buf, static_cast<uint16_t>(count), best_bw, actual_exc, min_val);

    // 7b. FFOR pack from clean array (ffor_pack_u64 writes every output word —
    // no pre-zeroing needed)
    size_t packed_words = timestar::alp::ffor_packed_words(count, best_bw);
    if (packed_words > 0) {
        size_t packed_bytes = packed_words * sizeof(uint64_t);
        uint8_t* dest = buf.grow_uninit(packed_bytes);
        timestar::alp::ffor_pack_u64(clean.data(), count, min_val, best_bw, dest);
    }

    // 8b. Write exception positions (4 x uint16_t per uint64_t word)
    if (actual_exc > 0) {
        size_t pos_words = (actual_exc + 3) / 4;
        for (size_t w = 0; w < pos_words; ++w) {
            uint64_t word = 0;
            for (size_t j = 0; j < 4; ++j) {
                size_t idx = w * 4 + j;
                if (idx < actual_exc) {
                    word |= static_cast<uint64_t>(exc_positions[idx]) << (j * 16);
                }
            }
            buf.write(word);
        }

        // 9b. Write exception values
        buf.write_array(exc_values.data(), actual_exc);
    }
}

// Keep the unpack loop separate from block-header and exception state. Inlining
// it here spills loop invariants on the measured GCC build after removing the
// aligned scratch copy; an out-of-line call keeps them in registers.
[[gnu::noinline]] void unpackTimestampWords(const uint8_t* packed, size_t count, uint64_t base, uint8_t bw,
                                            uint64_t* out) {
    timestar::alp::ffor_unpack_u64(packed, count, base, bw, out);
}

// Decode one block of zigzag values from the Slice into a caller-provided buffer.
// Zero-delta blocks are returned symbolically without filling `out`.
// Other blocks write exactly `count` values; `out` has room for kBlockSize.
struct DecodedBlock {
    size_t count;
    bool zeroDelta;
};
template <bool materialize = true>
DecodedBlock decodeBlockInto(Slice& s, uint64_t* out) {
    auto hdr = readBlockHeader(s);

    // Validate bit-width: legal values are 0..64.  A corrupt block with bw > 64
    // implies max_val < min_val (unsigned underflow in the original range
    // computation), which would cause ffor_packed_words() to return a huge value
    // and result in a buffer over-read.
    if (hdr.bw > 64) [[unlikely]] {
        throw std::runtime_error("Corrupt FFOR block: bit_width > 64 (implies max_val < min_val)");
    }

    // Validate block_count: cannot exceed the buffer size (kBlockSize = 1024).
    if (hdr.block_count > IntegerEncoderFFOR::kBlockSize) [[unlikely]] {
        throw std::runtime_error("Corrupt FFOR block: block_count (" + std::to_string(hdr.block_count) +
                                 ") exceeds kBlockSize (" + std::to_string(IntegerEncoderFFOR::kBlockSize) + ")");
    }

    // Validate exception count: cannot exceed the number of values in the block.
    if (hdr.exc_count > hdr.block_count) [[unlikely]] {
        throw std::runtime_error("Corrupt FFOR block: exception_count exceeds block_count");
    }

    // No payload or exceptions: every decoded delta-of-delta is zero.
    if (hdr.bw == 0 && hdr.base == 0 && hdr.exc_count == 0)
        return {hdr.block_count, true};

    // FFOR unpack
    if (hdr.bw == 0) {
        // All values are base
        if constexpr (materialize)
            std::fill_n(out, hdr.block_count, hdr.base);
    } else {
        // Direct pointer access to packed data - skip per-word bounds checks and copy.
        const size_t packed_words = timestar::alp::ffor_packed_words(hdr.block_count, hdr.bw);
        const size_t packed_bytes = packed_words * sizeof(uint64_t);

        // Bounds check: ensure the packed data fits within the remaining slice.
        if (s.offset + packed_bytes > s.length_) [[unlikely]] {
            throw std::runtime_error("Corrupt FFOR block: packed data extends beyond end of buffer");
        }

        const uint8_t* packed_ptr = s.data + s.offset;
        s.offset += packed_bytes;

        // The unpacker reads byte-aligned words directly; no aligned packed
        // scratch buffer or extra payload pass is needed.
        if constexpr (materialize)
            unpackTimestampWords(packed_ptr, hdr.block_count, hdr.base, hdr.bw, out);
    }

    // Patch exceptions
    if (hdr.exc_count > 0) {
        // Read exception positions directly from Slice pointer.
        // Positions are packed 4 x uint16_t per uint64_t word.
        const size_t pos_words = (hdr.exc_count + 3) / 4;
        const size_t pos_bytes = pos_words * sizeof(uint64_t);

        // Bounds check: exception position words.
        if (s.offset + pos_bytes > s.length_) [[unlikely]] {
            throw std::runtime_error("Corrupt FFOR block: exception positions extend beyond end of buffer");
        }

        const uint8_t* pos_ptr = s.data + s.offset;
        s.offset += pos_bytes;

        // Read exception values directly from Slice pointer.
        const size_t val_bytes = hdr.exc_count * sizeof(uint64_t);

        // Bounds check: exception values.
        if (s.offset + val_bytes > s.length_) [[unlikely]] {
            throw std::runtime_error("Corrupt FFOR block: exception values extend beyond end of buffer");
        }

        const uint8_t* val_ptr = s.data + s.offset;
        s.offset += val_bytes;

        // Decode positions and patch values in one pass
        for (size_t w = 0; w < pos_words; ++w) {
            uint64_t word;
            std::memcpy(&word, pos_ptr + w * sizeof(uint64_t), sizeof(uint64_t));
            const size_t base_idx = w * 4;
            const size_t remaining = hdr.exc_count - base_idx;
            const size_t count = remaining < 4 ? remaining : 4;
            for (size_t j = 0; j < count; ++j) {
                uint16_t pos = static_cast<uint16_t>((word >> (j * 16)) & 0xFFFF);
                if (pos >= hdr.block_count) [[unlikely]] {
                    throw std::runtime_error("Corrupt FFOR block: exception position (" + std::to_string(pos) +
                                             ") >= block_count (" + std::to_string(hdr.block_count) + ")");
                }
                if constexpr (materialize) {
                    uint64_t val;
                    std::memcpy(&val, val_ptr + (base_idx + j) * sizeof(uint64_t), sizeof(uint64_t));
                    out[pos] = val;
                }
            }
        }
    }

    return {hdr.block_count, false};
}

// Write the surviving arithmetic progression directly into the output. The
// unsigned induction variable also handles modular wraparound for full reads.
[[gnu::noinline]] void appendProgression(std::vector<uint64_t>& out, uint64_t first, uint64_t step, size_t count) {
    if (count == 0)
        return;
    const size_t start = out.size();
    out.resize(start + count);
    auto* dest = out.data() + start;
    uint64_t value = first;
    for (size_t i = 0; i < count; ++i) {
        dest[i] = value;
        value += step;
    }
}

// Reserve only when surviving points need space. Consecutive zero-delta
// headers let us count later survivors without decoding or consuming the slice.
// Stop at any nonconstant, invalid or wrapping group; normal decoding retains
// responsibility for validation and cursor movement.
[[gnu::noinline]] void reserveFilteredAppend(std::vector<uint64_t>& out, size_t count, uint64_t last, uint64_t step,
                                             const Slice& following, size_t remaining, uint64_t minTime,
                                             uint64_t maxTime) {
    if (count <= out.capacity() - out.size())
        return;
    size_t planned = count;
    size_t offset = following.offset;
    while (remaining && following.length_ - offset >= 16) {
        uint64_t word, base;
        std::memcpy(&word, following.data + offset, 8);
        std::memcpy(&base, following.data + offset + 8, 8);
        const size_t stored = word & 0x7FF;
        constexpr uint64_t nonconstant = (uint64_t{0x7F} << 11) | (uint64_t{0x3FF} << 18);
        if ((word & nonconstant) || base != 0 || stored > IntegerEncoderFFOR::kBlockSize)
            break;
        const size_t n = std::min(stored, remaining);
        offset += 16;
        remaining -= n;
        if (n == 0)
            continue;
        uint64_t span;
        if (__builtin_mul_overflow(step, static_cast<uint64_t>(n), &span) || span > UINT64_MAX - last)
            break;
        const uint64_t first = last + step;
        last += span;
        if (last < minTime)
            continue;
        size_t skip = 0;
        if (first < minTime) {
            const uint64_t distance = minTime - first;
            skip = distance / step + (distance % step != 0);
        }
        const uint64_t begin = first + step * skip;
        if (begin > maxTime)
            break;
        size_t take = n - skip;
        if (last > maxTime)
            take = (maxTime - begin) / step + 1;
        planned += take;
        if (skip + take < n)
            break;
    }
    if (planned > out.max_size() - out.size())
        throw std::length_error("FFOR decoded timestamps exceed vector max_size");
    const size_t capacity = out.capacity();
    const size_t grown = capacity + std::min(capacity / 2, out.max_size() - capacity);
    out.reserve(std::max(out.size() + planned, grown));
}

// Return true at the same first value above maxTime as the scalar decoder.
// Closed-form filtering is used only when the run cannot wrap. Decreasing or
// wrapped runs retain the scalar filter order (below-min is checked first).
[[gnu::noinline]] bool appendFilteredProgression(std::vector<uint64_t>& out, uint64_t& last, uint64_t step,
                                                 size_t count, uint64_t minTime, uint64_t maxTime, size_t& skipped,
                                                 size_t& added, const Slice& following, size_t remaining) {
    if (count == 0)
        return false;
    uint64_t span;
    if (__builtin_mul_overflow(step, static_cast<uint64_t>(count), &span) || span > UINT64_MAX - last) {
        for (size_t i = 0; i < count; ++i) {
            last += step;
            if (last < minTime) {
                ++skipped;
            } else if (last > maxTime) {
                return true;
            } else {
                out.push_back(last);
                ++added;
            }
        }
        return false;
    }
    const uint64_t first = last + step;
    const uint64_t end = last + span;
    if (end < minTime) {
        skipped += count;
        last = end;
        return false;
    }
    size_t skip = 0;
    if (first < minTime) {
        // end >= minTime implies a positive step here. Avoid overflow in ceil.
        const uint64_t distance = minTime - first;
        skip = distance / step + (distance % step != 0);
    }
    skipped += skip;
    const uint64_t begin = first + step * skip;
    if (begin > maxTime)
        return true;
    size_t take = count - skip;
    if (end > maxTime)
        take = (maxTime - begin) / step + 1;
    if (take > out.capacity() - out.size())
        reserveFilteredAppend(out, take, end, step, following, skip + take == count ? remaining : 0, minTime, maxTime);
    appendProgression(out, begin, step, take);
    added += take;
    last = end;
    return skip + take < count;
}

// Shared encode implementation: fuses delta-of-delta + zigzag encoding with
// per-block min/max tracking, eliminating a redundant min/max scan in encodeBlock().
// Zigzag values are computed block-at-a-time into the scratch buffer, and min/max
// are tracked simultaneously during that computation.
//
// The delta-of-delta computation has sequential memory dependencies and stays
// scalar.  The zigzag encode + min/max tracking is dispatched to the best
// available SIMD target via Highway (AVX-512, AVX2, SSE4, NEON, ...).
void encodeImpl(std::span<const uint64_t> values, AlignedBuffer& buf) {
    constexpr size_t BS = IntegerEncoderFFOR::kBlockSize;
    const size_t sz = values.size();
    const size_t num_blocks = (sz + BS - 1) / BS;

    auto& scratch = getScratch();
    auto& zigzag = scratch.zigzag;
    zigzag.resize(BS);  // ensure capacity; only reallocates on first call

    // Estimate: header + ~4 bytes/value (covers typical sorted timestamps without
    // over-allocating 8 MB up front; AlignedBuffer::reserve grows geometrically if wider).
    buf.reserve(buf.size() + num_blocks * (16 + BS * 4));

    // State carried across blocks for delta-of-delta encoding.
    // `val_idx` tracks our position in the input values array.
    size_t val_idx = 0;

    for (size_t b = 0; b < num_blocks; ++b) {
        const size_t block_start = b * BS;
        const size_t block_count = std::min(BS, sz - block_start);

        // Compute zigzag values for this block and track min/max simultaneously.
        uint64_t block_min = UINT64_MAX;
        uint64_t block_max = 0;
        size_t zz_idx = 0;

        // Handle the first two values of the entire sequence specially.
        // values[0] is stored raw; values[1] is zigzag(delta).
        // From index 2 onward, all values are zigzag(delta-of-delta).
        // These special cases only occur in the first block.
        if (val_idx == 0) {
            // First value: raw
            uint64_t zz = values[0];
            zigzag[0] = zz;
            block_min = zz;
            block_max = zz;
            zz_idx = 1;
            val_idx = 1;

            if (zz_idx < block_count && val_idx < sz) {
                // Second value: zigzag(delta)
                // Deltas use modulo-2^64 arithmetic, including timestamps
                // crossing the signed boundary or moving backwards.
                const int64_t delta = std::bit_cast<int64_t>(values[1] - values[0]);
                zz = ZigZag::zigzagEncode(delta);
                zigzag[1] = zz;
                if (zz < block_min)
                    block_min = zz;
                if (zz > block_max)
                    block_max = zz;
                zz_idx = 2;
                val_idx = 2;
            }
        }

        // Remaining values in this block: zigzag(delta-of-delta).
        // The delta-of-delta is a 3-point stencil (no sequential dependency), so
        // it fuses with the zigzag + min/max Highway kernel — one pass over the
        // input, no scalar delta pre-pass and no scratch round-trip.
        size_t dd_count = 0;
        if (val_idx >= 2 && zz_idx < block_count && val_idx < sz) {
            dd_count = std::min(block_count - zz_idx, sz - val_idx);
        }

        if (dd_count > 0) {
            // Unsigned modular arithmetic in every SIMD lane and scalar tail
            // preserves the full uint64_t domain without signed overflow.
            ffor_enc::dispatchDoDZigZagEncodeAndMinMax(&values[val_idx - 2], &zigzag[zz_idx], dd_count, &block_min,
                                                       &block_max);

            val_idx += dd_count;
            zz_idx += dd_count;
        }

        // Scalar tail: any remaining delta-of-delta values not covered by the SIMD dispatch.
        // val_idx is always >= 2 here (first two values handled above).
        for (; zz_idx < block_count && val_idx < sz; ++zz_idx, ++val_idx) {
            const int64_t D = std::bit_cast<int64_t>((values[val_idx] - values[val_idx - 1]) -
                                                     (values[val_idx - 1] - values[val_idx - 2]));
            uint64_t zz = ZigZag::zigzagEncode(D);
            zigzag[zz_idx] = zz;
            if (zz < block_min)
                block_min = zz;
            if (zz > block_max)
                block_max = zz;
        }

        // Guard against empty block (shouldn't happen, but defensive)
        if (block_min > block_max) {
            block_min = block_max = 0;
        }

        encodeBlock(zigzag.data(), block_count, buf, block_min, block_max);
    }
}

// Only the final state is needed for skipped deltas. Unsigned weighted sums
// replace the serial double-prefix recurrence and allow SIMD reduction. Every
// operation is modulo 2^64, including negative deltas and their products.
[[gnu::noinline]] void skipIntegerDeltas(const uint64_t* deltas, size_t count, uint64_t& last, uint64_t& delta) {
    uint64_t sum = 0, weighted = 0;
    for (size_t i = 0; i < count; ++i) {
        const uint64_t dd = ZigZag::zigzagDecode(deltas[i]);
        sum += dd;
        weighted += dd * (count - i);
    }
    last += delta * count + weighted;
    delta += sum;
}

// Select integer values by index while reconstructing the delta state. Prefix
// values never enter a heap buffer; suffix groups need only structural validation.
// Keep the conversion loop separate so ZigZag and int-to-double conversion can
// vectorize independently of the delta recurrence.
template <class T>
size_t decodeSignedRange(Slice& encoded, unsigned int valueCount, size_t skip, size_t length, std::vector<T>& values) {
    const size_t first = std::min(skip, static_cast<size_t>(valueCount));
    const size_t count = std::min(length, static_cast<size_t>(valueCount) - first);
    const size_t end = first + count;
    const size_t before = values.size();
    const size_t payloadMax = encoded.remaining() * (IntegerEncoderFFOR::kBlockSize / 16);
    const size_t wanted = std::min(count, payloadMax);
    if (wanted > values.max_size() - before)
        throw std::length_error("FFOR decoded integers exceed vector max_size");
    if (wanted > values.capacity() - before) {
        const size_t capacity = values.capacity();
        const size_t grown = capacity + std::min(capacity / 2, values.max_size() - capacity);
        values.reserve(std::max(before + wanted, grown));
    }

    alignas(64) uint64_t blockBuf[IntegerEncoderFFOR::kBlockSize];
    uint64_t last = 0, delta = 0;
    size_t consumed = 0;
    while (consumed < valueCount && encoded.remaining() >= 16) {
        // Preserve validation and cursor movement even when no values survive.
        if (count == 0 || consumed >= end) {
            consumed += decodeBlockInto<false>(encoded, nullptr).count;
            continue;
        }
        const auto block = decodeBlockInto(encoded, blockBuf);
        const size_t n = std::min(block.count, end - consumed);
        const size_t begin = first > consumed ? std::min(n, first - consumed) : 0;
        if (block.zeroDelta) {
            // A symbolic first group means both raw value and first delta are
            // zero. A zero group at logical index one sets the first delta to zero.
            if (consumed < 2 && n) {
                if (consumed == 0)
                    last = 0;
                delta = 0;
            }
            const uint64_t firstValue = last + delta * (begin + 1);
            const size_t start = values.size();
            values.resize(start + n - begin);
            T* dest = values.data() + start;
            uint64_t value = firstValue;
            for (size_t i = begin; i < n; ++i) {
                dest[i - begin] = static_cast<T>(ZigZag::zigzagDecode(value));
                value += delta;
            }
            last += delta * n;
        } else {
            size_t i = 0;
            if (consumed == 0 && i < n) {
                last = blockBuf[i++];
            }
            if (consumed + i == 1 && i < n) {
                delta = ZigZag::zigzagDecode(blockBuf[i]);
                last += delta;
                blockBuf[i++] = last;
            }
            if (begin > i && begin - i >= 16) {
                skipIntegerDeltas(blockBuf + i, begin - i, last, delta);
                i = begin;
            } else {
                for (; i < begin; ++i) {
                    delta += ZigZag::zigzagDecode(blockBuf[i]);
                    last += delta;
                }
            }
            for (; i < n; ++i) {
                delta += ZigZag::zigzagDecode(blockBuf[i]);
                last += delta;
                blockBuf[i] = last;
            }
            const size_t start = values.size();
            values.resize(start + n - begin);
            T* dest = values.data() + start;
            for (size_t j = begin; j < n; ++j)
                dest[j - begin] = static_cast<T>(ZigZag::zigzagDecode(blockBuf[j]));
        }
        consumed += block.count;
    }
    return values.size() - before;
}

}  // anonymous namespace

// =============================================================================
// Public API
// =============================================================================

AlignedBuffer IntegerEncoderFFOR::encode(std::span<const uint64_t> values) {
    AlignedBuffer buf;
    if (values.empty())
        return buf;
    encodeImpl(values, buf);
    return buf;
}

size_t IntegerEncoderFFOR::encodeInto(std::span<const uint64_t> values, AlignedBuffer& target) {
    if (values.empty())
        return 0;
    const size_t startPos = target.size();
    encodeImpl(values, target);
    return target.size() - startPos;
}

size_t IntegerEncoderFFOR::decodeSigned(Slice& encoded, unsigned int valueCount, size_t skip, size_t length,
                                        std::vector<int64_t>& values) {
    return decodeSignedRange(encoded, valueCount, skip, length, values);
}

size_t IntegerEncoderFFOR::decodeSigned(Slice& encoded, unsigned int valueCount, size_t skip, size_t length,
                                        std::vector<double>& values) {
    return decodeSignedRange(encoded, valueCount, skip, length, values);
}

std::pair<size_t, size_t> IntegerEncoderFFOR::decode(Slice& encoded, unsigned int timestampSize,
                                                     std::vector<uint64_t>& values, uint64_t minTime,
                                                     uint64_t maxTime) {
    // Fused decode: unpack one FFOR block at a time into a small stack buffer,
    // then immediately perform zigzag decode + delta reconstruction + time filtering.
    // Benefits:
    //   1. 8KB block buffer (1024 x 8B) stays hot in L1 cache
    //   2. No large intermediate deltaValues allocation
    //   3. Early exit when maxTime exceeded (skip remaining blocks)

    constexpr size_t BS = kBlockSize;   // 1024
    alignas(64) uint64_t blockBuf[BS];  // 8KB stack buffer - fits in L1 cache

    size_t nSkipped = 0, nAdded = 0;

    const size_t current_size = values.size();

    // =========================================================================
    // Fast path: no time filtering (minTime==0 && maxTime==UINT64_MAX).
    // This is the common case for full-block reads in benchmarks and many real
    // queries. Eliminates 2N branches (minTime/maxTime checks) from the hot loop.
    // =========================================================================
    if (minTime == 0 && maxTime == UINT64_MAX) {
        // The caller's count is only an upper bound. Limit it by the densest
        // possible payload (1024 points per 16-byte header), and reserve only
        // for full reads. Filtered reads grow when a point actually survives.
        constexpr size_t kMaxValuesPerByte = kBlockSize / 16;
        const size_t payloadMax = encoded.remaining() * kMaxValuesPerByte;
        const size_t wanted = std::min(static_cast<size_t>(timestampSize), payloadMax);
        if (wanted > values.max_size() - current_size)
            throw std::length_error("FFOR decoded timestamps exceed vector max_size");
        const size_t required = current_size + wanted;
        if (values.capacity() < required) {
            // Multiple TSM blocks append to the same vector. Fixed slack per
            // block reallocates repeatedly; geometric growth amortizes copies.
            const size_t capacity = values.capacity();
            const size_t grown = capacity + std::min(capacity / 2, values.max_size() - capacity);
            values.reserve(std::max(required, grown));
        }
        uint64_t last_decoded = 0;
        uint64_t delta = 0;
        size_t global_idx = 0;
        size_t total_decoded = 0;

        while (total_decoded < timestampSize && encoded.remaining() >= 16) {
            const auto block = decodeBlockInto(encoded, blockBuf);
            const size_t block_count = block.count;

            // The stream decodes in whole FFOR groups, so the final group may
            // contain more entries than requested (callers may request fewer
            // values than were encoded, e.g. after a time-cut). Clamp emission
            // so the output never exceeds timestampSize.
            const size_t emit_count = std::min(block_count, timestampSize - total_decoded);
            total_decoded += block_count;
            if (block.zeroDelta) {
                // At stream start, zero raw timestamp / first delta also form
                // a constant run. A one-value first block keeps global_idx=1.
                if (global_idx < 2 && emit_count) {
                    if (global_idx == 0)
                        last_decoded = 0;
                    delta = 0;
                }
                appendProgression(values, last_decoded + delta, delta, emit_count);
                last_decoded += delta * emit_count;
                global_idx = std::min(size_t{2}, global_idx + emit_count);
                continue;
            }

            size_t local_i = 0;

            // Handle value[0]: raw timestamp (already in place in blockBuf)
            if (global_idx == 0 && local_i < emit_count) {
                last_decoded = blockBuf[0];
                local_i = 1;
                global_idx = 1;
            }

            // Handle value[1]: zigzag(delta)
            if (global_idx == 1 && local_i < emit_count) {
                delta = ZigZag::zigzagDecode(blockBuf[local_i]);
                last_decoded += delta;
                blockBuf[local_i] = last_decoded;
                local_i++;
                global_idx = 2;
            }

            // Reconstruct in place in the L1-resident stack buffer: delta/
            // last_decoded stay in registers and there is no per-point vector
            // push_back (capacity check + end-pointer round-trip through memory).
            for (; local_i < emit_count; ++local_i) {
                delta += ZigZag::zigzagDecode(blockBuf[local_i]);
                last_decoded += delta;
                blockBuf[local_i] = last_decoded;
            }

            // Single bulk append per group (memcpy) instead of per-point push_back.
            values.insert(values.end(), blockBuf, blockBuf + emit_count);
        }

        nAdded = values.size() - current_size;
        return {0, nAdded};
    }

    // =========================================================================
    // Filtered path: time-range checks on every value (minTime/maxTime active).
    // =========================================================================

    // Delta reconstruction state carried across blocks.
    // global_idx tracks our position in the logical sequence (0 = first value ever).
    uint64_t last_decoded = 0;
    uint64_t delta = 0;
    size_t global_idx = 0;
    size_t total_decoded = 0;

    while (total_decoded < timestampSize && encoded.remaining() >= 16) {
        // Unpack one block into the stack-local buffer (L1-hot)
        const auto block = decodeBlockInto(encoded, blockBuf);
        const size_t block_count = block.count;

        // Clamp emission to the requested count, exactly as the unfiltered fast
        // path above does.  The stream decodes in whole FFOR groups, so the final
        // group can hold more entries than the caller asked for -- and this is the
        // path where that is MOST likely, since a time-cut is precisely what makes
        // a caller request fewer values than were encoded.
        //
        // Without this clamp the tail of the last group was reconstructed and
        // emitted as real points.  Delta-of-delta reconstruction over that padding
        // continues the arithmetic progression, so the phantom timestamps look
        // entirely plausible and pass the time filter.  Worse, the inflated count
        // is returned to the caller, which then asks the VALUE decoder for more
        // values than the block contains -- desyncing the timestamp/value pair,
        // whose consumers index values[i] by a timestamp index.  That is the same
        // out-of-bounds corruption class as the string-decoder bug, reached by a
        // different route.
        const size_t emit_count = std::min(static_cast<size_t>(block_count), timestampSize - total_decoded);
        total_decoded += block_count;
        if (block.zeroDelta) {
            if (global_idx < 2 && emit_count) {
                if (global_idx == 0)
                    last_decoded = 0;
                delta = 0;
            }
            global_idx = std::min(size_t{2}, global_idx + emit_count);
            if (appendFilteredProgression(values, last_decoded, delta, emit_count, minTime, maxTime, nSkipped, nAdded,
                                          encoded, total_decoded < timestampSize ? timestampSize - total_decoded : 0))
                return {nSkipped, nAdded};
            continue;
        }

        // Determine where to start consuming values within this block.
        // The first two values of the ENTIRE sequence need special handling:
        //   global_idx 0: raw timestamp
        //   global_idx 1: zigzag(delta)
        //   global_idx 2+: zigzag(delta-of-delta)
        size_t local_i = 0;
        size_t buffered = 0;
        auto appendBuffered = [&](bool canContinue) {
            if (buffered == 0)
                return;
            if (buffered > values.capacity() - values.size())
                reserveFilteredAppend(values, buffered, last_decoded, delta, encoded,
                                      canContinue && total_decoded < timestampSize ? timestampSize - total_decoded : 0,
                                      minTime, maxTime);
            values.insert(values.end(), blockBuf, blockBuf + buffered);
            nAdded += buffered;
        };

        // Handle value[0] of the entire sequence (raw timestamp)
        if (global_idx == 0 && local_i < emit_count) {
            last_decoded = blockBuf[0];
            if (last_decoded < minTime) {
                nSkipped++;
            } else if (last_decoded <= maxTime) {
                blockBuf[buffered++] = last_decoded;
            } else {
                appendBuffered(false);
                return {nSkipped, nAdded};
            }
            local_i = 1;
            global_idx = 1;
        }

        // Handle value[1] of the entire sequence (zigzag(delta))
        if (global_idx == 1 && local_i < emit_count) {
            delta = ZigZag::zigzagDecode(blockBuf[local_i]);
            last_decoded += delta;
            if (last_decoded < minTime) {
                nSkipped++;
            } else if (last_decoded <= maxTime) {
                blockBuf[buffered++] = last_decoded;
            } else {
                appendBuffered(false);
                return {nSkipped, nAdded};
            }
            local_i++;
            global_idx = 2;
        }

        // Main reconstruction loop (unrolled by 4) for zigzag(delta-of-delta) values.
        // blockBuf is L1-hot since we just wrote it via decodeBlockInto().
        for (; local_i + 3 < emit_count; local_i += 4) {
            int64_t dd0 = ZigZag::zigzagDecode(blockBuf[local_i]);
            int64_t dd1 = ZigZag::zigzagDecode(blockBuf[local_i + 1]);
            int64_t dd2 = ZigZag::zigzagDecode(blockBuf[local_i + 2]);
            int64_t dd3 = ZigZag::zigzagDecode(blockBuf[local_i + 3]);

            delta += dd0;
            last_decoded += delta;
            if (last_decoded < minTime) {
                nSkipped++;
            } else if (last_decoded > maxTime) {
                appendBuffered(false);
                return {nSkipped, nAdded};
            } else {
                blockBuf[buffered++] = last_decoded;
            }

            delta += dd1;
            last_decoded += delta;
            if (last_decoded < minTime) {
                nSkipped++;
            } else if (last_decoded > maxTime) {
                appendBuffered(false);
                return {nSkipped, nAdded};
            } else {
                blockBuf[buffered++] = last_decoded;
            }

            delta += dd2;
            last_decoded += delta;
            if (last_decoded < minTime) {
                nSkipped++;
            } else if (last_decoded > maxTime) {
                appendBuffered(false);
                return {nSkipped, nAdded};
            } else {
                blockBuf[buffered++] = last_decoded;
            }

            delta += dd3;
            last_decoded += delta;
            if (last_decoded < minTime) {
                nSkipped++;
            } else if (last_decoded > maxTime) {
                appendBuffered(false);
                return {nSkipped, nAdded};
            } else {
                blockBuf[buffered++] = last_decoded;
            }
        }

        // Scalar tail for remaining values in this block
        for (; local_i < emit_count; ++local_i) {
            int64_t dd = ZigZag::zigzagDecode(blockBuf[local_i]);
            delta += dd;
            last_decoded += delta;

            if (last_decoded < minTime) {
                nSkipped++;
                continue;
            }
            if (last_decoded > maxTime) {
                appendBuffered(false);
                return {nSkipped, nAdded};
            }
            blockBuf[buffered++] = last_decoded;
        }
        appendBuffered(true);
    }

    return {nSkipped, nAdded};
}

#endif  // HWY_ONCE
