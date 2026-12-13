#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace timestar::alp {

// Frame-of-Reference + bit-packing for int64 values.
// Packs (value - base) into fixed bit-width words.
// GCC 14 -O3 -march=native auto-vectorizes these loops effectively.
//
// For power-of-2 bit-widths (1, 2, 4, 8, 16, 32), values pack perfectly
// into uint64 words with no word-spanning, enabling branchless tight loops
// that the compiler can auto-vectorize.

// Calculate number of uint64_t words needed to store `count` values at `bw` bits each
inline size_t ffor_packed_words(size_t count, uint8_t bw) {
    if (bw == 0)
        return 0;
    return (static_cast<uint64_t>(count) * bw + 63) / 64;
}

// ---------------------------------------------------------------------------
// Specialized pack/unpack for power-of-2 bit-widths where values never span
// word boundaries (64 is divisible by 1, 2, 4, 8, 16, 32).
// These are branchless inner loops that the compiler can auto-vectorize.
// ---------------------------------------------------------------------------

namespace detail {

// Packed words may begin at any byte offset in a WAL or TSM payload.
// Fixed-size memcpy permits native loads without an alignment requirement.
inline uint64_t load_packed_word(const void* input, size_t index) {
    uint64_t word;
    std::memcpy(&word, static_cast<const uint8_t*>(input) + index * sizeof(word), sizeof(word));
    return word;
}

// Pack values into words for a known power-of-2 bit-width.
// Template parameter BW must be one of {1, 2, 4, 8, 16, 32}.
// Values per word = 64 / BW.
template <unsigned BW>
inline void pack_pow2_u64(const uint64_t* values, size_t count, uint64_t base, void* out) {
    auto* bytes = static_cast<uint8_t*>(out);
    constexpr unsigned VPW = 64 / BW;  // values per word
    constexpr uint64_t mask = (1ULL << BW) - 1;
    const size_t n_words = ffor_packed_words(count, BW);

    size_t i = 0;
    for (size_t w = 0; w < n_words && i < count; ++w) {
        uint64_t word = 0;
        for (unsigned j = 0; j < VPW && i < count; ++j, ++i) {
            word |= ((values[i] - base) & mask) << (j * BW);
        }
        std::memcpy(bytes + w * sizeof(word), &word, sizeof(word));
    }
}

template <unsigned BW>
inline void pack_pow2_i64(const int64_t* values, size_t count, int64_t base, void* out) {
    auto* bytes = static_cast<uint8_t*>(out);
    constexpr unsigned VPW = 64 / BW;
    constexpr uint64_t mask = (1ULL << BW) - 1;
    const size_t n_words = ffor_packed_words(count, BW);

    size_t i = 0;
    for (size_t w = 0; w < n_words && i < count; ++w) {
        uint64_t word = 0;
        for (unsigned j = 0; j < VPW && i < count; ++j, ++i) {
            word |= (static_cast<uint64_t>(values[i] - base) & mask) << (j * BW);
        }
        std::memcpy(bytes + w * sizeof(word), &word, sizeof(word));
    }
}

// Unpack values from words for a known power-of-2 bit-width.
template <unsigned BW>
inline void unpack_pow2_u64(const void* in, size_t count, uint64_t base, uint64_t* out) {
    constexpr unsigned VPW = 64 / BW;
    constexpr uint64_t mask = (1ULL << BW) - 1;
    const size_t n_words = ffor_packed_words(count, BW);

    size_t i = 0;
    for (size_t w = 0; w < n_words && i < count; ++w) {
        uint64_t word = load_packed_word(in, w);
        for (unsigned j = 0; j < VPW && i < count; ++j, ++i) {
            out[i] = base + ((word >> (j * BW)) & mask);
        }
    }
}

template <unsigned BW>
inline void unpack_pow2_i64(const uint64_t* in, size_t count, int64_t base, int64_t* out) {
    constexpr unsigned VPW = 64 / BW;
    constexpr uint64_t mask = (1ULL << BW) - 1;
    const size_t n_words = ffor_packed_words(count, BW);

    size_t i = 0;
    for (size_t w = 0; w < n_words && i < count; ++w) {
        uint64_t word = in[w];
        for (unsigned j = 0; j < VPW && i < count; ++j, ++i) {
            out[i] = base + static_cast<int64_t>((word >> (j * BW)) & mask);
        }
    }
}

}  // namespace detail

// Pack `count` int64 values into bit-packed uint64 words.
// Each value is stored as (values[i] - base) using `bw` bits.
// Caller must ensure (values[i] - base) fits in `bw` bits.
// `out` must have space for ffor_packed_words(count, bw) words.
inline void ffor_pack(const int64_t* values, size_t count, int64_t base, uint8_t bw, void* out) {
    auto* const bytes = static_cast<uint8_t*>(out);
    if (bw == 0 || count == 0)
        return;

    if (bw >= 64) {
        for (size_t i = 0; i < count; ++i) {
            const uint64_t word = static_cast<uint64_t>(values[i] - base);
            std::memcpy(bytes + i * sizeof(word), &word, sizeof(word));
        }
        return;
    }

    // Specialized branchless loops for power-of-2 bit-widths.
    // These write complete words, so no pre-zeroing needed.
    switch (bw) {
        case 1:
            detail::pack_pow2_i64<1>(values, count, base, out);
            return;
        case 2:
            detail::pack_pow2_i64<2>(values, count, base, out);
            return;
        case 4:
            detail::pack_pow2_i64<4>(values, count, base, out);
            return;
        case 8:
            detail::pack_pow2_i64<8>(values, count, base, out);
            return;
        case 16:
            detail::pack_pow2_i64<16>(values, count, base, out);
            return;
        case 32:
            detail::pack_pow2_i64<32>(values, count, base, out);
            return;
        default:
            break;
    }

    // Generic fallback for non-power-of-2 bit-widths.
    // Branchless byte-advancing streaming accumulator for bw <= 56:
    // acc_bits stays in [0, 7], so acc_bits + bw <= 63 < 64 and every value fits
    // in `acc` without shifting across a word boundary. Each step writes an
    // unaligned 8-byte little-endian store and advances `dst` by (acc_bits >> 3)
    // completed bytes; the last 1-2 words finish in the exact word accumulator
    // so zero-padding and bounds are 100% bit-identical to the reference loop.
    const uint64_t mask = (1ULL << bw) - 1;
    const size_t n_words = ffor_packed_words(count, bw);
    const size_t n_bytes = n_words * sizeof(uint64_t);
    uint8_t* dst = bytes;
    uint64_t acc = 0;
    unsigned acc_bits = 0;
    size_t i = 0;

    if (bw <= 56 && n_bytes >= 8) {
        uint8_t* const safe_end = bytes + n_bytes - 8;
        for (; i < count && dst <= safe_end; ++i) {
            const uint64_t delta = static_cast<uint64_t>(values[i] - base) & mask;
            acc |= delta << acc_bits;
            acc_bits += bw;
            std::memcpy(dst, &acc, sizeof(acc));
            const unsigned adv = acc_bits >> 3;
            dst += adv;
            acc >>= (adv << 3);
            acc_bits &= 7;
        }
    }

    const size_t byte_pos = static_cast<size_t>(dst - bytes);
    size_t w = byte_pos >> 3;
    const unsigned rem_bytes = static_cast<unsigned>(byte_pos & 7);
    uint64_t word_acc = 0;
    if (rem_bytes > 0) {
        std::memcpy(&word_acc, bytes + w * sizeof(word_acc), rem_bytes);
    }
    word_acc |= acc << (rem_bytes * 8);
    unsigned word_bits = rem_bytes * 8 + acc_bits;

    for (; i < count; ++i) {
        const uint64_t delta = static_cast<uint64_t>(values[i] - base) & mask;
        word_acc |= delta << word_bits;
        if (word_bits + bw >= 64) {
            std::memcpy(bytes + w++ * sizeof(word_acc), &word_acc, sizeof(word_acc));
            // bits of `delta` already emitted; word_bits > 0 here (bw < 64),
            // so the shift amount is in [1, 63] — no UB.
            const unsigned consumed = 64 - word_bits;
            word_acc = (consumed < bw) ? (delta >> consumed) : 0;
            word_bits = word_bits + bw - 64;
        } else {
            word_bits += bw;
        }
    }
    if (word_bits > 0) {
        std::memcpy(bytes + w * sizeof(word_acc), &word_acc, sizeof(word_acc));
    }
}

// Unsigned variant for ALP_RD right-parts and timestamp WAL payloads.
// Output may start at any byte offset. Fixed-size memcpy stores retain the
// native word layout without imposing uint64_t alignment on byte buffers.
inline void ffor_pack_u64(const uint64_t* values, size_t count, uint64_t base, uint8_t bw, void* out) {
    auto* bytes = static_cast<uint8_t*>(out);
    if (bw == 0 || count == 0)
        return;

    if (bw >= 64) {
        for (size_t i = 0; i < count; ++i) {
            const uint64_t word = values[i] - base;
            std::memcpy(bytes + i * sizeof(word), &word, sizeof(word));
        }
        return;
    }

    // Specialized branchless loops for power-of-2 bit-widths.
    // These write complete words, so no pre-zeroing needed.
    switch (bw) {
        case 1:
            detail::pack_pow2_u64<1>(values, count, base, out);
            return;
        case 2:
            detail::pack_pow2_u64<2>(values, count, base, out);
            return;
        case 4:
            detail::pack_pow2_u64<4>(values, count, base, out);
            return;
        case 8:
            detail::pack_pow2_u64<8>(values, count, base, out);
            return;
        case 16:
            detail::pack_pow2_u64<16>(values, count, base, out);
            return;
        case 32:
            detail::pack_pow2_u64<32>(values, count, base, out);
            return;
        default:
            break;
    }

    // Generic fallback for non-power-of-2 bit-widths (see ffor_pack).
    const uint64_t mask = (1ULL << bw) - 1;
    const size_t n_words = ffor_packed_words(count, bw);
    const size_t n_bytes = n_words * sizeof(uint64_t);
    uint8_t* dst = bytes;
    uint64_t acc = 0;
    unsigned acc_bits = 0;
    size_t i = 0;

    if (bw <= 56 && n_bytes >= 8) {
        uint8_t* const safe_end = bytes + n_bytes - 8;
        for (; i < count && dst <= safe_end; ++i) {
            const uint64_t delta = (values[i] - base) & mask;
            acc |= delta << acc_bits;
            acc_bits += bw;
            std::memcpy(dst, &acc, sizeof(acc));
            const unsigned adv = acc_bits >> 3;
            dst += adv;
            acc >>= (adv << 3);
            acc_bits &= 7;
        }
    }

    const size_t byte_pos = static_cast<size_t>(dst - bytes);
    size_t w = byte_pos >> 3;
    const unsigned rem_bytes = static_cast<unsigned>(byte_pos & 7);
    uint64_t word_acc = 0;
    if (rem_bytes > 0) {
        std::memcpy(&word_acc, bytes + w * sizeof(word_acc), rem_bytes);
    }
    word_acc |= acc << (rem_bytes * 8);
    unsigned word_bits = rem_bytes * 8 + acc_bits;

    for (; i < count; ++i) {
        const uint64_t delta = (values[i] - base) & mask;
        word_acc |= delta << word_bits;
        if (word_bits + bw >= 64) {
            std::memcpy(bytes + w++ * sizeof(word_acc), &word_acc, sizeof(word_acc));
            const unsigned consumed = 64 - word_bits;  // in [1, 63]: bw < 64 forces word_bits > 0 here
            word_acc = (consumed < bw) ? (delta >> consumed) : 0;
            word_bits = word_bits + bw - 64;
        } else {
            word_bits += bw;
        }
    }
    if (word_bits > 0) {
        std::memcpy(bytes + w * sizeof(word_acc), &word_acc, sizeof(word_acc));
    }
}

// Pack small unsigned values (dictionary indices, bw <= 8) straight from a
// uint8_t array — avoids the caller widening to int64 first. No FOR base.
// Same bit layout as ffor_pack(values_as_i64, count, 0, bw, out).
inline void ffor_pack_u8(const uint8_t* values, size_t count, uint8_t bw, void* out) {
    auto* const bytes = static_cast<uint8_t*>(out);
    if (bw == 0 || count == 0)
        return;

    const size_t n_words = ffor_packed_words(count, bw);
    if (bw == 8) {
        const uint64_t zero = 0;
        std::memcpy(bytes + (n_words - 1) * sizeof(zero), &zero, sizeof(zero));
        std::memcpy(bytes, values, count);
        return;
    }

    const uint64_t mask = (1ULL << bw) - 1;
    const size_t n_bytes = n_words * sizeof(uint64_t);
    uint8_t* dst = bytes;
    uint64_t acc = 0;
    unsigned acc_bits = 0;
    size_t i = 0;

    if (bw <= 56 && n_bytes >= 8) {
        uint8_t* const safe_end = bytes + n_bytes - 8;
        for (; i < count && dst <= safe_end; ++i) {
            const uint64_t delta = static_cast<uint64_t>(values[i]) & mask;
            acc |= delta << acc_bits;
            acc_bits += bw;
            std::memcpy(dst, &acc, sizeof(acc));
            const unsigned adv = acc_bits >> 3;
            dst += adv;
            acc >>= (adv << 3);
            acc_bits &= 7;
        }
    }

    const size_t byte_pos = static_cast<size_t>(dst - bytes);
    size_t w = byte_pos >> 3;
    const unsigned rem_bytes = static_cast<unsigned>(byte_pos & 7);
    uint64_t word_acc = 0;
    if (rem_bytes > 0) {
        std::memcpy(&word_acc, bytes + w * sizeof(word_acc), rem_bytes);
    }
    word_acc |= acc << (rem_bytes * 8);
    unsigned word_bits = rem_bytes * 8 + acc_bits;

    for (; i < count; ++i) {
        const uint64_t delta = static_cast<uint64_t>(values[i]) & mask;
        word_acc |= delta << word_bits;
        if (word_bits + bw >= 64) {
            std::memcpy(bytes + w++ * sizeof(word_acc), &word_acc, sizeof(word_acc));
            const unsigned consumed = 64 - word_bits;  // in [1, 63]: bw <= 8 forces word_bits > 0 here
            word_acc = (consumed < bw) ? (delta >> consumed) : 0;
            word_bits = word_bits + bw - 64;
        } else {
            word_bits += bw;
        }
    }
    if (word_bits > 0) {
        std::memcpy(bytes + w * sizeof(word_acc), &word_acc, sizeof(word_acc));
    }
}

// Unpack `count` int64 values from bit-packed uint64 words.
// Reconstructs values[i] = unpacked_delta + base.
inline void ffor_unpack(const uint64_t* in, size_t count, int64_t base, uint8_t bw, int64_t* out) {
    if (count == 0)
        return;

    if (bw == 0) {
        for (size_t i = 0; i < count; ++i) {
            out[i] = base;
        }
        return;
    }

    if (bw >= 64) {
        for (size_t i = 0; i < count; ++i) {
            out[i] = base + static_cast<int64_t>(in[i]);
        }
        return;
    }

    // Specialized branchless loops for power-of-2 bit-widths.
    switch (bw) {
        case 1:
            detail::unpack_pow2_i64<1>(in, count, base, out);
            return;
        case 2:
            detail::unpack_pow2_i64<2>(in, count, base, out);
            return;
        case 4:
            detail::unpack_pow2_i64<4>(in, count, base, out);
            return;
        case 8:
            detail::unpack_pow2_i64<8>(in, count, base, out);
            return;
        case 16:
            detail::unpack_pow2_i64<16>(in, count, base, out);
            return;
        case 32:
            detail::unpack_pow2_i64<32>(in, count, base, out);
            return;
        default:
            break;
    }

    // Generic fallback for non-power-of-2 bit-widths.
    // Branchless unaligned 64-bit load for bw <= 57: any bw-bit field starting
    // at bit offset bit_pos lies within [bit_pos>>3, (bit_pos>>3)+8) because
    // (bit_pos & 7) + bw <= 7 + 57 = 64. Eliminates the unpredictable
    // word-boundary branch (~90% of real timestamp/integer/ALP blocks).
    const uint64_t mask = (1ULL << bw) - 1;
    const size_t n_words = ffor_packed_words(count, bw);
    const size_t n_bytes = n_words * sizeof(uint64_t);
    const auto* bytes = reinterpret_cast<const uint8_t*>(in);
    size_t i = 0;
    size_t bit_pos = 0;

    if (bw <= 57 && n_bytes >= 8) {
        // Compute safe count where (bit_pos >> 3) + 8 <= n_bytes.
        // ((count_safe - 1) * bw) >> 3 <= n_bytes - 8
        const size_t max_safe_bit = (n_bytes - 8) * 8 + 7;
        const size_t safe_count = std::min(count, max_safe_bit / bw + 1);

        // 4x unrolled branchless loop: independent load/shift/mask/add chains.
        const size_t bw2 = static_cast<size_t>(bw) * 2;
        const size_t bw3 = static_cast<size_t>(bw) * 3;
        const size_t bw4 = static_cast<size_t>(bw) * 4;
        for (; i + 4 <= safe_count; i += 4, bit_pos += bw4) {
            uint64_t w0, w1, w2, w3;
            const size_t bp0 = bit_pos;
            const size_t bp1 = bit_pos + bw;
            const size_t bp2 = bit_pos + bw2;
            const size_t bp3 = bit_pos + bw3;
            std::memcpy(&w0, bytes + (bp0 >> 3), 8);
            std::memcpy(&w1, bytes + (bp1 >> 3), 8);
            std::memcpy(&w2, bytes + (bp2 >> 3), 8);
            std::memcpy(&w3, bytes + (bp3 >> 3), 8);
            out[i] = base + static_cast<int64_t>((w0 >> (bp0 & 7)) & mask);
            out[i + 1] = base + static_cast<int64_t>((w1 >> (bp1 & 7)) & mask);
            out[i + 2] = base + static_cast<int64_t>((w2 >> (bp2 & 7)) & mask);
            out[i + 3] = base + static_cast<int64_t>((w3 >> (bp3 & 7)) & mask);
        }
        for (; i < safe_count; ++i, bit_pos += bw) {
            uint64_t w;
            std::memcpy(&w, bytes + (bit_pos >> 3), 8);
            out[i] = base + static_cast<int64_t>((w >> (bit_pos & 7)) & mask);
        }
    } else if (bw > 57 && n_words >= 2) {
        // For bw in [58, 63], combine two adjacent words branchlessly (compiles to SHRD).
        for (; i < count; ++i, bit_pos += bw) {
            const size_t word_idx = bit_pos >> 6;
            if (word_idx + 1 >= n_words)
                break;
            const unsigned bit_idx = bit_pos & 63;
            const uint64_t lo = in[word_idx] >> bit_idx;
            const uint64_t hi = bit_idx ? (in[word_idx + 1] << (64 - bit_idx)) : 0ULL;
            const uint64_t delta = (lo | hi) & mask;
            out[i] = base + static_cast<int64_t>(delta);
        }
    }

    // Safe tail (at most the final 1..8 elements touching the last word).
    for (; i < count; ++i, bit_pos += bw) {
        const size_t word_idx = bit_pos >> 6;
        const unsigned bit_idx = bit_pos & 63;

        uint64_t delta = (in[word_idx] >> bit_idx) & mask;
        if (bit_idx + bw > 64) {
            const unsigned overflow_bits = bit_idx + bw - 64;
            delta |= (in[word_idx + 1] & ((1ULL << overflow_bits) - 1)) << (64 - bit_idx);
        }
        out[i] = base + static_cast<int64_t>(delta);
    }
}

// Unsigned unpack variant for ALP_RD right-parts and byte-aligned timestamps.
inline void ffor_unpack_u64(const void* in, size_t count, uint64_t base, uint8_t bw, uint64_t* out) {
    if (count == 0)
        return;

    if (bw == 0) {
        for (size_t i = 0; i < count; ++i) {
            out[i] = base;
        }
        return;
    }

    if (bw >= 64) {
        for (size_t i = 0; i < count; ++i) {
            out[i] = base + detail::load_packed_word(in, i);
        }
        return;
    }

    // Specialized branchless loops for power-of-2 bit-widths.
    switch (bw) {
        case 1:
            detail::unpack_pow2_u64<1>(in, count, base, out);
            return;
        case 2:
            detail::unpack_pow2_u64<2>(in, count, base, out);
            return;
        case 4:
            detail::unpack_pow2_u64<4>(in, count, base, out);
            return;
        case 8:
            detail::unpack_pow2_u64<8>(in, count, base, out);
            return;
        case 16:
            detail::unpack_pow2_u64<16>(in, count, base, out);
            return;
        case 32:
            detail::unpack_pow2_u64<32>(in, count, base, out);
            return;
        default:
            break;
    }

    // Generic fallback for non-power-of-2 bit-widths (same branchless fast path).
    const uint64_t mask = (1ULL << bw) - 1;
    const size_t n_words = ffor_packed_words(count, bw);
    const size_t n_bytes = n_words * sizeof(uint64_t);
    const auto* bytes = static_cast<const uint8_t*>(in);
    size_t i = 0;
    size_t bit_pos = 0;

    if (bw <= 57 && n_bytes >= 8) {
        const size_t max_safe_bit = (n_bytes - 8) * 8 + 7;
        const size_t safe_count = std::min(count, max_safe_bit / bw + 1);

        const size_t bw2 = static_cast<size_t>(bw) * 2;
        const size_t bw3 = static_cast<size_t>(bw) * 3;
        const size_t bw4 = static_cast<size_t>(bw) * 4;
        for (; i + 4 <= safe_count; i += 4, bit_pos += bw4) {
            uint64_t w0, w1, w2, w3;
            const size_t bp0 = bit_pos;
            const size_t bp1 = bit_pos + bw;
            const size_t bp2 = bit_pos + bw2;
            const size_t bp3 = bit_pos + bw3;
            std::memcpy(&w0, bytes + (bp0 >> 3), 8);
            std::memcpy(&w1, bytes + (bp1 >> 3), 8);
            std::memcpy(&w2, bytes + (bp2 >> 3), 8);
            std::memcpy(&w3, bytes + (bp3 >> 3), 8);
            out[i] = base + ((w0 >> (bp0 & 7)) & mask);
            out[i + 1] = base + ((w1 >> (bp1 & 7)) & mask);
            out[i + 2] = base + ((w2 >> (bp2 & 7)) & mask);
            out[i + 3] = base + ((w3 >> (bp3 & 7)) & mask);
        }
        for (; i < safe_count; ++i, bit_pos += bw) {
            uint64_t w;
            std::memcpy(&w, bytes + (bit_pos >> 3), 8);
            out[i] = base + ((w >> (bit_pos & 7)) & mask);
        }
    } else if (bw > 57 && n_words >= 2) {
        for (; i < count; ++i, bit_pos += bw) {
            const size_t word_idx = bit_pos >> 6;
            if (word_idx + 1 >= n_words)
                break;
            const unsigned bit_idx = bit_pos & 63;
            const uint64_t lo = detail::load_packed_word(in, word_idx) >> bit_idx;
            const uint64_t hi = bit_idx ? (detail::load_packed_word(in, word_idx + 1) << (64 - bit_idx)) : 0ULL;
            const uint64_t delta = (lo | hi) & mask;
            out[i] = base + delta;
        }
    }

    for (; i < count; ++i, bit_pos += bw) {
        const size_t word_idx = bit_pos >> 6;
        const unsigned bit_idx = bit_pos & 63;

        uint64_t delta = (detail::load_packed_word(in, word_idx) >> bit_idx) & mask;
        if (bit_idx + bw > 64) {
            const unsigned overflow_bits = bit_idx + bw - 64;
            delta |= (detail::load_packed_word(in, word_idx + 1) & ((1ULL << overflow_bits) - 1)) << (64 - bit_idx);
        }
        out[i] = base + delta;
    }
}

}  // namespace timestar::alp
