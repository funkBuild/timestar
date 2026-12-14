#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <numeric>
#include <type_traits>
#include <utility>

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

// Compile-time word-group packer for any bit-width BW in [1, 63].
// V = 64 / gcd(64, BW) values pack into W = BW / gcd(64, BW) complete 64-bit
// words with compile-time constant shifts, zero branches, zero overlapping
// stores, and short independent chains per output word.
template <unsigned BW, typename T, size_t... K>
[[gnu::always_inline]] inline void pack_group_impl(const T* values, uint64_t base, uint8_t* dst,
                                                   std::index_sequence<K...>) noexcept {
    constexpr uint64_t mask = (1ULL << BW) - 1;
    uint64_t acc = 0;
    auto step = [&](auto idx_c) {
        constexpr size_t k = idx_c.value;
        constexpr unsigned bit_off = static_cast<unsigned>((k * BW) & 63u);
        constexpr size_t word_idx = (k * BW) >> 6;
        const uint64_t d = (static_cast<uint64_t>(values[k]) - base) & mask;
        if constexpr (bit_off == 0) {
            acc = d;
        } else {
            acc |= (d << bit_off);
        }
        if constexpr (bit_off + BW >= 64) {
            std::memcpy(dst + word_idx * sizeof(uint64_t), &acc, sizeof(uint64_t));
            if constexpr (bit_off + BW > 64) {
                acc = d >> (64 - bit_off);
            } else {
                acc = 0;
            }
        }
    };
    (step(std::integral_constant<size_t, K>{}), ...);
}

template <unsigned BW, typename T>
inline void pack_fixed_bw(const T* values, size_t count, uint64_t base, void* out) noexcept {
    static_assert(BW >= 1 && BW <= 63);
    constexpr unsigned g = std::gcd(64u, BW);
    constexpr size_t V = 64u / g;
    constexpr size_t W = BW / g;
    constexpr uint64_t mask = (1ULL << BW) - 1;
    auto* bytes = static_cast<uint8_t*>(out);

    size_t i = 0;
    size_t w = 0;
    for (; i + V <= count; i += V, w += W) {
        pack_group_impl<BW>(values + i, base, bytes + w * sizeof(uint64_t), std::make_index_sequence<V>{});
    }
    if (i < count) {
        uint64_t word_acc = 0;
        unsigned word_bits = 0;
        for (; i < count; ++i) {
            const uint64_t d = (static_cast<uint64_t>(values[i]) - base) & mask;
            word_acc |= d << word_bits;
            if (word_bits + BW >= 64) {
                std::memcpy(bytes + w++ * sizeof(uint64_t), &word_acc, sizeof(uint64_t));
                const unsigned consumed = 64 - word_bits;
                word_acc = (consumed < BW) ? (d >> consumed) : 0;
                word_bits = word_bits + BW - 64;
            } else {
                word_bits += BW;
            }
        }
        if (word_bits > 0) {
            std::memcpy(bytes + w * sizeof(uint64_t), &word_acc, sizeof(uint64_t));
        }
    }
}

template <typename T>
inline void pack_dispatch_1_63(const T* values, size_t count, uint64_t base, uint8_t bw, void* out) noexcept {
    switch (bw) {
#define TIMESTAR_PACK_CASE(N)                       \
    case N:                                         \
        pack_fixed_bw<N>(values, count, base, out); \
        return
        TIMESTAR_PACK_CASE(1);
        TIMESTAR_PACK_CASE(2);
        TIMESTAR_PACK_CASE(3);
        TIMESTAR_PACK_CASE(4);
        TIMESTAR_PACK_CASE(5);
        TIMESTAR_PACK_CASE(6);
        TIMESTAR_PACK_CASE(7);
        TIMESTAR_PACK_CASE(8);
        TIMESTAR_PACK_CASE(9);
        TIMESTAR_PACK_CASE(10);
        TIMESTAR_PACK_CASE(11);
        TIMESTAR_PACK_CASE(12);
        TIMESTAR_PACK_CASE(13);
        TIMESTAR_PACK_CASE(14);
        TIMESTAR_PACK_CASE(15);
        TIMESTAR_PACK_CASE(16);
        TIMESTAR_PACK_CASE(17);
        TIMESTAR_PACK_CASE(18);
        TIMESTAR_PACK_CASE(19);
        TIMESTAR_PACK_CASE(20);
        TIMESTAR_PACK_CASE(21);
        TIMESTAR_PACK_CASE(22);
        TIMESTAR_PACK_CASE(23);
        TIMESTAR_PACK_CASE(24);
        TIMESTAR_PACK_CASE(25);
        TIMESTAR_PACK_CASE(26);
        TIMESTAR_PACK_CASE(27);
        TIMESTAR_PACK_CASE(28);
        TIMESTAR_PACK_CASE(29);
        TIMESTAR_PACK_CASE(30);
        TIMESTAR_PACK_CASE(31);
        TIMESTAR_PACK_CASE(32);
        TIMESTAR_PACK_CASE(33);
        TIMESTAR_PACK_CASE(34);
        TIMESTAR_PACK_CASE(35);
        TIMESTAR_PACK_CASE(36);
        TIMESTAR_PACK_CASE(37);
        TIMESTAR_PACK_CASE(38);
        TIMESTAR_PACK_CASE(39);
        TIMESTAR_PACK_CASE(40);
        TIMESTAR_PACK_CASE(41);
        TIMESTAR_PACK_CASE(42);
        TIMESTAR_PACK_CASE(43);
        TIMESTAR_PACK_CASE(44);
        TIMESTAR_PACK_CASE(45);
        TIMESTAR_PACK_CASE(46);
        TIMESTAR_PACK_CASE(47);
        TIMESTAR_PACK_CASE(48);
        TIMESTAR_PACK_CASE(49);
        TIMESTAR_PACK_CASE(50);
        TIMESTAR_PACK_CASE(51);
        TIMESTAR_PACK_CASE(52);
        TIMESTAR_PACK_CASE(53);
        TIMESTAR_PACK_CASE(54);
        TIMESTAR_PACK_CASE(55);
        TIMESTAR_PACK_CASE(56);
        TIMESTAR_PACK_CASE(57);
        TIMESTAR_PACK_CASE(58);
        TIMESTAR_PACK_CASE(59);
        TIMESTAR_PACK_CASE(60);
        TIMESTAR_PACK_CASE(61);
        TIMESTAR_PACK_CASE(62);
        TIMESTAR_PACK_CASE(63);
#undef TIMESTAR_PACK_CASE
        default:
            return;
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

    detail::pack_dispatch_1_63(values, count, base, bw, out);
}

inline void ffor_pack(const int64_t* values, size_t count, int64_t base, uint8_t bw, void* out) {
    // [basic.lval]/11.3 permits reading int64_t elements via the corresponding
    // unsigned type uint64_t, and two's-complement unsigned subtraction is
    // bit-identical to (values[i] - base) without signed-overflow UB.
    ffor_pack_u64(reinterpret_cast<const uint64_t*>(values), count, static_cast<uint64_t>(base), bw, out);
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

    switch (bw) {
        case 1:
            detail::pack_fixed_bw<1>(values, count, 0, out);
            return;
        case 2:
            detail::pack_fixed_bw<2>(values, count, 0, out);
            return;
        case 3:
            detail::pack_fixed_bw<3>(values, count, 0, out);
            return;
        case 4:
            detail::pack_fixed_bw<4>(values, count, 0, out);
            return;
        case 5:
            detail::pack_fixed_bw<5>(values, count, 0, out);
            return;
        case 6:
            detail::pack_fixed_bw<6>(values, count, 0, out);
            return;
        case 7:
            detail::pack_fixed_bw<7>(values, count, 0, out);
            return;
        default:
            return;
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
