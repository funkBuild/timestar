// CRITICAL: foreach_target.h MUST be the first include after HWY_TARGET_INCLUDE.
// Highway re-includes this entire file once per SIMD target (SSE4, AVX2, etc.).
// If other headers appear before foreach_target.h, Highway only compiles the
// baseline target and silently drops all higher ISAs. clang-format will try to
// alphabetize this; the guards prevent it.
// clang-format off
#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "docstore/doc_scan_simd.cpp"
#include "hwy/foreach_target.h"
// clang-format on

#include "doc_scan_simd.hpp"

#include "hwy/highway.h"

#include <bit>
#include <cstdint>
#include <cstring>

// =============================================================================
// SIMD kernels (compiled once per target ISA by foreach_target)
// =============================================================================
HWY_BEFORE_NAMESPACE();
namespace timestar {
namespace docstore {
namespace simd {
namespace HWY_NAMESPACE {

namespace hn = hwy::HWY_NAMESPACE;

// At most 64 lanes, so that one vector's mask always fits a 64-bit word.
using ByteTag = hn::CappedTag<uint8_t, 64>;

// A mask as bits, lane 0 in bit 0.
template <class M>
HWY_INLINE uint64_t MaskBits(ByteTag d, M mask) {
    uint8_t bytes[8] = {0, 0, 0, 0, 0, 0, 0, 0};
    hn::StoreMaskBits(d, mask, bytes);
    uint64_t bits = 0;
    for (size_t k = 0; k < 8; ++k) {
        bits |= static_cast<uint64_t>(bytes[k]) << (8 * k);
    }
    return bits;
}

struct BlockMasks {
    uint64_t quote = 0;
    uint64_t backslash = 0;
    uint64_t open = 0;   // { [
    uint64_t close = 0;  // } ]
};

HWY_INLINE BlockMasks Classify64(const uint8_t* HWY_RESTRICT block) {
    const ByteTag d;
    const size_t N = hn::Lanes(d);
    const auto quote = hn::Set(d, uint8_t{'"'});
    const auto backslash = hn::Set(d, uint8_t{'\\'});
    // '[' and '{' differ only in bit 5, as do ']' and '}', and no other byte
    // becomes '{' or '}' when that bit is set.
    const auto bit5 = hn::Set(d, uint8_t{0x20});
    const auto openCurly = hn::Set(d, uint8_t{'{'});
    const auto closeCurly = hn::Set(d, uint8_t{'}'});
    BlockMasks m;
    for (size_t i = 0; i < 64; i += N) {
        const auto v = hn::LoadU(d, block + i);
        const auto folded = hn::Or(v, bit5);
        m.quote |= MaskBits(d, hn::Eq(v, quote)) << i;
        m.backslash |= MaskBits(d, hn::Eq(v, backslash)) << i;
        m.open |= MaskBits(d, hn::Eq(folded, openCurly)) << i;
        m.close |= MaskBits(d, hn::Eq(folded, closeCurly)) << i;
    }
    return m;
}

// The bytes escaped by a backslash: every second byte of a run of backslashes,
// and the byte after a run of odd length. `carry` is whether the first byte of
// the next block is escaped. (The carry-propagating addition is the simdjson
// formulation.)
HWY_INLINE uint64_t EscapedBytes(uint64_t backslash, uint64_t& carry) {
    if (backslash == 0) {
        const uint64_t escaped = carry;
        carry = 0;
        return escaped;
    }
    backslash &= ~carry;
    const uint64_t followsEscape = (backslash << 1) | carry;
    const uint64_t evenBits = 0x5555555555555555ULL;
    const uint64_t oddSequenceStarts = backslash & ~evenBits & ~followsEscape;
    uint64_t sequencesStartingOnEvenBits = 0;
    carry = __builtin_add_overflow(oddSequenceStarts, backslash, &sequencesStartingOnEvenBits) ? 1 : 0;
    const uint64_t invertMask = sequencesStartingOnEvenBits << 1;
    return (evenBits ^ invertMask) & followsEscape;
}

// Bit i = XOR of bits 0..i: turns quote positions into "inside a string".
HWY_INLINE uint64_t PrefixXor(uint64_t x) {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    return x;
}

size_t SkipJsonContainer(const uint8_t* HWY_RESTRICT data, size_t len) {
    uint64_t escapeCarry = 0;
    uint64_t stringCarry = 0;  // all ones while inside a string at a block boundary
    size_t depth = 0;
    uint8_t tail[64];
    for (size_t offset = 0; offset < len; offset += 64) {
        const uint8_t* block = data + offset;
        const size_t remaining = len - offset;
        if (remaining < 64) {
            std::memset(tail, 0, sizeof(tail));
            std::memcpy(tail, block, remaining);
            block = tail;
        }
        const BlockMasks m = Classify64(block);
        const uint64_t escaped = EscapedBytes(m.backslash, escapeCarry);
        uint64_t inString = stringCarry;
        if (const uint64_t quotes = m.quote & ~escaped) {
            inString ^= PrefixXor(quotes);
            stringCarry = static_cast<uint64_t>(static_cast<int64_t>(inString) >> 63);
        }
        const uint64_t structural = ~(inString | escaped);
        const uint64_t open = m.open & structural;
        const uint64_t close = m.close & structural;
        const size_t closes = static_cast<size_t>(std::popcount(close));
        if (closes < depth) {
            // The depth cannot reach zero inside this block.
            depth += static_cast<size_t>(std::popcount(open));
            depth -= closes;
            continue;
        }
        for (uint64_t bits = open | close; bits != 0; bits &= bits - 1) {
            const unsigned bit = static_cast<unsigned>(std::countr_zero(bits));
            if (((open >> bit) & 1) != 0) {
                ++depth;
            } else if (depth <= 1) {
                return depth == 1 ? offset + bit + 1 : 0;
            } else {
                --depth;
            }
        }
    }
    return 0;
}

HWY_INLINE uint64_t Attention64(const uint8_t* HWY_RESTRICT block) {
    const ByteTag d;
    const hn::RebindToSigned<ByteTag> di;
    const size_t N = hn::Lanes(d);
    const auto quote = hn::Set(d, uint8_t{'"'});
    const auto backslash = hn::Set(d, uint8_t{'\\'});
    // As a signed byte, "< 0x20" is true of control characters and of every
    // byte with the high bit set: both tests in one comparison.
    const auto space = hn::Set(di, int8_t{0x20});
    uint64_t bits = 0;
    for (size_t i = 0; i < 64; i += N) {
        const auto v = hn::LoadU(d, block + i);
        const auto controlOrHigh = hn::RebindMask(d, hn::Lt(hn::BitCast(di, v), space));
        const auto hit = hn::Or(controlOrHigh, hn::Or(hn::Eq(v, quote), hn::Eq(v, backslash)));
        bits |= MaskBits(d, hit) << i;
    }
    return bits;
}

void JsonAttentionBitmap(const uint8_t* HWY_RESTRICT data, size_t len, uint64_t* HWY_RESTRICT out) {
    size_t offset = 0;
    size_t word = 0;
    for (; offset + 64 <= len; offset += 64, ++word) {
        out[word] = Attention64(data + offset);
    }
    if (offset < len) {
        const size_t remaining = len - offset;
        uint8_t tail[64];
        std::memset(tail, 'a', sizeof(tail));
        std::memcpy(tail, data + offset, remaining);
        out[word] = Attention64(tail) & ((uint64_t{1} << remaining) - 1);
    }
}

size_t FindSubstringPos(const uint8_t* HWY_RESTRICT haystack, size_t hlen, const uint8_t* HWY_RESTRICT needle,
                        size_t nlen) {
    constexpr size_t kNpos = ~size_t{0};
    if (nlen == 0) {
        return 0;
    }
    if (nlen > hlen) {
        return kNpos;
    }
    if (nlen == 1) {
        const void* p = std::memchr(haystack, needle[0], hlen);
        return p ? static_cast<size_t>(static_cast<const uint8_t*>(p) - haystack) : kNpos;
    }

    // Pick two discriminating offsets inside the needle. JSON needles almost
    // always begin with '"' and end with '"' or '":', which are frequent in
    // JSON; stepping inward avoids those punctuation bytes and cuts
    // false-positive memcmp checks to near zero.
    const size_t idx1 = (needle[0] == '"' && nlen >= 3) ? 1 : 0;
    size_t idx2 = nlen - 1;
    if (needle[nlen - 1] == '"' && nlen >= 4) {
        idx2 = nlen - 2;
    } else if (needle[nlen - 1] == ':' && nlen >= 5 && needle[nlen - 2] == '"') {
        idx2 = nlen - 3;
    }
    if (idx2 == idx1) {
        idx2 = nlen - 1;
    }
    const uint8_t c1 = needle[idx1];
    const uint8_t c2 = needle[idx2];

    const ByteTag d;
    const size_t N = hn::Lanes(d);
    const auto v1 = hn::Set(d, c1);
    const auto v2 = hn::Set(d, c2);
    const size_t limit = hlen - nlen + 1;  // number of valid starting positions

    size_t i = 0;
    for (; i + N <= limit; i += N) {
        const auto a = hn::LoadU(d, haystack + i + idx1);
        const auto b = hn::LoadU(d, haystack + i + idx2);
        const auto eq = hn::And(hn::Eq(a, v1), hn::Eq(b, v2));
        if (!hn::AllFalse(d, eq)) {
            uint64_t bits = MaskBits(d, eq);
            while (bits != 0) {
                const size_t pos = i + static_cast<size_t>(std::countr_zero(bits));
                if (std::memcmp(haystack + pos, needle, nlen) == 0) {
                    return pos;
                }
                bits &= bits - 1;
            }
        }
    }
    // Short tail (< N starting positions).
    for (; i < limit; ++i) {
        if (haystack[i + idx1] == c1 && haystack[i + idx2] == c2 &&
            std::memcmp(haystack + i, needle, nlen) == 0) {
            return i;
        }
    }
    return kNpos;
}

bool IsBase64Body(const uint8_t* HWY_RESTRICT data, size_t len) {
    const ByteTag d;
    const size_t N = hn::Lanes(d);
    const auto v0x20 = hn::Set(d, uint8_t{0x20});
    const auto va = hn::Set(d, uint8_t{'a'});
    const auto v26 = hn::Set(d, uint8_t{26});
    const auto v0 = hn::Set(d, uint8_t{'0'});
    const auto v10 = hn::Set(d, uint8_t{10});
    const auto vPlus = hn::Set(d, uint8_t{'+'});
    const auto vSlash = hn::Set(d, uint8_t{'/'});

    size_t i = 0;
    for (; i + N <= len; i += N) {
        const auto v = hn::LoadU(d, data + i);
        const auto isAlpha = hn::Lt(hn::Sub(hn::Or(v, v0x20), va), v26);
        const auto isDigit = hn::Lt(hn::Sub(v, v0), v10);
        const auto isSym = hn::Or(hn::Eq(v, vPlus), hn::Eq(v, vSlash));
        if (!hn::AllTrue(d, hn::Or(hn::Or(isAlpha, isDigit), isSym))) {
            return false;
        }
    }
    for (; i < len; ++i) {
        const uint8_t c = data[i];
        const bool ok = (static_cast<uint8_t>((c | 0x20u) - 'a') < 26u) ||
                        (static_cast<uint8_t>(c - '0') < 10u) || c == '+' || c == '/';
        if (!ok) {
            return false;
        }
    }
    return true;
}

}  // namespace HWY_NAMESPACE
}  // namespace simd
}  // namespace docstore
}  // namespace timestar
HWY_AFTER_NAMESPACE();

// =============================================================================
// Dispatch table + public API (compiled once)
// =============================================================================
#if HWY_ONCE
namespace timestar {
namespace docstore {
namespace simd {

HWY_EXPORT(SkipJsonContainer);
HWY_EXPORT(JsonAttentionBitmap);
HWY_EXPORT(FindSubstringPos);
HWY_EXPORT(IsBase64Body);

size_t skipJsonContainer(const char* data, size_t len) {
    return HWY_DYNAMIC_DISPATCH(SkipJsonContainer)(reinterpret_cast<const uint8_t*>(data), len);
}

void jsonAttentionBitmap(const char* data, size_t len, uint64_t* out) {
    HWY_DYNAMIC_DISPATCH(JsonAttentionBitmap)(reinterpret_cast<const uint8_t*>(data), len, out);
}

size_t findSubstringPos(const char* haystack, size_t haystackLen, const char* needle, size_t needleLen) {
    return HWY_DYNAMIC_DISPATCH(FindSubstringPos)(reinterpret_cast<const uint8_t*>(haystack), haystackLen,
                                                  reinterpret_cast<const uint8_t*>(needle), needleLen);
}

bool findSubstring(const char* haystack, size_t haystackLen, const char* needle, size_t needleLen) {
    return findSubstringPos(haystack, haystackLen, needle, needleLen) != ~size_t{0};
}

bool isBase64Body(const char* data, size_t len) {
    return HWY_DYNAMIC_DISPATCH(IsBase64Body)(reinterpret_cast<const uint8_t*>(data), len);
}

}  // namespace simd
}  // namespace docstore
}  // namespace timestar
#endif  // HWY_ONCE
