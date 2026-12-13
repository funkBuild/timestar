#pragma once

// Classifying sixteen bytes of JSON at a time, inline.
//
// The kernels in doc_scan_simd.hpp are dispatched at run time, which pays for
// itself over a document and not over a name: attribute names, numbers and
// most string values are under sixteen bytes, and a call costs more than they
// do. These use whatever vectors the build targets (128 bits are always
// there), so they inline into the loop that reads the token, and turn its
// byte loop — with a mispredicted exit at every token — into one load and a
// count of trailing zeros.
//
// Every function reads exactly 16 bytes at `p`; the caller checks that many
// are there.

#include <hwy/highway.h>

#include <cstdint>

namespace timestar::docstore::simd {

namespace short_detail {
namespace hn = hwy::HWY_NAMESPACE;
using D16 = hn::FixedTag<uint8_t, 16>;
}  // namespace short_detail

struct StringBits {
    uint32_t stop;  // bit i: p[i] is a quote, a backslash or a control character
    uint32_t high;  // bit i: p[i] is not ASCII
};

inline StringBits stringBits16(const char* p) {
    namespace hn = short_detail::hn;
    const short_detail::D16 d;
    const auto v = hn::LoadU(d, reinterpret_cast<const uint8_t*>(p));
    const auto stop = hn::Or(hn::Or(hn::Eq(v, hn::Set(d, uint8_t{'"'})), hn::Eq(v, hn::Set(d, uint8_t{'\\'}))),
                             hn::Lt(v, hn::Set(d, uint8_t{0x20})));
    return {static_cast<uint32_t>(hn::BitsFromMask(d, stop)),
            static_cast<uint32_t>(hn::BitsFromMask(d, hn::Gt(v, hn::Set(d, uint8_t{0x7F}))))};
}

struct NumberBits {
    uint32_t digits;  // bit i: p[i] is '0'..'9'
    uint32_t dots;    // bit i: p[i] is '.'
};

inline NumberBits numberBits16(const char* p) {
    namespace hn = short_detail::hn;
    const short_detail::D16 d;
    const auto v = hn::LoadU(d, reinterpret_cast<const uint8_t*>(p));
    const auto digits = hn::And(hn::Ge(v, hn::Set(d, uint8_t{'0'})), hn::Le(v, hn::Set(d, uint8_t{'9'})));
    return {static_cast<uint32_t>(hn::BitsFromMask(d, digits)),
            static_cast<uint32_t>(hn::BitsFromMask(d, hn::Eq(v, hn::Set(d, uint8_t{'.'}))))};
}

}  // namespace timestar::docstore::simd
