// CRITICAL: foreach_target.h MUST be the first include after HWY_TARGET_INCLUDE.
// Highway re-includes this entire file once per SIMD target (SSE4, AVX2, etc.).
// If other headers appear before foreach_target.h, Highway only compiles the
// baseline target and silently drops all higher ISAs. clang-format will try to
// alphabetize this; the guards prevent it.
// clang-format off
#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "docstore/doc_json_simd.cpp"
#include "hwy/foreach_target.h"
// clang-format on

#include "doc_json_simd.hpp"

#include "hwy/highway.h"

#include <cstdint>

// =============================================================================
// SIMD kernels (compiled once per target ISA by foreach_target)
// =============================================================================
HWY_BEFORE_NAMESPACE();
namespace timestar {
namespace docstore {
namespace simd {
namespace HWY_NAMESPACE {

namespace hn = hwy::HWY_NAMESPACE;

size_t FindJsonEscape(const uint8_t* HWY_RESTRICT data, size_t len) {
    const hn::ScalableTag<uint8_t> d;
    const size_t N = hn::Lanes(d);
    const auto quote = hn::Set(d, uint8_t{'"'});
    const auto backslash = hn::Set(d, uint8_t{'\\'});
    const auto firstPrintable = hn::Set(d, uint8_t{0x20});

    size_t i = 0;
    for (; i + N <= len; i += N) {
        const auto v = hn::LoadU(d, data + i);
        const auto needsEscape = hn::Or(hn::Or(hn::Eq(v, quote), hn::Eq(v, backslash)), hn::Lt(v, firstPrintable));
        const intptr_t first = hn::FindFirstTrue(d, needsEscape);
        if (first >= 0) {
            return i + static_cast<size_t>(first);
        }
    }
    // Scalar tail
    for (; i < len; ++i) {
        const uint8_t c = data[i];
        if (c < 0x20 || c == '"' || c == '\\') {
            return i;
        }
    }
    return len;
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

HWY_EXPORT(FindJsonEscape);

size_t findJsonEscape(const char* data, size_t len) {
    return HWY_DYNAMIC_DISPATCH(FindJsonEscape)(reinterpret_cast<const uint8_t*>(data), len);
}

}  // namespace simd
}  // namespace docstore
}  // namespace timestar
#endif  // HWY_ONCE
