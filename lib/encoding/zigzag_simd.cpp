// CRITICAL: foreach_target.h MUST be the first include after HWY_TARGET_INCLUDE.
// Highway re-includes this entire file once per SIMD target (SSE4, AVX2, etc.).
// If other headers appear before foreach_target.h, Highway only compiles the
// baseline target and silently drops all higher ISAs — causing a perf regression
// with no build errors. clang-format will try to alphabetize this; the guards prevent it.
// clang-format off
#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "encoding/zigzag_simd.cpp"
#include "hwy/foreach_target.h"
// clang-format on

#include "hwy/highway.h"

#include <cstddef>
#include <cstdint>

// =============================================================================
// SIMD kernels (compiled once per target ISA by foreach_target)
// =============================================================================
HWY_BEFORE_NAMESPACE();
namespace zigzag_simd {
namespace HWY_NAMESPACE {

namespace hn = hwy::HWY_NAMESPACE;

// SIMD ZigZag encode: (x << 1) ^ (x >> 63) for each int64_t element.
// Unrolled ×4 to expose load/ALU/store ILP across wider SIMD pipelines.
void ZigZagEncodeBatch(const int64_t* HWY_RESTRICT input, uint64_t* HWY_RESTRICT output, size_t count) {
    const hn::ScalableTag<int64_t> di;
    const hn::ScalableTag<uint64_t> du;
    const size_t N = hn::Lanes(di);

    size_t i = 0;
    for (; i + 4 * N <= count; i += 4 * N) {
        auto v0 = hn::LoadU(di, &input[i]);
        auto v1 = hn::LoadU(di, &input[i + N]);
        auto v2 = hn::LoadU(di, &input[i + 2 * N]);
        auto v3 = hn::LoadU(di, &input[i + 3 * N]);

        auto zz0 = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(v0), hn::ShiftRight<63>(v0)));
        auto zz1 = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(v1), hn::ShiftRight<63>(v1)));
        auto zz2 = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(v2), hn::ShiftRight<63>(v2)));
        auto zz3 = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(v3), hn::ShiftRight<63>(v3)));

        hn::StoreU(zz0, du, &output[i]);
        hn::StoreU(zz1, du, &output[i + N]);
        hn::StoreU(zz2, du, &output[i + 2 * N]);
        hn::StoreU(zz3, du, &output[i + 3 * N]);
    }
    for (; i + N <= count; i += N) {
        auto v = hn::LoadU(di, &input[i]);
        auto zz = hn::BitCast(du, hn::Xor(hn::ShiftLeft<1>(v), hn::ShiftRight<63>(v)));
        hn::StoreU(zz, du, &output[i]);
    }

    // Scalar tail
    for (; i < count; ++i) {
        auto x = static_cast<uint64_t>(input[i]);
        output[i] = (x << 1) ^ static_cast<uint64_t>(input[i] >> 63);
    }
}

// SIMD ZigZag decode: (y >> 1) ^ -(y & 1) for each uint64_t element.
// Unrolled ×4 to expose load/ALU/store ILP across wider SIMD pipelines.
void ZigZagDecodeBatch(const uint64_t* HWY_RESTRICT input, int64_t* HWY_RESTRICT output, size_t count) {
    const hn::ScalableTag<uint64_t> du;
    const hn::ScalableTag<int64_t> di;
    const size_t N = hn::Lanes(du);

    const auto one = hn::Set(du, 1ULL);
    const auto zero = hn::Zero(du);

    size_t i = 0;
    for (; i + 4 * N <= count; i += 4 * N) {
        auto v0 = hn::LoadU(du, &input[i]);
        auto v1 = hn::LoadU(du, &input[i + N]);
        auto v2 = hn::LoadU(du, &input[i + 2 * N]);
        auto v3 = hn::LoadU(du, &input[i + 3 * N]);

        auto d0 = hn::Xor(hn::ShiftRight<1>(v0), hn::Sub(zero, hn::And(v0, one)));
        auto d1 = hn::Xor(hn::ShiftRight<1>(v1), hn::Sub(zero, hn::And(v1, one)));
        auto d2 = hn::Xor(hn::ShiftRight<1>(v2), hn::Sub(zero, hn::And(v2, one)));
        auto d3 = hn::Xor(hn::ShiftRight<1>(v3), hn::Sub(zero, hn::And(v3, one)));

        hn::StoreU(hn::BitCast(di, d0), di, &output[i]);
        hn::StoreU(hn::BitCast(di, d1), di, &output[i + N]);
        hn::StoreU(hn::BitCast(di, d2), di, &output[i + 2 * N]);
        hn::StoreU(hn::BitCast(di, d3), di, &output[i + 3 * N]);
    }
    for (; i + N <= count; i += N) {
        auto v = hn::LoadU(du, &input[i]);
        auto decoded = hn::Xor(hn::ShiftRight<1>(v), hn::Sub(zero, hn::And(v, one)));
        hn::StoreU(hn::BitCast(di, decoded), di, &output[i]);
    }

    // Scalar tail
    for (; i < count; ++i) {
        uint64_t y = input[i];
        output[i] = static_cast<int64_t>((y >> 1) ^ -(y & 0x1));
    }
}

}  // namespace HWY_NAMESPACE
}  // namespace zigzag_simd
HWY_AFTER_NAMESPACE();

// =============================================================================
// Dispatch table + public API (compiled once)
// =============================================================================
#if HWY_ONCE

    #include "zigzag_simd.hpp"

namespace zigzag_simd {

HWY_EXPORT(ZigZagEncodeBatch);
HWY_EXPORT(ZigZagDecodeBatch);

void zigzagEncodeSIMD(const int64_t* input, uint64_t* output, size_t count) {
    HWY_DYNAMIC_DISPATCH(ZigZagEncodeBatch)(input, output, count);
}

void zigzagDecodeSIMD(const uint64_t* input, int64_t* output, size_t count) {
    HWY_DYNAMIC_DISPATCH(ZigZagDecodeBatch)(input, output, count);
}

}  // namespace zigzag_simd

#endif  // HWY_ONCE
