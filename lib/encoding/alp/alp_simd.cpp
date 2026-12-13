// CRITICAL: foreach_target.h MUST be the first include after HWY_TARGET_INCLUDE.
// Highway re-includes this entire file once per SIMD target (SSE4, AVX2, etc.).
// If other headers appear before foreach_target.h, Highway only compiles the
// baseline target and silently drops all higher ISAs — causing a perf regression
// with no build errors. clang-format will try to alphabetize this; the guards prevent it.
// clang-format off
#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "alp/alp_simd.cpp"
#include "hwy/foreach_target.h"
// clang-format on

#include "alp/alp_simd.hpp"

#include "hwy/highway.h"

#include <bit>
#include <cmath>
#include <limits>

// =============================================================================
// SIMD kernels (compiled once per target ISA by foreach_target)
// =============================================================================
HWY_BEFORE_NAMESPACE();
namespace timestar::alp {
namespace simd {
namespace HWY_NAMESPACE {

namespace hn = hwy::HWY_NAMESPACE;

// ---------------------------------------------------------------------------
// ALP reconstruction: int64 -> double via (encoded * frac_val / fact_val)
//
// The int64->double conversion is the key win: on x86 without AVX-512 DQ,
// this requires a multi-instruction sequence that GCC cannot auto-vectorize.
// Highway handles this transparently across all ISA targets.
// ---------------------------------------------------------------------------
void AlpReconstructKernel(const int64_t* HWY_RESTRICT encoded, size_t count, double frac_val, double fact_val,
                          double* HWY_RESTRICT out) {
    const hn::ScalableTag<double> dd;
    const hn::ScalableTag<int64_t> di;
    const size_t N = hn::Lanes(dd);

    const auto frac_vec = hn::Set(dd, frac_val);
    const auto fact_vec = hn::Set(dd, fact_val);

    size_t i = 0;

    // Fast path when frac_val == 1.0 (fac == 0, the common case): skip the
    // no-op multiply and unroll 2x to hide FP division latency.
    if (frac_val == 1.0) {
        for (; i + 2 * N <= count; i += 2 * N) {
            const auto iv0 = hn::LoadU(di, &encoded[i]);
            const auto iv1 = hn::LoadU(di, &encoded[i + N]);
            auto dv0 = hn::Div(hn::ConvertTo(dd, iv0), fact_vec);
            auto dv1 = hn::Div(hn::ConvertTo(dd, iv1), fact_vec);
            hn::StoreU(dv0, dd, &out[i]);
            hn::StoreU(dv1, dd, &out[i + N]);
        }
        for (; i + N <= count; i += N) {
            const auto ival = hn::LoadU(di, &encoded[i]);
            auto dval = hn::Div(hn::ConvertTo(dd, ival), fact_vec);
            hn::StoreU(dval, dd, &out[i]);
        }
    } else {
        for (; i + 2 * N <= count; i += 2 * N) {
            const auto iv0 = hn::LoadU(di, &encoded[i]);
            const auto iv1 = hn::LoadU(di, &encoded[i + N]);
            auto dv0 = hn::Div(hn::Mul(hn::ConvertTo(dd, iv0), frac_vec), fact_vec);
            auto dv1 = hn::Div(hn::Mul(hn::ConvertTo(dd, iv1), frac_vec), fact_vec);
            hn::StoreU(dv0, dd, &out[i]);
            hn::StoreU(dv1, dd, &out[i + N]);
        }
        for (; i + N <= count; i += N) {
            const auto ival = hn::LoadU(di, &encoded[i]);
            auto dval = hn::Div(hn::Mul(hn::ConvertTo(dd, ival), frac_vec), fact_vec);
            hn::StoreU(dval, dd, &out[i]);
        }
    }

    // Scalar tail
    for (; i < count; ++i) {
        out[i] = static_cast<double>(encoded[i]) * frac_val / fact_val;
    }
}

bool AlpRdReconstructKernel(const int64_t* HWY_RESTRICT left_idx, const uint64_t* HWY_RESTRICT right, size_t count,
                            const uint64_t* HWY_RESTRICT shifted_dict, uint8_t dict_size, uint64_t right_mask,
                            double* HWY_RESTRICT out) {
    const hn::ScalableTag<uint64_t> du;
    const hn::ScalableTag<double> dd;
    const size_t N = hn::Lanes(du);
    size_t i = 0;

    if (N >= 8) {
        const auto dict_vec = hn::LoadU(du, shifted_dict);
        const auto rmask_vec = hn::Set(du, right_mask);
        const auto byte_mask = hn::Set(du, uint64_t{0xFF});
        const auto limit_vec = hn::Set(du, static_cast<uint64_t>(dict_size));

        for (; i + N <= count; i += N) {
            const auto idx_raw = hn::LoadU(du, reinterpret_cast<const uint64_t*>(left_idx + i));
            const auto idx = hn::And(idx_raw, byte_mask);
            if (HWY_UNLIKELY(!hn::AllTrue(du, hn::Lt(idx, limit_vec)))) {
                return false;
            }
            const auto left = hn::TableLookupLanes(dict_vec, hn::IndicesFromVec(du, idx));
            const auto r = hn::And(hn::LoadU(du, right + i), rmask_vec);
            hn::StoreU(hn::BitCast(dd, hn::Or(left, r)), dd, out + i);
        }
    } else if (N == 4) {
        const auto dict_lo = hn::LoadU(du, shifted_dict);
        const auto dict_hi = hn::LoadU(du, shifted_dict + 4);
        const auto rmask_vec = hn::Set(du, right_mask);
        const auto byte_mask = hn::Set(du, uint64_t{0xFF});
        const auto limit_vec = hn::Set(du, static_cast<uint64_t>(dict_size));
        const auto three_vec = hn::Set(du, uint64_t{3});
        const auto four_vec = hn::Set(du, uint64_t{4});

        if (dict_size <= 4) {
            for (; i + 4 <= count; i += 4) {
                const auto idx_raw = hn::LoadU(du, reinterpret_cast<const uint64_t*>(left_idx + i));
                const auto idx = hn::And(idx_raw, byte_mask);
                if (HWY_UNLIKELY(!hn::AllTrue(du, hn::Lt(idx, limit_vec)))) {
                    return false;
                }
                const auto left = hn::TableLookupLanes(dict_lo, hn::IndicesFromVec(du, idx));
                const auto r = hn::And(hn::LoadU(du, right + i), rmask_vec);
                hn::StoreU(hn::BitCast(dd, hn::Or(left, r)), dd, out + i);
            }
        } else {
            for (; i + 4 <= count; i += 4) {
                const auto idx_raw = hn::LoadU(du, reinterpret_cast<const uint64_t*>(left_idx + i));
                const auto idx = hn::And(idx_raw, byte_mask);
                if (HWY_UNLIKELY(!hn::AllTrue(du, hn::Lt(idx, limit_vec)))) {
                    return false;
                }
                const auto sub = hn::IndicesFromVec(du, hn::And(idx, three_vec));
                const auto lo = hn::TableLookupLanes(dict_lo, sub);
                const auto hi = hn::TableLookupLanes(dict_hi, sub);
                const auto left = hn::IfThenElse(hn::Lt(idx, four_vec), lo, hi);
                const auto r = hn::And(hn::LoadU(du, right + i), rmask_vec);
                hn::StoreU(hn::BitCast(dd, hn::Or(left, r)), dd, out + i);
            }
        }
    }

    // Scalar tail (or SSE2/SSE4 2-lane path)
    for (; i < count; ++i) {
        const auto lidx = static_cast<uint8_t>(left_idx[i]);
        if (HWY_UNLIKELY(lidx >= dict_size)) {
            return false;
        }
        const uint64_t combined = shifted_dict[lidx] | (right[i] & right_mask);
        out[i] = std::bit_cast<double>(combined);
    }
    return true;
}

// ---------------------------------------------------------------------------
// ALP scale loop (fac == 0 only): single-pass, mask-based.
//
// Per vector of doubles v:
//   scaled  = v * fact          (fact = 10^exp)
//   rounded = Round(scaled)
//   enc     = (int64)rounded
//   dec     = (double)enc * 1.0 / fact   -- EXACT mul-then-div order to match
//                                           the scalar scaleValue round-trip
//   exact   = (dec == v) && |rounded| <= 2^53 && !(v is -0.0)
//
// NaN/inf fail the Eq / range checks naturally; -0.0 must be masked explicitly
// because Eq(+0.0, -0.0) is true in IEEE 754. enc is stored for EVERY lane
// (exception lanes hold junk that the caller overwrites with the FOR base);
// min/max accumulate over exact lanes only via masked identity. Exceptions
// (rare) are harvested from the inverted mask bits scalar-side, in ascending
// position order.
//
// Only dispatched when the selected target has native i64<->f64 conversions
// (AVX3) -- see alpScaleSimdAvailable(). On lesser ISAs the emulated
// conversions made a June 2026 attempt 25% SLOWER than scalar.
// ---------------------------------------------------------------------------
size_t AlpScaleF0Kernel(const double* HWY_RESTRICT values, size_t count, double fact_val, int64_t* HWY_RESTRICT encoded,
                        int64_t* HWY_RESTRICT min_out, int64_t* HWY_RESTRICT max_out,
                        uint16_t* HWY_RESTRICT exc_positions, uint64_t* HWY_RESTRICT exc_values) {
    const hn::ScalableTag<double> dd;
    const hn::ScalableTag<int64_t> di;
    const hn::ScalableTag<uint64_t> du;
    const size_t N = hn::Lanes(dd);

    const auto fact_vec = hn::Set(dd, fact_val);
    const auto max_safe = hn::Set(dd, 9007199254740992.0);  // 2^53 (inclusive, matches scalar)
    const auto neg_zero_bits = hn::Set(du, 0x8000000000000000ULL);

    const auto i64_max_vec = hn::Set(di, std::numeric_limits<int64_t>::max());
    const auto i64_min_vec = hn::Set(di, std::numeric_limits<int64_t>::min());
    auto min_vec0 = i64_max_vec;
    auto max_vec0 = i64_min_vec;
    auto min_vec1 = i64_max_vec;
    auto max_vec1 = i64_min_vec;

    size_t n_exc = 0;
    size_t i = 0;

    // Mask bit buffer: f64 lanes <= 8 on x86 (AVX-512); 32 bytes covers any
    // target this codebase compiles for (up to 256 lanes).
    uint8_t mask_bits[32];

    auto harvestExceptions = [&](size_t base_idx, auto exact_mask) {
        hn::StoreMaskBits(dd, exact_mask, mask_bits);
        for (size_t j = 0; j < N; ++j) {
            if (!((mask_bits[j / 8] >> (j % 8)) & 1)) {
                exc_positions[n_exc] = static_cast<uint16_t>(base_idx + j);
                exc_values[n_exc] = std::bit_cast<uint64_t>(values[base_idx + j]);
                ++n_exc;
            }
        }
    };

    // 2x unrolled main loop: pipelines two independent vdivpd units and breaks
    // the serial rounded -> int64 -> double -> div chain by dividing `rounded`
    // directly (for |rounded| <= 2^53, double(int64(rounded)) == rounded bit-for-bit,
    // and frac_val == 1.0 is an exact multiplicative identity for finite doubles).
    for (; i + 2 * N <= count; i += 2 * N) {
        const auto v0 = hn::LoadU(dd, values + i);
        const auto v1 = hn::LoadU(dd, values + i + N);

        const auto rounded0 = hn::Round(hn::Mul(v0, fact_vec));
        const auto rounded1 = hn::Round(hn::Mul(v1, fact_vec));

        const auto dec0 = hn::Div(rounded0, fact_vec);
        const auto dec1 = hn::Div(rounded1, fact_vec);

        const auto enc0 = hn::ConvertTo(di, rounded0);
        const auto enc1 = hn::ConvertTo(di, rounded1);

        const auto is_nz0 = hn::RebindMask(dd, hn::Eq(hn::BitCast(du, v0), neg_zero_bits));
        const auto is_nz1 = hn::RebindMask(dd, hn::Eq(hn::BitCast(du, v1), neg_zero_bits));
        const auto exact0 = hn::AndNot(is_nz0, hn::And(hn::Eq(dec0, v0), hn::Le(hn::Abs(rounded0), max_safe)));
        const auto exact1 = hn::AndNot(is_nz1, hn::And(hn::Eq(dec1, v1), hn::Le(hn::Abs(rounded1), max_safe)));

        hn::StoreU(enc0, di, encoded + i);
        hn::StoreU(enc1, di, encoded + i + N);

        const auto mi0 = hn::RebindMask(di, exact0);
        const auto mi1 = hn::RebindMask(di, exact1);
        min_vec0 = hn::Min(min_vec0, hn::IfThenElse(mi0, enc0, i64_max_vec));
        max_vec0 = hn::Max(max_vec0, hn::IfThenElse(mi0, enc0, i64_min_vec));
        min_vec1 = hn::Min(min_vec1, hn::IfThenElse(mi1, enc1, i64_max_vec));
        max_vec1 = hn::Max(max_vec1, hn::IfThenElse(mi1, enc1, i64_min_vec));

        if (HWY_UNLIKELY(!hn::AllTrue(dd, hn::And(exact0, exact1)))) {
            if (!hn::AllTrue(dd, exact0)) {
                harvestExceptions(i, exact0);
            }
            if (!hn::AllTrue(dd, exact1)) {
                harvestExceptions(i + N, exact1);
            }
        }
    }

    auto min_vec = hn::Min(min_vec0, min_vec1);
    auto max_vec = hn::Max(max_vec0, max_vec1);

    for (; i + N <= count; i += N) {
        const auto v = hn::LoadU(dd, values + i);
        const auto rounded = hn::Round(hn::Mul(v, fact_vec));
        const auto dec = hn::Div(rounded, fact_vec);
        const auto enc = hn::ConvertTo(di, rounded);

        const auto is_neg_zero = hn::RebindMask(dd, hn::Eq(hn::BitCast(du, v), neg_zero_bits));
        const auto exact = hn::AndNot(is_neg_zero, hn::And(hn::Eq(dec, v), hn::Le(hn::Abs(rounded), max_safe)));

        hn::StoreU(enc, di, encoded + i);

        const auto mi = hn::RebindMask(di, exact);
        min_vec = hn::Min(min_vec, hn::IfThenElse(mi, enc, i64_max_vec));
        max_vec = hn::Max(max_vec, hn::IfThenElse(mi, enc, i64_min_vec));

        if (HWY_UNLIKELY(!hn::AllTrue(dd, exact))) {
            harvestExceptions(i, exact);
        }
    }

    int64_t min_val = hn::ReduceMin(di, min_vec);
    int64_t max_val = hn::ReduceMax(di, max_vec);

    // Scalar tail: replicates the scalar scaleValue semantics for fac == 0.
    for (; i < count; ++i) {
        const double v = values[i];
        const uint64_t bits = std::bit_cast<uint64_t>(v);
        if (bits != 0x8000000000000000ULL && !std::isnan(v) && !std::isinf(v)) {
            const double rounded = std::round(v * fact_val);
            if (rounded <= 9007199254740992.0 && rounded >= -9007199254740992.0) {
                const int64_t e = static_cast<int64_t>(rounded);
                const double dec = static_cast<double>(e) * 1.0 / fact_val;
                if (dec == v) {
                    encoded[i] = e;
                    if (e < min_val)
                        min_val = e;
                    if (e > max_val)
                        max_val = e;
                    continue;
                }
            }
        }
        encoded[i] = 0;  // placeholder (caller rewrites exception slots to base)
        exc_positions[n_exc] = static_cast<uint16_t>(i);
        exc_values[n_exc] = bits;
        ++n_exc;
    }

    *min_out = min_val;
    *max_out = max_val;
    return n_exc;
}

}  // namespace HWY_NAMESPACE
}  // namespace simd
}  // namespace timestar::alp
HWY_AFTER_NAMESPACE();

// =============================================================================
// Dispatch table + public API (compiled once)
// =============================================================================
#if HWY_ONCE
namespace timestar::alp {
namespace simd {

HWY_EXPORT(AlpReconstructKernel);
HWY_EXPORT(AlpRdReconstructKernel);
HWY_EXPORT(AlpScaleF0Kernel);

void alpReconstruct(const int64_t* encoded, size_t count, double frac_val, double fact_val, double* out) {
    if (count == 0)
        return;
    HWY_DYNAMIC_DISPATCH(AlpReconstructKernel)(encoded, count, frac_val, fact_val, out);
}

bool alpRdReconstruct(const int64_t* left_idx, const uint64_t* right, size_t count, const uint64_t* shifted_dict,
                      uint8_t dict_size, uint64_t right_mask, double* out) {
    if (count == 0)
        return true;
    return HWY_DYNAMIC_DISPATCH(AlpRdReconstructKernel)(left_idx, right, count, shifted_dict, dict_size, right_mask,
                                                        out);
}

bool alpScaleSimdAvailable() {
    // The masked single-pass scale kernel only pays off with native i64<->f64
    // conversions (AVX-512 DQ, i.e. Highway's AVX3 family). Emulated
    // conversions on lesser targets regressed 25% in a June 2026 attempt.
    static const bool available = (hwy::SupportedTargets() & HWY_AVX3) != 0;
    return available;
}

size_t alpScaleF0(const double* values, size_t count, double fact_val, int64_t* encoded, int64_t* min_out,
                  int64_t* max_out, uint16_t* exc_positions, uint64_t* exc_values) {
    return HWY_DYNAMIC_DISPATCH(AlpScaleF0Kernel)(values, count, fact_val, encoded, min_out, max_out, exc_positions,
                                                  exc_values);
}

}  // namespace simd
}  // namespace timestar::alp
#endif  // HWY_ONCE
