#include "alp_decoder.hpp"

#include "alp_constants.hpp"
#include "alp_ffor.hpp"
#include "alp_simd.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <stdexcept>

namespace {

// Thread-local scratch buffers for ALP decoding.
// Since Seastar uses a shard-per-core model (one thread per shard, no sharing),
// thread_local is safe and avoids any synchronization overhead.
// After the first few decode calls, all buffers reach their maximum needed capacity
// and subsequent calls are allocation-free.
struct ALPScratchBuffers {
    // Reusable per-block decode buffers. Allocated once per thread, capacity
    // persists across calls (no per-block heap allocation after warm-up).
    // Replaces large stack arrays (~28-46KB) that risked overflow on Seastar's
    // 128KB fiber stacks.
    std::vector<uint64_t> packed_data = std::vector<uint64_t>(1024);
    std::vector<int64_t> decoded_ints = std::vector<int64_t>(1024);
    std::vector<uint16_t> exc_positions = std::vector<uint16_t>(1024);
    std::vector<uint64_t> exc_values = std::vector<uint64_t>(1024);
    std::vector<uint64_t> pos_word_buf = std::vector<uint64_t>(256);

    // ALP_RD scheme buffers — moved from stack (~44KB) to thread-local
    // to avoid overflow on Seastar's 128KB fiber stacks.
    std::vector<uint64_t> dictionary;
    std::vector<int64_t> rd_left_indices = std::vector<int64_t>(1024);
    std::vector<uint64_t> rd_left_packed = std::vector<uint64_t>(1024);
    std::vector<uint64_t> rd_right_parts = std::vector<uint64_t>(1024);
    std::vector<uint64_t> rd_right_packed = std::vector<uint64_t>(1024);
    std::vector<uint16_t> rd_exc_positions = std::vector<uint16_t>(1024);
    std::vector<uint64_t> rd_exc_values = std::vector<uint64_t>(1024);
    std::vector<uint64_t> rd_pos_word_buf = std::vector<uint64_t>(256);
};

static ALPScratchBuffers& getScratch() {
    static thread_local ALPScratchBuffers scratch;
    return scratch;
}

}  // anonymous namespace

size_t ALPDecoder::decode(CompressedSlice& encoded, size_t nToSkip, size_t length, std::vector<double>& out) {
    if (length == 0) [[unlikely]]
        return 0;

    // Pre-allocate output -- exact size, no over-reserve since length is known
    const size_t current_size = out.size();
    const size_t required = current_size + length;
    out.resize(required);
    double* __restrict__ output_ptr = out.data() + current_size;
    size_t output_remaining = length;

    // === Read Stream Header ===
    uint64_t header0 = encoded.readFixed<uint64_t, 64>();
    uint64_t header1 = encoded.readFixed<uint64_t, 64>();

    uint32_t magic = static_cast<uint32_t>(header0 & 0xFFFFFFFF);
    if (magic != timestar::alp::ALP_MAGIC) [[unlikely]] {
        throw std::runtime_error("ALPDecoder: invalid magic number");
    }

    const uint16_t num_blocks = static_cast<uint16_t>(header1 & 0xFFFF);
    const uint8_t scheme = static_cast<uint8_t>((header1 >> 32) & 0xFF);

    // Get thread-local scratch buffers (reuses capacity across calls)
    auto& scratch = getScratch();

    // Track global position for skip/limit
    size_t global_pos = 0;

    for (uint16_t block = 0; block < num_blocks && output_remaining > 0; ++block) {
        if (scheme == timestar::alp::SCHEME_ALP || scheme == timestar::alp::SCHEME_ALP_DELTA) [[likely]] {
            // === ALP Block Header ===
            uint64_t bh0 = encoded.readFixed<uint64_t, 64>();
            uint64_t bh1 = encoded.readFixed<uint64_t, 64>();

            const uint8_t exp = static_cast<uint8_t>(bh0 & 0xFF);
            const uint8_t fac = static_cast<uint8_t>((bh0 >> 8) & 0xFF);
            const uint8_t bw = static_cast<uint8_t>((bh0 >> 16) & 0x7F);
            const uint16_t exception_count = static_cast<uint16_t>((bh0 >> 32) & 0xFFFF);
            const uint16_t block_count = static_cast<uint16_t>((bh0 >> 48) & 0xFFFF);
            if (exp >= 19 || fac >= 19)
                throw std::runtime_error("ALP: invalid exp/fac");
            if (bw > 64)
                throw std::runtime_error("ALP: invalid bit width");
            if (block_count > 1024)
                throw std::runtime_error("ALP: block_count exceeds limit");
            if (exception_count > block_count)
                throw std::runtime_error("ALP: exception_count exceeds block_count");
            const int64_t for_base = std::bit_cast<int64_t>(bh1);

            // Read first_value for delta scheme (part of block header)
            int64_t first_value = 0;
            if (scheme == timestar::alp::SCHEME_ALP_DELTA) {
                first_value = std::bit_cast<int64_t>(encoded.readFixed<uint64_t, 64>());
            }

            // === Read FFOR Data ===
            const size_t packed_words = timestar::alp::ffor_packed_words(block_count, bw);

            // Fast path: if this entire sub-block is in the skip range,
            // advance the stream past the packed data and exceptions without unpacking.
            if (global_pos + block_count <= nToSkip) {
                // Skip FFOR packed words + exception data in bulk
                size_t skip_words = packed_words;
                if (exception_count > 0) [[unlikely]] {
                    skip_words += (exception_count * 2 + 7) / 8;  // position words
                    skip_words += exception_count;                // value words
                }
                encoded.skipWords(skip_words);
                global_pos += block_count;
                continue;
            }

            // Bulk read FFOR packed data into thread-local buffer, bypassing the
            // per-word readFixed state machine (~6 ops/word → single memcpy).
            scratch.packed_data.resize(packed_words);
            encoded.readAlignedWords(scratch.packed_data.data(), packed_words);

            // Unpack integers into thread-local buffer (capacity persists)
            scratch.decoded_ints.resize(block_count);
            timestar::alp::ffor_unpack(scratch.packed_data.data(), block_count, for_base, bw,
                                       scratch.decoded_ints.data());

            // Convenient aliases for the per-block data
            auto* decoded_stack = scratch.decoded_ints.data();
            auto* exc_positions_stack = scratch.exc_positions.data();
            auto* exc_values_stack = scratch.exc_values.data();

            // === Read Exceptions ===
            if (exception_count > 0) [[unlikely]] {
                scratch.exc_positions.resize(exception_count);
                scratch.exc_values.resize(exception_count);
                exc_positions_stack = scratch.exc_positions.data();
                exc_values_stack = scratch.exc_values.data();

                const size_t pos_words = (exception_count * 2 + 7) / 8;
                scratch.pos_word_buf.resize(pos_words);
                encoded.readAlignedWords(scratch.pos_word_buf.data(), pos_words);

                // Unpack positions from words
                for (size_t w = 0; w < pos_words; ++w) {
                    uint64_t word = scratch.pos_word_buf[w];
                    const size_t base_idx = w * 4;
                    const size_t remaining = exception_count - base_idx;
                    const size_t count = remaining < 4 ? remaining : 4;
                    for (size_t j = 0; j < count; ++j) {
                        exc_positions_stack[base_idx + j] = static_cast<uint16_t>((word >> (j * 16)) & 0xFFFF);
                    }
                }

                // Bulk read exception values
                encoded.readAlignedWords(exc_values_stack, exception_count);
            }

            // === Prefix-Sum Reconstruction (SCHEME_ALP_DELTA only) ===
            if (scheme == timestar::alp::SCHEME_ALP_DELTA) {
                int64_t running = first_value;
                size_t exc_scan = 0;
                bool is_first = true;

                for (size_t i = 0; i < block_count; ++i) {
                    if (exc_scan < exception_count && exc_positions_stack[exc_scan] == i) [[unlikely]] {
                        exc_scan++;
                        continue;
                    }
                    if (is_first) [[unlikely]] {
                        decoded_stack[i] = first_value;
                        running = first_value;
                        is_first = false;
                    } else {
                        uint64_t zz = static_cast<uint64_t>(decoded_stack[i]);
                        int64_t delta = static_cast<int64_t>((zz >> 1) ^ -(zz & 1));
                        running += delta;
                        decoded_stack[i] = running;
                    }
                }
            }

            // === Convert to doubles and apply skip/limit ===
            // Cache the scaling constants (avoids repeated array lookups)
            const double frac_val = timestar::alp::FRAC_ARR[fac];
            const double fact_val = timestar::alp::FACT_ARR[exp];

            if (exception_count == 0) [[likely]] {
                // Fast path: no exceptions -- tight loop, no exception checking
                const int64_t* __restrict__ decoded = decoded_stack;

                // Skip values before nToSkip
                size_t i = 0;
                if (global_pos < nToSkip) {
                    i = nToSkip - global_pos;
                }

                // Emit values until block ends or output is full
                const size_t emit_end = std::min(static_cast<size_t>(block_count), i + output_remaining);
                const size_t emit_count = emit_end - i;

                // SIMD-accelerated reconstruction: int64 -> double via (val * frac / fact).
                // Highway vectorizes the int64->double conversion + mul + div, which GCC
                // cannot auto-vectorize (the int64->double cast is the bottleneck).
                timestar::alp::simd::alpReconstruct(&decoded[i], emit_count, frac_val, fact_val, output_ptr);
                output_ptr += emit_count;

                output_remaining = length - static_cast<size_t>(output_ptr - (out.data() + current_size));
                global_pos += block_count;
            } else {
                // SIMD-reconstruct the emitted slice and patch only the exception
                // slots (bit-identical to per-element branch, 3-4x faster when a
                // block has a handful of exceptions).
                size_t start = 0;
                if (global_pos < nToSkip) {
                    start = nToSkip - global_pos;
                }
                const size_t emit_end = std::min(static_cast<size_t>(block_count), start + output_remaining);
                const size_t emit_count = emit_end - start;

                timestar::alp::simd::alpReconstruct(&decoded_stack[start], emit_count, frac_val, fact_val, output_ptr);
                for (size_t e = 0; e < exception_count; ++e) {
                    const uint16_t pos = exc_positions_stack[e];
                    if (pos >= start && pos < emit_end) {
                        output_ptr[pos - start] = std::bit_cast<double>(exc_values_stack[e]);
                    }
                }
                output_ptr += emit_count;
                output_remaining = length - static_cast<size_t>(output_ptr - (out.data() + current_size));
                global_pos += block_count;
            }

        } else if (scheme == timestar::alp::SCHEME_ALP_RD) {
            // === ALP_RD Block ===
            uint64_t bh0 = encoded.readFixed<uint64_t, 64>();
            uint64_t bh1 = encoded.readFixed<uint64_t, 64>();

            const uint8_t right_bw = static_cast<uint8_t>(bh0 & 0xFF);
            const uint8_t left_bw = static_cast<uint8_t>((bh0 >> 8) & 0xFF);
            const uint8_t dict_size = static_cast<uint8_t>((bh0 >> 16) & 0xFF);
            const uint16_t exception_count = static_cast<uint16_t>((bh0 >> 32) & 0xFFFF);
            const uint16_t block_count = static_cast<uint16_t>((bh0 >> 48) & 0xFFFF);
            if (dict_size > 8)
                throw std::runtime_error("ALP_RD: dict_size exceeds limit");
            if (right_bw > 64)
                throw std::runtime_error("ALP_RD: invalid right bit width");
            if (left_bw > 64)
                throw std::runtime_error("ALP_RD: invalid left bit width");
            if (block_count > 1024)
                throw std::runtime_error("ALP_RD: block_count exceeds limit");
            if (exception_count > block_count)
                throw std::runtime_error("ALP: exception_count exceeds block_count");
            const uint64_t right_for_base = bh1;

            // === Read Dictionary ===
            // (Must always read to advance stream position)
            scratch.dictionary.resize(dict_size);
            for (size_t i = 0; i < dict_size; ++i) {
                scratch.dictionary[i] = encoded.readFixed<uint64_t, 64>();
            }

            // Fast path: if this entire sub-block is in the skip range,
            // advance the stream past the packed data and exceptions without unpacking.
            if (global_pos + block_count <= nToSkip) {
                size_t skip_words = 0;
                if (left_bw > 0)
                    skip_words += timestar::alp::ffor_packed_words(block_count, left_bw);
                if (right_bw > 0)
                    skip_words += timestar::alp::ffor_packed_words(block_count, right_bw);
                if (exception_count > 0) [[unlikely]] {
                    skip_words += (exception_count * 2 + 7) / 8;
                    skip_words += exception_count;
                }
                encoded.skipWords(skip_words);
                global_pos += block_count;
                continue;
            }

            // === Read Left Indices (FFOR packed) ===
            // Use thread-local scratch buffers instead of stack arrays to avoid
            // overflow on Seastar's 128KB fiber stacks (~44KB saved).
            scratch.rd_left_indices.resize(block_count);
            if (left_bw > 0) {
                size_t left_packed_words = timestar::alp::ffor_packed_words(block_count, left_bw);
                scratch.rd_left_packed.resize(left_packed_words);
                encoded.readAlignedWords(scratch.rd_left_packed.data(), left_packed_words);
                timestar::alp::ffor_unpack(scratch.rd_left_packed.data(), block_count, 0, left_bw,
                                           scratch.rd_left_indices.data());
            } else {
                std::fill_n(scratch.rd_left_indices.data(), block_count, int64_t{0});
            }

            // === Read Right FFOR Data ===
            scratch.rd_right_parts.resize(block_count);
            if (right_bw > 0) {
                size_t right_packed_words = timestar::alp::ffor_packed_words(block_count, right_bw);
                scratch.rd_right_packed.resize(right_packed_words);
                encoded.readAlignedWords(scratch.rd_right_packed.data(), right_packed_words);
                timestar::alp::ffor_unpack_u64(scratch.rd_right_packed.data(), block_count, right_for_base, right_bw,
                                               scratch.rd_right_parts.data());
            } else {
                std::fill_n(scratch.rd_right_parts.data(), block_count, right_for_base);
            }

            // === Read Exceptions ===
            scratch.rd_exc_positions.resize(exception_count);
            scratch.rd_exc_values.resize(exception_count);
            if (exception_count > 0) [[unlikely]] {
                size_t pos_words = (exception_count * 2 + 7) / 8;
                scratch.rd_pos_word_buf.resize(pos_words);
                encoded.readAlignedWords(scratch.rd_pos_word_buf.data(), pos_words);
                for (size_t w = 0; w < pos_words; ++w) {
                    uint64_t word = scratch.rd_pos_word_buf[w];
                    const size_t base_idx = w * 4;
                    const size_t remaining = exception_count - base_idx;
                    const size_t cnt = remaining < 4 ? remaining : 4;
                    for (size_t j = 0; j < cnt; ++j) {
                        scratch.rd_exc_positions[base_idx + j] = static_cast<uint16_t>((word >> (j * 16)) & 0xFFFF);
                    }
                }
                encoded.readAlignedWords(scratch.rd_exc_values.data(), exception_count);
            }

            // === Reconstruct doubles ===
            const uint8_t right_bit_count = static_cast<uint8_t>((bh0 >> 24) & 0xFF);
            if (right_bit_count > 63)
                throw std::runtime_error("ALP_RD: invalid right_bit_count in block header");

            const uint64_t right_mask = (1ULL << right_bit_count) - 1;

            // Pre-shift dictionary entries once per block (at most 8 entries).
            uint64_t shifted_dict[8] = {};
            for (size_t d = 0; d < dict_size; ++d) {
                shifted_dict[d] = scratch.dictionary[d] << right_bit_count;
            }

            size_t start = 0;
            if (global_pos < nToSkip) {
                start = nToSkip - global_pos;
            }
            const size_t emit_end = std::min(static_cast<size_t>(block_count), start + output_remaining);
            const size_t emit_count = emit_end - start;

            if (exception_count == 0) [[likely]] {
                if (!timestar::alp::simd::alpRdReconstruct(scratch.rd_left_indices.data() + start,
                                                           scratch.rd_right_parts.data() + start, emit_count,
                                                           shifted_dict, dict_size, right_mask, output_ptr))
                    [[unlikely]] {
                    throw std::runtime_error("ALP_RD decoder: dictionary index out of range");
                }
                output_ptr += emit_count;
                output_remaining = length - static_cast<size_t>(output_ptr - (out.data() + current_size));
                global_pos += block_count;
            } else if (dict_size > 0 &&
                       timestar::alp::simd::alpRdReconstruct(scratch.rd_left_indices.data() + start,
                                                             scratch.rd_right_parts.data() + start, emit_count,
                                                             shifted_dict, dict_size, right_mask, output_ptr)) {
                // Fast path for valid ALP_RD blocks with exceptions: encoder sets
                // exception slots' left_idx = 0 (< dict_size), so SIMD reconstructs
                // the slice and we patch the exceptions in place.
                for (size_t e = 0; e < exception_count; ++e) {
                    const uint16_t pos = scratch.rd_exc_positions[e];
                    if (pos >= start && pos < emit_end) {
                        output_ptr[pos - start] = std::bit_cast<double>(scratch.rd_exc_values[e]);
                    }
                }
                output_ptr += emit_count;
                output_remaining = length - static_cast<size_t>(output_ptr - (out.data() + current_size));
                global_pos += block_count;
            } else {
                // Fallback when dict_size == 0 or an exception slot carries an
                // out-of-range dummy left_idx in a mutated/corrupt stream.
                size_t exc_idx = 0;
                for (size_t i = 0; i < block_count; ++i) {
                    double value;

                    if (exc_idx < exception_count && scratch.rd_exc_positions[exc_idx] == i) [[unlikely]] {
                        value = std::bit_cast<double>(scratch.rd_exc_values[exc_idx]);
                        exc_idx++;
                    } else {
                        auto lidx = static_cast<uint8_t>(scratch.rd_left_indices[i]);
                        if (lidx >= dict_size) [[unlikely]]
                            throw std::runtime_error("ALP_RD decoder: dictionary index out of range");
                        uint64_t combined = shifted_dict[lidx] | (scratch.rd_right_parts[i] & right_mask);
                        value = std::bit_cast<double>(combined);
                    }

                    if (global_pos >= nToSkip) [[likely]] {
                        *output_ptr++ = value;
                        output_remaining--;
                        if (output_remaining == 0) [[unlikely]] {
                            break;
                        }
                    }
                    global_pos++;
                }
            }
        } else [[unlikely]] {
            throw std::runtime_error("ALPDecoder: unknown ALP scheme");
        }
    }

    // Fewer than requested means the stream ran out early: trim to what was
    // really decoded and REPORT it. The caller owns the decision -- a short
    // block is a corrupt block, not something to paper over here.
    if (output_remaining > 0) [[unlikely]] {
        out.resize(required - output_remaining);
    }
    return length - output_remaining;
}
