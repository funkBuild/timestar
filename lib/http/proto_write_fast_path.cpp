// proto_write_fast_path.cpp — Arena-parsed, zero-intermediate-copy protobuf write path.
//
// This translation unit includes timestar.pb.h and MUST be compiled as part of
// libtimestar_proto_conv (NOT libtimestar) to avoid ODR violations.
//
// Optimizations over the generic parseWriteRequest():
// 1. Arena allocation: all proto sub-messages bulk-allocated, bulk-freed
// 2. Direct type branching: WriteField::typed_values_case() gives us the type
//    at parse time — no heuristic detection needed
// 3. Zero intermediate copies: we go directly from proto arrays to FastFieldInsert
//    vectors, never building an intermediate MultiWritePoint
// 4. Packed timestamp memcpy: proto packed uint64 fields store values contiguously;
//    we copy them in one shot via memcpy instead of per-element push_back
// 5. Pre-computed series keys: built inline for each field insert, ready for
//    shard routing without recomputation in the handler

#include "proto_write_fast_path.hpp"

// For kMaxCompressedPointsPerWritePoint / compressedTimestampDecodeBound —
// the shared safety bound both protobuf write parsers must agree on.
#include "proto_converters.hpp"

#include "timestar.pb.h"

// Compression decoders for Approach B compressed proto fields
// (compressed_timestamps / compressed_alp / compressed_rle /
//  compressed_zstd / compressed_ffor). Mirrors parseWriteRequest in
// proto_converters.cpp — both parsers must agree on the wire contract.
#include "../encoding/bool_encoder_rle.hpp"
#include "../encoding/float_encoder.hpp"
#include "../encoding/integer_encoder.hpp"
#include "../encoding/string_encoder.hpp"

#include <google/protobuf/arena.h>

#include <cstring>
#include <stdexcept>
#include <string>

namespace timestar::proto {

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// Series-key construction uses the canonical timestar::buildSeriesKey
// from lib/utils/series_key.hpp (identical implementation; previously
// duplicated here as a file-local static).

// Fast name validation — same rules as HttpWriteHandler::validateName.
// Names may contain any byte except NUL (the index KV-key separator).  All
// structural series-key characters (',', '=', ' ', '"', '\\') are backslash-
// escaped by timestar::buildSeriesKey, so spaces and symbols are allowed.
// Returns true if valid, false otherwise.
static bool isValidName(const std::string& s) {
    return !s.empty() && std::memchr(s.data(), '\0', s.size()) == nullptr;
}

// Tag values: same rule — any byte except NUL.
static bool isValidTagValue(const std::string& s) {
    return !s.empty() && std::memchr(s.data(), '\0', s.size()) == nullptr;
}

// ---------------------------------------------------------------------------
// Fast-path parser
// ---------------------------------------------------------------------------

FastPathResult parseWriteRequestFast(const void* data, size_t size, uint64_t defaultTimestampNs) {
    // Reuse a shard-local initial arena buffer so typical protobuf write
    // batches avoid dozens of small malloc/free calls during arena growth.
    static thread_local std::vector<char> initialArenaBuf(256 * 1024);
    google::protobuf::ArenaOptions arenaOpts;
    arenaOpts.initial_block = initialArenaBuf.data();
    arenaOpts.initial_block_size = initialArenaBuf.size();
    arenaOpts.start_block_size = 64 * 1024;
    arenaOpts.max_block_size = 1024 * 1024;
    google::protobuf::Arena arena(arenaOpts);
    auto* request = google::protobuf::Arena::CreateMessage<::timestar_pb::WriteRequest>(&arena);

    if (size > static_cast<size_t>(INT_MAX)) {
        throw std::runtime_error("Protobuf payload too large");
    }
    if (!request->ParseFromArray(data, static_cast<int>(size))) {
        throw std::runtime_error("Failed to parse WriteRequest protobuf");
    }

    FastPathResult result;
    // Estimate: average 2 fields per write point. Clamp the speculative
    // reserve — writes_size is client-controlled and FastFieldInsert is
    // ~264 bytes, so an unclamped reserve from a garbage count could commit
    // gigabytes before any validation runs. push_back grows past the clamp.
    result.inserts.reserve(std::min<size_t>(static_cast<size_t>(request->writes_size()) * 2, 65536));

    // Request-wide decoded budgets, charged for every materialization: decoded
    // compressed timestamps, uncompressed (packed) timestamps, values of every
    // type, replicated/generated timestamps, and decompressed string bytes.
    // The per-write-point cap bounds one point group but not their sum, and a
    // points-only budget does not bound BYTES (packed varints cost ~1 wire
    // byte per 8-byte decoded value; zstd string fields decompress to up to
    // 256 MB while contributing almost nothing to the point count). Every
    // decoded unit is held simultaneously in `result.inserts` before anything
    // reaches a store, so these budgets are the request's real memory bound.
    const size_t maxPointsPerRequest = kMaxDecodedPointsPerWriteRequest;
    const size_t maxBytesPerRequest = kMaxDecodedBytesPerWriteRequest;
    size_t decodedPointBudget = 0;
    size_t decodedByteBudget = 0;
    // Charge `points`/`bytes` against the request budgets. Returns false once
    // either budget is exceeded; the caller rejects the current unit (field or
    // whole write point) with a recorded error — never a silent truncation.
    auto chargeBudget = [&](size_t points, size_t bytes) -> bool {
        decodedPointBudget += points;
        decodedByteBudget += bytes;
        if (decodedPointBudget > maxPointsPerRequest || decodedByteBudget > maxBytesPerRequest) {
            if (result.errors.size() < 10) {
                result.errors.push_back("write request decodes to more than " + std::to_string(maxPointsPerRequest) +
                                        " points or " + std::to_string(maxBytesPerRequest) +
                                        " bytes in total (request-wide decode budget)");
            }
            return false;
        }
        return true;
    };

    for (int wpIdx = 0; wpIdx < request->writes_size(); ++wpIdx) {
        const auto& wp = request->writes(wpIdx);

        // Validate measurement name
        const std::string& measurement = wp.measurement();
        if (!isValidName(measurement)) {
            ++result.failedWrites;
            if (result.errors.size() < 10) {
                result.errors.push_back("Invalid measurement name: '" + measurement + "'");
            }
            continue;
        }

        // Extract and validate tags into a sorted std::map
        std::map<std::string, std::string> tags;
        bool tagsValid = true;
        for (const auto& [k, v] : wp.tags()) {
            if (!isValidName(k)) {
                tagsValid = false;
                if (result.errors.size() < 10) {
                    result.errors.push_back("Invalid tag key: '" + k + "'");
                }
                break;
            }
            if (!isValidTagValue(v)) {
                tagsValid = false;
                if (result.errors.size() < 10) {
                    result.errors.push_back("Invalid tag value for '" + k + "': '" + v + "'");
                }
                break;
            }
            tags[k] = v;
        }
        if (!tagsValid) {
            ++result.failedWrites;
            continue;
        }

        // Extract timestamps — use packed field for efficient memcpy.
        // Proto packed uint64 fields store values contiguously in memory.
        // Wrapped once in a shared_ptr so every field of this write point can
        // reference the same allocation instead of copying per field.
        // Approach B: a non-empty compressed_timestamps field takes priority
        // over the repeated field (FFOR compressed, same as parseWriteRequest).
        std::shared_ptr<const std::vector<uint64_t>> sharedTimestamps;
        if (!wp.compressed_timestamps().empty()) {
            const auto& ct = wp.compressed_timestamps();
            std::vector<uint64_t> timestamps;
            bool tsDecodeOk = true;
            try {
                Slice tsSlice(reinterpret_cast<const uint8_t*>(ct.data()), ct.size());
                // Decode the TRUE value count carried in the FFOR block headers
                // (same contract as parseWriteRequest). The bound only guards
                // against decompression bombs; the over-limit check below turns
                // an oversized payload into a per-point error instead of a
                // silently truncated prefix.
                const size_t maxCount = compressedTimestampDecodeBound(ct.size());
                IntegerEncoder::decode(tsSlice, static_cast<unsigned int>(maxCount), timestamps);
            } catch (const std::exception& e) {
                tsDecodeOk = false;
                if (result.errors.size() < 10) {
                    result.errors.push_back("Corrupt compressed timestamps: " + std::string(e.what()));
                }
            }
            // A non-empty compressed payload must yield at least one timestamp;
            // zero decoded values means truncated/corrupt data (the decoder
            // silently stops on a short trailing fragment). Falling through to
            // generated default timestamps would silently misplace the data.
            if (tsDecodeOk && timestamps.empty()) {
                tsDecodeOk = false;
                if (result.errors.size() < 10) {
                    result.errors.push_back("Corrupt compressed timestamps: decoded to zero timestamps");
                }
            }
            // Over-limit: the stream encodes more points than the server allows
            // per write point (decode stopped at limit + 1). Storing what was
            // decoded would silently drop the rest, so reject the whole point.
            if (tsDecodeOk && timestamps.size() > kMaxCompressedPointsPerWritePoint) {
                tsDecodeOk = false;
                if (result.errors.size() < 10) {
                    result.errors.push_back("compressed_timestamps decodes to more than " +
                                            std::to_string(kMaxCompressedPointsPerWritePoint) +
                                            " values (max points per write point)");
                }
            }
            // ...and enforce the REQUEST-wide budgets, not just per-point caps.
            if (tsDecodeOk && !chargeBudget(timestamps.size(), timestamps.size() * sizeof(uint64_t))) {
                tsDecodeOk = false;
            }
            if (!tsDecodeOk) {
                ++result.failedWrites;
                continue;  // skip the whole point — no usable timestamps
            }
            // Drop any slack before the vector becomes long-lived. The decode
            // reserve is sized from an upper bound, and moving into the shared_ptr
            // PRESERVES capacity -- so without this, every series retains its
            // over-reserved buffer for as long as the write is in flight, which
            // at high cardinality is per-series resident waste rather than a
            // transient spike.
            if (timestamps.capacity() > timestamps.size()) {
                timestamps.shrink_to_fit();
            }
            sharedTimestamps = std::make_shared<const std::vector<uint64_t>>(std::move(timestamps));
        } else {
            const int tsCount = wp.timestamps_size();
            if (tsCount > 0) {
                // Charge the budgets on this branch too: packed varint uint64s
                // cost as little as ONE wire byte each but 8 bytes decoded, so
                // a 64 MB body can carry ~67M timestamps (>1 GB with the
                // arena's RepeatedField copy) — the exact bad_alloc class the
                // budgets exist to prevent. Same per-point cap as the
                // compressed branch for consistency.
                if (static_cast<size_t>(tsCount) > kMaxCompressedPointsPerWritePoint ||
                    !chargeBudget(static_cast<size_t>(tsCount), static_cast<size_t>(tsCount) * sizeof(uint64_t))) {
                    if (static_cast<size_t>(tsCount) > kMaxCompressedPointsPerWritePoint && result.errors.size() < 10) {
                        result.errors.push_back("write point carries more than " +
                                                std::to_string(kMaxCompressedPointsPerWritePoint) +
                                                " timestamps (max points per write point)");
                    }
                    ++result.failedWrites;
                    continue;  // skip the whole point — no usable timestamps
                }
                // Range-construct directly from packed protobuf data (single memcpy, no zero-fill).
                const auto* tsPtr = wp.timestamps().data();
                std::vector<uint64_t> timestamps(tsPtr, tsPtr + tsCount);
                sharedTimestamps = std::make_shared<const std::vector<uint64_t>>(std::move(timestamps));
            }
        }

        // Pre-build the measurement+tags prefix once per write point.
        // Individual fields will append " fieldName" to get the full series key.
        std::string seriesKeyPrefix;
        {
            size_t prefixSize = measurement.size();
            for (const auto& [k, v] : tags) {
                prefixSize += 1 + k.size() + 1 + v.size();
            }
            seriesKeyPrefix.reserve(prefixSize);
            seriesKeyPrefix = measurement;
            for (const auto& [k, v] : tags) {
                seriesKeyPrefix += ',';
                seriesKeyPrefix += k;
                seriesKeyPrefix += '=';
                seriesKeyPrefix += v;
            }
        }

        // Wrap the validated tag map once; all fields of this point share it.
        auto sharedTags = std::make_shared<const std::map<std::string, std::string>>(std::move(tags));

        // Per-count caches for the replicated / generated timestamp cases so
        // multiple fields with the same value count share one allocation.
        std::shared_ptr<const std::vector<uint64_t>> replicatedTs;
        std::shared_ptr<const std::vector<uint64_t>> generatedTs;

        // Track per-point field count for totalPoints accounting
        int fieldsProcessed = 0;

        // Value count used to size compressed-value decodes — the timestamp
        // count, exactly like parseWriteRequest uses mwp.timestamps.size().
        const size_t tsDecodeCount = sharedTimestamps ? sharedTimestamps->size() : 0;

        for (const auto& [fieldName, writeField] : wp.fields()) {
            // Validate field name
            if (!isValidName(fieldName)) {
                if (result.errors.size() < 10) {
                    result.errors.push_back("Invalid field name: '" + fieldName + "'");
                }
                continue;  // skip this field, not the whole point
            }

            FastFieldInsert ffi;
            ffi.measurement = measurement;
            ffi.fieldName = fieldName;

            // Build series key from prefix
            ffi.seriesKey.reserve(seriesKeyPrefix.size() + 1 + fieldName.size());
            ffi.seriesKey = seriesKeyPrefix;
            ffi.seriesKey += ' ';
            ffi.seriesKey += fieldName;

            // Records a per-field decode error (capped list) — the field is
            // skipped; if every field of the point fails, the point counts
            // as a failed write via the fieldsProcessed check below.
            auto recordDecodeError = [&result, &fieldName](const char* what) {
                if (result.errors.size() < 10) {
                    result.errors.push_back("Field '" + fieldName + "': failed to decode compressed values: " + what);
                }
            };

            // Branch on typed_values_case — the type is known from the proto oneof.
            // Each type checks the Approach B compressed field first (non-empty
            // compressed bytes take priority, per proto/timestar.proto); the
            // uncompressed branches are byte-identical to the original fast path.
            switch (writeField.typed_values_case()) {
                case ::timestar_pb::WriteField::kDoubleValues: {
                    const auto& dv = writeField.double_values();
                    if (!dv.compressed_alp().empty()) {
                        ffi.type = FastFieldInsert::Type::DOUBLE;
                        try {
                            const auto& c = dv.compressed_alp();
                            CompressedSlice cs(reinterpret_cast<const uint8_t*>(c.data()), c.size());
                            FloatDecoder::decode(cs, 0, tsDecodeCount, ffi.doubleValues);
                        } catch (const std::exception& e) {
                            recordDecodeError(e.what());
                            continue;
                        }
                        if (ffi.doubleValues.empty()) {
                            recordDecodeError("compressed payload decoded to zero values");
                            continue;
                        }
                        break;
                    }
                    const auto& vals = dv.values();
                    const int valCount = vals.size();
                    if (valCount == 0)
                        continue;

                    ffi.type = FastFieldInsert::Type::DOUBLE;
                    // Assign directly from packed doubles (single memcpy, no zero-fill).
                    ffi.doubleValues.assign(vals.data(), vals.data() + valCount);
                    break;
                }
                case ::timestar_pb::WriteField::kBoolValues: {
                    const auto& bv = writeField.bool_values();
                    if (!bv.compressed_rle().empty()) {
                        ffi.type = FastFieldInsert::Type::BOOL;
                        try {
                            const auto& c = bv.compressed_rle();
                            Slice bSlice(reinterpret_cast<const uint8_t*>(c.data()), c.size());
                            std::vector<bool> boolVec;
                            BoolEncoderRLE::decode(bSlice, 0, tsDecodeCount, boolVec);
                            ffi.boolValues.reserve(boolVec.size());
                            for (bool b : boolVec) {
                                ffi.boolValues.push_back(b ? 1 : 0);
                            }
                        } catch (const std::exception& e) {
                            recordDecodeError(e.what());
                            continue;
                        }
                        if (ffi.boolValues.empty()) {
                            recordDecodeError("compressed payload decoded to zero values");
                            continue;
                        }
                        break;
                    }
                    const auto& vals = bv.values();
                    const int valCount = vals.size();
                    if (valCount == 0)
                        continue;

                    ffi.type = FastFieldInsert::Type::BOOL;
                    ffi.boolValues.reserve(static_cast<size_t>(valCount));
                    for (int i = 0; i < valCount; ++i) {
                        ffi.boolValues.push_back(vals.Get(i) ? 1 : 0);
                    }
                    break;
                }
                case ::timestar_pb::WriteField::kStringValues: {
                    const auto& sv = writeField.string_values();
                    if (!sv.compressed_zstd().empty()) {
                        ffi.type = FastFieldInsert::Type::STRING;
                        try {
                            const auto& c = sv.compressed_zstd();
                            Slice sSlice(reinterpret_cast<const uint8_t*>(c.data()), c.size());
                            // Count rule (same as parseWriteRequest): explicit
                            // count field wins; fall back to timestamp count.
                            size_t count = sv.count() > 0 ? sv.count() : tsDecodeCount;
                            StringEncoder::decode(sSlice, count, ffi.stringValues);
                        } catch (const std::exception& e) {
                            recordDecodeError(e.what());
                            continue;
                        }
                        if (ffi.stringValues.empty()) {
                            recordDecodeError("compressed payload decoded to zero values");
                            continue;
                        }
                        break;
                    }
                    const auto& vals = sv.values();
                    const int valCount = vals.size();
                    if (valCount == 0)
                        continue;

                    ffi.type = FastFieldInsert::Type::STRING;
                    ffi.stringValues.reserve(static_cast<size_t>(valCount));
                    for (int i = 0; i < valCount; ++i) {
                        ffi.stringValues.push_back(vals.Get(i));
                    }
                    break;
                }
                case ::timestar_pb::WriteField::kInt64Values: {
                    const auto& iv = writeField.int64_values();
                    if (!iv.compressed_ffor().empty()) {
                        ffi.type = FastFieldInsert::Type::INTEGER;
                        try {
                            const auto& c = iv.compressed_ffor();
                            Slice iSlice(reinterpret_cast<const uint8_t*>(c.data()), c.size());
                            std::vector<uint64_t> decoded;
                            IntegerEncoder::decode(iSlice, static_cast<unsigned int>(tsDecodeCount), decoded);
                            ffi.integerValues.reserve(decoded.size());
                            // Reverse zigzag: the encoder zigzag'd int64 -> uint64 before FFOR
                            for (auto v : decoded) {
                                ffi.integerValues.push_back(static_cast<int64_t>((v >> 1) ^ -(v & 1)));
                            }
                        } catch (const std::exception& e) {
                            recordDecodeError(e.what());
                            continue;
                        }
                        if (ffi.integerValues.empty()) {
                            recordDecodeError("compressed payload decoded to zero values");
                            continue;
                        }
                        break;
                    }
                    const auto& vals = iv.values();
                    const int valCount = vals.size();
                    if (valCount == 0)
                        continue;

                    ffi.type = FastFieldInsert::Type::INTEGER;
                    // Assign directly from packed int64s (single memcpy, no zero-fill).
                    ffi.integerValues.assign(vals.data(), vals.data() + valCount);
                    break;
                }
                default:
                    // Unset oneof — skip this field
                    continue;
            }

            // Determine value count and retained bytes for this field
            size_t valueCount = 0;
            size_t valueBytes = 0;
            switch (ffi.type) {
                case FastFieldInsert::Type::DOUBLE:
                    valueCount = ffi.doubleValues.size();
                    valueBytes = valueCount * sizeof(double);
                    break;
                case FastFieldInsert::Type::BOOL:
                    valueCount = ffi.boolValues.size();
                    valueBytes = valueCount;  // stored as bytes
                    break;
                case FastFieldInsert::Type::STRING:
                    valueCount = ffi.stringValues.size();
                    // Decompressed string payloads are the dominant bytes-hole:
                    // a compressed_zstd field can expand to up to 256 MB while
                    // contributing almost nothing to the point count.
                    for (const auto& s : ffi.stringValues) {
                        valueBytes += sizeof(std::string) + s.capacity();
                    }
                    break;
                case FastFieldInsert::Type::INTEGER:
                    valueCount = ffi.integerValues.size();
                    valueBytes = valueCount * sizeof(int64_t);
                    break;
            }

            // Charge values against the request budgets. This is what bounds
            // per-field materializations the timestamp charge cannot see:
            // uncompressed value arrays, decompressed strings, and the
            // replicated/generated timestamp cases below (tsAvail 0 or 1 with
            // an unbounded per-field value count). One over-budget field is
            // skipped whole — never truncated — and the client sees a partial
            // failure with the budget error.
            if (!chargeBudget(valueCount, valueBytes)) {
                continue;
            }

            // Resolve timestamps for this field (shared_ptr assignment, no copy):
            // - If timestamps match value count, share them directly
            // - If single timestamp, replicate for all values
            // - If no timestamps, generate from defaultTimestampNs
            const size_t tsAvail = sharedTimestamps ? sharedTimestamps->size() : 0;
            if (tsAvail == valueCount) {
                ffi.timestamps = sharedTimestamps;
            } else if (tsAvail == 1) {
                // Replicate the single timestamp; reuse the allocation across
                // fields with the same value count. The materialized array is
                // charged as bytes (its point count is already charged above).
                if (!replicatedTs || replicatedTs->size() != valueCount) {
                    if (!chargeBudget(0, valueCount * sizeof(uint64_t))) {
                        continue;
                    }
                    replicatedTs = std::make_shared<const std::vector<uint64_t>>(valueCount, (*sharedTimestamps)[0]);
                }
                ffi.timestamps = replicatedTs;
            } else if (tsAvail == 0) {
                // No timestamps provided — generate from default, 1ms apart;
                // reuse the allocation across fields with the same value count.
                if (!generatedTs || generatedTs->size() != valueCount) {
                    if (!chargeBudget(0, valueCount * sizeof(uint64_t))) {
                        continue;
                    }
                    std::vector<uint64_t> gen;
                    gen.reserve(valueCount);
                    uint64_t ts = defaultTimestampNs;
                    for (size_t i = 0; i < valueCount; ++i) {
                        gen.push_back(ts);
                        ts += 1'000'000;  // 1ms
                    }
                    generatedTs = std::make_shared<const std::vector<uint64_t>>(std::move(gen));
                }
                ffi.timestamps = generatedTs;
            } else {
                // Timestamp count mismatch — validation error for this field
                if (result.errors.size() < 10) {
                    result.errors.push_back("Field '" + fieldName + "' has " + std::to_string(valueCount) +
                                            " values but " + std::to_string(tsAvail) + " timestamps");
                }
                continue;
            }

            // Share tags by pointer — all fields of this point reference the
            // same immutable map allocation.
            ffi.tags = sharedTags;

            result.totalPoints += static_cast<int64_t>(ffi.timestamps->size());
            ++fieldsProcessed;
            result.inserts.push_back(std::move(ffi));
        }

        // If no fields were processed, count as failed write
        if (fieldsProcessed == 0 && wp.fields_size() > 0) {
            ++result.failedWrites;
        }
    }

    return result;
}

}  // namespace timestar::proto
