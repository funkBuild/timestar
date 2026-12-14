#include "bool_encoder_rle.hpp"

// RLE boolean encoder.
//
// Format:
//   Byte 0: initial value (0 or 1)
//   Remaining bytes: varint-encoded run lengths (LEB128), alternating between
//   the initial value and its complement.
//
// Example: [true x 1000, false x 500, true x 200]
//   -> initial=1, runs=[1000, 500, 200]

void BoolEncoderRLE::writeVarint(AlignedBuffer& buf, uint64_t value) {
    if (value < 0x80) [[likely]] {
        buf.write<uint8_t>(static_cast<uint8_t>(value));
        return;
    }
    // Multi-byte path
    while (value >= 0x80) {
        buf.write<uint8_t>(static_cast<uint8_t>(value | 0x80));
        value >>= 7;
    }
    buf.write<uint8_t>(static_cast<uint8_t>(value));
}

uint64_t BoolEncoderRLE::readVarint(Slice& slice) {
    if (slice.bytesLeft() == 0) [[unlikely]] {
        throw std::runtime_error("BoolEncoderRLE: unexpected end of data in varint");
    }
    // Fast path: single-byte varint (value < 128) — the common case.
    const uint8_t* ptr = slice.data + slice.offset;
    uint8_t first = *ptr;
    if ((first & 0x80) == 0) [[likely]] {
        slice.offset += 1;
        return first;
    }
    // Multi-byte: decode up to 10 bytes using direct pointer access.
    uint64_t result = first & 0x7F;
    int shift = 7;
    size_t pos = 1;
    const size_t remaining = slice.bytesLeft();
    while (pos < remaining) {
        uint8_t byte = ptr[pos++];
        result |= static_cast<uint64_t>(byte & 0x7F) << shift;
        if ((byte & 0x80) == 0) {
            // Complete varint — advance slice and return
            slice.offset += pos;
            return result;
        }
        shift += 7;
        if (shift >= 64) {
            throw std::runtime_error("BoolEncoderRLE: varint overflow (>64 bits)");
        }
    }
    // Loop exited because we ran out of data mid-varint (continuation bit set)
    throw std::runtime_error("BoolEncoderRLE: truncated varint");
}

AlignedBuffer BoolEncoderRLE::encode(const std::vector<bool>& values) {
    AlignedBuffer buffer;
    encodeInto(values, buffer);
    return buffer;
}

size_t BoolEncoderRLE::encodeInto(const std::vector<bool>& values, AlignedBuffer& target) {
    const size_t startPos = target.size();
    const size_t n = values.size();

    if (n == 0) [[unlikely]] {
        return 0;
    }

    // Task #3: Pre-allocate buffer space (conservative estimate).
    target.reserve(target.size() + 1 + n / 4);

#ifdef __GLIBCXX__
    // -----------------------------------------------------------------------
    // GCC libstdc++ fast path: access the packed word storage directly.
    //
    // In libstdc++, std::vector<bool>::iterator is a _Bit_iterator whose
    // members _M_p (pointer to unsigned long word) and _M_offset (bit index
    // within that word) give us direct access to the underlying storage.
    // Each word is an unsigned long (64 bits on x86-64).
    //
    // Algorithm: XOR each word with the "expected" pattern for the current
    // run value.  If XOR == 0 the entire word continues the run.  Otherwise
    // __builtin_ctzll finds the bit position of the first transition.
    // -----------------------------------------------------------------------
    static_assert(sizeof(unsigned long) == 8, "Word-level RLE encode assumes 64-bit unsigned long");

    auto it = values.begin();
    const unsigned long* wordPtr = it._M_p;
    const unsigned int bitOff = it._M_offset;  // 0 for a fresh vector

    // Local staging buffer avoids per-run AlignedBuffer::write capacity checks.
    // A single 64-bit word can emit at most 1 multi-byte varint (<=10 bytes) +
    // 63 single-byte varints = 73 bytes, so flushing when used >= 900 leaves
    // plenty of headroom in a 1024-byte stack buffer.
    uint8_t chunk[1024];
    uint8_t* outPtr = chunk;
    auto flushChunk = [&]() {
        if (outPtr != chunk) {
            target.write_array(chunk, static_cast<size_t>(outPtr - chunk));
            outPtr = chunk;
        }
    };
    auto emitVarint = [&](uint64_t v) {
        if (v < 0x80) [[likely]] {
            *outPtr++ = static_cast<uint8_t>(v);
        } else {
            while (v >= 0x80) {
                *outPtr++ = static_cast<uint8_t>(v | 0x80);
                v >>= 7;
            }
            *outPtr++ = static_cast<uint8_t>(v);
        }
    };

    // Write the initial value byte.
    uint64_t prevBit = values[0] ? 1ULL : 0ULL;
    *outPtr++ = static_cast<uint8_t>(prevBit);

    uint64_t runLength = 0;

    // Number of full 64-bit words that contain our bits (accounting for offset).
    const size_t totalBits = n + bitOff;  // bits from wordPtr[0] onward
    const size_t fullWords = totalBits / 64;
    const unsigned int tailBits = totalBits % 64;  // leftover bits in last word

    for (size_t w = 0; w < fullWords; ++w) {
        const uint64_t word = wordPtr[w];
        unsigned int lowBit = 0;
        uint64_t transitions;
        if (w == 0 && bitOff != 0) [[unlikely]] {
            lowBit = bitOff;
            // Bit bitOff is values[0] == prevBit, so transitions can only occur at > bitOff.
            transitions = (bitOff < 63) ? ((word ^ (word << 1)) & (~0ULL << (bitOff + 1))) : 0ULL;
        } else {
            // Bit i transitions from bit (i-1) (or prevBit for i==0) iff set in transitions.
            transitions = word ^ ((word << 1) | prevBit);
        }
        prevBit = word >> 63;

        if (transitions == 0) {
            runLength += (64U - lowBit);
            continue;
        }

        if (outPtr >= chunk + 900) [[unlikely]] {
            flushChunk();
        }

        // First transition in the word finishes runLength (which may span multiple words).
        unsigned int tz = static_cast<unsigned int>(__builtin_ctzll(transitions));
        runLength += (tz - lowBit);
        emitVarint(runLength);
        unsigned int pos = tz;
        transitions &= transitions - 1;

        // Every subsequent run inside the same 64-bit word has length in [1, 63] (< 0x80).
        while (transitions != 0) {
            tz = static_cast<unsigned int>(__builtin_ctzll(transitions));
            *outPtr++ = static_cast<uint8_t>(tz - pos);
            pos = tz;
            transitions &= transitions - 1;
        }
        runLength = 64U - pos;
    }

    // Handle the tail (partial last word).
    if (tailBits > 0) {
        const uint64_t word = wordPtr[fullWords];
        const unsigned int lowBit = (fullWords == 0) ? bitOff : 0U;
        const uint64_t validMask = (1ULL << tailBits) - 1ULL;  // tailBits in [1, 63]
        uint64_t transitions;
        if (fullWords == 0 && bitOff != 0) [[unlikely]] {
            transitions = (bitOff + 1 < tailBits) ? ((word ^ (word << 1)) & validMask & (~0ULL << (bitOff + 1))) : 0ULL;
        } else if (fullWords == 0) {
            transitions = (word ^ ((word << 1) | prevBit)) & validMask & ~1ULL;
        } else {
            transitions = (word ^ ((word << 1) | prevBit)) & validMask;
        }

        if (transitions == 0) {
            runLength += (tailBits - lowBit);
        } else {
            if (outPtr >= chunk + 900) [[unlikely]] {
                flushChunk();
            }
            unsigned int tz = static_cast<unsigned int>(__builtin_ctzll(transitions));
            runLength += (tz - lowBit);
            emitVarint(runLength);
            unsigned int pos = tz;
            transitions &= transitions - 1;

            while (transitions != 0) {
                tz = static_cast<unsigned int>(__builtin_ctzll(transitions));
                *outPtr++ = static_cast<uint8_t>(tz - pos);
                pos = tz;
                transitions &= transitions - 1;
            }
            runLength = tailBits - pos;
        }
    }

    // Write the final run.
    if (outPtr >= chunk + 1000) [[unlikely]] {
        flushChunk();
    }
    emitVarint(runLength);
    flushChunk();

#else
    // -----------------------------------------------------------------------
    // Portable fallback: per-element proxy access.
    // -----------------------------------------------------------------------
    bool currentValue = values[0];
    target.write<uint8_t>(currentValue ? 1 : 0);

    uint64_t runLength = 1;
    for (size_t i = 1; i < n; ++i) {
        if (static_cast<bool>(values[i]) == currentValue) {
            ++runLength;
        } else {
            writeVarint(target, runLength);
            currentValue = !currentValue;
            runLength = 1;
        }
    }
    writeVarint(target, runLength);
#endif

    return target.size() - startPos;
}

size_t BoolEncoderRLE::decode(Slice& encoded, size_t nToSkip, size_t length, std::vector<bool>& out) {
    if (length == 0) [[unlikely]]
        return 0;

    bool currentValue = encoded.read<uint8_t>() != 0;

    // Track leftover from a run that straddles the skip/emit boundary.
    size_t leftover = 0;

    // Phase 1: Skip nToSkip values by consuming runs without emitting.
    while (nToSkip > 0 && encoded.bytesLeft() > 0) {
        uint64_t runLen = readVarint(encoded);
        if (runLen <= nToSkip) {
            // Entire run consumed by skip
            nToSkip -= runLen;
            currentValue = !currentValue;
        } else {
            // Run partially overlaps: skip the front, keep the tail for emit
            leftover = static_cast<size_t>(runLen) - nToSkip;
            nToSkip = 0;
        }
    }

    // Pre-size the output vector: reserve then resize in one shot.
    const size_t basePos = out.size();
    out.reserve(basePos + length);
    out.resize(basePos + length);
    size_t writePos = basePos;

#ifdef __GLIBCXX__
    // Direct 64-bit word accumulator onto libstdc++'s packed vector<bool> storage.
    // Eliminates per-run std::fill overhead (critical for dense ~2-bit runs).
    static_assert(sizeof(unsigned long) == 8, "Word-level RLE decode assumes 64-bit unsigned long");
    auto outIt = out.begin() + static_cast<std::ptrdiff_t>(basePos);
    unsigned long* wordPtr = outIt._M_p;
    unsigned int bitOff = outIt._M_offset;
    uint64_t curWord = (bitOff > 0) ? (static_cast<uint64_t>(*wordPtr) & ((1ULL << bitOff) - 1ULL)) : 0ULL;

    auto emitBits = [&](size_t count, bool val) {
        const unsigned int space = 64U - bitOff;
        if (count < space) {
            if (val) {
                curWord |= ((1ULL << count) - 1ULL) << bitOff;
            }
            bitOff += static_cast<unsigned int>(count);
            return;
        }
        if (val) {
            curWord |= (~0ULL << bitOff);
        }
        *wordPtr++ = curWord;
        count -= space;

        const uint64_t fillWord = val ? ~0ULL : 0ULL;
        const size_t full = count >> 6;
        if (full > 0) {
            std::fill_n(wordPtr, full, static_cast<unsigned long>(fillWord));
            wordPtr += full;
            count &= 63U;
        }
        curWord = (val && count > 0) ? ((1ULL << count) - 1ULL) : 0ULL;
        bitOff = static_cast<unsigned int>(count);
    };

    if (leftover > 0) {
        const size_t toEmit = std::min(leftover, length);
        emitBits(toEmit, currentValue);
        writePos += toEmit;
        length -= toEmit;
        currentValue = !currentValue;
    }

    const uint8_t* ptr = encoded.data + encoded.offset;
    const uint8_t* const end = encoded.data + encoded.length_;
    while (length > 0 && ptr < end) {
        uint64_t runLen;
        const uint8_t first = *ptr;
        if ((first & 0x80) == 0) [[likely]] {
            runLen = first;
            ++ptr;
        } else {
            encoded.offset = static_cast<size_t>(ptr - encoded.data);
            runLen = readVarint(encoded);
            ptr = encoded.data + encoded.offset;
        }
        const size_t toEmit = std::min(static_cast<size_t>(runLen), length);
        emitBits(toEmit, currentValue);
        writePos += toEmit;
        length -= toEmit;
        currentValue = !currentValue;
    }
    encoded.offset = static_cast<size_t>(ptr - encoded.data);

    if (bitOff > 0) {
        *wordPtr = (*wordPtr & (~0UL << bitOff)) | static_cast<unsigned long>(curWord);
    }
#else
    // Phase 2a: Emit leftover from the straddling run (if any).
    if (leftover > 0) {
        const size_t toEmit = std::min(leftover, length);
        std::fill(out.begin() + writePos, out.begin() + writePos + toEmit, currentValue);
        writePos += toEmit;
        length -= toEmit;
        currentValue = !currentValue;
    }

    // Phase 2b: Emit remaining runs using bulk std::fill.
    while (length > 0 && encoded.bytesLeft() > 0) {
        uint64_t runLen = readVarint(encoded);
        const size_t toEmit = std::min(static_cast<size_t>(runLen), length);
        std::fill(out.begin() + writePos, out.begin() + writePos + toEmit, currentValue);
        writePos += toEmit;
        length -= toEmit;
        currentValue = !currentValue;
    }
#endif

    // A short stream used to throw from here. It now trims and REPORTS instead,
    // so every decoder signals a shortfall the same way and the block-level
    // caller makes one decision for all of them. (Throwing from inside one
    // decoder while the others silently trimmed was the inconsistency that let
    // the string desync go unnoticed.)
    const size_t produced = writePos - basePos;
    if (writePos != out.size()) {
        out.resize(writePos);
    }
    return produced;
}

void BoolEncoderRLE::decodeToDouble(Slice& encoded, size_t nToSkip, size_t length, std::vector<double>& out) {
    if (length == 0) [[unlikely]]
        return;

    bool currentValue = encoded.read<uint8_t>() != 0;

    // Track leftover from a run that straddles the skip/emit boundary.
    size_t leftover = 0;

    // Phase 1: Skip nToSkip values by consuming runs without emitting.
    while (nToSkip > 0 && encoded.bytesLeft() > 0) {
        uint64_t runLen = readVarint(encoded);
        if (runLen <= nToSkip) {
            nToSkip -= runLen;
            currentValue = !currentValue;
        } else {
            leftover = static_cast<size_t>(runLen) - nToSkip;
            nToSkip = 0;
        }
    }

    // Pre-size the output vector, then bulk-fill 1.0/0.0 per run.
    const size_t basePos = out.size();
    out.resize(basePos + length);
    double* __restrict__ dst = out.data() + basePos;
    size_t writePos = 0;

    // Phase 2a: Emit leftover from the straddling run (if any).
    if (leftover > 0) {
        const size_t toEmit = std::min(leftover, length);
        std::fill_n(dst + writePos, toEmit, currentValue ? 1.0 : 0.0);
        writePos += toEmit;
        length -= toEmit;
        currentValue = !currentValue;
    }

    // Phase 2b: Emit remaining runs using bulk fill.
    while (length > 0 && encoded.bytesLeft() > 0) {
        uint64_t runLen = readVarint(encoded);
        const size_t toEmit = std::min(static_cast<size_t>(runLen), length);
        std::fill_n(dst + writePos, toEmit, currentValue ? 1.0 : 0.0);
        writePos += toEmit;
        length -= toEmit;
        currentValue = !currentValue;
    }

    if (length != 0) {
        throw std::runtime_error("BoolEncoderRLE::decodeToDouble: emitted " + std::to_string(writePos) +
                                 " values, expected " + std::to_string(out.size() - basePos));
    }
}
