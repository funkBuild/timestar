#pragma once

#include <cstddef>

namespace timestar::docstore::simd {

// Index of the first byte in [data, data+len) that a JSON string must escape
// (a control character below 0x20, '"' or '\\'), or `len` if there is none.
//
// The canonical writer copies everything before that index verbatim, so a
// long string with nothing to escape — the usual case — is one vectorised
// scan and one memcpy. Runtime-dispatched to the best ISA available.
size_t findJsonEscape(const char* data, size_t len);

// The same scan one byte at a time: the reference findJsonEscape is held to.
inline size_t findJsonEscapeScalar(const char* data, size_t len) {
    for (size_t i = 0; i < len; ++i) {
        const auto c = static_cast<unsigned char>(data[i]);
        if (c < 0x20 || c == '"' || c == '\\') {
            return i;
        }
    }
    return len;
}

}  // namespace timestar::docstore::simd
