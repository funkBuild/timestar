#pragma once

// Vectorised scans over JSON text, each with the byte-at-a-time function it is
// held to (doc_canonical_test.cpp compares them on arbitrary bytes).
//
// Both kernels classify 64 bytes at a time into bitmasks and then work on the
// masks, so their cost does not depend on how dense the structure is. (A
// "find the next bracket" kernel restarted at every bracket measured SLOWER
// than the scalar loop on an array of small objects — one vector load per
// eight bytes of text.)

#include <cstddef>
#include <cstdint>

namespace timestar::docstore::simd {

// data[0] is '{' or '['. Returns the length of that container — the offset one
// past its matching close bracket — or 0 if the text ends first.
//
// The rule, stated as the scalar walk: a backslash escapes the byte after it;
// an unescaped quote opens or closes a string; an unescaped bracket outside a
// string moves the depth, and the walk ends when it returns to zero. On valid
// JSON that is exactly "skip this value".
size_t skipJsonContainer(const char* data, size_t len);

inline size_t skipJsonContainerScalar(const char* data, size_t len) {
    size_t depth = 0;
    bool inString = false, escaped = false;
    for (size_t i = 0; i < len; ++i) {
        const char c = data[i];
        if (escaped) {
            escaped = false;
        } else if (c == '\\') {
            escaped = true;
        } else if (c == '"') {
            inString = !inString;
        } else if (inString) {
            continue;
        } else if (c == '{' || c == '[') {
            ++depth;
        } else if (c == '}' || c == ']') {
            if (depth <= 1) {
                return depth == 1 ? i + 1 : 0;
            }
            --depth;
        }
    }
    return 0;
}

// One bit per byte of [data, data+len), set where the byte needs a string
// scanner's attention: a quote, a backslash, a control character (< 0x20) or a
// non-ASCII byte (>= 0x80). `out` receives (len + 63) / 64 words, bit i of
// word w standing for byte w*64 + i; bits past `len` are zero.
void jsonAttentionBitmap(const char* data, size_t len, uint64_t* out);

inline void jsonAttentionBitmapScalar(const char* data, size_t len, uint64_t* out) {
    for (size_t w = 0; w < (len + 63) / 64; ++w) {
        out[w] = 0;
    }
    for (size_t i = 0; i < len; ++i) {
        const auto c = static_cast<unsigned char>(data[i]);
        if (c == '"' || c == '\\' || c < 0x20 || c >= 0x80) {
            out[i >> 6] |= uint64_t{1} << (i & 63);
        }
    }
}

// Byte offset of the first occurrence of `needle` in `haystack`, or
// std::string_view::npos if absent. Vectorised two-byte filter (Highway).
size_t findSubstringPos(const char* haystack, size_t haystackLen, const char* needle, size_t needleLen);

// True if `needle` appears anywhere in `haystack`. Vectorised two-byte filter
// (Highway), held to std::string_view::find on arbitrary bytes.
bool findSubstring(const char* haystack, size_t haystackLen, const char* needle, size_t needleLen);

// True if every byte in [data, data+len) is in the standard Base64 alphabet
// ([A-Za-z0-9+/]). Vectorised range check (Highway).
bool isBase64Body(const char* data, size_t len);

}  // namespace timestar::docstore::simd
