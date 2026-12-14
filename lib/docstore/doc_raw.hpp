#pragma once

// Reading canonical JSON text without building a DOM.
//
// Everything the store holds is the output of writeJson (doc_json.hpp): compact,
// keys unique within an object, one spelling for every string and number. These
// helpers walk that text directly. They are the basis of the matcher's raw
// route, of index-entry extraction, and of the write path's "already canonical"
// fast path.
//
// They never guess. Text that stops being JSON part-way through a walk, or a
// construct they do not handle, is reported as Unsupported / nullptr / false,
// and the caller falls back to parsing.

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore::raw {

// p at an opening quote. Returns the position just past the closing quote, or nullptr.
const char* skipString(const char* p, const char* end);

// p at the first byte of a value. Returns the position just past it, or
// nullptr. Nested values are skipped with a vectorised scan for the bytes that
// can change the nesting depth.
const char* skipValue(const char* p, const char* end);
// The same, one byte at a time: the reference skipValue is held to.
const char* skipValueScalar(const char* p, const char* end);

enum class Kind : uint8_t { Missing, Null, False, True, Number, String, Container, Unsupported };

struct Value {
    Kind kind = Kind::Missing;
    // Number: its digits. String: the bytes between the quotes, still escaped.
    // Container: the whole object / array text.
    std::string_view text;
};

// The value at a path, mirroring getPath() (doc_json.hpp). Each segment is the
// key as it appears in canonical text, quotes included (`"seg"`). A path that
// walks through an array is Unsupported (index / "length" semantics are left
// to the DOM).
Value lookup(std::string_view json, const std::vector<std::string>& quotedSegments);

// Undoes exactly the escapes the canonical writer produces. False for anything else.
bool unescapeCanonical(std::string_view in, std::string& out);

// A raw String value as its unescaped bytes. `scratch` is used only when the
// text contains an escape. nullopt if it holds an escape the writer never emits.
std::optional<std::string_view> stringBytes(const Value& value, std::string& scratch);

// A raw Number value as a double. nullopt if the token is not a number.
std::optional<double> numberValue(const Value& value);

// Calls fn(element) for each element of the array whose text is `array`
// (starting at '[' and ending at ']'). Returns false if the text is not a
// well-formed array. Stops early (returning true) if fn returns false.
template <class Fn>
bool forEachElement(std::string_view array, Fn&& fn) {
    const char* p = array.data();
    const char* const end = p + array.size();
    if (p >= end || *p != '[') {
        return false;
    }
    ++p;
    if (p < end && *p == ']') {
        return p + 1 == end;
    }
    while (p < end) {
        const char* e = skipValue(p, end);
        if (!e || e == p || e >= end) {
            return false;
        }
        if (!fn(std::string_view(p, static_cast<size_t>(e - p)))) {
            return true;
        }
        if (*e == ']') {
            return e + 1 == end;
        }
        if (*e != ',') {
            return false;
        }
        p = e + 1;
    }
    return false;
}

}  // namespace timestar::docstore::raw
