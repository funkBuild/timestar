#pragma once

// A cursor for writing many short pieces into a std::string.
//
// The transcoders between an item's spellings emit hundreds of tokens of a few
// bytes each. std::string::append pays a capacity check, a length update and
// (for a C string) a strlen on every one, which measured at a third of a read.
// TextOut reserves once, writes through a raw pointer, and sets the string's
// length once at the end.
//
// The string is in an unspecified state between construction and finish();
// call sync() before handing it to code that appends by itself, and resume()
// after.

#include <cstddef>
#include <cstring>
#include <string>
#include <string_view>

namespace timestar::docstore {

class TextOut {
public:
    // Appends to `out`; `expected` is a guess at how much (it grows as needed).
    TextOut(std::string& out, size_t expected) : out_(out), used_(out.size()) { grow(expected); }
    TextOut(const TextOut&) = delete;
    TextOut& operator=(const TextOut&) = delete;
    ~TextOut() { finish(); }

    void put(char c) {
        if (w_ == limit_) [[unlikely]] {
            grow(1);
        }
        *w_++ = c;
    }
    void write(const char* p, size_t n) {
        if (static_cast<size_t>(limit_ - w_) < n) [[unlikely]] {
            grow(n);
        }
        std::memcpy(w_, p, n);
        w_ += n;
    }
    void write(std::string_view s) { write(s.data(), s.size()); }
    // write() for a token inside a longer text that ends at `end`: a short one
    // is copied as sixteen bytes, whatever its length, when both sides have
    // them, which is two moves instead of a call.
    void writeToken(const char* p, size_t n, const char* end) {
        if (n <= 16 && end - p >= 16 && limit_ - w_ >= 16) [[likely]] {
            std::memcpy(w_, p, 16);
            w_ += n;
            return;
        }
        write(p, n);
    }
    // A string literal: the length is known at compile time, so the copy is
    // a couple of moves.
    template <size_t N>
    void lit(const char (&text)[N]) {
        if (static_cast<size_t>(limit_ - w_) < N - 1) [[unlikely]] {
            grow(N - 1);
        }
        std::memcpy(w_, text, N - 1);
        w_ += N - 1;
    }

    // Offset of the write position from the start of the string.
    size_t offset() const { return static_cast<size_t>(w_ - out_.data()); }
    const char* data() const { return out_.data(); }

    // Makes the string hold exactly what has been written, so that other code
    // can append to it (or edit it); resume() picks up from wherever it ends.
    std::string& sync() {
        out_.resize(offset());
        return out_;
    }
    void resume() {
        w_ = nullptr;  // the write position is now wherever the string ends
        used_ = out_.size();
        grow(0);
    }

    // Drops everything written since `mark` (an earlier offset()).
    void rewind(size_t mark) { w_ = out_.data() + mark; }

    void finish() {
        if (w_) {
            out_.resize(offset());
            w_ = nullptr;
        }
    }

private:
    void grow(size_t need) {
        const size_t used = w_ ? offset() : used_;
        size_t capacity = out_.capacity();
        if (capacity < used + need + 16) {
            capacity = (used + need) * 2 + 64;
        }
        // The bytes past `used` are overwritten before they are ever read.
        out_.resize_and_overwrite(capacity, [capacity](char*, size_t) { return capacity; });
        w_ = out_.data() + used;
        limit_ = out_.data() + out_.size();
    }

    std::string& out_;
    size_t used_;
    char* w_ = nullptr;
    char* limit_ = nullptr;
};

}  // namespace timestar::docstore
