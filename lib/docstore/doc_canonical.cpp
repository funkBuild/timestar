#include "doc_canonical.hpp"

#include "doc_json.hpp"
#include "doc_scan_simd.hpp"

#include <xxhash.h>

#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <memory>

namespace timestar::docstore {

namespace {

// Length of the UTF-8 sequence starting at p (a byte >= 0x80), or 0 if it is
// not a well-formed one: no overlong forms, no surrogates, nothing above
// U+10FFFF, nothing cut short by `end`.
size_t utf8SequenceLength(const unsigned char* p, const unsigned char* end) {
    const unsigned char c = *p;
    size_t need = 0;
    unsigned char lo = 0x80, hi = 0xBF;  // allowed range of the first continuation byte
    if (c >= 0xC2 && c <= 0xDF) {
        need = 1;
    } else if (c == 0xE0) {
        need = 2;
        lo = 0xA0;  // no overlong three-byte forms
    } else if (c >= 0xE1 && c <= 0xEC) {
        need = 2;
    } else if (c == 0xED) {
        need = 2;
        hi = 0x9F;  // no surrogates
    } else if (c >= 0xEE && c <= 0xEF) {
        need = 2;
    } else if (c == 0xF0) {
        need = 3;
        lo = 0x90;  // no overlong four-byte forms
    } else if (c >= 0xF1 && c <= 0xF3) {
        need = 3;
    } else if (c == 0xF4) {
        need = 3;
        hi = 0x8F;  // nothing above U+10FFFF
    } else {
        return 0;
    }
    if (static_cast<size_t>(end - p) <= need) {
        return 0;
    }
    if (p[1] < lo || p[1] > hi) {
        return 0;
    }
    for (size_t i = 2; i <= need; ++i) {
        if (p[i] < 0x80 || p[i] > 0xBF) {
            return 0;
        }
    }
    return need + 1;
}

}  // namespace

bool isValidUtf8(std::string_view bytes) {
    const auto* p = reinterpret_cast<const unsigned char*>(bytes.data());
    const auto* const end = p + bytes.size();
    while (p < end) {
        if (*p < 0x80) {
            ++p;
            continue;
        }
        const size_t length = utf8SequenceLength(p, end);
        if (length == 0) {
            return false;
        }
        p += length;
    }
    return true;
}

namespace {

// Nesting deeper than this is left to the parser (which has its own limit).
constexpr int kMaxDepth = 64;
// An object's keys are checked for repeats pairwise up to this many, and with
// a hash table beyond it.
constexpr size_t kPairwiseKeys = 8;
// Documents up to this size keep their attention bitmap on the stack.
constexpr size_t kInlineBitmapWords = 128;  // 8 KB of text
// Objects up to this many keys/slots avoid heap allocations in the verifier.
constexpr size_t kInlineKeys = 64;
constexpr size_t kInlineTableSlots = 128;

inline bool isJsonWs(char c) noexcept {
    return c == ' ' || c == '\n' || c == '\r' || c == '\t';
}

// Strict RFC 8259 JSON number grammar check for tokens forwarded to from_chars.
inline bool isValidJsonNumberToken(const char* p, const char* end) noexcept {
    if (p >= end) {
        return false;
    }
    if (*p == '-') {
        ++p;
        if (p >= end) {
            return false;
        }
    }
    if (*p == '0') {
        ++p;
        if (p < end && *p >= '0' && *p <= '9') {
            return false;  // leading zero
        }
    } else if (*p >= '1' && *p <= '9') {
        ++p;
        while (p < end && *p >= '0' && *p <= '9') {
            ++p;
        }
    } else {
        return false;
    }
    if (p < end && *p == '.') {
        ++p;
        if (p >= end || *p < '0' || *p > '9') {
            return false;
        }
        while (p < end && *p >= '0' && *p <= '9') {
            ++p;
        }
    }
    if (p < end && (*p == 'e' || *p == 'E')) {
        ++p;
        if (p < end && (*p == '+' || *p == '-')) {
            ++p;
        }
        if (p >= end || *p < '0' || *p > '9') {
            return false;
        }
        while (p < end && *p >= '0' && *p <= '9') {
            ++p;
        }
    }
    return p == end;
}

template <bool Emit = false>
class Verifier {
public:
    Verifier(const char* begin, const char* end, std::string* out = nullptr)
        : begin_(begin), p_(begin), end_(end), out_(out) {
        // One vectorised pass marks every byte a string scanner has to look
        // at (quotes, backslashes, control characters, non-ASCII). Scanning a
        // string is then a bit search, however short the string is.
        const size_t size = static_cast<size_t>(end - begin);
        const size_t words = (size + 63) / 64;
        uint64_t* bits = inlineBits_;
        if (words > kInlineBitmapWords) {
            heapBits_ = std::make_unique_for_overwrite<uint64_t[]>(words);
            bits = heapBits_.get();
        }
        simd::jsonAttentionBitmap(begin, size, bits);
        bits_ = bits;
        words_ = words;
    }

    bool run() {
        if constexpr (Emit) {
            emitting_ = true;
            skipWs();
            if (!value()) {
                return false;
            }
            skipWs();
            return p_ == end_;
        } else {
            return value() && p_ == end_;
        }
    }

    // Like run(), for an insert request body: also collects the text of each
    // document it carries (see splitCanonicalInsertBody).
    bool runInsertBody(std::vector<std::string_view>& documents) {
        if (p_ >= end_ || *p_ != '{') {
            return false;
        }
        capture_ = true;
        if (!value() || p_ != end_) {
            return false;
        }
        if (sawDocuments_) {
            if (!documentsUsable_) {
                return false;
            }
            documents = std::move(many_);
            return true;
        }
        if (!sawDocument_ || !documentUsable_) {
            return false;
        }
        documents.assign(1, one_);
        return true;
    }

    bool runCanonicalizeInsertBody(std::vector<std::pair<uint32_t, uint32_t>>& outSpans) {
        static_assert(Emit);
        emitting_ = false;
        skipWs();
        if (p_ >= end_ || *p_ != '{') {
            return false;
        }
        capture_ = true;
        if (!value()) {
            return false;
        }
        skipWs();
        if (p_ != end_) {
            return false;
        }
        if (sawDocuments_) {
            if (!documentsUsable_) {
                return false;
            }
            outSpans = std::move(manyEmitSpans_);
            return true;
        }
        if (!sawDocument_ || !documentUsable_) {
            return false;
        }
        outSpans.assign(1, oneEmitSpan_);
        return true;
    }

private:
    void skipWs() noexcept {
        if constexpr (Emit) {
            while (p_ < end_ && isJsonWs(*p_)) {
                ++p_;
            }
        }
    }

    void emitChar(char c) {
        if constexpr (Emit) {
            if (emitting_) {
                out_->push_back(c);
            }
        }
    }

    void emitSpan(const char* data, size_t len) {
        if constexpr (Emit) {
            if (emitting_) {
                out_->append(data, len);
            }
        }
    }

    bool value() {
        skipWs();
        if (p_ >= end_) {
            return false;
        }
        switch (*p_) {
            case '{':
                return object();
            case '[':
                return array(false);
            case '"':
                return string(nullptr);
            case 't':
                return literal("true");
            case 'f':
                return literal("false");
            case 'n':
                return literal("null");
            default:
                return number();
        }
    }

    bool literal(std::string_view word) {
        if (static_cast<size_t>(end_ - p_) < word.size() || std::memcmp(p_, word.data(), word.size()) != 0) {
            return false;
        }
        emitSpan(word.data(), word.size());
        p_ += word.size();
        return true;
    }

    // First byte at or after p (p < end_) that needs attention, or end_.
    const char* nextAttention(const char* p) const {
        const size_t i = static_cast<size_t>(p - begin_);
        size_t word = i >> 6;
        if (const uint64_t rest = bits_[word] >> (i & 63)) {
            return p + std::countr_zero(rest);
        }
        while (++word < words_) {
            if (bits_[word] != 0) {
                return begin_ + (word << 6) + std::countr_zero(bits_[word]);
            }
        }
        return end_;
    }

    // A string the canonical writer could have produced: no raw control
    // characters, only the escapes it emits, valid UTF-8.
    bool string(std::string_view* contents) {
        const char* const start = ++p_;  // past the opening quote
        for (;;) {
            if (p_ >= end_) {
                return false;
            }
            p_ = nextAttention(p_);
            if (p_ >= end_) {
                return false;
            }
            const auto c = static_cast<unsigned char>(*p_);
            if (c == '"') {
                if (contents) {
                    *contents = std::string_view(start, static_cast<size_t>(p_ - start));
                }
                ++p_;
                emitSpan(start - 1, static_cast<size_t>(p_ - (start - 1)));
                return true;
            }
            if (c >= 0x80) {
                // A run of non-ASCII text is validated where it stands.
                do {
                    const size_t length = utf8SequenceLength(reinterpret_cast<const unsigned char*>(p_),
                                                             reinterpret_cast<const unsigned char*>(end_));
                    if (length == 0) {
                        return false;
                    }
                    p_ += length;
                } while (p_ < end_ && static_cast<unsigned char>(*p_) >= 0x80);
                continue;
            }
            if (c != '\\' || p_ + 1 >= end_) {
                return false;  // a raw control character, or a dangling backslash
            }
            switch (p_[1]) {
                case '"':
                case '\\':
                case 'b':
                case 'f':
                case 'n':
                case 'r':
                case 't':
                    p_ += 2;
                    break;
                case 'u': {
                    // Written only for control characters with no short form,
                    // as u00XX with lowercase hex.
                    if (end_ - p_ < 6 || p_[2] != '0' || p_[3] != '0') {
                        return false;
                    }
                    auto hex = [](char h) -> int {
                        if (h >= '0' && h <= '9')
                            return h - '0';
                        if (h >= 'a' && h <= 'f')
                            return h - 'a' + 10;
                        return -1;
                    };
                    const int hi = hex(p_[4]), lo = hex(p_[5]);
                    if (hi < 0 || lo < 0) {
                        return false;
                    }
                    const int code = hi * 16 + lo;
                    if (code >= 0x20 || code == '\b' || code == '\f' || code == '\n' || code == '\r' || code == '\t') {
                        return false;
                    }
                    p_ += 6;
                    break;
                }
                default:
                    return false;  // an escaped slash, or a unicode escape of a printable character
            }
        }
    }

    static bool isDigit(char c) { return c >= '0' && c <= '9'; }

    // A number spelled exactly as ECMAScript's Number::toString spells it.
    //
    // The two shapes that make up nearly every number in a document are
    // decided from the digits alone. Both rest on one fact: a decimal of at
    // most 15 significant digits survives the trip through a double (that is
    // what DBL_DIG = 15 means), so no two of them name the same double, so the
    // shortest digits that name the double it parses to are its own digits
    // with trailing zeros removed — and Number::toString writes those digits
    // in plain notation whenever the value is below 1e21 and at least 1e-6.
    // Everything else is converted and compared.
    bool number() {
        const char* const start = p_;
        const char* q = p_;
        if (q < end_ && *q == '-') {
            ++q;
        }
        const char* const digits = q;
        while (q < end_ && isDigit(*q)) {
            ++q;
        }
        const size_t digitCount = static_cast<size_t>(q - digits);
        if (digitCount == 0) {
            return false;
        }
        const bool leadingZero = digits[0] == '0';
        const char next = q < end_ ? *q : '\0';
        if (next != '.' && next != 'e' && next != 'E') {
            // An integer. Not "-0" (written "0"), no leading zero.
            if (digitCount > 15) {
                return viaConversion(start, q);
            }
            if (leadingZero && (digitCount > 1 || start != digits)) {
                if constexpr (Emit) {
                    return viaConversion(start, q);
                }
                return false;
            }
            p_ = q;
            emitSpan(start, static_cast<size_t>(q - start));
            return true;
        }
        if (next == '.') {
            const char* const fraction = q + 1;
            const char* r = fraction;
            while (r < end_ && isDigit(*r)) {
                ++r;
            }
            const size_t fractionCount = static_cast<size_t>(r - fraction);
            const char after = r < end_ ? *r : '\0';
            const bool plain = after != 'e' && after != 'E' && after != '.' && after != '+' && after != '-';
            if (plain && fractionCount > 0 && r[-1] != '0') {
                if (!leadingZero) {
                    if (digitCount + fractionCount <= 15) {
                        p_ = r;
                        emitSpan(start, static_cast<size_t>(r - start));
                        return true;
                    }
                } else if (digitCount == 1) {
                    // 0.000ddd: at most five zeros before the first digit, or
                    // it would be written with an exponent.
                    size_t zeros = 0;
                    while (fraction[zeros] == '0') {
                        ++zeros;
                    }
                    if (zeros <= 5 && fractionCount - zeros <= 15) {
                        p_ = r;
                        emitSpan(start, static_cast<size_t>(r - start));
                        return true;
                    }
                }
            }
        }
        while (q < end_ && (isDigit(*q) || *q == '.' || *q == 'e' || *q == 'E' || *q == '+' || *q == '-')) {
            ++q;
        }
        return viaConversion(start, q);
    }

    bool viaConversion(const char* start, const char* tokenEnd) {
        if constexpr (Emit) {
            if (!isValidJsonNumberToken(start, tokenEnd)) {
                return false;
            }
        }
        double parsed = 0;
        const auto res = std::from_chars(start, tokenEnd, parsed);
        if (res.ec != std::errc{} || res.ptr != tokenEnd || !std::isfinite(parsed)) {
            return false;
        }
        if constexpr (Emit) {
            if (emitting_) {
                appendJsNumber(*out_, parsed);
            }
            p_ = tokenEnd;
            return true;
        }
        scratch_.clear();
        appendJsNumber(scratch_, parsed);
        if (scratch_.size() != static_cast<size_t>(tokenEnd - start) ||
            std::memcmp(scratch_.data(), start, scratch_.size()) != 0) {
            return false;
        }
        p_ = tokenEnd;
        return true;
    }

    void pushKey(std::string_view key) {
        if (keyCount_ < kInlineKeys && heapKeys_.empty()) {
            inlineKeys_[keyCount_++] = key;
            return;
        }
        if (heapKeys_.empty()) {
            heapKeys_.assign(inlineKeys_, inlineKeys_ + keyCount_);
        }
        heapKeys_.push_back(key);
        ++keyCount_;
    }

    std::string_view keyAt(size_t i) const { return heapKeys_.empty() ? inlineKeys_[i] : heapKeys_[i]; }

    void resizeKeys(size_t n) {
        keyCount_ = n;
        if (!heapKeys_.empty()) {
            heapKeys_.resize(n);
        }
    }

    // True if keys[firstKey..keyCount_) holds the same key twice. For objects
    // too large to have been checked pairwise as they were read.
    bool hasRepeatedKey(size_t firstKey) {
        const size_t count = keyCount_ - firstKey;
        const size_t slots = std::bit_ceil(count * 2);
        uint32_t* tbl = inlineTable_;
        if (slots > kInlineTableSlots) {
            table_.assign(slots, kEmptySlot);
            tbl = table_.data();
        } else {
            std::memset(tbl, 0xFF, slots * sizeof(uint32_t));
        }
        const std::string_view* const keys = heapKeys_.empty() ? inlineKeys_ : heapKeys_.data();
        for (size_t i = firstKey; i < keyCount_; ++i) {
            const std::string_view key = keys[i];
            size_t slot = XXH3_64bits(key.data(), key.size()) & (slots - 1);
            while (tbl[slot] != kEmptySlot) {
                if (keys[tbl[slot]] == key) {
                    return true;
                }
                slot = (slot + 1) & (slots - 1);
            }
            tbl[slot] = static_cast<uint32_t>(i);
        }
        return false;
    }

    bool object() {
        if (++depth_ > kMaxDepth) {
            return false;
        }
        ++p_;
        emitChar('{');
        const size_t firstKey = keyCount_;
        skipWs();
        if (p_ < end_ && *p_ == '}') {
            ++p_;
            emitChar('}');
            --depth_;
            return true;
        }
        for (;;) {
            skipWs();
            if (p_ >= end_ || *p_ != '"') {
                return false;
            }
            std::string_view key;
            if (!string(&key)) {
                return false;
            }
            // A repeated key is not canonical (the parser keeps one of them).
            if (keyCount_ - firstKey < kPairwiseKeys) {
                for (size_t i = firstKey; i < keyCount_; ++i) {
                    if (keyAt(i) == key) {
                        return false;
                    }
                }
            }
            pushKey(key);
            skipWs();
            if (p_ >= end_ || *p_ != ':') {
                return false;
            }
            ++p_;
            emitChar(':');
            skipWs();
            if (capture_ && depth_ == 1 && (key == "documents" || key == "document")) {
                if (!captureMember(key.size() == 9)) {
                    return false;
                }
            } else if (!value()) {
                return false;
            }
            skipWs();
            if (p_ >= end_) {
                return false;
            }
            if (*p_ == ',') {
                ++p_;
                emitChar(',');
                continue;
            }
            if (*p_ == '}') {
                ++p_;
                emitChar('}');
                break;
            }
            return false;
        }
        if (keyCount_ - firstKey > kPairwiseKeys && hasRepeatedKey(firstKey)) {
            return false;
        }
        resizeKeys(firstKey);
        --depth_;
        return true;
    }

    // The value of a top-level "documents" / "document" member of an insert
    // body: verified like any other value, and remembered.
    bool captureMember(bool many) {
        skipWs();
        const char* const start = p_;
        if (many) {
            sawDocuments_ = true;
            if (p_ < end_ && *p_ == '[') {
                documentsUsable_ = true;  // until an element turns out not to be an object
                return array(true);
            }
            return value();
        }
        sawDocument_ = true;
        if constexpr (Emit) {
            const bool isObj = (p_ < end_ && *p_ == '{');
            const uint32_t off = static_cast<uint32_t>(out_->size());
            const bool prevEmit = emitting_;
            emitting_ = isObj;
            const bool ok = value();
            emitting_ = prevEmit;
            if (!ok) {
                return false;
            }
            if (isObj) {
                documentUsable_ = true;
                oneEmitSpan_ = {off, static_cast<uint32_t>(out_->size() - off)};
            }
            return true;
        } else {
            if (!value()) {
                return false;
            }
            if (*start == '{') {
                documentUsable_ = true;
                one_ = std::string_view(start, static_cast<size_t>(p_ - start));
            }
            return true;
        }
    }

    bool array(bool captureElements) {
        if (++depth_ > kMaxDepth) {
            return false;
        }
        ++p_;
        if (!captureElements) {
            emitChar('[');
        }
        skipWs();
        if (p_ < end_ && *p_ == ']') {
            ++p_;
            if (!captureElements) {
                emitChar(']');
            }
            --depth_;
            return true;
        }
        for (;;) {
            skipWs();
            const char* const start = p_;
            if constexpr (Emit) {
                if (captureElements) {
                    const bool isObj = (p_ < end_ && *p_ == '{');
                    const uint32_t off = static_cast<uint32_t>(out_->size());
                    const bool prevEmit = emitting_;
                    emitting_ = isObj;
                    const bool ok = value();
                    emitting_ = prevEmit;
                    if (!ok) {
                        return false;
                    }
                    if (isObj) {
                        manyEmitSpans_.emplace_back(off, static_cast<uint32_t>(out_->size() - off));
                    } else {
                        documentsUsable_ = false;
                    }
                } else if (!value()) {
                    return false;
                }
            } else {
                if (!value()) {
                    return false;
                }
                if (captureElements) {
                    if (*start == '{') {
                        many_.emplace_back(start, static_cast<size_t>(p_ - start));
                    } else {
                        documentsUsable_ = false;
                    }
                }
            }
            skipWs();
            if (p_ >= end_) {
                return false;
            }
            if (*p_ == ',') {
                ++p_;
                if (!captureElements) {
                    emitChar(',');
                }
                continue;
            }
            if (*p_ == ']') {
                ++p_;
                if (!captureElements) {
                    emitChar(']');
                }
                break;
            }
            return false;
        }
        --depth_;
        return true;
    }

    static constexpr uint32_t kEmptySlot = UINT32_MAX;

    const char* begin_;
    const char* p_;
    const char* end_;
    std::string* out_ = nullptr;
    bool emitting_ = false;
    int depth_ = 0;
    size_t keyCount_ = 0;
    std::vector<std::string_view> heapKeys_;  // overflow when active keys > kInlineKeys
    std::vector<uint32_t> table_;             // overflow when slots > kInlineTableSlots
    std::string scratch_;

    const uint64_t* bits_ = nullptr;
    size_t words_ = 0;
    std::unique_ptr<uint64_t[]> heapBits_;

    bool capture_ = false;
    bool sawDocuments_ = false, documentsUsable_ = false;
    bool sawDocument_ = false, documentUsable_ = false;
    std::vector<std::string_view> many_;
    std::string_view one_;
    std::vector<std::pair<uint32_t, uint32_t>> manyEmitSpans_;
    std::pair<uint32_t, uint32_t> oneEmitSpan_{0, 0};

    std::string_view inlineKeys_[kInlineKeys];
    uint32_t inlineTable_[kInlineTableSlots];
    uint64_t inlineBits_[kInlineBitmapWords];  // deliberately uninitialised: filled by the constructor when used
};

}  // namespace

bool isCanonicalJson(std::string_view text) {
    if (text.empty() || text.size() > UINT32_MAX) {
        return false;
    }
    if (isJsonWs(text[0]) || ((text[0] == '{' || text[0] == '[') && text.size() >= 2 && isJsonWs(text[1]))) {
        return false;
    }
    return Verifier<false>(text.data(), text.data() + text.size()).run();
}

bool canonicalizeJson(std::string_view text, std::string& out) {
    out.clear();
    if (text.empty() || text.size() > UINT32_MAX) {
        return false;
    }
    out.reserve(text.size());
    if (!Verifier<true>(text.data(), text.data() + text.size(), &out).run()) {
        out.clear();
        return false;
    }
    return true;
}

bool splitCanonicalInsertBody(std::string_view body, std::vector<std::string_view>& documents) {
    documents.clear();
    if (body.empty() || body.size() > UINT32_MAX) {
        return false;
    }
    if (body[0] != '{' || (body.size() >= 2 && isJsonWs(body[1]))) {
        return false;
    }
    // One pass both verifies the body and finds its documents.
    return Verifier<false>(body.data(), body.data() + body.size()).runInsertBody(documents);
}

bool splitAndCanonicalizeInsertBody(std::string_view body, std::string& outArena,
                                    std::vector<std::pair<uint32_t, uint32_t>>& outSpans) {
    outArena.clear();
    outSpans.clear();
    if (body.empty() || body.size() > UINT32_MAX) {
        return false;
    }
    outArena.reserve(body.size());
    if (!Verifier<true>(body.data(), body.data() + body.size(), &outArena).runCanonicalizeInsertBody(outSpans)) {
        outArena.clear();
        outSpans.clear();
        return false;
    }
    return true;
}

}  // namespace timestar::docstore
