#include "table_direct.hpp"

#include "doc_canonical.hpp"
#include "doc_json.hpp"
#include "doc_json_simd.hpp"
#include "doc_scan_simd.hpp"
#include "doc_short_simd.hpp"
#include "table_value.hpp"
#include "text_out.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cstdint>
#include <cstring>

namespace timestar::docstore::table {

namespace {

bool isJsonSpace(char c) {
    return c == ' ' || c == '\n' || c == '\r' || c == '\t';
}

bool isDigit(char c) {
    return c >= '0' && c <= '9';
}

bool hasNonAscii(const char* p, size_t n) {
    uint64_t acc = 0;
    while (n >= 8) {
        uint64_t word;
        std::memcpy(&word, p, 8);
        acc |= word;
        p += 8;
        n -= 8;
    }
    for (size_t i = 0; i < n; ++i) {
        acc |= static_cast<uint64_t>(static_cast<unsigned char>(p[i])) << 56;
    }
    return (acc & 0x8080808080808080ULL) != 0;
}

// True when `text` is a number exactly as appendJsNumber would write the
// double it names. Decided from the digits alone, by the rule doc_canonical's
// verifier uses: a decimal of at most 15 significant digits names its own
// double, so the shortest digits of that double are these digits, and
// ECMAScript writes them in plain notation from 1e-6 up to 1e21. Everything
// else is "no", which only means the caller converts it.
bool isCanonicalNumberText(std::string_view text) {
    const char* p = text.data();
    const char* const end = p + text.size();
    const bool negative = p != end && *p == '-';
    if (negative) {
        ++p;
    }
    const char* const digits = p;
    while (p != end && isDigit(*p)) {
        ++p;
    }
    const size_t digitCount = static_cast<size_t>(p - digits);
    if (digitCount == 0) {
        return false;
    }
    const bool leadingZero = digits[0] == '0';
    if (p == end) {
        // An integer: no leading zero, and not "-0" (written "0").
        return digitCount <= 15 && !(leadingZero && (digitCount > 1 || negative));
    }
    if (*p != '.') {
        return false;
    }
    const char* const fraction = ++p;
    while (p != end && isDigit(*p)) {
        ++p;
    }
    const size_t fractionCount = static_cast<size_t>(p - fraction);
    if (p != end || fractionCount == 0 || p[-1] == '0') {
        return false;
    }
    if (!leadingZero) {
        return digitCount + fractionCount <= 15;
    }
    if (digitCount != 1) {
        return false;
    }
    // 0.000ddd: at most five zeros before the first digit, or it would be
    // written with an exponent.
    size_t zeros = 0;
    while (fraction[zeros] == '0') {
        ++zeros;
    }
    return zeros <= 5 && fractionCount - zeros <= 15;
}

// Bytes a string scanner passes over without a second look: everything but
// the quote, the backslash and the control characters.
struct PlainBytes {
    bool is[256];
    constexpr PlainBytes() : is() {
        for (int c = 0; c < 256; ++c) {
            is[c] = c >= 0x20 && c != '"' && c != '\\';
        }
    }
};
constexpr PlainBytes kPlain;

// A cheap hash of an attribute name, for the repeat check only: a collision
// costs an exact comparison, never a wrong answer.
inline uint64_t nameHash(std::string_view name) {
    const char* const p = name.data();
    const size_t n = name.size();
    uint64_t a = 0;
    uint64_t b = 0;
    if (n >= 8) {
        std::memcpy(&a, p, 8);
        std::memcpy(&b, p + n - 8, 8);
    } else if (n >= 4) {
        uint32_t lo = 0;
        uint32_t hi = 0;
        std::memcpy(&lo, p, 4);
        std::memcpy(&hi, p + n - 4, 4);
        a = lo;
        b = hi;
    } else if (n > 0) {
        a = static_cast<unsigned char>(p[0]);
        b = (static_cast<uint64_t>(static_cast<unsigned char>(p[n / 2])) << 8) | static_cast<unsigned char>(p[n - 1]);
    }
    // The TOP bits of a product depend on every bit of its operand; the low
    // bits only on the low ones. Names that differ in their last characters
    // ("sensor07", "sensor08") therefore differ in the top bits, which is
    // where mark() looks.
    return (a ^ (b * 0x9E3779B97F4A7C15ULL) ^ (static_cast<uint64_t>(n) << 56)) * 0xD6E8FEB86659FD93ULL;
}

class DirectItemWriter {
public:
    DirectItemWriter(std::string_view wire, TextOut& out, std::vector<WireAttribute>& attributes)
        : p_(wire.data()), end_(wire.data() + wire.size()), out_(out), attributes_(attributes) {}

    bool run() {
        skipSpace();
        if (!map(true, 0)) {
            return false;
        }
        skipSpace();
        return p_ == end_;
    }
    // Reads an item off the front of the text; p() is then where it ended.
    bool runPrefix() { return map(true, 0); }
    const char* p() const { return p_; }

private:
    // Compact JSON has no whitespace at all: the test is one comparison.
    void skipSpace() {
        if (p_ != end_ && static_cast<unsigned char>(*p_) <= ' ') [[unlikely]] {
            while (p_ != end_ && isJsonSpace(*p_)) {
                ++p_;
            }
        }
    }

    bool take(char c) {
        if (p_ == end_ || *p_ != c) {
            return false;
        }
        ++p_;
        return true;
    }

    bool literal(std::string_view word) {
        if (static_cast<size_t>(end_ - p_) < word.size() || std::memcmp(p_, word.data(), word.size()) != 0) {
            return false;
        }
        p_ += word.size();
        return true;
    }

    // A string token the canonical writer could have produced: only the
    // escapes it emits, no raw control character and (unless `ascii` says the
    // caller checks the alphabet itself) valid UTF-8. p_ is at the opening
    // quote; on success it is past the closing one and `contents` is what lies
    // between.
    bool string(std::string_view& contents, bool& escaped, bool checkUtf8 = true) {
        if (p_ == end_ || *p_ != '"') {
            return false;
        }
        const char* const start = ++p_;
        escaped = false;
        // Names and most values are a few bytes: those are looked at one by
        // one, collecting the high bits on the way so that plain ASCII (nearly
        // everything) needs no second pass for UTF-8.
        static constexpr int kInlineBlocks = 2;
        int blocks = 0;
        unsigned high = 0;
        for (;;) {
            if (end_ - p_ >= 16) {
                const simd::StringBits bits = simd::stringBits16(p_);
                if (bits.stop == 0) {
                    high |= bits.high;
                    p_ += 16;
                    if (++blocks >= kInlineBlocks) {
                        // A long run: let the wide scan find where it ends.
                        const size_t run = simd::findJsonEscape(p_, static_cast<size_t>(end_ - p_));
                        if (checkUtf8 && hasNonAscii(p_, run)) {
                            high |= 1;
                        }
                        p_ += run;
                        blocks = 0;
                    }
                    if (p_ == end_) {
                        return false;
                    }
                    if (kPlain.is[static_cast<unsigned char>(*p_)]) {
                        continue;
                    }
                } else {
                    const int n = std::countr_zero(bits.stop);
                    high |= bits.high & ((1U << n) - 1);
                    p_ += n;
                }
            } else {
                while (p_ != end_ && kPlain.is[static_cast<unsigned char>(*p_)]) {
                    high |= static_cast<unsigned char>(*p_) & 0x80;
                    ++p_;
                }
                if (p_ == end_) {
                    return false;
                }
            }
            const auto c = static_cast<unsigned char>(*p_);
            if (c == '"') {
                break;
            }
            if (c != '\\' || end_ - p_ < 2) {
                return false;  // a raw control character, or a dangling backslash
            }
            escaped = true;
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
                    const auto hex = [](char h) -> int {
                        if (h >= '0' && h <= '9') {
                            return h - '0';
                        }
                        if (h >= 'a' && h <= 'f') {
                            return h - 'a' + 10;
                        }
                        return -1;
                    };
                    const int hi = hex(p_[4]);
                    const int lo = hex(p_[5]);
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
                    return false;  // an escaped slash, a unicode escape of a printable character, ...
            }
            blocks = 0;
        }
        contents = std::string_view(start, static_cast<size_t>(p_ - start));
        ++p_;
        if (checkUtf8 && high != 0 && !isValidUtf8(contents)) {
            return false;
        }
        return true;
    }

    // {"name": typed, ...}. The root is the item itself; a nested map is the
    // value of an M.
    bool map(bool root, int depth) {
        if (!take('{')) {
            return false;
        }
        out_.put('{');
        skipSpace();
        if (take('}')) {
            out_.put('}');
            return true;
        }
        const size_t namesMark = namesSize_;
        size_t members = 0;
        size_t firstKeyAt = 0;
        bool firstIsMarker = false;
        uint64_t seen[kSeenWords] = {};
        for (;;) {
            const size_t keyAt = out_.offset();
            const char* const token = p_;
            std::string_view name;
            bool escaped = false;
            if (!string(name, escaped) || name.empty()) {
                return false;
            }
            // A top-level name is looked up by its bytes later (key and index
            // attributes), which only works when the bytes are the name.
            if (root && escaped) {
                return false;
            }
            // A repeated name is the general route's to interpret. The bitmap
            // says "new" for nearly every name; only a hit is checked exactly.
            const uint64_t hash = nameHash(name);
            if (mark(seen, hash)) {
                const size_t inlineEnd = std::min(namesSize_, kInlineNames);
                for (size_t i = namesMark; i < inlineEnd; ++i) {
                    if (inlineNames_[i].hash == hash && inlineNames_[i].name == name) {
                        return false;
                    }
                }
                if (namesSize_ > kInlineNames) {
                    const size_t ovStart = namesMark > kInlineNames ? namesMark - kInlineNames : 0;
                    for (size_t i = ovStart; i < overflowNames_.size(); ++i) {
                        if (overflowNames_[i].hash == hash && overflowNames_[i].name == name) {
                            return false;
                        }
                    }
                }
            }
            if (namesSize_ < kInlineNames) {
                inlineNames_[namesSize_] = {name, hash};
            } else {
                overflowNames_.push_back({name, hash});
            }
            ++namesSize_;
            if (members == 0) {
                firstKeyAt = keyAt;
                firstIsMarker = !escaped && isTypeMarker(name);
            }
            ++members;
            out_.writeToken(token, static_cast<size_t>(p_ - token), end_);
            skipSpace();
            if (!take(':')) {
                return false;
            }
            out_.put(':');
            skipSpace();
            const char* const typedStart = p_;
            if (!typed(depth + 1)) {
                return false;
            }
            if (root) {
                attributes_.push_back({name, std::string_view(typedStart, static_cast<size_t>(p_ - typedStart))});
            }
            skipSpace();
            if (take(',')) {
                out_.put(',');
                skipSpace();
                continue;
            }
            if (!take('}')) {
                return false;
            }
            break;
        }
        namesSize_ = namesMark;
        if (!overflowNames_.empty()) {
            overflowNames_.resize(namesMark > kInlineNames ? namesMark - kInlineNames : 0);
        }
        if (!root && members == 1 && firstIsMarker) {
            // Alone in a nested map this name would read back as a binary or a set.
            out_.sync().insert(firstKeyAt + 1, 1, '$');
            out_.resume();
        }
        out_.put('}');
        return true;
    }

    // The three shapes that make up nearly every item, as a compact serialiser
    // writes them. Undecided leaves p_ where it was, and typed() reads on.
    enum class Quick : uint8_t { Undecided, Done, Failed };

    Quick quick(int depth) {
        if (end_ - p_ < 24 || p_[0] != '{' || p_[1] != '"' || p_[3] != '"' || p_[4] != ':') {
            return Quick::Undecided;
        }
        if (p_[2] == 'N' && p_[5] == '"') {
            // Digits with at most one point, up to the quote; how they may be
            // arranged is isCanonicalNumberText's to say.
            const char* const start = p_ + 6;
            const simd::NumberBits bits = simd::numberBits16(start);
            const uint32_t sign = *start == '-' ? 1U : 0U;
            const auto n = static_cast<size_t>(std::countr_one(bits.digits | bits.dots | sign));
            if (n >= 16 || start[n] != '"' || start[n + 1] != '}' || !isCanonicalNumberText({start, n})) {
                return Quick::Undecided;
            }
            out_.writeToken(start, n, end_);
            p_ = start + n + 2;
            return Quick::Done;
        }
        if (p_[2] == 'S' && p_[5] == '"') {
            p_ += 5;
            const char* const token = p_;
            std::string_view text;
            bool escaped = false;
            if (!string(text, escaped)) {
                return Quick::Failed;
            }
            out_.writeToken(token, static_cast<size_t>(p_ - token), end_);
        } else if (p_[2] == 'M' && p_[5] == '{') {
            p_ += 5;
            if (depth >= kMaxNesting || !map(false, depth)) {
                return Quick::Failed;
            }
        } else {
            return Quick::Undecided;
        }
        skipSpace();
        return take('}') ? Quick::Done : Quick::Failed;
    }

    // {"S":"x"} and the rest. `depth` counts as wireToAttr counts it.
    bool typed(int depth) {
        if (const Quick q = quick(depth); q != Quick::Undecided) {
            return q == Quick::Done;
        }
        if (!take('{')) {
            return false;
        }
        skipSpace();
        // The tag: "S", "N", "B", "M", "L", "BOOL", "NULL", written plainly.
        if (end_ - p_ < 3 || *p_ != '"') {
            return false;
        }
        const char* const tagStart = p_ + 1;
        const char* tagEnd = tagStart;
        while (tagEnd != end_ && tagEnd - tagStart <= 4 && *tagEnd != '"') {
            ++tagEnd;
        }
        if (tagEnd == end_ || *tagEnd != '"') {
            return false;
        }
        const std::string_view tag(tagStart, static_cast<size_t>(tagEnd - tagStart));
        p_ = tagEnd + 1;
        skipSpace();
        if (!take(':')) {
            return false;
        }
        skipSpace();

        std::string_view text;
        bool escaped = false;
        if (tag == "S") {
            const char* const token = p_;
            if (!string(text, escaped)) {
                return false;
            }
            out_.write(token, static_cast<size_t>(p_ - token));
        } else if (tag == "N") {
            if (!string(text, escaped) || escaped) {
                return false;
            }
            if (isCanonicalNumberText(text)) {
                out_.write(text);
            } else {
                double value = 0;
                if (parseWireNumber(text, value)) {
                    return false;
                }
                appendJsNumber(out_.sync(), value);
                out_.resume();
            }
        } else if (tag == "BOOL") {
            if (literal("true")) {
                out_.lit("true");
            } else if (literal("false")) {
                out_.lit("false");
            } else {
                return false;
            }
        } else if (tag == "NULL") {
            if (!literal("true")) {
                return false;
            }
            out_.lit("null");
        } else if (tag == "M") {
            if (depth >= kMaxNesting || !map(false, depth)) {
                return false;
            }
        } else if (tag == "L") {
            if (depth >= kMaxNesting || !take('[')) {
                return false;
            }
            out_.put('[');
            skipSpace();
            if (!take(']')) {
                for (;;) {
                    if (!typed(depth + 1)) {
                        return false;
                    }
                    skipSpace();
                    if (take(',')) {
                        out_.put(',');
                        skipSpace();
                        continue;
                    }
                    if (!take(']')) {
                        return false;
                    }
                    break;
                }
            }
            out_.put(']');
        } else if (tag == "B") {
            // The alphabet check stands in for the UTF-8 one.
            if (!string(text, escaped, false) || escaped) {
                return false;
            }
            out_.lit("{\"$b\":\"");
            if (isCanonicalBase64(text)) {
                out_.write(text);
            } else {
                const auto bytes = base64Decode(text);
                if (!bytes) {
                    return false;
                }
                out_.write(base64EncodeCanonical(*bytes));
            }
            out_.lit("\"}");
        } else {
            return false;  // a set, or not a type at all
        }
        skipSpace();
        return take('}');
    }

    static constexpr size_t kSeenWords = 16;  // 1024 bits

    // Sets the hash's bit; true if it was already set (a possible repeat).
    static bool mark(uint64_t* seen, uint64_t hash) {
        uint64_t& word = seen[hash >> 60];
        const uint64_t bit = uint64_t{1} << ((hash >> 54) & 63);
        const bool was = (word & bit) != 0;
        word |= bit;
        return was;
    }

    struct NameRef {
        std::string_view name;
        uint64_t hash;
    };
    static constexpr size_t kInlineNames = 96;

    const char* p_;
    const char* end_;
    TextOut& out_;
    std::vector<WireAttribute>& attributes_;
    size_t namesSize_ = 0;
    std::array<NameRef, kInlineNames> inlineNames_;
    std::vector<NameRef> overflowNames_;  // only used when active names > 96
};

}  // namespace

bool wireItemToStored(std::string_view wire, std::string& out, std::vector<WireAttribute>& attributes) {
    const size_t mark = out.size();
    attributes.clear();
    bool ok = false;
    {
        TextOut cursor(out, wire.size() + 16);
        DirectItemWriter writer(wire, cursor, attributes);
        ok = writer.run();
    }
    if (!ok) {
        out.resize(mark);
        attributes.clear();
    }
    return ok;
}

namespace {

// Past the value at p, or nullptr. Nothing is validated: whatever is skipped
// stays in the text that the JSON parser then reads.
const char* skipRequestValue(const char* p, const char* end) {
    if (p == end) {
        return nullptr;
    }
    if (*p == '{' || *p == '[') {
        const size_t length = simd::skipJsonContainer(p, static_cast<size_t>(end - p));
        return length == 0 ? nullptr : p + length;
    }
    if (*p == '"') {
        for (++p; p != end; ++p) {
            if (*p == '"') {
                return p + 1;
            }
            if (*p == '\\' && ++p == end) {
                return nullptr;
            }
        }
        return nullptr;
    }
    const char* const start = p;
    while (p != end && *p != ',' && *p != '}' && *p != ']' && !isJsonSpace(*p)) {
        ++p;
    }
    return p == start ? nullptr : p;
}

// Walks a request body once, from the root to each put's Item.
class ItemLifter {
public:
    ItemLifter(std::string_view body, LiftedItems& lifted, std::vector<LiftedItem>* pool = nullptr)
        : p_(body.data()), end_(body.data() + body.size()), copied_(p_), lifted_(lifted), pool_(pool) {}

    bool run(ItemPlacement placement) {
        skipSpace();
        switch (placement) {
            case ItemPlacement::PutItem:
                lifted_.items.reserve(1);
                lifted_.rest.reserve(128);
                break;
            case ItemPlacement::BatchWriteItem:
                lifted_.items.reserve(25);
                lifted_.rest.reserve(1024);
                break;
            case ItemPlacement::TransactWriteItems:
                lifted_.items.reserve(4);
                lifted_.rest.reserve(512);
                break;
        }
        bool ok = false;
        switch (placement) {
            case ItemPlacement::PutItem:
                ok = object([this](std::string_view name) { return name == "Item" ? item() : skip(); });
                break;
            case ItemPlacement::BatchWriteItem:
                // {"RequestItems":{"<table>":[{"PutRequest":{"Item":...}}]}}
                ok = object([this](std::string_view name) {
                    if (name != "RequestItems") {
                        return skip();
                    }
                    return object([this](std::string_view) { return requests("PutRequest"); });
                });
                break;
            case ItemPlacement::TransactWriteItems:
                // {"TransactItems":[{"Put":{"Item":...}}]}
                ok = object(
                    [this](std::string_view name) { return name == "TransactItems" ? requests("Put") : skip(); });
                break;
        }
        skipSpace();
        if (!ok || p_ != end_ || lifted_.items.empty()) {
            return false;
        }
        lifted_.rest.append(copied_, static_cast<size_t>(end_ - copied_));
        return true;
    }

private:
    void skipSpace() {
        while (p_ != end_ && isJsonSpace(*p_)) {
            ++p_;
        }
    }
    bool take(char c) {
        if (p_ == end_ || *p_ != c) {
            return false;
        }
        ++p_;
        return true;
    }
    bool skip() {
        const char* const next = skipRequestValue(p_, end_);
        if (!next) {
            return false;
        }
        p_ = next;
        return true;
    }

    // Calls onMember(name) with p_ at each member's value; it must leave p_
    // past that value. False for anything but an object of distinctly named
    // members with escape-free names: what a repeated or an escaped name means
    // is the parser's business.
    template <class OnMember>
    bool object(OnMember&& onMember) {
        if (!take('{')) {
            return false;
        }
        skipSpace();
        if (take('}')) {
            return true;
        }
        std::array<std::string_view, 32> names;
        size_t count = 0;
        for (;;) {
            if (!take('"')) {
                return false;
            }
            const char* const start = p_;
            while (p_ != end_ && kPlain.is[static_cast<unsigned char>(*p_)]) {
                ++p_;
            }
            const std::string_view name(start, static_cast<size_t>(p_ - start));
            if (!take('"') || count == names.size()) {
                return false;
            }
            for (size_t i = 0; i < count; ++i) {
                if (names[i] == name) {
                    return false;
                }
            }
            names[count++] = name;
            skipSpace();
            if (!take(':')) {
                return false;
            }
            skipSpace();
            if (!onMember(name)) {
                return false;
            }
            skipSpace();
            if (take(',')) {
                skipSpace();
                continue;
            }
            return take('}');
        }
    }

    // [{"<action>":{"Item":...}}, ...]
    bool requests(std::string_view action) {
        if (!take('[')) {
            return false;
        }
        skipSpace();
        if (take(']')) {
            return true;
        }
        for (;;) {
            const bool ok = object([&](std::string_view name) {
                if (name != action || p_ == end_ || *p_ != '{') {
                    return skip();
                }
                return object([this](std::string_view inner) { return inner == "Item" ? item() : skip(); });
            });
            if (!ok) {
                return false;
            }
            skipSpace();
            if (take(',')) {
                skipSpace();
                continue;
            }
            return take(']');
        }
    }

    bool item() {
        if (p_ == end_ || *p_ != '{') {
            return false;  // so that a number in the rest can only be one of ours
        }
        const auto remaining = static_cast<size_t>(end_ - p_);
        LiftedItem one;
        if (pool_ && !pool_->empty()) {
            one = std::move(pool_->back());
            pool_->pop_back();
            one.stored.clear();
            one.attributes.clear();
        } else {
            one.attributes.reserve(8);
        }
        bool ok = false;
        const char* itemEnd = nullptr;
        {
            // The last item's size is the guess for this one.
            TextOut cursor(one.stored, std::min(remaining, guess_) + 16);
            DirectItemWriter writer({p_, remaining}, cursor, one.attributes);
            ok = writer.runPrefix();
            itemEnd = writer.p();
        }
        if (!ok) {
            if (pool_ && pool_->size() < 32 && one.stored.capacity() <= 512 * 1024) {
                one.stored.clear();
                one.attributes.clear();
                pool_->push_back(std::move(one));
            }
            return skip();  // stays in the rest, for the general route
        }
        guess_ = one.stored.size() + one.stored.size() / 8;
        lifted_.rest.append(copied_, static_cast<size_t>(p_ - copied_));
        char idxBuf[16];
        auto [ptr, ec] = std::to_chars(idxBuf, idxBuf + sizeof(idxBuf), lifted_.items.size());
        lifted_.rest.append(idxBuf, static_cast<size_t>(ptr - idxBuf));
        lifted_.items.push_back(std::move(one));
        p_ = itemEnd;
        copied_ = itemEnd;
        return true;
    }

    const char* p_;
    const char* end_;
    const char* copied_;  // the body up to here is in `rest`, with the items replaced
    LiftedItems& lifted_;
    std::vector<LiftedItem>* pool_ = nullptr;
    size_t guess_ = 8192;
};

}  // namespace

bool liftItems(std::string_view body, ItemPlacement placement, LiftedItems& lifted) {
    return ItemLifter(body, lifted).run(placement);
}

bool liftItems(std::string_view body, ItemPlacement placement, LiftedItems& lifted, std::vector<LiftedItem>& pool) {
    lifted.rest.clear();
    lifted.items.clear();
    return ItemLifter(body, lifted, &pool).run(placement);
}

void recycleLiftedItems(LiftedItems& lifted, std::vector<LiftedItem>& pool) {
    for (auto& item : lifted.items) {
        if (pool.size() >= 32) {
            break;
        }
        if (item.stored.capacity() <= 512 * 1024) {
            item.stored.clear();
            item.attributes.clear();
            pool.push_back(std::move(item));
        }
    }
    lifted.items.clear();
    lifted.rest.clear();
}

}  // namespace timestar::docstore::table
