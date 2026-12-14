#include "block.hpp"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <stdexcept>

namespace timestar::index {

// --- Varint encoding (same format as LevelDB/protobuf) ---

void BlockBuilder::appendVarint32(std::string& buf, uint32_t value) {
    while (value >= 0x80) {
        buf.push_back(static_cast<char>(value | 0x80));
        value >>= 7;
    }
    buf.push_back(static_cast<char>(value));
}

// --- BlockBuilder ---

BlockBuilder::BlockBuilder(int restart_interval) : restartInterval_(restart_interval) {
    assert(restart_interval >= 1);
    restartOffsets_.push_back(0);
}

void BlockBuilder::add(std::string_view key, std::string_view value) {
    assert(!key.empty());

    uint32_t shared = 0;
    if (entryCount_ % restartInterval_ == 0) {
        // Restart point: store full key
        restartOffsets_.push_back(static_cast<uint32_t>(buffer_.size()));
    } else {
        // Compute shared prefix with previous key using std::mismatch (SIMD-friendly)
        auto [it1, it2] =
            std::mismatch(key.begin(), key.begin() + std::min(key.size(), lastKey_.size()), lastKey_.begin());
        shared = static_cast<uint32_t>(std::distance(key.begin(), it1));
    }

    uint32_t unshared = static_cast<uint32_t>(key.size()) - shared;
    uint32_t valLen = static_cast<uint32_t>(value.size());

    // Encode header varints into a small stack buffer and append in one batch.
    char hdr[16];
    char* hp = hdr;
    auto putVarint = [&](uint32_t v) {
        while (v >= 0x80) {
            *hp++ = static_cast<char>(v | 0x80);
            v >>= 7;
        }
        *hp++ = static_cast<char>(v);
    };
    putVarint(shared);
    putVarint(unshared);
    putVarint(valLen);
    const size_t hdrLen = static_cast<size_t>(hp - hdr);

    const size_t base = buffer_.size();
    const size_t total = hdrLen + unshared + valLen;
    buffer_.resize_and_overwrite(base + total, [&](char* buf, size_t) {
        char* p = buf + base;
        std::memcpy(p, hdr, hdrLen);
        p += hdrLen;
        if (unshared > 0) {
            std::memcpy(p, key.data() + shared, unshared);
            p += unshared;
        }
        if (valLen > 0) {
            std::memcpy(p, value.data(), valLen);
        }
        return base + total;
    });

    lastKey_.assign(key.data(), key.size());
    ++entryCount_;
}

std::string_view BlockBuilder::finishView() {
    // Remove duplicate first restart if present (constructor + first add both push 0)
    if (restartOffsets_.size() >= 2 && restartOffsets_[0] == 0 && restartOffsets_[1] == 0) {
        restartOffsets_.erase(restartOffsets_.begin());
    }

    // Append restart offsets + count in a single resize_and_overwrite pass.
    const size_t nRestarts = restartOffsets_.size();
    const size_t footerBytes = (nRestarts + 1) * sizeof(uint32_t);
    const size_t base = buffer_.size();
    buffer_.resize_and_overwrite(base + footerBytes, [&](char* out, size_t) noexcept {
        char* p = out + base;
        for (uint32_t offset : restartOffsets_) {
            std::memcpy(p, &offset, sizeof(uint32_t));
            p += sizeof(uint32_t);
        }
        const uint32_t count = static_cast<uint32_t>(nRestarts);
        std::memcpy(p, &count, sizeof(uint32_t));
        return base + footerBytes;
    });
    return buffer_;
}

std::string BlockBuilder::finish() {
    (void)finishView();
    return std::move(buffer_);
}

size_t BlockBuilder::currentSize() const {
    // Entries + estimated restart footer
    return buffer_.size() + restartOffsets_.size() * sizeof(uint32_t) + sizeof(uint32_t);
}

void BlockBuilder::reset() {
    buffer_.clear();
    lastKey_.clear();
    restartOffsets_.clear();
    restartOffsets_.push_back(0);
    entryCount_ = 0;
}

// --- BlockReader ---

bool BlockReader::decodeVarint32Slow(const char*& p, const char* limit, uint32_t& result) {
    result = 0;
    for (int shift = 0; shift < 35 && p < limit; shift += 7) {
        uint8_t byte = static_cast<uint8_t>(*p);
        ++p;
        result |= (static_cast<uint32_t>(byte & 0x7f)) << shift;
        if ((byte & 0x80) == 0) {
            return true;
        }
    }
    return false;
}

BlockReader::BlockReader(std::string_view data) : data_(data) {
    // Need at least 4 bytes for restart_count
    if (data.size() < sizeof(uint32_t)) {
        return;
    }

    // Read restart count from last 4 bytes
    restartCount_ = decodeFixed32(data.data() + data.size() - sizeof(uint32_t));

    // Validate: need restartCount * 4 bytes for offsets + 4 bytes for count
    size_t restartFooterSize = static_cast<size_t>(restartCount_) * sizeof(uint32_t) + sizeof(uint32_t);
    if (restartFooterSize > data.size()) {
        return;
    }

    dataSize_ = data.size() - restartFooterSize;
    restartsBase_ = data.data() + dataSize_;
    valid_ = true;
}

BlockReader::Iterator BlockReader::newIterator() const {
    return Iterator(this);
}

// --- BlockReader::Iterator ---

BlockReader::Iterator::Iterator(const BlockReader* reader) : reader_(reader) {}

bool BlockReader::Iterator::decodeEntry() {
    if (!reader_ || offset_ >= reader_->dataSize_) {
        valid_ = false;
        return false;
    }

    const char* p = reader_->data_.data() + offset_;
    const char* limit = reader_->data_.data() + reader_->dataSize_;

    uint32_t shared, unshared, valLen;
    if (!BlockReader::decodeVarint32(p, limit, shared) || !BlockReader::decodeVarint32(p, limit, unshared) ||
        !BlockReader::decodeVarint32(p, limit, valLen)) {
        valid_ = false;
        return false;
    }

    // Validate bounds
    if (static_cast<size_t>(p - reader_->data_.data()) + unshared + valLen > reader_->dataSize_) {
        valid_ = false;
        return false;
    }

    // Reconstruct key: keep shared prefix from previous key, append suffix
    if (shared > currentKeyLen()) {
        valid_ = false;
        return false;
    }
    const size_t newLen = static_cast<size_t>(shared) + unshared;
    if (!useOverflowKey_ && newLen <= kInlineKeyCap) [[likely]] {
        if (unshared > 0) {
            std::memcpy(inlineKey_ + shared, p, unshared);
        }
        inlineKeyLen_ = newLen;
    } else {
        if (!useOverflowKey_) {
            overflowKey_.assign(inlineKey_, shared);
            useOverflowKey_ = true;
        } else {
            overflowKey_.resize(shared);
        }
        overflowKey_.append(p, unshared);
    }
    p += unshared;

    value_ = std::string_view(p, valLen);
    p += valLen;

    offset_ = static_cast<size_t>(p - reader_->data_.data());
    valid_ = true;
    return true;
}

void BlockReader::Iterator::seekToRestartPoint(size_t restartIndex) {
    if (!reader_ || restartIndex >= reader_->restartCount_) {
        valid_ = false;
        return;
    }
    offset_ = BlockReader::decodeFixed32(reader_->restartsBase_ + restartIndex * 4);
    clearKey();  // Restart points always store the full key (shared=0)
    decodeEntry();
}

void BlockReader::Iterator::seekToFirst() {
    if (!reader_ || !reader_->valid_ || reader_->dataSize_ == 0) {
        valid_ = false;
        return;
    }
    offset_ = 0;
    clearKey();
    decodeEntry();
}

void BlockReader::Iterator::next() {
    if (!valid_)
        return;
    decodeEntry();
}

void BlockReader::Iterator::seek(std::string_view target) {
    if (!reader_ || !reader_->valid_ || reader_->restartCount_ == 0) {
        valid_ = false;
        return;
    }

    // Binary search over restart points to find the last restart point
    // whose key is <= target.
    size_t lo = 0;
    size_t hi = reader_->restartCount_;

    while (lo + 1 < hi) {
        size_t mid = lo + (hi - lo) / 2;
        // Decode the key at restart point mid
        uint32_t restartOffset = BlockReader::decodeFixed32(reader_->restartsBase_ + mid * 4);
        const char* p = reader_->data_.data() + restartOffset;
        const char* limit = reader_->data_.data() + reader_->dataSize_;

        uint32_t shared, unshared, valLen;
        if (!BlockReader::decodeVarint32(p, limit, shared) || !BlockReader::decodeVarint32(p, limit, unshared) ||
            !BlockReader::decodeVarint32(p, limit, valLen)) {
            valid_ = false;
            return;
        }
        // At restart points, shared must be 0
        std::string_view restartKey(p, unshared);
        if (restartKey < target) {
            lo = mid;
        } else {
            hi = mid;
        }
    }

    // Position at the restart point and linear scan to find target
    seekToRestartPoint(lo);
    while (valid_ && key() < target) {
        next();
    }
}

bool BlockReader::findExact(std::string_view target, std::string_view& outValue) const {
    if (!valid_ || restartCount_ == 0) {
        return false;
    }

    const char* const base = data_.data();
    const char* const limit = base + dataSize_;

    // Binary search over restart points to find the last restart point <= target.
    size_t lo = 0;
    size_t hi = restartCount_;
    while (lo + 1 < hi) {
        const size_t mid = lo + (hi - lo) / 2;
        const uint32_t restartOffset = decodeFixed32(restartsBase_ + mid * 4);
        if (restartOffset >= dataSize_) {
            return false;
        }
        const char* p = base + restartOffset;
        uint32_t shared, unshared, valLen;
        if (!decodeVarint32(p, limit, shared) || !decodeVarint32(p, limit, unshared) ||
            !decodeVarint32(p, limit, valLen) ||
            static_cast<size_t>(limit - p) < static_cast<size_t>(unshared) + valLen) {
            return false;
        }
        const std::string_view restartKey(p, unshared);
        const int cmp = restartKey.compare(target);
        if (cmp < 0) {
            lo = mid;
        } else if (cmp == 0) {
            outValue = std::string_view(p + unshared, valLen);
            return true;
        } else {
            hi = mid;
        }
    }

    const uint32_t regionStart = decodeFixed32(restartsBase_ + lo * 4);
    const size_t regionEnd = (lo + 1 < restartCount_) ? decodeFixed32(restartsBase_ + (lo + 1) * 4) : dataSize_;
    if (regionStart >= dataSize_ || regionEnd > dataSize_ || regionStart > regionEnd) {
        return false;
    }

    const char* p = base + regionStart;
    const char* const regionLimit = base + regionEnd;

    auto mismatchOffset = [](const char* a, size_t aLen, const char* b, size_t bLen) -> size_t {
        const size_t n = std::min(aLen, bLen);
        size_t i = 0;
        while (i + 8 <= n) {
            uint64_t wa, wb;
            std::memcpy(&wa, a + i, 8);
            std::memcpy(&wb, b + i, 8);
            if (wa != wb) {
                return i + static_cast<size_t>(__builtin_ctzll(wa ^ wb) >> 3);
            }
            i += 8;
        }
        while (i < n && a[i] == b[i]) {
            ++i;
        }
        return i;
    };

    // Track common prefix length between the previous scanned key and `target`.
    size_t matched = 0;
    bool first = true;

    while (p < regionLimit) {
        uint32_t shared, unshared, valLen;
        if (!decodeVarint32(p, limit, shared) || !decodeVarint32(p, limit, unshared) ||
            !decodeVarint32(p, limit, valLen) ||
            static_cast<size_t>(limit - p) < static_cast<size_t>(unshared) + valLen) {
            return false;
        }

        if (!first) {
            if (shared > matched) {
                // New key shares the mismatch byte with prevKey (< target), so newKey < target.
                p += static_cast<size_t>(unshared) + valLen;
                continue;
            }
            if (shared < matched) {
                // Sorted keys: newKey diverged before `matched`, so newKey > target.
                return false;
            }
        }
        first = false;

        const char* const remData = target.data() + shared;
        const size_t remLen = target.size() - shared;
        const size_t m = mismatchOffset(p, unshared, remData, remLen);
        if (m == unshared && m == remLen) {
            outValue = std::string_view(p + unshared, valLen);
            return true;
        }
        if (m == remLen || (m < unshared && static_cast<unsigned char>(p[m]) > static_cast<unsigned char>(remData[m]))) {
            return false;
        }
        matched = shared + m;
        p += static_cast<size_t>(unshared) + valLen;
    }

    return false;
}

size_t BlockReader::restartsBelow(std::string_view bound) const {
    if (!valid_ || restartCount_ == 0) {
        return 0;
    }
    const char* const base = data_.data();
    const char* const limit = base + dataSize_;
    size_t lo = 0;
    size_t hi = restartCount_;
    while (lo < hi) {
        const size_t mid = lo + (hi - lo) / 2;
        const uint32_t restartOffset = decodeFixed32(restartsBase_ + mid * 4);
        if (restartOffset >= dataSize_) {
            hi = mid;
            continue;
        }
        const char* p = base + restartOffset;
        uint32_t shared, unshared, valLen;
        if (decodeVarint32(p, limit, shared) && decodeVarint32(p, limit, unshared) &&
            decodeVarint32(p, limit, valLen) &&
            static_cast<size_t>(limit - p) >= static_cast<size_t>(unshared) + valLen &&
            std::string_view(p, unshared) < bound) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

}  // namespace timestar::index
