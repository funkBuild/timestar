#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::index {

// BlockBuilder creates a block of sorted key-value pairs with prefix compression.
//
// Format:
//   For each entry:
//     shared_prefix_len  (varint32)
//     unshared_key_len   (varint32)
//     value_len          (varint32)
//     key_suffix         (unshared_key_len bytes)
//     value              (value_len bytes)
//
//   At the end:
//     restart_offsets[]   (uint32_t each, little-endian)
//     restart_count       (uint32_t, little-endian)
//
// Restart points are placed every `restart_interval` entries. At a restart point,
// shared_prefix_len is 0 (full key stored). This allows binary search over restart
// points followed by a short linear scan.
class BlockBuilder {
public:
    explicit BlockBuilder(int restart_interval = 16);

    // Add a key-value pair. Keys MUST be added in sorted order.
    void add(std::string_view key, std::string_view value);

    // Finalize the block and return the raw (uncompressed) bytes.
    // After calling finish(), the builder is consumed — call reset() to reuse.
    std::string finish();

    // Finalize the block in-place and return a view into internal storage,
    // preserving buffer_ capacity across reset() calls (eliminates per-block
    // heap reallocations during MemTable flushes and compactions).
    std::string_view finishView();

    std::string_view lastKey() const noexcept { return lastKey_; }

    // Approximate current size of the block (for flush threshold decisions).
    size_t currentSize() const;

    // Whether any entries have been added.
    bool empty() const { return entryCount_ == 0; }

    // Reset the builder for reuse.
    void reset();

    // Number of entries added.
    size_t entryCount() const { return entryCount_; }

private:
    int restartInterval_;
    size_t entryCount_ = 0;
    std::string buffer_;
    std::string lastKey_;
    std::vector<uint32_t> restartOffsets_;

    static void appendVarint32(std::string& buf, uint32_t value);
};

// BlockReader reads a block produced by BlockBuilder and provides iteration
// with binary search support via restart points.
class BlockReader {
public:
    BlockReader() = default;

    // Construct from raw (uncompressed) block data. The data must remain valid
    // for the lifetime of the reader and any iterators created from it.
    explicit BlockReader(std::string_view data);

    // Returns false if the block data is malformed.
    bool valid() const { return valid_; }

    class Iterator {
    public:
        Iterator() = default;

        // Position at the first key >= target.
        void seek(std::string_view target);

        // Position at the first entry in the block.
        void seekToFirst();

        // Advance to the next entry.
        void next();

        bool valid() const { return valid_; }
        // Another entry follows the current one in this block.
        bool hasNext() const { return valid_ && offset_ < reader_->dataSize_; }
        std::string_view key() const {
            return useOverflowKey_ ? std::string_view(overflowKey_) : std::string_view(inlineKey_, inlineKeyLen_);
        }
        std::string_view value() const { return value_; }

    private:
        friend class BlockReader;
        explicit Iterator(const BlockReader* reader);

        static constexpr size_t kInlineKeyCap = 128;

        const BlockReader* reader_ = nullptr;
        bool valid_ = false;
        bool useOverflowKey_ = false;
        size_t offset_ = 0;        // Current position in block data
        size_t inlineKeyLen_ = 0;  // Length when stored inline
        char inlineKey_[kInlineKeyCap];
        std::string overflowKey_;  // Fallback for keys > 128 bytes
        std::string_view value_;

        size_t currentKeyLen() const noexcept { return useOverflowKey_ ? overflowKey_.size() : inlineKeyLen_; }
        void clearKey() noexcept {
            inlineKeyLen_ = 0;
            useOverflowKey_ = false;
        }

        // Decode the entry at the current offset, updating key_ and value_.
        // Returns false if the offset is past the data region.
        bool decodeEntry();

        // Seek to restart point index and decode the entry there.
        void seekToRestartPoint(size_t restartIndex);
    };

    Iterator newIterator() const;

    // Zero-allocation, prefix-aware exact lookup. On hit, sets `outValue` to a
    // view into the block's backing buffer and returns true.
    bool findExact(std::string_view target, std::string_view& outValue) const;

    // --- Regions: the entries from one restart point to the next ---
    size_t restartCount() const { return restartCount_; }
    // How many restart points have a key strictly below `bound`.
    size_t restartsBelow(std::string_view bound) const;
    // Calls fn(key, value) for each entry of region `index`, in order.
    template <class Fn>
    void forEachInRegion(size_t index, Fn&& fn) const {
        const size_t end = index + 1 < restartCount_ ? decodeFixed32(restartsBase_ + (index + 1) * 4) : dataSize_;
        Iterator it(this);
        it.seekToRestartPoint(index);
        while (it.valid()) {
            fn(it.key(), it.value());
            if (it.offset_ >= end) {
                break;
            }
            it.next();
        }
    }

    // Calls fn(key, value) for each entry of region `index`, stopping early when
    // fn returns false (e.g., seekBefore stopping as soon as key >= bound).
    template <class Fn>
    void forEachInRegionUntil(size_t index, Fn&& fn) const {
        const size_t end = index + 1 < restartCount_ ? decodeFixed32(restartsBase_ + (index + 1) * 4) : dataSize_;
        Iterator it(this);
        it.seekToRestartPoint(index);
        while (it.valid()) {
            if (!fn(it.key(), it.value())) {
                break;
            }
            if (it.offset_ >= end) {
                break;
            }
            it.next();
        }
    }

private:
    std::string_view data_;               // Raw block bytes (entries region only)
    const char* restartsBase_ = nullptr;  // Pointer to restart offsets (read via decodeFixed32 to avoid alignment UB)
    uint32_t restartCount_ = 0;
    size_t dataSize_ = 0;  // Size of entries region (before restarts)
    bool valid_ = false;

    static inline uint32_t decodeFixed32(const char* p) {
        uint32_t v;
        std::memcpy(&v, p, sizeof(v));
        return v;
    }
    static inline bool decodeVarint32(const char*& p, const char* limit, uint32_t& result) {
        if (p < limit) [[likely]] {
            const uint8_t b0 = static_cast<uint8_t>(*p);
            if (b0 < 0x80) [[likely]] {
                ++p;
                result = b0;
                return true;
            }
        }
        return decodeVarint32Slow(p, limit, result);
    }
    static bool decodeVarint32Slow(const char*& p, const char* limit, uint32_t& result);
};

}  // namespace timestar::index
