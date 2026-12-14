#pragma once

#include <tsl/robin_map.h>

#include <cstddef>
#include <cstdint>
#include <seastar/core/shared_ptr.hh>
#include <string>
#include <vector>

namespace timestar::index {

// Byte-budgeted LRU cache for decompressed SSTable data blocks.
// Single-threaded (Seastar shard-local) — no locking needed.
// Key: (cache_id, block_index) where cache_id is unique per SSTableReader.
//
// Uses a flat intrusive doubly-linked pool (32-bit indices into a contiguous
// vector) instead of std::list, eliminating per-entry heap node allocations
// while preserving exact LRU eviction order.
class BlockCache {
public:
    explicit BlockCache(size_t maxBytes) : maxBytes_(maxBytes) {}

    // Look up a cached block. Returns shared_ptr to block data on hit (zero-copy),
    // or nullptr on miss. Promotes entry to MRU on hit.
    seastar::lw_shared_ptr<const std::string> get(uint64_t cacheId, size_t blockIndex) {
        if (lastIdx_ != kNull && nodes_[lastIdx_].key.cacheId == cacheId &&
            nodes_[lastIdx_].key.blockIndex == blockIndex) {
            return nodes_[lastIdx_].data;
        }
        auto it = map_.find({cacheId, blockIndex});
        if (it == map_.end())
            return nullptr;
        const uint32_t idx = it->second;
        moveToFront(idx);
        lastIdx_ = idx;
        return nodes_[idx].data;
    }

    // Synchronous non-owning lookup for shard-local callers that do not yield
    // while reading the block (avoids lw_shared_ptr refcount traffic).
    const std::string* getPtr(uint64_t cacheId, size_t blockIndex) {
        if (lastIdx_ != kNull && nodes_[lastIdx_].key.cacheId == cacheId &&
            nodes_[lastIdx_].key.blockIndex == blockIndex) {
            return nodes_[lastIdx_].data.get();
        }
        auto it = map_.find({cacheId, blockIndex});
        if (it == map_.end())
            return nullptr;
        const uint32_t idx = it->second;
        moveToFront(idx);
        lastIdx_ = idx;
        return nodes_[idx].data.get();
    }

    // Insert a block into the cache. Takes ownership via shared_ptr.
    // Returns the cached shared_ptr. May evict LRU entries to stay under budget.
    seastar::lw_shared_ptr<const std::string> put(uint64_t cacheId, size_t blockIndex,
                                                  seastar::lw_shared_ptr<const std::string> data) {
        CacheKey key{cacheId, blockIndex};
        size_t dataBytes = data ? data->size() : 0;
        size_t entrySize = sizeof(Node) + dataBytes + 64;

        auto it = map_.find(key);
        if (it != map_.end()) {
            const uint32_t idx = it->second;
            Node& node = nodes_[idx];
            currentBytes_ -= node.entrySize;
            node.data = std::move(data);
            node.entrySize = entrySize;
            currentBytes_ += entrySize;
            moveToFront(idx);
            lastIdx_ = idx;
            return node.data;
        }

        while (tail_ != kNull && currentBytes_ + entrySize > maxBytes_) {
            evictOne();
        }

        const uint32_t idx = allocNode();
        Node& node = nodes_[idx];
        node.key = key;
        node.data = std::move(data);
        node.entrySize = entrySize;
        linkFront(idx);
        map_[key] = idx;
        currentBytes_ += entrySize;
        lastIdx_ = idx;
        return node.data;
    }

    // Convenience overload: wraps a plain string in a shared_ptr and caches it.
    seastar::lw_shared_ptr<const std::string> put(uint64_t cacheId, size_t blockIndex, std::string data) {
        auto ptr = seastar::make_lw_shared<const std::string>(std::move(data));
        return put(cacheId, blockIndex, std::move(ptr));
    }

    // Evict all entries for a given cache ID (called when SSTableReader is destroyed).
    void evict(uint64_t cacheId) {
        if (lastIdx_ != kNull && nodes_[lastIdx_].key.cacheId == cacheId) {
            lastIdx_ = kNull;
        }
        uint32_t cur = head_;
        while (cur != kNull) {
            const uint32_t next = nodes_[cur].next;
            if (nodes_[cur].key.cacheId == cacheId) {
                currentBytes_ -= nodes_[cur].entrySize;
                map_.erase(nodes_[cur].key);
                unlink(cur);
                releaseNode(cur);
            }
            cur = next;
        }
    }

    // Generate a unique cache ID. Thread-local monotonic counter.
    static uint64_t nextCacheId() {
        static thread_local uint64_t counter = 0;
        return ++counter;
    }

    size_t size() const { return map_.size(); }
    size_t currentBytes() const { return currentBytes_; }
    size_t maxBytes() const { return maxBytes_; }

private:
    static constexpr uint32_t kNull = ~uint32_t{0};

    struct CacheKey {
        uint64_t cacheId;
        size_t blockIndex;
        bool operator==(const CacheKey& other) const {
            return cacheId == other.cacheId && blockIndex == other.blockIndex;
        }
    };

    struct CacheKeyHash {
        size_t operator()(const CacheKey& k) const {
            return (k.cacheId * 0x9E3779B97F4A7C15ULL) ^ (k.blockIndex * 0xBF58476D1CE4E5B9ULL);
        }
    };

    struct Node {
        CacheKey key{0, 0};
        seastar::lw_shared_ptr<const std::string> data;
        size_t entrySize = 0;
        uint32_t prev = kNull;
        uint32_t next = kNull;
    };

    uint32_t allocNode() {
        if (!freeList_.empty()) {
            const uint32_t idx = freeList_.back();
            freeList_.pop_back();
            return idx;
        }
        const uint32_t idx = static_cast<uint32_t>(nodes_.size());
        nodes_.emplace_back();
        return idx;
    }

    void releaseNode(uint32_t idx) {
        nodes_[idx].data = nullptr;
        nodes_[idx].prev = kNull;
        nodes_[idx].next = kNull;
        freeList_.push_back(idx);
    }

    void linkFront(uint32_t idx) noexcept {
        nodes_[idx].prev = kNull;
        nodes_[idx].next = head_;
        if (head_ != kNull) {
            nodes_[head_].prev = idx;
        } else {
            tail_ = idx;
        }
        head_ = idx;
    }

    void unlink(uint32_t idx) noexcept {
        const uint32_t p = nodes_[idx].prev;
        const uint32_t n = nodes_[idx].next;
        if (p != kNull) {
            nodes_[p].next = n;
        } else {
            head_ = n;
        }
        if (n != kNull) {
            nodes_[n].prev = p;
        } else {
            tail_ = p;
        }
        nodes_[idx].prev = kNull;
        nodes_[idx].next = kNull;
    }

    void moveToFront(uint32_t idx) noexcept {
        if (idx == head_) {
            return;
        }
        unlink(idx);
        linkFront(idx);
    }

    void evictOne() {
        if (tail_ == kNull)
            return;
        const uint32_t idx = tail_;
        if (lastIdx_ == idx) {
            lastIdx_ = kNull;
        }
        currentBytes_ -= nodes_[idx].entrySize;
        map_.erase(nodes_[idx].key);
        unlink(idx);
        releaseNode(idx);
    }

    std::vector<Node> nodes_;
    std::vector<uint32_t> freeList_;
    tsl::robin_map<CacheKey, uint32_t, CacheKeyHash> map_;
    uint32_t head_ = kNull;
    uint32_t tail_ = kNull;
    uint32_t lastIdx_ = kNull;
    size_t maxBytes_;
    size_t currentBytes_ = 0;
};

}  // namespace timestar::index
