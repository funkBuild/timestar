#pragma once

#include <tsl/robin_map.h>

#include <cstddef>
#include <cstdint>
#include <list>
#include <seastar/core/shared_ptr.hh>
#include <string>

namespace timestar::index {

// Byte-budgeted LRU cache for decompressed SSTable data blocks.
// Single-threaded (Seastar shard-local) — no locking needed.
// Key: (cache_id, block_index) where cache_id is unique per SSTableReader.
//
// Stores blocks as seastar::lw_shared_ptr<const std::string> so cache hits
// return a shared pointer — zero-copy (avoids duplicating ~16KB per lookup).
class BlockCache {
public:
    explicit BlockCache(size_t maxBytes) : maxBytes_(maxBytes) {}

    // Look up a cached block. Returns shared_ptr to block data on hit (zero-copy),
    // or nullptr on miss. Promotes entry to MRU on hit.
    seastar::lw_shared_ptr<const std::string> get(uint64_t cacheId, size_t blockIndex) {
        if (hasLast_ && lastKey_.cacheId == cacheId && lastKey_.blockIndex == blockIndex) {
            return lastIter_->data;
        }
        auto it = map_.find({cacheId, blockIndex});
        if (it == map_.end())
            return nullptr;
        auto listIt = it->second;
        if (listIt != list_.begin()) {
            list_.splice(list_.begin(), list_, listIt);
        }
        lastKey_ = {cacheId, blockIndex};
        lastIter_ = listIt;
        hasLast_ = true;
        return listIt->data;
    }

    // Synchronous non-owning lookup for shard-local callers that do not yield
    // while reading the block (avoids lw_shared_ptr refcount traffic).
    const std::string* getPtr(uint64_t cacheId, size_t blockIndex) {
        if (hasLast_ && lastKey_.cacheId == cacheId && lastKey_.blockIndex == blockIndex) {
            return lastIter_->data.get();
        }
        auto it = map_.find({cacheId, blockIndex});
        if (it == map_.end())
            return nullptr;
        auto listIt = it->second;
        if (listIt != list_.begin()) {
            list_.splice(list_.begin(), list_, listIt);
        }
        lastKey_ = {cacheId, blockIndex};
        lastIter_ = listIt;
        hasLast_ = true;
        return listIt->data.get();
    }

    // Insert a block into the cache. Takes ownership via shared_ptr.
    // Returns the cached shared_ptr. May evict LRU entries to stay under budget.
    seastar::lw_shared_ptr<const std::string> put(uint64_t cacheId, size_t blockIndex,
                                                  seastar::lw_shared_ptr<const std::string> data) {
        CacheKey key{cacheId, blockIndex};
        size_t dataBytes = data ? data->size() : 0;
        size_t entrySize = sizeof(Entry) + dataBytes + 64;

        auto it = map_.find(key);
        if (it != map_.end()) {
            auto listIt = it->second;
            currentBytes_ -= listIt->entrySize;
            listIt->data = std::move(data);
            listIt->entrySize = entrySize;
            currentBytes_ += entrySize;
            if (listIt != list_.begin()) {
                list_.splice(list_.begin(), list_, listIt);
            }
            lastKey_ = key;
            lastIter_ = listIt;
            hasLast_ = true;
            return listIt->data;
        }

        while (!list_.empty() && currentBytes_ + entrySize > maxBytes_) {
            evictOne();
        }

        list_.push_front({key, std::move(data), entrySize});
        map_[key] = list_.begin();
        currentBytes_ += entrySize;
        lastKey_ = key;
        lastIter_ = list_.begin();
        hasLast_ = true;
        return list_.front().data;
    }

    // Convenience overload: wraps a plain string in a shared_ptr and caches it.
    seastar::lw_shared_ptr<const std::string> put(uint64_t cacheId, size_t blockIndex, std::string data) {
        auto ptr = seastar::make_lw_shared<const std::string>(std::move(data));
        return put(cacheId, blockIndex, std::move(ptr));
    }

    // Evict all entries for a given cache ID (called when SSTableReader is destroyed).
    void evict(uint64_t cacheId) {
        if (hasLast_ && lastKey_.cacheId == cacheId) {
            hasLast_ = false;
        }
        for (auto it = list_.begin(); it != list_.end();) {
            if (it->key.cacheId == cacheId) {
                currentBytes_ -= it->entrySize;
                map_.erase(it->key);
                it = list_.erase(it);
            } else {
                ++it;
            }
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

    struct Entry {
        CacheKey key;
        seastar::lw_shared_ptr<const std::string> data;
        size_t entrySize;
    };

    using ListType = std::list<Entry>;
    ListType list_;
    tsl::robin_map<CacheKey, typename ListType::iterator, CacheKeyHash> map_;
    CacheKey lastKey_{0, 0};
    typename ListType::iterator lastIter_{};
    bool hasLast_ = false;
    size_t maxBytes_;
    size_t currentBytes_ = 0;

    void evictOne() {
        if (list_.empty())
            return;
        auto& back = list_.back();
        if (hasLast_ && back.key == lastKey_) {
            hasLast_ = false;
        }
        currentBytes_ -= back.entrySize;
        map_.erase(back.key);
        list_.pop_back();
    }
};

}  // namespace timestar::index
