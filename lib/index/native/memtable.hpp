#pragma once

#include <tsl/robin_map.h>

#include <cstddef>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace timestar::index {

// In-memory sorted key-value store for the native index.
// Backed by std::map for simplicity (adequate for metadata workload).
//
// Supports Put, Get, Delete (via tombstone), and sorted iteration.
// No locking needed — Seastar single-threaded per shard.
//
// A tombstone is represented by std::nullopt in the map value.
// This is important for correct merge behavior: a tombstone in the MemTable
// must suppress older values in SSTables.
class MemTable {
public:
    MemTable() = default;
    MemTable(const MemTable&) = delete;
    MemTable& operator=(const MemTable&) = delete;

    // Insert or update a key-value pair.
    void put(std::string_view key, std::string_view value);
    // Move-owning variant: avoids copying key/value buffers when the caller
    // owns an IndexWriteBatch that is being consumed.
    void putMove(std::string&& key, std::string&& value);

    // Look up a key. Returns:
    //   - std::nullopt if the key is not present OR is a tombstone
    //   - The value string if the key is present and live
    // Use isTombstone() to distinguish "not present" from "deleted".
    std::optional<std::string_view> get(std::string_view key) const;

    // Single-traversal lookup that distinguishes absent / tombstone / live.
    // outValue is filled only for Live and only when non-null.
    enum class ProbeResult { Absent, Tombstone, Live };
    ProbeResult probe(std::string_view key, std::string* outValue = nullptr) const;
    // Zero-copy view variant valid until the next mutation or suspension.
    ProbeResult probeView(std::string_view key, std::string_view* outValue = nullptr) const;

    // Insert a tombstone for the key (marks it as deleted).
    void remove(std::string_view key);
    void removeMove(std::string&& key);

    // Check if a key is a tombstone.
    bool isTombstone(std::string_view key) const;

    // Approximate memory usage in bytes.
    size_t approximateMemoryUsage() const { return approxMemory_; }

    // Number of entries (including tombstones).
    size_t size() const { return entries_.size(); }

    bool empty() const { return entries_.empty(); }

    // Sorted iteration over entries.
    class Iterator {
    public:
        Iterator() = default;

        void seekToFirst();
        void seek(std::string_view target);
        void next();
        // Reverse iteration: position at the last key strictly below `bound`
        // (the last key of all when `bound` is empty), then step backwards.
        void seekBefore(std::string_view bound);
        void prev();

        bool valid() const { return valid_; }
        std::string_view key() const { return it_->first; }
        // Returns the value, or empty string_view for tombstones.
        std::string_view value() const { return it_->second ? std::string_view(*it_->second) : std::string_view(); }
        bool isTombstone() const { return !it_->second.has_value(); }

    private:
        friend class MemTable;
        using MapIter = std::map<std::string, std::optional<std::string>, std::less<>>::const_iterator;
        explicit Iterator(const MemTable* table);

        const MemTable* table_ = nullptr;
        MapIter it_;
        bool valid_ = false;
    };

    Iterator newIterator() const;

private:
    // Using std::less<> enables heterogeneous lookup with string_view.
    // std::map nodes never move in memory and MemTable never erases nodes, so
    // hashIndex_ holds stable string_view keys and value pointers for O(1)
    // point lookups and overwrites while entries_ serves sorted range scans.
    std::map<std::string, std::optional<std::string>, std::less<>> entries_;
    tsl::robin_map<std::string_view, std::optional<std::string>*> hashIndex_;
    size_t approxMemory_ = 0;
};

}  // namespace timestar::index
