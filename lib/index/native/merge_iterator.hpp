#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <seastar/core/future.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::index {

// Abstract interface for an iterator source used by MergeIterator.
// Both MemTable iterators and SSTable iterators implement this.
class IteratorSource {
public:
    virtual ~IteratorSource() = default;

    // Async interface
    virtual seastar::future<> seek(std::string_view target) = 0;
    virtual seastar::future<> seekToFirst() = 0;
    virtual seastar::future<> next() = 0;
    // Advances like next() if that needs no I/O. False means nothing was
    // done and next() has to be called. The default never advances.
    virtual bool tryNext() { return false; }

    virtual bool valid() const = 0;
    virtual std::string_view key() const = 0;
    virtual std::string_view value() const = 0;
    virtual bool isTombstone() const = 0;

    // Lower number = newer. MemTable = 0, newer SSTables = lower numbers.
    // Used to resolve duplicate keys: newest source wins.
    virtual int priority() const = 0;

    // True when a value() view can be invalidated by something other than
    // this source advancing — a memtable, whose values are replaced by
    // concurrent writes. MergeIterator copies such a value when it selects it.
    virtual bool valueMayChange() const { return false; }
};

// Merges multiple sorted iterator sources into a single sorted stream.
// - Duplicate keys: the source with the lowest priority() wins (newest).
// - Tombstones: suppressed in output (deleted keys produce no output).
//
// Uses a min-heap of sources, keyed by (current_key, priority).
class MergeIterator {
public:
    explicit MergeIterator(std::vector<std::unique_ptr<IteratorSource>> sources);

    // Async interface
    seastar::future<> seek(std::string_view target);
    seastar::future<> seekToFirst();
    seastar::future<> next();
    // next() without a coroutine when no source has to read a block (and no
    // tombstone is in the way), which is nearly every step of a scan. False
    // means the step is not finished: call next(), which completes it.
    bool tryNext();

    bool valid() const { return valid_; }
    std::string_view key() const { return currentKey_; }
    // The winning source's value: a zero-copy view when the source pins it
    // (an SSTable block), an owned copy when the source is a memtable (see
    // IteratorSource::valueMayChange). Valid until the next next()/seek().
    std::string_view value() const { return currentValue_; }

private:
    struct HeapEntry {
        size_t sourceIndex;
        // Cached view of sources_[sourceIndex]->key() — avoids two virtual
        // calls per heap comparison. Refreshed whenever the source advances.
        std::string_view key;
    };

    std::vector<std::unique_ptr<IteratorSource>> sources_;
    std::vector<HeapEntry> heap_;
    bool valid_ = false;
    std::string currentKey_;  // Owned — next() compares against it after advancing sources
    std::string_view currentValue_;
    std::string ownedValue_;  // backs currentValue_ when the winner's values may change

    // Rebuild heap from all valid sources
    void rebuildHeap();

    // Standard min-heap operations
    void siftDown(size_t i);
    void siftUp(size_t i);
    bool heapLess(size_t a, size_t b) const;

    // Advance past duplicate keys and tombstones
    seastar::future<> findNext();
    // Makes the live entry at the top of the heap the current one.
    void selectTop();
    // After the source at the top of the heap has advanced.
    void refreshTop();
};

}  // namespace timestar::index
