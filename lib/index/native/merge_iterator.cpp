#include "merge_iterator.hpp"

#include <algorithm>
#include <seastar/core/coroutine.hh>

namespace timestar::index {

MergeIterator::MergeIterator(std::vector<std::unique_ptr<IteratorSource>> sources) : sources_(std::move(sources)) {}

bool MergeIterator::heapLess(size_t a, size_t b) const {
    // Sort by cached key first, then by priority (lower = newer = preferred)
    int cmp = heap_[a].key.compare(heap_[b].key);
    if (cmp != 0)
        return cmp < 0;
    return sources_[heap_[a].sourceIndex]->priority() < sources_[heap_[b].sourceIndex]->priority();
}

void MergeIterator::siftDown(size_t i) {
    size_t n = heap_.size();
    while (true) {
        size_t smallest = i;
        size_t left = 2 * i + 1;
        size_t right = 2 * i + 2;
        if (left < n && heapLess(left, smallest))
            smallest = left;
        if (right < n && heapLess(right, smallest))
            smallest = right;
        if (smallest == i)
            break;
        std::swap(heap_[i], heap_[smallest]);
        i = smallest;
    }
}

void MergeIterator::siftUp(size_t i) {
    while (i > 0) {
        size_t parent = (i - 1) / 2;
        if (heapLess(i, parent)) {
            std::swap(heap_[i], heap_[parent]);
            i = parent;
        } else {
            break;
        }
    }
}

void MergeIterator::rebuildHeap() {
    heap_.clear();
    for (size_t i = 0; i < sources_.size(); ++i) {
        if (sources_[i]->valid()) {
            heap_.push_back({i, sources_[i]->key()});
        }
    }
    // Build min-heap
    for (int i = static_cast<int>(heap_.size()) / 2 - 1; i >= 0; --i) {
        siftDown(static_cast<size_t>(i));
    }
}

seastar::future<> MergeIterator::seekToFirst() {
    for (auto& src : sources_) {
        co_await src->seekToFirst();
    }
    rebuildHeap();
    co_await findNext();
}

seastar::future<> MergeIterator::seek(std::string_view target) {
    for (auto& src : sources_) {
        co_await src->seek(target);
    }
    rebuildHeap();
    co_await findNext();
}

void MergeIterator::refreshTop() {
    auto& top = sources_[heap_[0].sourceIndex];
    if (top->valid()) {
        heap_[0].key = top->key();  // refresh cached key after advance
    } else {
        heap_[0] = heap_.back();
        heap_.pop_back();
        if (heap_.empty()) {
            return;
        }
    }
    siftDown(0);
}

void MergeIterator::selectTop() {
    auto& winner = sources_[heap_[0].sourceIndex];
    currentKey_.assign(heap_[0].key.data(), heap_[0].key.size());
    // The caller reads value() only after this coroutine's awaiters have been
    // resumed, and when the search suspended on the way other fibers run in
    // between. A view of a memtable value would then outlive a concurrent
    // overwrite of that key.
    if (winner->valueMayChange()) {
        ownedValue_.assign(winner->value());
        currentValue_ = ownedValue_;
    } else {
        currentValue_ = winner->value();
    }
    valid_ = true;
}

bool MergeIterator::tryNext() {
    if (!valid_) {
        return true;
    }
    // Interrupted at any point, next() carries on: the sources already
    // advanced are past currentKey_, the rest are still at it.
    while (!heap_.empty() && heap_[0].key == currentKey_) {
        if (!sources_[heap_[0].sourceIndex]->tryNext()) {
            return false;
        }
        refreshTop();
    }
    if (heap_.empty()) {
        valid_ = false;
        return true;
    }
    // A tombstone is left for findNext(), untouched: it hides the same key in
    // older sources, and a skip abandoned half-way would bring that key back.
    if (sources_[heap_[0].sourceIndex]->isTombstone()) {
        return false;
    }
    selectTop();
    return true;
}

seastar::future<> MergeIterator::next() {
    if (!valid_)
        co_return;

    // Advance all sources that are positioned at the current key
    // (skip duplicates from lower-priority sources)
    while (!heap_.empty() && heap_[0].key == currentKey_) {
        co_await sources_[heap_[0].sourceIndex]->next();
        refreshTop();
    }

    co_await findNext();
}

seastar::future<> MergeIterator::findNext() {
    // Skip tombstones: the top of the heap is the winning entry for each key.
    // If it's a tombstone, skip all sources at that key and try the next key.
    while (!heap_.empty()) {
        if (!sources_[heap_[0].sourceIndex]->isTombstone()) {
            selectTop();
            co_return;
        }

        // Tombstone: skip all sources at this key
        std::string tombstoneKey(heap_[0].key);
        while (!heap_.empty() && heap_[0].key == tombstoneKey) {
            co_await sources_[heap_[0].sourceIndex]->next();
            refreshTop();
        }
    }

    valid_ = false;
}

}  // namespace timestar::index
