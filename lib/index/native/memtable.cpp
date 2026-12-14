#include "memtable.hpp"

namespace timestar::index {

void MemTable::put(std::string_view key, std::string_view value) {
    // O(1) overwrite fast path via hash index (avoids RB-tree traversal).
    if (auto hit = hashIndex_.find(key); hit != hashIndex_.end()) {
        auto& slot = *hit->second;
        const size_t oldSize = slot ? slot->size() : 0;
        approxMemory_ -= oldSize;
        approxMemory_ += value.size();
        if (slot) {
            slot->assign(value);
        } else {
            slot.emplace(value);
        }
        return;
    }

    auto [it, inserted] = entries_.emplace(std::string(key), std::string(value));
    if (inserted) {
        hashIndex_.emplace(std::string_view(it->first), &it->second);
        approxMemory_ += key.size() + value.size() + 80;
    }
}

void MemTable::putMove(std::string&& key, std::string&& value) {
    if (auto hit = hashIndex_.find(std::string_view(key)); hit != hashIndex_.end()) {
        auto& slot = *hit->second;
        const size_t oldSize = slot ? slot->size() : 0;
        approxMemory_ -= oldSize;
        approxMemory_ += value.size();
        // Move-assign directly: avoids copying multi-KB values on overwrite.
        slot = std::move(value);
        return;
    }

    const size_t keyLen = key.size();
    const size_t valLen = value.size();
    auto [it, inserted] = entries_.emplace(std::move(key), std::move(value));
    if (inserted) {
        hashIndex_.emplace(std::string_view(it->first), &it->second);
        approxMemory_ += keyLen + valLen + 80;
    }
}

std::optional<std::string_view> MemTable::get(std::string_view key) const {
    auto it = hashIndex_.find(key);
    if (it == hashIndex_.end()) {
        return std::nullopt;
    }
    const auto& slot = *it->second;
    if (!slot) {
        // Tombstone
        return std::nullopt;
    }
    return std::string_view(*slot);
}

void MemTable::remove(std::string_view key) {
    if (auto hit = hashIndex_.find(key); hit != hashIndex_.end()) {
        auto& slot = *hit->second;
        const size_t oldSize = slot ? slot->size() : 0;
        approxMemory_ -= oldSize;
        slot = std::nullopt;
        return;
    }
    auto [it, inserted] = entries_.emplace(std::string(key), std::nullopt);
    if (inserted) {
        hashIndex_.emplace(std::string_view(it->first), &it->second);
        approxMemory_ += key.size() + 80;
    }
}

void MemTable::removeMove(std::string&& key) {
    if (auto hit = hashIndex_.find(std::string_view(key)); hit != hashIndex_.end()) {
        auto& slot = *hit->second;
        const size_t oldSize = slot ? slot->size() : 0;
        approxMemory_ -= oldSize;
        slot = std::nullopt;
        return;
    }
    const size_t keyLen = key.size();
    auto [it, inserted] = entries_.emplace(std::move(key), std::nullopt);
    if (inserted) {
        hashIndex_.emplace(std::string_view(it->first), &it->second);
        approxMemory_ += keyLen + 80;
    }
}

MemTable::ProbeResult MemTable::probe(std::string_view key, std::string* outValue) const {
    auto it = hashIndex_.find(key);
    if (it == hashIndex_.end()) {
        return ProbeResult::Absent;
    }
    const auto& slot = *it->second;
    if (!slot) {
        return ProbeResult::Tombstone;
    }
    if (outValue) {
        *outValue = *slot;
    }
    return ProbeResult::Live;
}

MemTable::ProbeResult MemTable::probeView(std::string_view key, std::string_view* outValue) const {
    auto it = hashIndex_.find(key);
    if (it == hashIndex_.end()) {
        return ProbeResult::Absent;
    }
    const auto& slot = *it->second;
    if (!slot) {
        return ProbeResult::Tombstone;
    }
    if (outValue) {
        *outValue = *slot;
    }
    return ProbeResult::Live;
}

bool MemTable::isTombstone(std::string_view key) const {
    auto it = hashIndex_.find(key);
    return it != hashIndex_.end() && !(*it->second);
}

MemTable::Iterator MemTable::newIterator() const {
    return Iterator(this);
}

// --- Iterator ---

MemTable::Iterator::Iterator(const MemTable* table) : table_(table) {}

void MemTable::Iterator::seekToFirst() {
    if (!table_ || table_->entries_.empty()) {
        valid_ = false;
        return;
    }
    it_ = table_->entries_.begin();
    valid_ = true;
}

void MemTable::Iterator::seek(std::string_view target) {
    if (!table_) {
        valid_ = false;
        return;
    }
    it_ = table_->entries_.lower_bound(target);
    valid_ = (it_ != table_->entries_.end());
}

void MemTable::Iterator::next() {
    if (!valid_)
        return;
    ++it_;
    valid_ = (it_ != table_->entries_.end());
}

void MemTable::Iterator::seekBefore(std::string_view bound) {
    if (!table_) {
        valid_ = false;
        return;
    }
    it_ = bound.empty() ? table_->entries_.end() : table_->entries_.lower_bound(bound);
    valid_ = (it_ != table_->entries_.begin());
    if (valid_) {
        --it_;
    }
}

void MemTable::Iterator::prev() {
    if (!valid_)
        return;
    valid_ = (it_ != table_->entries_.begin());
    if (valid_) {
        --it_;
    }
}

}  // namespace timestar::index
