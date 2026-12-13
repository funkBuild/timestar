#pragma once

// One mutex per partition, created on first use and erased when idle.
//
// A partition's writes (and its index backfill) are serialised by holding
// this for the whole read-modify-write. Nothing is kept for a partition that
// nobody is writing: production has ten thousand collections on a shard, most
// of them touched rarely, so the lock table must not grow with the keyspace.
// Shard-local; no cross-shard use.

#include <tsl/robin_map.h>

#include <memory>
#include <optional>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_ptr.hh>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace timestar::docstore {

class PartitionLocks {
    struct Entry {
        std::string key;
        seastar::semaphore sem{1};
        size_t users = 0;
    };
    // Key view points into entry->key, which is heap-stable for the entire time
    // the entry lives in map_ (and never mutated while in map_).
    using Map = tsl::robin_map<std::string_view, seastar::lw_shared_ptr<Entry>>;
    static constexpr size_t kMaxFreeEntries = 64;

public:
    class Holder {
    public:
        Holder() = default;
        Holder(PartitionLocks* owner, seastar::lw_shared_ptr<Entry> entry, seastar::semaphore_units<> units)
            : owner_(owner), entry_(std::move(entry)), units_(std::move(units)) {}
        Holder(Holder&& o) noexcept
            : owner_(std::exchange(o.owner_, nullptr)),
              entry_(std::move(o.entry_)),
              units_(std::move(o.units_)) {}
        Holder& operator=(Holder&& o) noexcept {
            if (this != &o) {
                release();
                owner_ = std::exchange(o.owner_, nullptr);
                entry_ = std::move(o.entry_);
                units_ = std::move(o.units_);
            }
            return *this;
        }
        Holder(const Holder&) = delete;
        Holder& operator=(const Holder&) = delete;
        ~Holder() { release(); }

        void release() noexcept {
            if (!owner_) {
                return;
            }
            units_.return_all();
            owner_->leave(std::move(entry_));
            owner_ = nullptr;
        }

    private:
        PartitionLocks* owner_ = nullptr;
        seastar::lw_shared_ptr<Entry> entry_;
        seastar::semaphore_units<> units_;
    };

    // Uncontended fast path: zero coroutine frame allocation and (once the
    // small freelist is warm) zero heap allocations.
    seastar::future<Holder> acquire(std::string_view partitionPrefix) {
        seastar::lw_shared_ptr<Entry> entry;
        if (auto it = map_.find(partitionPrefix); it != map_.end()) {
            entry = it->second;
        } else {
            if (!freeEntries_.empty()) {
                entry = std::move(freeEntries_.back());
                freeEntries_.pop_back();
                entry->key.assign(partitionPrefix);
            } else {
                entry = seastar::make_lw_shared<Entry>();
                entry->key.assign(partitionPrefix);
            }
            map_.emplace(std::string_view(entry->key), entry);
        }
        ++entry->users;
        if (auto units = seastar::try_get_units(entry->sem, 1)) {
            return seastar::make_ready_future<Holder>(Holder(this, std::move(entry), std::move(*units)));
        }
        return acquireSlow(std::move(entry));
    }

    // True if no partition is currently locked or queued on this shard.
    bool empty() const noexcept { return map_.empty(); }

    // True if `partitionPrefix` currently has a holder or queued waiter.
    bool isLocked(std::string_view partitionPrefix) const noexcept {
        return !map_.empty() && map_.contains(partitionPrefix);
    }

    // Non-blocking lock acquisition: returns Holder immediately if uncontended,
    // or nullopt without inserting/queuing when contended.
    std::optional<Holder> tryAcquire(std::string_view partitionPrefix) {
        if (auto it = map_.find(partitionPrefix); it != map_.end()) {
            auto& entry = it->second;
            if (auto units = seastar::try_get_units(entry->sem, 1)) {
                ++entry->users;
                return Holder(this, entry, std::move(*units));
            }
            return std::nullopt;
        }
        seastar::lw_shared_ptr<Entry> entry;
        if (!freeEntries_.empty()) {
            entry = std::move(freeEntries_.back());
            freeEntries_.pop_back();
            entry->key.assign(partitionPrefix);
        } else {
            entry = seastar::make_lw_shared<Entry>();
            entry->key.assign(partitionPrefix);
        }
        map_.emplace(std::string_view(entry->key), entry);
        ++entry->users;
        auto units = seastar::try_get_units(entry->sem, 1);
        return Holder(this, std::move(entry), std::move(*units));
    }

    // Partitions currently locked or queued for (tests, metrics).
    size_t activePartitions() const { return map_.size(); }

private:
    seastar::future<Holder> acquireSlow(seastar::lw_shared_ptr<Entry> entry) {
        try {
            auto units = co_await seastar::get_units(entry->sem, 1);
            co_return Holder(this, std::move(entry), std::move(units));
        } catch (...) {
            leave(std::move(entry));
            throw;
        }
    }

    void leave(seastar::lw_shared_ptr<Entry> entry) noexcept {
        if (--entry->users == 0) {
            map_.erase(std::string_view(entry->key));
            if (freeEntries_.size() < kMaxFreeEntries && entry->key.capacity() <= 1024) {
                freeEntries_.push_back(std::move(entry));
            }
        }
    }

    Map map_;
    std::vector<seastar::lw_shared_ptr<Entry>> freeEntries_;
};

}  // namespace timestar::docstore
