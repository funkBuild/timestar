#pragma once

// Document change feed, the owner-shard side.
//
// Subscribers to a collection are registered on the shard that OWNS the
// collection, so the writer knows exactly who is listening: a collection
// nobody watches costs one hash lookup per write and builds no event text.
// (iot-core's Redis feed could not know that, which is what its "light"
// messages and watch announcements existed to work around.)
//
// Each subscriber lives on the shard that holds its HTTP connection. An event
// is formatted once here and handed to each subscriber's shard, where it goes
// into that subscriber's bounded queue (see FeedSubscriber).
//
// Delivery is at most once, in order per collection (`seq`), and a subscriber
// is told to RESYNC — read its query again — whenever it may have missed
// something: on connect and when its queue overflowed.

#include "docstore_util.hpp"

#include <tsl/robin_map.h>

#include <cstdint>
#include <deque>
#include <optional>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/shared_ptr.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore {

// A body larger than this goes out without its document; the subscriber reads
// it again. Same limit as iot-core's MAX_ANNOUNCED_DOCUMENT_CHARS.
inline constexpr size_t kMaxAnnouncedDocumentBytes = 64 * 1024;

enum class ChangeOp : uint8_t { Insert, Update, Delete };

struct ChangeEvent {
    ChangeOp op = ChangeOp::Insert;
    std::string id;
    std::string document;  // canonical JSON after the write; empty for a delete
    std::string previous;  // canonical JSON before the write; empty for an insert
};

// One subscriber's inbox, on the shard of its connection.
struct FeedSubscriber {
    static constexpr std::string_view kResync = R"({"resync":true})";

    explicit FeedSubscriber(size_t capacity) : capacity_(capacity) { queue_.emplace_back(kResync); }

    // Called on the subscriber's shard. Overflow replaces everything queued
    // with one RESYNC: the read it asks for supersedes them.
    void push(std::string event) {
        if (closed_) {
            return;
        }
        if (queue_.size() >= capacity_) {
            queue_.clear();
            queue_.emplace_back(kResync);
            ++overflows_;
        } else {
            queue_.push_back(std::move(event));
        }
        cv_.signal();
    }
    void wake() { cv_.signal(); }
    void close() {
        closed_ = true;
        cv_.broadcast();
    }

    bool closed() const { return closed_; }
    bool empty() const { return queue_.empty(); }
    std::string pop() {
        std::string out = std::move(queue_.front());
        queue_.pop_front();
        return out;
    }
    seastar::condition_variable& cv() { return cv_; }
    uint64_t overflows() const { return overflows_; }

private:
    size_t capacity_;
    std::deque<std::string> queue_;
    seastar::condition_variable cv_;
    bool closed_ = false;
    uint64_t overflows_ = 0;
};

// Per-collection subscriber lists, on the owner shard.
class ChangeFeedRegistry {
public:
    struct Sink {
        uint64_t id = 0;     // unique per (connection shard)
        unsigned shard = 0;  // where the FeedSubscriber lives
    };
    struct Collection {
        std::vector<Sink> sinks;
        uint64_t seq = 0;
    };

    bool watched(std::string_view partitionPrefix) const {
        return !collections_.empty() && collections_.find(partitionPrefix) != collections_.end();
    }
    Collection* find(std::string_view partitionPrefix) {
        auto it = collections_.find(partitionPrefix);
        return it == collections_.end() ? nullptr : &it.value();
    }
    void add(std::string_view partitionPrefix, Sink sink) {
        auto it = collections_.find(partitionPrefix);
        if (it == collections_.end()) {
            it = collections_.emplace(std::string(partitionPrefix), Collection{}).first;
        }
        it.value().sinks.push_back(sink);
        ++total_;
    }
    void remove(std::string_view partitionPrefix, Sink sink) {
        auto it = collections_.find(partitionPrefix);
        if (it == collections_.end()) {
            return;
        }
        auto& sinks = it.value().sinks;
        for (auto s = sinks.begin(); s != sinks.end(); ++s) {
            if (s->id == sink.id && s->shard == sink.shard) {
                sinks.erase(s);
                --total_;
                break;
            }
        }
        if (sinks.empty()) {
            collections_.erase(it);
        }
    }
    size_t totalSubscribers() const { return total_; }
    size_t watchedCollections() const { return collections_.size(); }

private:
    StringMap<Collection> collections_;
    size_t total_ = 0;
};

// The JSON text of one event:
//   {"seq":N,"changedAt":ms,"operation":"INSERT","id":"…","previousKnown":true,
//    "documentTruncated":false,"previousTruncated":false,"document":{…}|null,"previous":{…}|null}
std::string formatChangeEvent(const ChangeEvent& event, uint64_t seq, int64_t changedAtMs);

}  // namespace timestar::docstore
