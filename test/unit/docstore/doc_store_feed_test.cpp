// The document change feed: every committed write to a watched collection
// becomes one event, in order, carrying the document before and after.

#include "docstore_seastar_util.hpp"
#include "shard_count.hpp"

#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>

using namespace timestar::docstore;
using namespace docstore_test;

class DocStoreFeedTest : public DocStoreFixture {
protected:
    void configure(timestar::TimestarConfig& cfg) override { cfg.docstore.feed_queue_size = 8; }
};

namespace {

struct Watcher {
    seastar::lw_shared_ptr<FeedSubscriber> inbox;
    uint64_t id = 0;
    std::string collection;

    // Everything queued so far, as parsed events.
    std::vector<Json> drain() {
        std::vector<Json> out;
        while (!inbox->empty()) {
            out.push_back(parse(inbox->pop()));
        }
        return out;
    }
};

Watcher watch(DocStore& store, const std::string& collection, size_t capacity = 8) {
    Watcher w;
    w.inbox = seastar::make_lw_shared<FeedSubscriber>(capacity);
    w.id = store.registerSubscriber(w.inbox);
    w.collection = collection;
    EXPECT_EQ(store.subscribe("proj", collection, seastar::this_shard_id(), w.id), Status::Ok);
    return w;
}

void unwatch(DocStore& store, Watcher& w) {
    store.unsubscribe("proj", w.collection, seastar::this_shard_id(), w.id);
    store.unregisterSubscriber(w.id);
}

std::string str(const Json& event, std::string_view key) {
    return *field(event, key).get_if<std::string>();
}

seastar::future<> insert(DocStore& store, std::string collection, std::string docs) {
    const std::string body = docsBody(docs);
    (void)co_await store.insertDocuments("proj", collection, body);
}

}  // namespace

SEASTAR_TEST_F(DocStoreFeedTest, TheFirstEventIsAlwaysResync) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto w = watch(store, "c");
        auto events = w.drain();
        CO_ASSERT(events.size() == 1u);
        EXPECT_EQ(writeJson(events[0]), R"({"resync":true})");
        unwatch(store, w);
    });
}

SEASTAR_TEST_F(DocStoreFeedTest, InsertUpdateDeleteCarryTheRightBodiesInOrder) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        int64_t now = 1765447200123;
        store.setClock([&now] { return now; });
        auto w = watch(store, "c", 100);
        (void)w.drain();

        co_await insert(store, "c", R"({"id":"a","v":1})");
        co_await insert(store, "c", R"({"id":"a","v":2})");  // an upsert of an existing id is an UPDATE
        (void)co_await store.updateDocuments("proj", "c", matcher(R"({"id":"a"})"), updater(R"({"$inc":{"v":1}})"));
        (void)co_await store.deleteDocuments("proj", "c", matcher(R"({"id":"a"})"));

        auto events = w.drain();
        CO_ASSERT(events.size() == 4u);
        EXPECT_EQ(str(events[0], "operation"), "INSERT");
        EXPECT_EQ(writeJson(field(events[0], "document")), R"({"id":"a","v":1})");
        EXPECT_TRUE(field(events[0], "previous").holds<Json::null_t>());

        EXPECT_EQ(str(events[1], "operation"), "UPDATE");
        EXPECT_EQ(writeJson(field(events[1], "document")), R"({"id":"a","v":2})");
        EXPECT_EQ(writeJson(field(events[1], "previous")), R"({"id":"a","v":1})");

        EXPECT_EQ(str(events[2], "operation"), "UPDATE");
        EXPECT_EQ(writeJson(field(events[2], "document")), R"({"id":"a","v":3})");
        EXPECT_EQ(writeJson(field(events[2], "previous")), R"({"id":"a","v":2})");

        EXPECT_EQ(str(events[3], "operation"), "DELETE");
        EXPECT_TRUE(field(events[3], "document").holds<Json::null_t>());
        EXPECT_EQ(writeJson(field(events[3], "previous")), R"({"id":"a","v":3})");

        for (size_t i = 0; i < events.size(); ++i) {
            EXPECT_EQ(*field(events[i], "seq").get_if<double>(), static_cast<double>(i + 1)) << "in order, no gaps";
            EXPECT_EQ(str(events[i], "id"), "a");
            EXPECT_EQ(*field(events[i], "changedAt").get_if<double>(), 1765447200123.0);
            EXPECT_TRUE(*field(events[i], "previousKnown").get_if<bool>());
            EXPECT_FALSE(*field(events[i], "documentTruncated").get_if<bool>());
        }
        unwatch(store, w);
    });
}

SEASTAR_TEST_F(DocStoreFeedTest, WritesThatChangeNothingAnnounceNothing) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insert(store, "c", R"({"id":"a","open":true},{"id":"b","open":false})");
        auto w = watch(store, "c", 100);
        (void)w.drain();

        co_await insert(store, "c", R"({"id":"a","open":true})");  // identical
        // Matches both, changes only "b".
        (void)co_await store.updateDocuments("proj", "c", matcher("{}"), updater(R"({"$set":{"open":true}})"));
        (void)co_await store.deleteDocuments("proj", "c", matcher(R"({"id":"nope"})"));

        auto events = w.drain();
        CO_ASSERT(events.size() == 1u);
        EXPECT_EQ(str(events[0], "id"), "b");
        EXPECT_EQ(str(events[0], "operation"), "UPDATE");
        unwatch(store, w);
    });
}

SEASTAR_TEST_F(DocStoreFeedTest, OnlyTheWatchedCollectionIsAnnounced) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto w = watch(store, "watched", 100);
        (void)w.drain();
        co_await insert(store, "other", R"({"id":"x"})");
        co_await insert(store, "watched2", R"({"id":"x"})");
        EXPECT_TRUE(w.inbox->empty());
        EXPECT_EQ(store.stats().feedEvents, 0u) << "an unwatched collection builds no event at all";

        co_await insert(store, "watched", R"({"id":"x"},{"id":"y"})");
        EXPECT_EQ(w.drain().size(), 2u);
        EXPECT_EQ(store.stats().feedEvents, 2u);
        unwatch(store, w);

        // After the last subscriber leaves, the collection is unwatched again.
        co_await insert(store, "watched", R"({"id":"z"})");
        EXPECT_EQ(store.stats().feedEvents, 2u);
    });
}

SEASTAR_TEST_F(DocStoreFeedTest, EverySubscriberOfACollectionGetsEveryEvent) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto a = watch(store, "c", 100);
        auto b = watch(store, "c", 100);
        (void)a.drain();
        (void)b.drain();
        co_await insert(store, "c", R"({"id":"x"},{"id":"y"},{"id":"z"})");
        const auto ea = a.drain(), eb = b.drain();
        CO_ASSERT(ea.size() == 3u);
        CO_ASSERT(eb.size() == 3u);
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_EQ(writeJson(ea[i]), writeJson(eb[i]));
        }
        unwatch(store, a);
        co_await insert(store, "c", R"({"id":"w"})");
        EXPECT_TRUE(a.inbox->empty());
        EXPECT_EQ(b.drain().size(), 1u);
        unwatch(store, b);
    });
}

// A slow reader must never make the server hold an unbounded queue: past the
// limit everything queued is replaced by one RESYNC.
SEASTAR_TEST_F(DocStoreFeedTest, ASlowSubscriberIsToldToResyncInsteadOfQueueingForever) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto w = watch(store, "c", /*capacity=*/8);
        (void)w.drain();
        for (int i = 0; i < 50; ++i) {
            co_await insert(store, "c", "{\"id\":\"d" + std::to_string(i) + "\"}");
        }
        auto events = w.drain();
        CO_ASSERT(!events.empty());
        EXPECT_LE(events.size(), 8u);
        EXPECT_EQ(writeJson(events[0]), R"({"resync":true})");
        EXPECT_GE(w.inbox->overflows(), 1u);
        // Events after the resync are still in order.
        double last = 0;
        for (size_t i = 1; i < events.size(); ++i) {
            const double seq = *field(events[i], "seq").get_if<double>();
            EXPECT_GT(seq, last);
            last = seq;
        }
        unwatch(store, w);
    });
}

SEASTAR_TEST_F(DocStoreFeedTest, OversizeBodiesAreOmittedAndFlagged) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto w = watch(store, "c", 100);
        (void)w.drain();
        const std::string big = "{\"id\":\"big\",\"blob\":\"" + std::string(kMaxAnnouncedDocumentBytes + 10, 'x') + "\"}";
        co_await insert(store, "c", big);
        co_await insert(store, "c", R"({"id":"big","blob":"small now"})");
        auto events = w.drain();
        CO_ASSERT(events.size() == 2u);
        EXPECT_TRUE(*field(events[0], "documentTruncated").get_if<bool>());
        EXPECT_TRUE(field(events[0], "document").holds<Json::null_t>());
        EXPECT_FALSE(*field(events[1], "documentTruncated").get_if<bool>());
        EXPECT_TRUE(*field(events[1], "previousTruncated").get_if<bool>());
        EXPECT_TRUE(field(events[1], "previous").holds<Json::null_t>());
        EXPECT_EQ(writeJson(field(events[1], "document")), R"({"id":"big","blob":"small now"})");
        unwatch(store, w);
    });
}

SEASTAR_TEST_F(DocStoreFeedTest, SubscriberLimitIsEnforced) {
    auto cfg = timestar::config();
    cfg.docstore.max_subscribers_per_shard = 2;
    timestar::setGlobalConfig(cfg);
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto a = watch(store, "c");
        auto b = watch(store, "d");
        auto inbox = seastar::make_lw_shared<FeedSubscriber>(8);
        const uint64_t id = store.registerSubscriber(inbox);
        EXPECT_EQ(store.subscribe("proj", "e", seastar::this_shard_id(), id), Status::Unavailable);
        store.unregisterSubscriber(id);
        unwatch(store, a);
        unwatch(store, b);
        co_return;
    });
}

SEASTAR_TEST_F(DocStoreFeedTest, StoppingTheStoreEndsEveryStream) {
    DocStore store;
    co_await store.start();
    auto w = watch(store, "c");
    EXPECT_FALSE(w.inbox->closed());
    co_await store.stop();
    EXPECT_TRUE(w.inbox->closed());
}

// The subscriber's connection can be on a different shard from the collection.
static seastar::future<> crossShardFeed() {
    seastar::sharded<DocStore> stores;
    co_await stores.start();
    co_await stores.invoke_on_all([](DocStore& s) { return s.start(); });
    std::exception_ptr failure;
    try {
        // A collection owned by shard 1, watched from shard 0.
        std::string collection;
        for (int i = 0;; ++i) {
            collection = "feed-" + std::to_string(i);
            if (ownerShard("proj", collection) == 1) {
                break;
            }
        }
        auto inbox = seastar::make_lw_shared<FeedSubscriber>(100);
        const uint64_t id = stores.local().registerSubscriber(inbox);
        const auto st = co_await stores.invoke_on(1, [&collection, id](DocStore& s) {
            return s.subscribe("proj", collection, 0, id);
        });
        EXPECT_EQ(st, Status::Ok);
        (void)inbox->pop();  // the initial resync

        const std::string body = R"({"documents":[{"id":"a","v":1},{"id":"b","v":2}]})";
        (void)co_await stores.invoke_on(1, [&collection, &body](DocStore& s) {
            return s.insertDocuments("proj", collection, body);
        });
        // Delivery is an asynchronous hop to this shard.
        for (int spins = 0; spins < 1000 && inbox->empty(); ++spins) {
            co_await seastar::sleep(std::chrono::milliseconds(1));
        }
        std::vector<std::string> got;
        for (int spins = 0; spins < 1000 && got.size() < 2; ++spins) {
            while (!inbox->empty()) {
                got.push_back(inbox->pop());
            }
            co_await seastar::sleep(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(got.size(), 2u);
        if (got.size() == 2) {
            EXPECT_EQ(str(parse(got[0]), "id"), "a");
            EXPECT_EQ(str(parse(got[1]), "id"), "b");
        }
        co_await stores.invoke_on(1, [&collection, id](DocStore& s) { s.unsubscribe("proj", collection, 0, id); });
        stores.local().unregisterSubscriber(id);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await stores.invoke_on_all([](DocStore& s) { return s.stop(); });
    co_await stores.stop();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

TEST_F(DocStoreFeedTest, EventsReachASubscriberOnAnotherShard) {
    if (timestar::shardCount() < 2) {
        // Never skip silently in CI, which pins two shards.
        if (std::getenv("CI")) {
            FAIL() << "Multi-shard test would be skipped in CI — run the suite with -c 2+";
        }
        GTEST_SKIP() << "requires >= 2 shards";
    }
    crossShardFeed().get();
}
