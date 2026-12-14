// A shard-count change moves most partitions to a different shard. Documents
// have no other source, so every entry must arrive at its new owner intact.

#include "../../../lib/docstore/docstore_reroute.hpp"
#include "docstore_seastar_util.hpp"

#include <filesystem>
#include <format>
#include <map>

using namespace timestar::docstore;
using namespace timestar::index;
using namespace docstore_test;

namespace {

const std::string kRoot = "reroute_test";

std::string dirOf(const std::string& layout, unsigned shard) {
    return kRoot + "/" + layout + "/shard_" + std::to_string(shard) + "/docstore";
}

LsmOptions options(const std::string& dir) {
    LsmOptions opts;
    opts.directory = std::filesystem::absolute(dir).string();
    opts.name = "reroute-test";
    opts.writeBufferSize = [] { return size_t{64} << 20; };
    opts.blockSize = [] { return 4096; };
    opts.bloomBitsPerKey = [] { return 10; };
    opts.walSyncInterval = std::chrono::milliseconds(0);
    return opts;
}

seastar::future<> closeStore(LsmStore& store, bool flush) {
    co_await store.stopBackgroundSync();
    if (flush) {
        co_await store.flushMemTable();
    }
    co_await store.closeFiles();
}

// Every (key, value) in one shard directory.
seastar::future<std::map<std::string, std::string>> readAll(const std::string& dir) {
    std::map<std::string, std::string> out;
    if (!std::filesystem::exists(dir)) {
        co_return out;
    }
    LsmStore store(1 << 20);
    co_await store.open(options(dir));
    co_await store.scanRange("", "", [&](std::string_view k, std::string_view v) {
        out.emplace(std::string(k), std::string(v));
        return true;
    });
    co_await closeStore(store, false);
    co_return out;
}

// Builds a layout of `shards` shards holding `data`, each key on its owner.
seastar::future<> buildLayout(const std::string& layout, unsigned shards,
                              const std::map<std::string, std::string>& data, bool leaveSomeInWal) {
    for (unsigned s = 0; s < shards; ++s) {
        LsmStore store(1 << 20);
        co_await store.open(options(dirOf(layout, s)));
        size_t n = 0;
        for (const auto& [key, value] : data) {
            if (ownerShardOfVShard(*vshardOfKey(key), shards) != s) {
                continue;
            }
            co_await store.put(key, value);
            // Spread the data over several SSTables plus the WAL.
            if (++n % 400 == 0) {
                co_await store.flushMemTable();
            }
        }
        co_await store.syncDurable();
        co_await closeStore(store, !leaveSomeInWal);
    }
}

std::map<std::string, std::string> sampleData() {
    std::map<std::string, std::string> data;
    for (int c = 0; c < 120; ++c) {
        const auto prefix = partitionPrefix("proj", std::format("collection-{}", c));
        for (int d = 0; d < 20; ++d) {
            const std::string id = std::format("doc-{:03}", d);
            data[itemKey(prefix, "", id)] = encodeValue(ValueFormat::JsonDoc, static_cast<uint64_t>(d + 1),
                                                        std::format(R"({{"id":"{}","c":{}}})", id, c));
        }
        if (c % 10 == 0) {
            // An indexed collection: entries (empty values) and its catalogue record.
            for (int d = 0; d < 20; ++d) {
                data[indexPrefix(prefix, 1) + "\x30" + std::string(8, static_cast<char>(d)) + std::format("doc-{:03}", d)] = "";
            }
            data[catalogueKey(prefix)] = std::format(R"({{"ns":"proj","collection":"collection-{}"}})", c);
        }
    }
    for (int dev = 0; dev < 200; ++dev) {
        const auto prefix = partitionPrefix("prod", std::format("device-{}", dev));
        data[itemKey(prefix, "DeviceShadow", "default")] = encodeValue(ValueFormat::JsonDoc, 7, R"({"version":3})");
        data[itemKey(prefix, "ShadowSyncState", "")] = encodeValue(ValueFormat::Opaque, 99, std::string("\x00\x01\x02", 3));
    }
    return data;
}

seastar::future<> reroute(const std::string& from, unsigned fromShards, const std::string& to, unsigned toShards,
                          RerouteStats* statsOut = nullptr) {
    auto stats = co_await rerouteDocStore([&](unsigned s) { return dirOf(from, s); },
                                          [&](unsigned s) { return dirOf(to, s); }, fromShards, toShards);
    if (statsOut) {
        *statsOut = stats;
    }
}

seastar::future<> expectLayout(const std::string& layout, unsigned shards,
                               const std::map<std::string, std::string>& data) {
    std::map<std::string, std::string> seen;
    for (unsigned s = 0; s < shards; ++s) {
        auto onShard = co_await readAll(dirOf(layout, s));
        for (const auto& [key, value] : onShard) {
            EXPECT_EQ(ownerShardOfVShard(*vshardOfKey(key), shards), s) << "a key landed on a shard that does not own it";
            EXPECT_TRUE(seen.emplace(key, value).second) << "a key exists on two shards";
        }
    }
    EXPECT_EQ(seen.size(), data.size());
    EXPECT_TRUE(seen == data) << "every key and value (revisions included) must survive unchanged";
}

}  // namespace

class DocStoreRerouteTest : public ::testing::Test {
protected:
    void SetUp() override { std::filesystem::remove_all(kRoot); }
    void TearDown() override { std::filesystem::remove_all(kRoot); }
};

SEASTAR_TEST_F(DocStoreRerouteTest, GrowingAndShrinkingPreservesEveryEntry) {
    const auto data = sampleData();
    co_await buildLayout("two", 2, data, /*leaveSomeInWal=*/true);

    RerouteStats stats;
    co_await reroute("two", 2, "three", 3, &stats);
    EXPECT_EQ(stats.entries, data.size());
    EXPECT_EQ(stats.sourceShards, 2u);
    co_await expectLayout("three", 3, data);

    co_await reroute("three", 3, "five", 5);
    co_await expectLayout("five", 5, data);

    co_await reroute("five", 5, "one", 1);
    co_await expectLayout("one", 1, data);

    co_await reroute("one", 1, "two-again", 2);
    co_await expectLayout("two-again", 2, data);
    // And the source layout was only read, never consumed.
    co_await expectLayout("two", 2, data);
}

SEASTAR_TEST_F(DocStoreRerouteTest, DeletedEntriesStayDeleted) {
    auto data = sampleData();
    co_await buildLayout("a", 2, data, false);
    // Delete a third of the keys after they reached SSTables: the old layout
    // now holds values shadowed by tombstones.
    std::vector<std::string> doomed;
    size_t i = 0;
    for (const auto& [key, value] : data) {
        if (i++ % 3 == 0) {
            doomed.push_back(key);
        }
    }
    for (unsigned s = 0; s < 2; ++s) {
        LsmStore store(1 << 20);
        co_await store.open(options(dirOf("a", s)));
        for (const auto& key : doomed) {
            if (ownerShardOfVShard(*vshardOfKey(key), 2) == s) {
                co_await store.remove(key);
            }
        }
        co_await store.syncDurable();
        co_await closeStore(store, s == 0);  // one shard's tombstones flushed, the other's only in its WAL
    }
    for (const auto& key : doomed) {
        data.erase(key);
    }
    co_await reroute("a", 2, "b", 4);
    co_await expectLayout("b", 4, data);
}

SEASTAR_TEST_F(DocStoreRerouteTest, MissingAndEmptySourcesAreFine) {
    RerouteStats stats;
    co_await reroute("nothing-here", 4, "out", 2, &stats);
    EXPECT_EQ(stats.entries, 0u);
    EXPECT_EQ(stats.sourceShards, 0u);
    EXPECT_FALSE(std::filesystem::exists(dirOf("out", 0))) << "no store, no directories";

    // Only one of the old shards ever had a document store.
    std::map<std::string, std::string> data;
    const auto prefix = partitionPrefix("proj", "only");
    data[itemKey(prefix, "", "a")] = encodeValue(ValueFormat::JsonDoc, 1, "{}");
    {
        LsmStore store(1 << 20);
        co_await store.open(options(dirOf("sparse", 1)));
        co_await store.put(data.begin()->first, data.begin()->second);
        co_await closeStore(store, true);
    }
    co_await reroute("sparse", 3, "sparse-out", 2, &stats);
    EXPECT_EQ(stats.entries, 1u);
    EXPECT_EQ(stats.sourceShards, 1u);
    co_await expectLayout("sparse-out", 2, data);
}

// The re-routed directories are what a DocStore opens next.
SEASTAR_TEST_F(DocStoreRerouteTest, AStoreOpensOnReroutedData) {
    removeStoreDirs();
    const auto saved = timestar::config();
    {
        DocStore store;
        co_await store.start();
        const std::string body = R"({"documents":[{"id":"a","v":1},{"id":"b","v":2}]})";
        (void)co_await store.insertDocuments("proj", "c", body);
        (void)co_await store.put(ItemAddr{"prod", "device-1", "DeviceShadow", "default"}, ValueFormat::JsonDoc,
                                 R"({"version":1})");
        (void)co_await store.put(ItemAddr{"prod", "device-1", "DeviceShadow", "default"}, ValueFormat::JsonDoc,
                                 R"({"version":2})");
        (void)co_await store.createIndex("proj", "c", "v");
        co_await store.waitForIndexTasks();
        co_await store.stop();
    }
    // "1 shard -> 1 shard" through the re-route path, then swap the directory in.
    auto stats = co_await rerouteDocStore([](unsigned) { return std::string("shard_0/docstore"); },
                                          [](unsigned) { return std::string("shard_0/docstore_new"); }, 1, 1);
    EXPECT_GT(stats.entries, 4u);
    std::filesystem::remove_all("shard_0/docstore");
    std::filesystem::rename("shard_0/docstore_new", "shard_0/docstore");

    DocStore store;
    co_await store.start();
    EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"), R"([{"id":"a","v":1},{"id":"b","v":2}])");
    auto shadow = co_await store.get(ItemAddr{"prod", "device-1", "DeviceShadow", "default"});
    EXPECT_TRUE(shadow.has_value());
    if (shadow) {
        EXPECT_EQ(shadow->rev, 2u);
        EXPECT_EQ(shadow->payload, R"({"version":2})");
    }
    // The index and its catalogue record came along.
    const auto report = store.indexReport("proj", "c");
    EXPECT_EQ(report.indexes.size(), 1u);
    if (!report.indexes.empty()) {
        EXPECT_EQ(report.indexes[0].state, "ready");
    }
    co_await store.stop();
    timestar::setGlobalConfig(saved);
    removeStoreDirs();
}
