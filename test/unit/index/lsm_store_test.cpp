// LsmStore: the KV engine extracted from NativeIndex so that a second,
// separate instance can run on the same shard.

#include "../../../lib/index/native/lsm_store.hpp"

#include "../../seastar_gtest.hpp"

#include <gtest/gtest.h>
#include <random>
#include <fstream>
#include <map>
#include <seastar/core/loop.hh>

#include <algorithm>
#include <filesystem>
#include <format>
#include <seastar/core/coroutine.hh>
#include <seastar/core/when_all.hh>

using namespace timestar::index;

// gtest's ASSERT_* expand to `return`, which a coroutine cannot use.
#define CO_ASSERT(cond)                                  \
    do {                                                 \
        if (!(cond)) {                                   \
            ADD_FAILURE() << "CO_ASSERT failed: " #cond; \
            co_return;                                   \
        }                                                \
    } while (0)

namespace {

LsmOptions makeOptions(const std::string& dir, size_t writeBuffer = 16 * 1024 * 1024, uint64_t maxWalBytes = 0) {
    LsmOptions opts;
    opts.directory = std::filesystem::absolute(dir).string();
    opts.name = "test";
    opts.writeBufferSize = [writeBuffer] { return writeBuffer; };
    opts.blockSize = [] { return 4096; };
    opts.bloomBitsPerKey = [] { return 10; };
    opts.compaction.blockSize = 4096;
    opts.maxWalBytes = maxWalBytes;
    return opts;
}

seastar::future<> shutdown(LsmStore& store, bool flush = true) {
    co_await store.stopBackgroundSync();
    if (flush) {
        co_await store.flushMemTable();
    }
    co_await store.closeFiles();
}

seastar::future<std::vector<std::pair<std::string, std::string>>> collect(LsmStore& store, std::string start,
                                                                          std::string end) {
    std::vector<std::pair<std::string, std::string>> out;
    co_await store.scanRange(start, end, [&](std::string_view k, std::string_view v) {
        out.emplace_back(std::string(k), std::string(v));
        return true;
    });
    co_return out;
}

}  // namespace

class LsmStoreTest : public ::testing::Test {
protected:
    void SetUp() override { clean(); }
    void TearDown() override { clean(); }
    static void clean() {
        std::filesystem::remove_all("lsm_test_a");
        std::filesystem::remove_all("lsm_test_b");
    }
};

SEASTAR_TEST_F(LsmStoreTest, PutGetRemove) {
    LsmStore store(1 << 20);
    co_await store.open(makeOptions("lsm_test_a"));
    EXPECT_TRUE(store.isOpen());
    co_await store.put("k1", "v1");
    co_await store.put("k2", "");
    EXPECT_EQ(co_await store.get("k1"), "v1");
    EXPECT_EQ(co_await store.get("k2"), "") << "an empty value is a value, not a tombstone";
    EXPECT_TRUE(co_await store.exists("k2"));
    EXPECT_FALSE((co_await store.get("missing")).has_value());

    co_await store.remove("k1");
    EXPECT_FALSE((co_await store.get("k1")).has_value());
    // The tombstone still hides the value once both are in SSTables.
    co_await store.flushMemTable();
    EXPECT_FALSE((co_await store.get("k1")).has_value());
    EXPECT_FALSE(co_await store.exists("k1"));
    EXPECT_EQ(co_await store.get("k2"), "");
    co_await shutdown(store);
}

// The reason the store was extracted: two instances on one shard, sharing
// nothing. Before, SSTable readers took their read limiter from a thread-local
// pointer that the second store would have overwritten and the first to close
// would have nulled.
SEASTAR_TEST_F(LsmStoreTest, TwoStoresOnOneShardShareNothing) {
    auto a = std::make_unique<LsmStore>(1 << 20);
    auto b = std::make_unique<LsmStore>(1 << 20);
    co_await a->open(makeOptions("lsm_test_a"));
    co_await b->open(makeOptions("lsm_test_b"));
    for (int i = 0; i < 500; ++i) {
        co_await a->put(std::format("key-{:04}", i), std::format("a-{}", i));
        co_await b->put(std::format("key-{:04}", i), std::format("b-{}", i));
    }
    co_await a->flushMemTable();
    co_await b->flushMemTable();
    EXPECT_EQ(co_await a->get("key-0007"), "a-7");
    EXPECT_EQ(co_await b->get("key-0007"), "b-7");

    // Closing one must leave the other fully working, including cold block
    // reads (which is where the shared limiter was used).
    co_await shutdown(*a);
    a.reset();
    LsmStore reopened(1 << 20);  // a fresh, cold block cache
    co_await shutdown(*b);
    b.reset();
    co_await reopened.open(makeOptions("lsm_test_b"));
    for (int i = 0; i < 500; i += 37) {
        EXPECT_EQ(co_await reopened.get(std::format("key-{:04}", i)), std::format("b-{}", i));
    }
    auto all = co_await collect(reopened, "", "");
    EXPECT_EQ(all.size(), 500u);
    co_await shutdown(reopened);
}

SEASTAR_TEST_F(LsmStoreTest, ScanRangeHonoursBoundsAndResumes) {
    LsmStore store(1 << 20);
    co_await store.open(makeOptions("lsm_test_a"));
    for (int i = 0; i < 100; ++i) {
        co_await store.put(std::format("a/{:03}", i), std::to_string(i));
    }
    co_await store.flushMemTable();
    // Half in an SSTable, some overwritten and some deleted in the memtable.
    co_await store.put("a/010", "ten");
    co_await store.remove("a/011");
    co_await store.put("b/000", "other prefix");

    auto range = co_await collect(store, "a/005", "a/015");
    EXPECT_EQ(range.size(), 9u) << "[005, 015) minus the deleted 011";
    CO_ASSERT(range.size() == 9u);
    EXPECT_EQ(range.front().first, "a/005");
    EXPECT_EQ(range.back().first, "a/014");
    EXPECT_EQ(range[5].first, "a/010");
    EXPECT_EQ(range[5].second, "ten") << "the newer value wins";

    // Unbounded end, and agreement with prefixScan.
    auto tail = co_await collect(store, "a/095", "");
    EXPECT_EQ(tail.size(), 6u);  // 095..099 + b/000
    size_t viaPrefix = 0;
    co_await store.prefixScan("a/", [&](std::string_view, std::string_view) {
        ++viaPrefix;
        return true;
    });
    EXPECT_EQ(viaPrefix, 99u);
    EXPECT_EQ((co_await collect(store, "a/", "a0")).size(), 99u);

    // Resume: stop after 10, continue from the last key + NUL.
    std::vector<std::string> seen;
    std::string start = "a/";
    while (true) {
        size_t n = 0;
        std::string last;
        co_await store.scanRange(start, "a0", [&](std::string_view k, std::string_view) {
            seen.emplace_back(k);
            last.assign(k);
            return ++n < 10;
        });
        if (n == 0) {
            break;
        }
        start = last;
        start.push_back('\0');
    }
    EXPECT_EQ(seen.size(), 99u);
    EXPECT_TRUE(std::is_sorted(seen.begin(), seen.end()));
    EXPECT_EQ(std::adjacent_find(seen.begin(), seen.end()), seen.end()) << "no key returned twice";
    co_await shutdown(store);
}

SEASTAR_TEST_F(LsmStoreTest, WriteBatchIsAtomicAcrossReopen) {
    {
        LsmStore store(1 << 20);
        co_await store.open(makeOptions("lsm_test_a"));
        IndexWriteBatch batch;
        batch.put("x", "1");
        batch.put("y", "2");
        batch.remove("never-existed");
        co_await store.writeBatch(batch);
        co_await store.syncDurable();
        // No flush: the data exists only in the WAL.
        co_await shutdown(store, /*flush=*/false);
    }
    LsmStore store(1 << 20);
    co_await store.open(makeOptions("lsm_test_a"));
    EXPECT_EQ(co_await store.get("x"), "1");
    EXPECT_EQ(co_await store.get("y"), "2");
    EXPECT_GE(store.sstableCount(), 1u) << "open() makes replayed records durable in an SSTable";
    co_await shutdown(store);
}

// A small keyspace rewritten continuously (the shadow tables) never fills a
// memtable, so without a WAL bound the log grows without limit.
SEASTAR_TEST_F(LsmStoreTest, WalSizeTriggersFlushUnderOverwrites) {
    static constexpr uint64_t kMaxWal = 64 * 1024;
    LsmStore store(1 << 20);
    co_await store.open(makeOptions("lsm_test_a", 16 * 1024 * 1024, kMaxWal));
    const std::string value(1024, 'v');
    uint64_t peakWal = 0;
    for (int round = 0; round < 600; ++round) {
        co_await store.put(std::format("key-{}", round % 10), value + std::to_string(round));
        peakWal = std::max(peakWal, store.walBytesSinceRotate());
    }
    EXPECT_GT(store.flushCount(), 3u) << "the WAL bound should have forced flushes";
    EXPECT_LT(store.memtableBytes(), 64u * 1024) << "ten 1 KB keys: the memtable itself is tiny";
    // A flush starts at the bound, or, while an earlier one is still running,
    // at the latest at twice the bound: there the writer waits for it.
    EXPECT_LE(peakWal, 2 * kMaxWal + 4096) << "the active WAL never grows far past twice its bound";
    for (int k = 0; k < 10; ++k) {
        auto v = co_await store.get(std::format("key-{}", k));
        CO_ASSERT(v.has_value());
        EXPECT_EQ(*v, value + std::to_string(590 + k));
    }
    co_await shutdown(store);
}

SEASTAR_TEST_F(LsmStoreTest, NoWalBoundMeansNoFlushUnderOverwrites) {
    // The index keeps this behaviour (maxWalBytes = 0).
    LsmStore store(1 << 20);
    co_await store.open(makeOptions("lsm_test_a", 16 * 1024 * 1024, 0));
    const std::string value(1024, 'v');
    for (int round = 0; round < 600; ++round) {
        co_await store.put(std::format("key-{}", round % 10), value);
    }
    EXPECT_EQ(store.flushCount(), 0u);
    EXPECT_GT(store.walBytesSinceRotate(), 500u * 1024);
    co_await shutdown(store);
}

SEASTAR_TEST_F(LsmStoreTest, MemtableSizeStillTriggersFlush) {
    LsmStore store(1 << 20);
    co_await store.open(makeOptions("lsm_test_a", 32 * 1024, 0));
    for (int i = 0; i < 400; ++i) {
        co_await store.put(std::format("key-{:05}", i), std::string(512, 'x'));
    }
    co_await store.flushMemTable();
    EXPECT_GT(store.flushCount(), 2u);
    EXPECT_EQ((co_await collect(store, "", "")).size(), 400u);
    co_await shutdown(store);
}

SEASTAR_TEST_F(LsmStoreTest, PreFlushHookStagesDataIntoTheFreezingMemtable) {
    LsmStore store(1 << 20);
    int hookCalls = 0;
    store.setPreFlushHook([&]() -> seastar::future<> {
        ++hookCalls;
        IndexWriteBatch derived;
        derived.put("derived", std::to_string(hookCalls));
        co_await store.appendAndApplyLocked(derived);
    });
    co_await store.open(makeOptions("lsm_test_a"));
    co_await store.put("k", "v");
    co_await store.flushMemTable();
    EXPECT_GE(hookCalls, 1);
    EXPECT_EQ(store.memtableEntries(), 0u) << "the staged record went out with the flush";
    EXPECT_TRUE((co_await store.get("derived")).has_value());
    co_await shutdown(store);
}

SEASTAR_TEST_F(LsmStoreTest, ConcurrentWritersShareDurabilityRounds) {
    {
        LsmStore store(1 << 20);
        co_await store.open(makeOptions("lsm_test_a"));
        std::vector<seastar::future<>> writers;
        for (int i = 0; i < 64; ++i) {
            writers.push_back([](LsmStore& s, int n) -> seastar::future<> {
                co_await s.put(std::format("w-{:02}", n), std::to_string(n));
                co_await s.syncDurable();
            }(store, i));
        }
        co_await seastar::when_all_succeed(writers.begin(), writers.end());
        co_await shutdown(store, /*flush=*/false);
    }
    LsmStore store(1 << 20);
    co_await store.open(makeOptions("lsm_test_a"));
    EXPECT_EQ((co_await collect(store, "w-", "w.")).size(), 64u);
    co_await shutdown(store);
}

SEASTAR_TEST_F(LsmStoreTest, CompactAllKeepsLiveDataAndDropsShadowedVersions) {
    LsmStore store(1 << 20);
    auto opts = makeOptions("lsm_test_a");
    opts.compaction.tombstoneGracePeriodMs = 1;
    co_await store.open(std::move(opts));
    for (int gen = 0; gen < 5; ++gen) {
        for (int i = 0; i < 200; ++i) {
            co_await store.put(std::format("key-{:04}", i), std::format("gen{}-{}", gen, i));
        }
        co_await store.flushMemTable();
    }
    for (int i = 0; i < 200; i += 2) {
        co_await store.remove(std::format("key-{:04}", i));
    }
    co_await store.compactAll();
    EXPECT_EQ(store.sstableCount(), 1u);
    auto all = co_await collect(store, "", "");
    CO_ASSERT(all.size() == 100u);
    EXPECT_EQ(all.front().first, "key-0001");
    EXPECT_EQ(all.front().second, "gen4-1");
    co_await shutdown(store);
}

// A descending scan is the ascending scan of the same range, reversed — over
// every layout a key can be in: an SSTable, a newer SSTable that overwrites or
// deletes it, the memtable, and block boundaries in between.
SEASTAR_TEST_F(LsmStoreTest, ReverseScanIsTheForwardScanReversed) {
    LsmStore store(1024 * 1024);
    co_await store.open(makeOptions("lsm_test_a"));
    std::exception_ptr failure;
    try {
        uint64_t seed = 0x9E3779B97F4A7C15ull;
        auto next = [&seed] {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            return seed;
        };
        auto keyOf = [](uint64_t n) { return std::format("k{:05}", n); };
        // Three generations: each writes, overwrites and deletes, then (for
        // the first two) becomes an SSTable of several 4 KB blocks.
        for (int generation = 0; generation < 3; ++generation) {
            for (int i = 0; i < 1500; ++i) {
                const std::string key = keyOf(next() % 2000);
                if (next() % 5 == 0) {
                    co_await store.remove(key);
                } else {
                    co_await store.put(key, std::format("g{}-{}-{}", generation, i, std::string(next() % 40, 'x')));
                }
            }
            if (generation < 2) {
                co_await store.flushMemTable();
            }
        }
        CO_ASSERT(store.sstableCount() >= 1);

        auto reversed = [&](std::string start,
                            std::string end) -> seastar::future<std::vector<std::pair<std::string, std::string>>> {
            std::vector<std::pair<std::string, std::string>> out;
            co_await store.scanRangeReverse(start, end, [&](std::string_view k, std::string_view v) {
                out.emplace_back(std::string(k), std::string(v));
                return true;
            });
            co_return out;
        };

        const std::vector<std::pair<std::string, std::string>> ranges = {
            {"", ""},   {"k00500", "k01500"},     {"k00000", "k00001"},  {"k01999", ""}, {"k00777", "k00777"},
            {"a", "b"}, {"k01000", "k01000\x01"}, {"k00123x", "k00124"},
        };
        for (const auto& [start, end] : ranges) {
            auto forward = co_await collect(store, start, end);
            auto backward = co_await reversed(start, end);
            std::reverse(backward.begin(), backward.end());
            EXPECT_EQ(forward, backward) << "range [" << start << ", " << end << ")";
        }
        EXPECT_GT((co_await collect(store, "", "")).size(), 500u);

        // Stopping and resuming with the last key as the new end walks the
        // same sequence in pieces.
        auto whole = co_await reversed("", "");
        std::vector<std::pair<std::string, std::string>> pieces;
        std::string end;
        while (true) {
            size_t taken = 0;
            co_await store.scanRangeReverse("", end, [&](std::string_view k, std::string_view v) {
                pieces.emplace_back(std::string(k), std::string(v));
                return ++taken < 37;
            });
            if (taken < 37) {
                break;
            }
            end = pieces.back().first;
        }
        EXPECT_EQ(whole, pieces);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await shutdown(store);
    if (failure) {
        std::rethrow_exception(failure);
    }
}

// Scans step through blocks without a coroutine where they can (tryNext), and
// descending ones decode a block a region at a time. Whatever the mix of
// memtable, SSTables and deletes, both must return what a map would.
SEASTAR_TEST_F(LsmStoreTest, ScansAgreeWithAModelAcrossGenerations) {
    LsmStore store(64 * 1024);  // a small cache, so blocks are read and evicted mid-scan
    co_await store.open(makeOptions("lsm_test_a"));
    std::exception_ptr failure;
    try {
        std::mt19937_64 rng(99);
        std::map<std::string, std::string> model;
        const auto keyOf = [](uint64_t n) { return std::format("key-{:05}", n); };
        for (int generation = 0; generation < 7; ++generation) {
            for (int i = 0; i < 700; ++i) {
                const std::string key = keyOf(rng() % 1200);
                // Deletes outweigh writes in some generations: long runs of
                // tombstones over live entries in older files.
                if (rng() % 10 < (generation % 3 == 2 ? 7u : 2u)) {
                    co_await store.remove(key);
                    model.erase(key);
                } else {
                    const std::string value =
                        std::format("{}/{}/{}", generation, i, std::string(rng() % 8 ? rng() % 60 : 6000, 'v'));
                    co_await store.put(key, value);
                    model[key] = value;
                }
            }
            if (generation % 2 == 0) {
                co_await store.flushMemTable();
            }
            for (int r = 0; r < 25; ++r) {
                std::string start = r == 0 ? "" : keyOf(rng() % 1200);
                std::string end = r < 2 ? "" : keyOf(rng() % 1200);
                if (!end.empty() && end < start) {
                    std::swap(start, end);
                }
                std::vector<std::pair<std::string, std::string>> expected;
                for (auto it = model.lower_bound(start); it != model.end() && (end.empty() || it->first < end); ++it) {
                    expected.emplace_back(*it);
                }
                EXPECT_TRUE((co_await collect(store, start, end)) == expected) << generation << " " << start << " " << end;
                std::vector<std::pair<std::string, std::string>> backward;
                co_await store.scanRangeReverse(start, end, [&](std::string_view k, std::string_view v) {
                    backward.emplace_back(std::string(k), std::string(v));
                    return true;
                });
                std::reverse(backward.begin(), backward.end());
                EXPECT_TRUE(backward == expected) << "reverse " << generation << " " << start << " " << end;
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    co_await shutdown(store);
    if (failure) {
        std::rethrow_exception(failure);
    }
}

// A writer does not wait for a flush or a compaction in progress; the memtable
// overshoots instead, up to twice its limit. Under constant pressure from
// many writers that must lose nothing and stay within that bound, and
// everything must be there after a restart.
SEASTAR_TEST_F(LsmStoreTest, WritesDuringFlushesAreKeptAndBounded) {
    const size_t writeBuffer = 128 * 1024;
    std::map<std::string, std::string> model;
    std::exception_ptr failure;
    {
        LsmStore store(1024 * 1024);
        co_await store.open(makeOptions("lsm_test_a", writeBuffer, 512 * 1024));
        size_t largest = 0;
        try {
            const std::vector<int> writers = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
            co_await seastar::parallel_for_each(writers, [&](int w) -> seastar::future<> {
                for (int i = 0; i < 250; ++i) {
                    const std::string key = std::format("w{:02}-{:03}", w, i % 90);
                    const std::string value = std::format("{}:{}", i, std::string(1000, static_cast<char>('a' + w)));
                    model[key] = value;
                    co_await store.put(key, value);
                    largest = std::max(largest, store.memtableBytes());
                }
            });
            EXPECT_GT(store.flushCount(), 3u);
            // Twice the limit, and what sixteen writers can add while they queue.
            EXPECT_LT(largest, 2 * writeBuffer + 16 * 1200);
            for (const auto& [key, value] : model) {
                EXPECT_EQ((co_await store.get(key)).value_or("(missing)"), value) << key;
            }
        } catch (...) {
            failure = std::current_exception();
        }
        co_await shutdown(store);
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    LsmStore reopened(1024 * 1024);
    co_await reopened.open(makeOptions("lsm_test_a", writeBuffer, 512 * 1024));
    const auto all = co_await collect(reopened, "", "");
    EXPECT_TRUE(all == (std::vector<std::pair<std::string, std::string>>(model.begin(), model.end())));
    co_await shutdown(reopened);
}

namespace {

// Caps small enough that a few hundred kilobytes go through every level.
LsmOptions smallCaps(const std::string& dir) {
    LsmOptions opts = makeOptions(dir, 8 * 1024);
    opts.compaction.level0Threshold = 3;
    opts.compaction.levelThreshold = 3;
    opts.compaction.maxFileBytes = 16 * 1024;
    opts.compaction.maxJobBytes = 64 * 1024;
    opts.compaction.tombstoneGracePeriodMs = 1;
    opts.walSyncInterval = std::chrono::milliseconds(0);
    return opts;
}

std::string incompressible(std::mt19937_64& rng, size_t n) {
    std::string out(n, '\0');
    for (auto& c : out) {
        c = static_cast<char>(rng());
    }
    out[0] = 'v';  // never the one-NUL tombstone
    return out;
}

seastar::future<> expectModel(LsmStore& store, const std::map<std::string, std::string>& model, std::string where) {
    const std::vector<std::pair<std::string, std::string>> expected(model.begin(), model.end());
    EXPECT_TRUE((co_await collect(store, "", "")) == expected) << where << ": forward scan";
    std::vector<std::pair<std::string, std::string>> backward;
    co_await store.scanRangeReverse("", "", [&](std::string_view k, std::string_view v) {
        backward.emplace_back(std::string(k), std::string(v));
        return true;
    });
    std::reverse(backward.begin(), backward.end());
    EXPECT_TRUE(backward == expected) << where << ": reverse scan";
}

}  // namespace

// The last level is a run of files that do not overlap, and a compaction into
// it rewrites only the part its inputs touch. Through hundreds of flushes and
// compactions every read must agree with a map, and no job may grow with the
// store.
SEASTAR_TEST_F(LsmStoreTest, TheLastLevelIsCompactedInPieces) {
    LsmStore store(256 * 1024);
    co_await store.open(smallCaps("lsm_test_a"));
    std::exception_ptr failure;
    try {
        std::mt19937_64 rng(77);
        std::map<std::string, std::string> model;
        const auto keyOf = [](uint64_t n) { return std::format("{:06}", n); };
        for (int i = 0; i < 14000; ++i) {
            // Half the writes are near each other, as a busy partition's are.
            const std::string key = keyOf(rng() % 2 ? rng() % 12000 : (static_cast<uint64_t>(i) / 10 + rng() % 200) % 12000);
            if (rng() % 7 == 0) {
                co_await store.remove(key);
                model.erase(key);
            } else {
                const std::string value = incompressible(rng, 20 + rng() % 120);
                co_await store.put(key, value);
                model[key] = value;
            }
            if (i % 2000 == 1999) {
                co_await expectModel(store, model, std::format("after {}", i));
                for (int g = 0; g < 300; ++g) {
                    const std::string probe = keyOf(rng() % 12500);
                    const auto it = model.find(probe);
                    const auto got = co_await store.get(probe);
                    EXPECT_EQ(got.has_value(), it != model.end()) << probe;
                    if (got && it != model.end()) {
                        EXPECT_TRUE(*got == it->second) << probe;
                    }
                }
            }
        }
        co_await store.flushMemTable();

        std::vector<SSTableMetadata> last;
        uint64_t total = 0;
        for (const auto& file : store.files()) {
            total += file.fileSize;
            if (file.level == CompactionEngine::kLastLevel) {
                last.push_back(file);
            }
            if (file.level > 0) {
                EXPECT_LT(file.fileSize, 16u * 1024 + 8 * 1024) << "an output was not cut";
            }
        }
        std::sort(last.begin(), last.end(), [](const auto& a, const auto& b) { return a.minKey < b.minKey; });
        for (size_t i = 1; i < last.size(); ++i) {
            EXPECT_LT(last[i - 1].maxKey, last[i].minKey) << "two files of the last level overlap";
        }
        EXPECT_GT(last.size(), 20u);
        EXPECT_GT(store.compactionStats().jobs, 50u);
        // The store is several times the budget; its largest job is not.
        EXPECT_GT(total, 400u * 1024);
        EXPECT_LT(store.compactionStats().largestJobBytes, 200u * 1024);

        // Everything into the last level, tombstones gone, still the same.
        co_await store.compactAll();
        for (const auto& file : store.files()) {
            EXPECT_EQ(file.level, CompactionEngine::kLastLevel);
        }
        co_await expectModel(store, model, "after compactAll");
        uint64_t entries = 0;
        for (const auto& file : store.files()) {
            entries += file.entryCount;
        }
        EXPECT_EQ(entries, model.size()) << "a full compaction leaves one entry per live key";

        // And after a restart.
        co_await shutdown(store);
        LsmStore again(256 * 1024);
        co_await again.open(smallCaps("lsm_test_a"));
        co_await expectModel(again, model, "after a restart");
        co_await shutdown(again);
        co_return;
    } catch (...) {
        failure = std::current_exception();
    }
    co_await shutdown(store);
    std::rethrow_exception(failure);
}

// A compaction is committed by one write of several manifest records: its
// outputs, then the removal of its inputs. Whatever part of that write a
// crash leaves behind, reads must not change.
SEASTAR_TEST_F(LsmStoreTest, ATornCompactionCommitChangesNoAnswer) {
    namespace fs = std::filesystem;
    std::mt19937_64 rng(5);
    std::map<std::string, std::string> model;
    LsmOptions quiet = smallCaps("lsm_test_a");
    quiet.writeBufferSize = [] { return size_t{1} << 30; };
    quiet.compaction.level0Threshold = 1000;  // nothing compacts until told to
    const auto write = [&](LsmStore& store, int count) -> seastar::future<> {
        for (int i = 0; i < count; ++i) {
            const std::string key = std::format("{:04}", rng() % 400);
            if (rng() % 5 == 0) {
                co_await store.remove(key);
                model.erase(key);
            } else {
                const std::string value = incompressible(rng, 200);
                co_await store.put(key, value);
                model[key] = value;
            }
        }
        co_await store.flushMemTable();
    };
    {
        // A last level of several files under a stack of newer ones.
        LsmStore store(64 * 1024);
        co_await store.open(quiet);
        co_await write(store, 900);
        co_await write(store, 900);
        co_await store.compactAll();
        for (int i = 0; i < 4; ++i) {
            co_await write(store, 150);
        }
        EXPECT_GT(store.sstableCount(), 6u);
        co_await shutdown(store);
    }
    const auto manifestOf = [](const std::string& dir) {
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.is_regular_file() && entry.path().extension() != ".sst") {
                return entry.path();
            }
        }
        throw std::runtime_error("no manifest in " + dir);
    };
    const auto contents = [](const fs::path& path) {
        std::ifstream in(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), {});
    };
    const fs::path keep = "lsm_test_b";
    fs::copy("lsm_test_a", keep, fs::copy_options::recursive);  // the inputs, which the compaction deletes

    std::string before;
    std::string after;
    fs::path manifest;
    {
        LsmStore store(64 * 1024);
        co_await store.open(quiet);
        manifest = manifestOf("lsm_test_a");
        before = contents(manifest);
        co_await store.compactAll();
        after = contents(manifest);
        co_await shutdown(store);
    }
    if (after.size() <= before.size() || !after.starts_with(before)) {
        ADD_FAILURE() << "the commit was not an append to the manifest";
        co_return;
    }
    // Put the deleted inputs back beside the outputs: what the disk holds
    // until the commit is complete.
    fs::copy(keep, "lsm_test_a", fs::copy_options::recursive | fs::copy_options::skip_existing);
    const fs::path both = "lsm_test_both";
    fs::remove_all(both);
    fs::copy("lsm_test_a", both, fs::copy_options::recursive);
    int opened = 0;
    for (size_t size = before.size(); size <= after.size(); size += 7) {
        fs::remove_all("lsm_test_a");
        fs::copy(both, "lsm_test_a", fs::copy_options::recursive);
        std::ofstream(manifest, std::ios::binary | std::ios::trunc) << after.substr(0, size);
        LsmStore store(64 * 1024);
        co_await store.open(quiet);
        co_await expectModel(store, model, std::format("{} of {} bytes of the commit", size - before.size(), after.size() - before.size()));
        for (const auto& [key, value] : model) {
            const auto got = co_await store.get(key);
            if (!got || *got != value) {
                ADD_FAILURE() << key << " reads wrong with " << size - before.size() << " bytes of the commit";
                break;
            }
        }
        co_await shutdown(store, false);
        ++opened;
        if (self->HasFailure()) {
            break;
        }
    }
    EXPECT_GT(opened, 20);
    fs::remove_all(both);
}

// Flushes go on while a compaction runs. Writers and readers keep at it
// through both; nothing may be lost, read stale, or come back from the dead,
// at any moment and after a restart.
SEASTAR_TEST_F(LsmStoreTest, ReadsAndWritesDuringCompactionsAgreeWithAModel) {
    std::map<std::string, std::string> model;
    std::exception_ptr failure;
    {
        LsmStore store(128 * 1024);
        co_await store.open(smallCaps("lsm_test_a"));
        try {
            const std::vector<int> writers = {0, 1, 2, 3, 4, 5};
            int wrong = 0;
            co_await seastar::parallel_for_each(writers, [&](int w) -> seastar::future<> {
                std::mt19937_64 rng(static_cast<uint64_t>(w) + 1);
                for (int i = 0; i < 2500; ++i) {
                    // Each writer has its own keys, so it knows what to expect.
                    const std::string key = std::format("{:03}-{}", rng() % 900, w);
                    const auto action = rng() % 10;
                    if (action < 6) {
                        const std::string value = incompressible(rng, 60 + rng() % 120);
                        co_await store.put(key, value);
                        model[key] = value;
                    } else if (action < 8) {
                        co_await store.remove(key);
                        model.erase(key);
                    } else {
                        const auto got = co_await store.get(key);
                        const auto it = model.find(key);
                        wrong += (it == model.end()) ? got.has_value() : (!got || *got != it->second);
                    }
                }
            });
            EXPECT_EQ(wrong, 0);
            EXPECT_GT(store.compactionStats().jobs, 40u);
            co_await store.flushMemTable();
            co_await expectModel(store, model, "settled");
        } catch (...) {
            failure = std::current_exception();
        }
        co_await shutdown(store);
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    LsmStore again(128 * 1024);
    co_await again.open(smallCaps("lsm_test_a"));
    co_await expectModel(again, model, "after a restart");
    co_await shutdown(again);
}

