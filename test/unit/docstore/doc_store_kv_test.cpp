// Keyed items: get / put / remove / range with conditional writes. This is the
// surface DeviceShadow and ShadowSyncState need.

#include "docstore_seastar_util.hpp"

#include <format>
#include <seastar/core/when_all.hh>

using namespace timestar::docstore;
using namespace docstore_test;

class DocStoreKvTest : public DocStoreFixture {};

namespace {
ItemAddr addr(std::string_view partition, std::string_view sortKey, std::string_view table = "T") {
    return ItemAddr{"ns", partition, table, sortKey};
}
}  // namespace

SEASTAR_TEST_F(DocStoreKvTest, PutGetRoundTripAndRevisions) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        EXPECT_FALSE((co_await store.get(addr("p", "k"))).has_value());

        auto w1 = co_await store.put(addr("p", "k"), ValueFormat::Opaque, std::string_view("\x00\x01raw\xff", 6));
        EXPECT_EQ(w1.status, Status::Ok);
        EXPECT_EQ(w1.rev, 1u);
        EXPECT_FALSE(w1.existed);

        auto item = co_await store.get(addr("p", "k"));
        CO_ASSERT(item.has_value());
        EXPECT_EQ(item->format, ValueFormat::Opaque);
        EXPECT_EQ(item->rev, 1u);
        EXPECT_EQ(item->payload, std::string("\x00\x01raw\xff", 6));

        auto w2 = co_await store.put(addr("p", "k"), ValueFormat::Opaque, "second");
        EXPECT_EQ(w2.rev, 2u);
        EXPECT_TRUE(w2.existed);
        EXPECT_EQ((co_await store.get(addr("p", "k")))->payload, "second");
    });
}

SEASTAR_TEST_F(DocStoreKvTest, JsonIsStoredInCanonicalForm) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto w = co_await store.put(addr("p", "k"), ValueFormat::JsonDoc, R"(  { "b" : 1.0 , "a" : [ 1 , 2 ] }  )");
        EXPECT_EQ(w.status, Status::Ok);
        auto item = co_await store.get(addr("p", "k"));
        CO_ASSERT(item.has_value());
        EXPECT_EQ(item->format, ValueFormat::JsonDoc);
        EXPECT_EQ(item->payload, R"({"b":1,"a":[1,2]})");

        // Text that is already canonical is stored as it arrived — and reads
        // back identically to the same value sent in another spelling.
        (void)co_await store.put(addr("p", "canon"), ValueFormat::JsonDoc, R"({"b":1,"a":[1,2]})");
        EXPECT_EQ((co_await store.get(addr("p", "canon")))->payload, item->payload);
        // Scalars and arrays are JSON values too.
        (void)co_await store.put(addr("p", "scalar"), ValueFormat::JsonDoc, " 1.50 ");
        EXPECT_EQ((co_await store.get(addr("p", "scalar")))->payload, "1.5");

        auto bad = co_await store.put(addr("p", "k2"), ValueFormat::JsonDoc, "{not json");
        EXPECT_EQ(bad.status, Status::BadRequest);
        EXPECT_FALSE((co_await store.get(addr("p", "k2"))).has_value());
    });
}

SEASTAR_TEST_F(DocStoreKvTest, EmptySortKeyAndEmptyValueAreOrdinaryItems) {
    // ShadowSyncState has no sort key; and an empty value must not be read as
    // the LSM's tombstone.
    co_await withStore([](DocStore& store) -> seastar::future<> {
        EXPECT_EQ((co_await store.put(addr("device-1", ""), ValueFormat::Opaque, "")).status, Status::Ok);
        auto item = co_await store.get(addr("device-1", ""));
        CO_ASSERT(item.has_value());
        EXPECT_EQ(item->payload, "");
        co_await store.flush();
        EXPECT_TRUE((co_await store.get(addr("device-1", ""))).has_value()) << "still there once it is in an SSTable";
    });
}

SEASTAR_TEST_F(DocStoreKvTest, IfAbsentAdmitsOnlyTheFirstWrite) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        Condition ifAbsent{Condition::Kind::IfAbsent, 0, nullptr};
        auto first = co_await store.put(addr("p", "k"), ValueFormat::Opaque, "one", ifAbsent);
        EXPECT_EQ(first.status, Status::Ok);
        auto second = co_await store.put(addr("p", "k"), ValueFormat::Opaque, "two", ifAbsent);
        EXPECT_EQ(second.status, Status::ConditionFailed);
        EXPECT_TRUE(second.existed);
        EXPECT_EQ(second.rev, 1u) << "the failure reports what the item is at";
        EXPECT_EQ((co_await store.get(addr("p", "k")))->payload, "one");
        EXPECT_EQ(store.stats().conditionFailures, 1u);
    });
}

SEASTAR_TEST_F(DocStoreKvTest, IfRevIsCompareAndSet) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        // Against a missing item it fails: there is no revision to match.
        Condition ifRev1{Condition::Kind::IfRev, 1, nullptr};
        EXPECT_EQ((co_await store.put(addr("p", "k"), ValueFormat::Opaque, "x", ifRev1)).status,
                  Status::ConditionFailed);

        (void)co_await store.put(addr("p", "k"), ValueFormat::Opaque, "v1");
        auto ok = co_await store.put(addr("p", "k"), ValueFormat::Opaque, "v2", ifRev1);
        EXPECT_EQ(ok.status, Status::Ok);
        EXPECT_EQ(ok.rev, 2u);
        // The same token again is stale.
        auto stale = co_await store.put(addr("p", "k"), ValueFormat::Opaque, "v3", ifRev1);
        EXPECT_EQ(stale.status, Status::ConditionFailed);
        EXPECT_EQ(stale.rev, 2u);
        EXPECT_EQ((co_await store.get(addr("p", "k")))->payload, "v2");
    });
}

// DeviceShadow's `ifVersion`: write only while the stored document's own
// `version` field still has the value the writer read.
SEASTAR_TEST_F(DocStoreKvTest, IfDocMatchChecksTheStoredJson) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await store.put(addr("device-1", "default", "DeviceShadow"), ValueFormat::JsonDoc,
                                 R"({"version":4,"reportedState":{"t":1}})");
        const Matcher v4 = matcher(R"({"version":4})");
        const Matcher v5 = matcher(R"({"version":5})");
        Condition ifV5{Condition::Kind::IfDocMatch, 0, &v5};
        Condition ifV4{Condition::Kind::IfDocMatch, 0, &v4};

        auto wrong = co_await store.put(addr("device-1", "default", "DeviceShadow"), ValueFormat::JsonDoc,
                                        R"({"version":5})", ifV5);
        EXPECT_EQ(wrong.status, Status::ConditionFailed);
        auto right = co_await store.put(addr("device-1", "default", "DeviceShadow"), ValueFormat::JsonDoc,
                                        R"({"version":4,"reportedState":{"t":2}})", ifV4);
        EXPECT_EQ(right.status, Status::Ok);
        // A reported-only write did not move `version`, so the same condition
        // still holds — unlike a revision check, which it would now fail.
        auto again = co_await store.put(addr("device-1", "default", "DeviceShadow"), ValueFormat::JsonDoc,
                                        R"({"version":4,"reportedState":{"t":3}})", ifV4);
        EXPECT_EQ(again.status, Status::Ok);
        EXPECT_EQ(again.rev, 3u);

        // Absent item, and a non-JSON item, never satisfy a document condition.
        EXPECT_EQ((co_await store.put(addr("device-2", "default", "DeviceShadow"), ValueFormat::JsonDoc, "{}", ifV4))
                      .status,
                  Status::ConditionFailed);
        (void)co_await store.put(addr("device-3", "bin"), ValueFormat::Opaque, "bytes");
        EXPECT_EQ((co_await store.put(addr("device-3", "bin"), ValueFormat::Opaque, "x", ifV4)).status,
                  Status::ConditionFailed);
    });
}

SEASTAR_TEST_F(DocStoreKvTest, ConcurrentConditionalPutsAdmitExactlyOneWinner) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await store.put(addr("p", "k"), ValueFormat::Opaque, "base");
        std::vector<seastar::future<WriteResult>> attempts;
        for (int i = 0; i < 32; ++i) {
            attempts.push_back(store.put(addr("p", "k"), ValueFormat::Opaque, "writer-" + std::to_string(i),
                                         Condition{Condition::Kind::IfRev, 1, nullptr}));
        }
        auto results = co_await seastar::when_all_succeed(attempts.begin(), attempts.end());
        int winners = 0;
        for (const auto& r : results) {
            winners += r.status == Status::Ok ? 1 : 0;
            if (r.status != Status::Ok) {
                EXPECT_EQ(r.status, Status::ConditionFailed);
            }
        }
        EXPECT_EQ(winners, 1);
        EXPECT_EQ((co_await store.get(addr("p", "k")))->rev, 2u);

        // The same for "must not exist".
        std::vector<seastar::future<WriteResult>> creators;
        for (int i = 0; i < 32; ++i) {
            creators.push_back(store.put(addr("p", "fresh"), ValueFormat::Opaque, "c",
                                         Condition{Condition::Kind::IfAbsent, 0, nullptr}));
        }
        auto created = co_await seastar::when_all_succeed(creators.begin(), creators.end());
        EXPECT_EQ(std::count_if(created.begin(), created.end(), [](const WriteResult& r) { return r.status == Status::Ok; }),
                  1);
        EXPECT_EQ(store.activePartitionLocks(), 0u) << "the lock table is empty again when idle";
    });
}

SEASTAR_TEST_F(DocStoreKvTest, RemoveWithAndWithoutCondition) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto none = co_await store.remove(addr("p", "missing"));
        EXPECT_EQ(none.status, Status::Ok);
        EXPECT_FALSE(none.existed);

        (void)co_await store.put(addr("p", "k"), ValueFormat::Opaque, "v");
        auto stale = co_await store.remove(addr("p", "k"), Condition{Condition::Kind::IfRev, 7, nullptr});
        EXPECT_EQ(stale.status, Status::ConditionFailed);
        EXPECT_TRUE((co_await store.get(addr("p", "k"))).has_value());

        auto gone = co_await store.remove(addr("p", "k"), Condition{Condition::Kind::IfRev, 1, nullptr});
        EXPECT_EQ(gone.status, Status::Ok);
        EXPECT_TRUE(gone.existed);
        EXPECT_FALSE((co_await store.get(addr("p", "k"))).has_value());

        // A recreated item starts again at revision 1.
        EXPECT_EQ((co_await store.put(addr("p", "k"), ValueFormat::Opaque, "again")).rev, 1u);
    });
}

SEASTAR_TEST_F(DocStoreKvTest, RangeListsOneTableOfOnePartitionInOrder) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        for (const char* name : {"default", "config", "alarms", "zeta"}) {
            (void)co_await store.put(addr("device-1", name, "DeviceShadow"), ValueFormat::JsonDoc,
                                     std::string(R"({"name":")") + name + "\"}");
        }
        // Noise that must not appear: another table in the same partition,
        // another partition, and a table whose name extends this one's.
        (void)co_await store.put(addr("device-1", "", "ShadowSyncState"), ValueFormat::Opaque, "state");
        (void)co_await store.put(addr("device-2", "default", "DeviceShadow"), ValueFormat::JsonDoc, "{}");
        (void)co_await store.put(addr("device-1", "x", "DeviceShadow2"), ValueFormat::JsonDoc, "{}");

        auto page = co_await store.range("ns", "device-1", "DeviceShadow", "", std::nullopt, 100, 1 << 20);
        CO_ASSERT(page.items.size() == 4u);
        EXPECT_FALSE(page.more);
        EXPECT_EQ(page.items[0].sortKey, "alarms");
        EXPECT_EQ(page.items[1].sortKey, "config");
        EXPECT_EQ(page.items[2].sortKey, "default");
        EXPECT_EQ(page.items[3].sortKey, "zeta");
        EXPECT_EQ(page.items[2].payload, R"({"name":"default"})");
        EXPECT_EQ(page.items[2].rev, 1u);

        // Prefix.
        auto pfx = co_await store.range("ns", "device-1", "DeviceShadow", "de", std::nullopt, 100, 1 << 20);
        CO_ASSERT(pfx.items.size() == 1u);
        EXPECT_EQ(pfx.items[0].sortKey, "default");

        // Paging: two at a time, each item exactly once.
        std::vector<std::string> seen;
        std::optional<std::string> after;
        while (true) {
            auto p = co_await store.range("ns", "device-1", "DeviceShadow", "", after, 2, 1 << 20);
            for (auto& i : p.items) {
                seen.push_back(i.sortKey);
            }
            if (!p.more) {
                break;
            }
            after = p.items.back().sortKey;
        }
        EXPECT_EQ(seen, (std::vector<std::string>{"alarms", "config", "default", "zeta"}));
    });
}

SEASTAR_TEST_F(DocStoreKvTest, RemoveRangeDeletesOnlyThatTable) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        for (int i = 0; i < 2500; ++i) {
            (void)co_await store.put(addr("device-1", std::format("s{:05}", i), "A"), ValueFormat::Opaque, "x");
        }
        (void)co_await store.put(addr("device-1", "keep", "B"), ValueFormat::Opaque, "y");
        EXPECT_EQ(co_await store.removeRange("ns", "device-1", "A"), 2500u);
        EXPECT_TRUE((co_await store.range("ns", "device-1", "A", "", std::nullopt, 10, 1 << 20)).items.empty());
        EXPECT_TRUE((co_await store.get(addr("device-1", "keep", "B"))).has_value());
        EXPECT_EQ(co_await store.removeRange("ns", "device-1", "A"), 0u);
    });
}

SEASTAR_TEST_F(DocStoreKvTest, RejectsBadAddressesAndOversizeItems) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        EXPECT_EQ((co_await store.put(ItemAddr{"", "p", "T", "k"}, ValueFormat::Opaque, "v")).status,
                  Status::BadRequest);
        EXPECT_EQ((co_await store.put(ItemAddr{"ns", "", "T", "k"}, ValueFormat::Opaque, "v")).status,
                  Status::BadRequest);
        // The keyed API cannot write into the reserved document table.
        EXPECT_EQ((co_await store.put(ItemAddr{"ns", "p", "", "k"}, ValueFormat::Opaque, "v")).status,
                  Status::BadRequest);
        EXPECT_EQ((co_await store.put(ItemAddr{"ns", std::string_view("a\0b", 3), "T", "k"}, ValueFormat::Opaque, "v"))
                      .status,
                  Status::BadRequest);
        EXPECT_EQ((co_await store.put(addr("p", std::string(kMaxSortKeyBytes + 1, 'k')), ValueFormat::Opaque, "v"))
                      .status,
                  Status::BadRequest);
        const std::string huge(timestar::config().docstore.max_item_bytes + 1, 'x');
        EXPECT_EQ((co_await store.put(addr("p", "big"), ValueFormat::Opaque, huge)).status, Status::TooLarge);
    });
}

// The largest item allowed has to come back from every place it can live.
SEASTAR_TEST_F(DocStoreKvTest, TheLargestItemSurvivesRestartAndCompaction) {
    EXPECT_EQ(timestar::DocStoreConfig{}.max_item_bytes, 4u * 1024 * 1024);
    std::string largest(timestar::config().docstore.max_item_bytes, 'x');
    for (size_t i = 0; i < largest.size(); i += 997) {
        largest[i] = static_cast<char>('a' + i % 26);
    }
    {
        DocStore store;
        co_await store.start();
        EXPECT_EQ((co_await store.put(addr("p", "largest"), ValueFormat::Opaque, largest)).status, Status::Ok);
        auto got = co_await store.get(addr("p", "largest"));
        EXPECT_TRUE(got && got->payload == largest);
        co_await store.stop();
    }
    {
        DocStore store;
        co_await store.start();
        auto got = co_await store.get(addr("p", "largest"));
        EXPECT_TRUE(got && got->payload == largest) << "after a restart";
        (void)co_await store.put(addr("p", "small"), ValueFormat::Opaque, "v");
        co_await store.flush();
        co_await store.compact();
        got = co_await store.get(addr("p", "largest"));
        EXPECT_TRUE(got && got->payload == largest) << "after a compaction";
        // A page smaller than the item still returns it, and moves on.
        auto page = co_await store.range("ns", "p", "T", "", std::nullopt, 10, 1024);
        EXPECT_EQ(page.items.size(), 1u);
        EXPECT_TRUE(page.more);
        co_await store.stop();
    }
}

SEASTAR_TEST_F(DocStoreKvTest, DataAndRevisionsSurviveRestartFlushAndCompaction) {
    {
        DocStore store;
        co_await store.start();
        for (int i = 0; i < 50; ++i) {
            (void)co_await store.put(addr("device-" + std::to_string(i), "default"), ValueFormat::JsonDoc,
                                     "{\"n\":" + std::to_string(i) + "}");
        }
        (void)co_await store.put(addr("device-7", "default"), ValueFormat::JsonDoc, R"({"n":"rewritten"})");
        (void)co_await store.remove(addr("device-9", "default"));
        co_await store.stop();
    }
    {
        DocStore store;
        co_await store.start();
        auto seven = co_await store.get(addr("device-7", "default"));
        EXPECT_TRUE(seven.has_value());
        if (seven) {
            EXPECT_EQ(seven->rev, 2u) << "the revision is part of the stored item, not process state";
            EXPECT_EQ(seven->payload, R"({"n":"rewritten"})");
        }
        EXPECT_FALSE((co_await store.get(addr("device-9", "default"))).has_value());
        (void)co_await store.put(addr("device-7", "default"), ValueFormat::JsonDoc, R"({"n":3})");
        co_await store.flush();
        co_await store.compact();
        auto after = co_await store.get(addr("device-7", "default"));
        EXPECT_TRUE(after.has_value());
        if (after) {
            EXPECT_EQ(after->rev, 3u);
        }
        EXPECT_FALSE((co_await store.get(addr("device-9", "default"))).has_value());
        co_await store.stop();
    }
}

// The shadow tables: a few rows rewritten continuously. The WAL must stay
// bounded even though the memtable never fills.
SEASTAR_TEST_F(DocStoreKvTest, OverwriteOnlyWorkloadKeepsTheWalBounded) {
    auto cfg = timestar::config();
    cfg.docstore.max_wal_bytes = 256 * 1024;
    cfg.docstore.wal_sync_mode = "interval";
    timestar::setGlobalConfig(cfg);

    const std::string shadow = "{\"version\":1,\"reportedState\":{\"blob\":\"" + std::string(6000, 's') + "\"}}";
    {
        DocStore store;
        co_await store.start();
        uint64_t peak = 0;
        for (int i = 0; i < 600; ++i) {
            (void)co_await store.put(addr("device-" + std::to_string(i % 8), "default", "DeviceShadow"),
                                     ValueFormat::JsonDoc, shadow);
            peak = std::max(peak, store.lsm().walBytesSinceRotate());
        }
        EXPECT_GT(store.lsm().flushCount(), 5u);
        // At most twice the bound, while an earlier flush is still running.
        EXPECT_LE(peak, 2 * 256u * 1024 + 16 * 1024);
        co_await store.stop();
    }
    DocStore store;
    co_await store.start();
    auto item = co_await store.get(addr("device-3", "default", "DeviceShadow"));
    EXPECT_TRUE(item.has_value());
    if (item) {
        EXPECT_EQ(item->rev, 75u);
        EXPECT_EQ(item->payload, shadow);
    }
    co_await store.stop();
}
