// Adaptive indexes end to end. The governing rule: an index is only ever a
// faster route to the same answer, so every query must return the same
// documents in the same order with indexes off, on, being built and dropped.

#include "docstore_seastar_util.hpp"

#include <format>
#include <map>
#include <random>

using namespace timestar::docstore;
using namespace docstore_test;

namespace {

constexpr const char* kNs = "proj";

seastar::future<QueryPage> queryOnce(DocStore& store, std::string collection, std::string query,
                                     bool allowIndex = true) {
    const Matcher m = matcher(query);
    QueryOptions opts;
    opts.pageBytes = 64 << 20;
    opts.scanBytes = 64 << 20;
    opts.allowIndex = allowIndex;
    co_return co_await store.queryDocuments(kNs, collection, m, opts);
}

std::string indexState(DocStore& store, const std::string& collection, const std::string& path) {
    for (const auto& i : store.indexReport(kNs, collection).indexes) {
        if (i.path == path) {
            return i.state;
        }
    }
    return "none";
}

// `count` documents: valveId cycles through `distinct` values.
std::string valveDocs(int count, int distinct, int startAt = 0) {
    std::string docs;
    for (int i = startAt; i < startAt + count; ++i) {
        docs += std::format("{}{{\"id\":\"d{:05}\",\"valveId\":\"v-{}\",\"seq\":{},\"pad\":\"{}\"}}",
                            i == startAt ? "" : ",", i, i % distinct, i, std::string(100, 'p'));
    }
    return docs;
}

seastar::future<> insertDocs(DocStore& store, std::string collection, std::string docs) {
    const std::string body = docsBody(docs);
    auto r = co_await store.insertDocuments(kNs, collection, body);
    EXPECT_EQ(r.status, Status::Ok) << r.error;
}

}  // namespace

class DocStoreIndexTest : public DocStoreFixture {
protected:
    void configure(timestar::TimestarConfig& cfg) override {
        cfg.docstore.index_mode = "advise";
        cfg.docstore.index_min_collection_bytes = 4096;
        cfg.docstore.index_create_wasted_docs = 500;
        cfg.docstore.index_min_observation_seconds = 60;
        cfg.docstore.index_backfill_chunk_docs = 64;
    }
};

class DocStoreAutoIndexTest : public DocStoreIndexTest {
protected:
    void configure(timestar::TimestarConfig& cfg) override {
        DocStoreIndexTest::configure(cfg);
        cfg.docstore.index_mode = "auto";
    }
};

SEASTAR_TEST_F(DocStoreIndexTest, AnIndexAnswersTheSameQueryWithFarFewerReads) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insertDocs(store, "states", valveDocs(1000, 250));

        auto scan = co_await queryOnce(store, "states", R"({"valveId":"v-7"})");
        EXPECT_EQ(scan.explain.route, "scan");
        EXPECT_EQ(scan.explain.examined, 1000u);
        EXPECT_EQ(scan.count, 4u);

        EXPECT_EQ(co_await store.createIndex(kNs, "states", "valveId"), Status::Ok);
        EXPECT_EQ(indexState(store, "states", "valveId"), "building");
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "states", "valveId"), "ready");

        auto viaIndex = co_await queryOnce(store, "states", R"({"valveId":"v-7"})");
        EXPECT_EQ(viaIndex.explain.route, "index");
        EXPECT_EQ(viaIndex.explain.indexPath, "valveId");
        EXPECT_EQ(viaIndex.explain.examined, 4u) << "only the candidates are read";
        EXPECT_EQ(viaIndex.documents, scan.documents) << "same documents, same order";

        // Other conditions in the query are applied to the candidates.
        auto residual = co_await queryOnce(store, "states", R"({"valveId":"v-7","seq":{"$gt":500}})");
        EXPECT_EQ(residual.explain.route, "index");
        EXPECT_EQ(residual.count, 2u);
        // A value nobody has: the index answers without reading a document.
        auto none = co_await queryOnce(store, "states", R"({"valveId":"v-nope"})");
        EXPECT_EQ(none.explain.route, "index");
        EXPECT_EQ(none.explain.examined, 0u);
        EXPECT_EQ(none.count, 0u);
        // A query the index cannot serve still scans.
        EXPECT_EQ((co_await queryOnce(store, "states", R"({"seq":3})")).explain.route, "scan");
        EXPECT_EQ(store.stats().indexesBuilt, 1u);
    });
}

SEASTAR_TEST_F(DocStoreIndexTest, WritesKeepTheIndexCurrent) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insertDocs(store, "states", valveDocs(300, 30));
        (void)co_await store.createIndex(kNs, "states", "valveId");
        co_await store.waitForIndexTasks();

        auto idsFor = [&](std::string value) -> seastar::future<std::string> {
            auto page = co_await queryOnce(store, "states", "{\"valveId\":\"" + value + "\"}");
            EXPECT_EQ(page.explain.route, "index");
            co_return page.documents;
        };
        EXPECT_EQ(countDocs("[" + co_await idsFor("v-3") + "]"), 10u);

        // Move one document to another value: gone from the old, present in the new.
        (void)co_await store.updateDocuments(kNs, "states", matcher(R"({"id":"d00003"})"),
                                             updater(R"({"$set":{"valveId":"v-moved"}})"));
        EXPECT_EQ(countDocs("[" + co_await idsFor("v-3") + "]"), 9u);
        EXPECT_EQ(countDocs("[" + co_await idsFor("v-moved") + "]"), 1u);

        // Remove the field, make it a non-scalar, delete a document, add one.
        (void)co_await store.updateDocuments(kNs, "states", matcher(R"({"id":"d00033"})"),
                                             updater(R"({"$unset":{"valveId":""}})"));
        (void)co_await store.updateDocuments(kNs, "states", matcher(R"({"id":"d00063"})"),
                                             updater(R"({"$set":{"valveId":["v-3"]}})"));
        (void)co_await store.deleteDocuments(kNs, "states", matcher(R"({"id":"d00093"})"));
        co_await insertDocs(store, "states", R"({"id":"new-1","valveId":"v-3"})");
        const std::string now = co_await idsFor("v-3");
        EXPECT_EQ(countDocs("[" + now + "]"), 7u);
        // And it agrees with a scan.
        EXPECT_EQ(now, (co_await queryOnce(store, "states", R"({"valveId":"v-3"})", false)).documents);

        // An update that does not touch the indexed field writes no index entries.
        const auto before = store.indexReport(kNs, "states").indexes.at(0).entries;
        (void)co_await store.updateDocuments(kNs, "states", matcher("{}"), updater(R"({"$inc":{"seq":1}})"));
        EXPECT_EQ(store.indexReport(kNs, "states").indexes.at(0).entries, before);
    });
}

SEASTAR_TEST_F(DocStoreIndexTest, AnIndexThatDoesNotNarrowIsAbandonedForAScan) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insertDocs(store, "c", valveDocs(3000, 2));  // two values: half the collection each
        (void)co_await store.createIndex(kNs, "c", "valveId");
        co_await store.waitForIndexTasks();
        auto page = co_await queryOnce(store, "c", R"({"valveId":"v-1"})");
        EXPECT_EQ(page.explain.route, "scan");
        EXPECT_EQ(page.count, 1500u);
        EXPECT_GE(store.stats().indexFallbacks, 1u);
    });
}

SEASTAR_TEST_F(DocStoreIndexTest, RangeConditionsUseTheIndexAndKeepIdOrder) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        // seq values deliberately not in id order.
        std::string docs;
        for (int i = 0; i < 400; ++i) {
            docs += std::format("{}{{\"id\":\"d{:04}\",\"seq\":{},\"name\":\"n{:03}\"}}", i ? "," : "", i, (i * 37) % 400,
                                (i * 91) % 400);
        }
        co_await insertDocs(store, "c", docs);
        (void)co_await store.createIndex(kNs, "c", "seq");
        (void)co_await store.createIndex(kNs, "c", "name");
        co_await store.waitForIndexTasks();

        for (const char* q : {R"({"seq":{"$gte":100,"$lt":120}})", R"({"seq":{"$gt":390}})", R"({"seq":{"$lte":3}})",
                              R"({"name":{"$gte":"n100","$lte":"n110"}})", R"({"name":{"$lt":"n005"}})",
                              R"({"seq":{"$gt":50,"$lt":60},"name":{"$gt":"n200"}})"}) {
            auto viaIndex = co_await queryOnce(store, "c", q, true);
            auto viaScan = co_await queryOnce(store, "c", q, false);
            EXPECT_EQ(viaIndex.explain.route, "index") << q;
            EXPECT_GT(viaScan.count, 0u) << q;
            EXPECT_EQ(viaIndex.documents, viaScan.documents) << q;
        }
    });
}

SEASTAR_TEST_F(DocStoreIndexTest, DroppingAnIndexRemovesItsEntries) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insertDocs(store, "c", valveDocs(2500, 500));
        (void)co_await store.createIndex(kNs, "c", "valveId");
        co_await store.waitForIndexTasks();
        const auto prefix = partitionPrefix(kNs, "c");
        auto entries = [&]() -> seastar::future<size_t> {
            size_t n = 0;
            co_await store.lsm().prefixScan(prefix + std::string(1, kKindIndex), [&](std::string_view, std::string_view) {
                ++n;
                return true;
            });
            co_return n;
        };
        EXPECT_EQ(co_await entries(), 2500u);

        EXPECT_EQ(co_await store.dropIndex(kNs, "c", "valveId"), Status::Ok);
        // The definition is retired at once: queries stop using it immediately.
        EXPECT_EQ((co_await queryOnce(store, "c", R"({"valveId":"v-7"})")).explain.route, "scan");
        co_await store.waitForIndexTasks();
        EXPECT_EQ(co_await entries(), 0u);
        EXPECT_EQ(indexState(store, "c", "valveId"), "none");
        EXPECT_EQ(store.stats().indexesDropped, 1u);
        EXPECT_EQ(co_await store.dropIndex(kNs, "c", "valveId"), Status::NotFound);
        // Its catalogue record is gone too.
        size_t catalogue = 0;
        co_await store.lsm().prefixScan(catalogueScanPrefix(), [&](std::string_view, std::string_view) {
            ++catalogue;
            return true;
        });
        EXPECT_EQ(catalogue, 0u);
    });
}

SEASTAR_TEST_F(DocStoreIndexTest, AnIndexDroppedWhileBuildingIsRemovedWithoutWaitingForHousekeeping) {
    auto cfg = timestar::config();
    cfg.docstore.index_backfill_chunk_docs = 1;  // a build of many small steps
    timestar::setGlobalConfig(cfg);
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insertDocs(store, "c", valveDocs(300, 30));
        EXPECT_EQ(co_await store.createIndex(kNs, "c", "valveId"), Status::Ok);
        EXPECT_EQ(indexState(store, "c", "valveId"), "building");
        // The backfill has barely started; drop it underneath.
        EXPECT_EQ(co_await store.dropIndex(kNs, "c", "valveId"), Status::Ok);
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "c", "valveId"), "none");
        size_t entries = 0;
        const auto prefix = partitionPrefix(kNs, "c");
        co_await store.lsm().prefixScan(prefix + std::string(1, kKindIndex), [&](std::string_view, std::string_view) {
            ++entries;
            return true;
        });
        EXPECT_EQ(entries, 0u) << "nothing the interrupted build wrote is left behind";
        // And the path can be indexed again from scratch.
        EXPECT_EQ(co_await store.createIndex(kNs, "c", "valveId"), Status::Ok);
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "c", "valveId"), "ready");
        EXPECT_EQ((co_await queryOnce(store, "c", R"({"valveId":"v-7"})")).count, 10u);
    });
}

SEASTAR_TEST_F(DocStoreIndexTest, IndexesSurviveRestartAndAnInterruptedBuildResumes) {
    auto cfg = timestar::config();
    cfg.docstore.index_backfill_chunk_docs = 1;  // a build of many small steps
    timestar::setGlobalConfig(cfg);
    {
        DocStore store;
        co_await store.start();
        co_await insertDocs(store, "c", valveDocs(400, 100));
        (void)co_await store.createIndex(kNs, "c", "valveId");
        // Stop with the backfill barely started.
        co_await store.stop();
    }
    {
        DocStore store;
        co_await store.start();  // resumes the build from its saved cursor
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "c", "valveId"), "ready");
        auto page = co_await queryOnce(store, "c", R"({"valveId":"v-42"})");
        EXPECT_EQ(page.explain.route, "index");
        EXPECT_EQ(page.count, 4u);
        EXPECT_EQ(page.documents, (co_await queryOnce(store, "c", R"({"valveId":"v-42"})", false)).documents);
        co_await store.stop();
    }
    DocStore store;
    co_await store.start();
    EXPECT_EQ(indexState(store, "c", "valveId"), "ready") << "a finished index is ready straight from the catalogue";
    EXPECT_EQ((co_await queryOnce(store, "c", R"({"valveId":"v-42"})")).explain.route, "index");
    co_await store.stop();
}

SEASTAR_TEST_F(DocStoreIndexTest, LimitsAndBadRequests) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insertDocs(store, "c", valveDocs(50, 5));
        EXPECT_EQ(co_await store.createIndex(kNs, "c", "id"), Status::BadRequest) << "id is the primary key";
        EXPECT_EQ(co_await store.createIndex(kNs, "c", ""), Status::BadRequest);
        for (const char* path : {"a", "b", "c", "d"}) {
            EXPECT_EQ(co_await store.createIndex(kNs, "c", path), Status::Ok);
        }
        EXPECT_EQ(co_await store.createIndex(kNs, "c", "e"), Status::BadRequest) << "index_max_per_collection";
        EXPECT_EQ(co_await store.createIndex(kNs, "c", "a"), Status::Ok) << "creating an existing index is a no-op";
        co_await store.waitForIndexTasks();
    });
}

// The size gate: a collection is tracked only once a scan of it has had to
// read a meaningful amount. Small collections — nearly all of them — cost nothing.
SEASTAR_TEST_F(DocStoreIndexTest, SmallCollectionsAreNeverTracked) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        co_await insertDocs(store, "tiny", R"({"id":"a","valveId":"v-1"},{"id":"b","valveId":"v-2"})");
        for (int i = 0; i < 50; ++i) {
            (void)co_await queryOnce(store, "tiny", R"({"valveId":"v-1"})");
        }
        EXPECT_FALSE(store.indexReport(kNs, "tiny").tracked);
        EXPECT_EQ(store.trackedCollections(), 0u);
    });
}

SEASTAR_TEST_F(DocStoreIndexTest, AdviseModeRecommendsButDoesNotBuild) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        int64_t now = 1'000'000'000;
        store.setClock([&now] { return now; });
        co_await insertDocs(store, "states", valveDocs(800, 200));
        for (int i = 0; i < 6; ++i) {
            (void)co_await queryOnce(store, "states", R"({"valveId":"v-7"})");
            now += 30 * 1000;
        }
        co_await store.waitForIndexTasks();
        auto report = store.indexReport(kNs, "states");
        EXPECT_TRUE(report.tracked);
        EXPECT_EQ(report.approxDocs, 800u);
        EXPECT_TRUE(report.indexes.empty()) << "advise mode never builds";
        CO_ASSERT(report.usage.size() == 1u);
        EXPECT_EQ(report.usage[0].path, "valveId");
        EXPECT_TRUE(report.usage[0].recommended);
        EXPECT_GT(report.usage[0].examined, 2000);
        EXPECT_LT(report.usage[0].matched, report.usage[0].examined * 0.1);
    });
}

SEASTAR_TEST_F(DocStoreAutoIndexTest, AConsistentlyWastefulScanEarnsAnIndex) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        int64_t now = 1'000'000'000;
        store.setClock([&now] { return now; });
        co_await insertDocs(store, "states", valveDocs(800, 200));

        // Plenty of wasted work, but all within the observation window: no index yet.
        for (int i = 0; i < 5; ++i) {
            EXPECT_EQ((co_await queryOnce(store, "states", R"({"valveId":"v-7"})")).explain.route, "scan");
            now += 1000;
        }
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "states", "valveId"), "none") << "one burst is not 'consistently over time'";

        // Still being scanned after the window: now it is built.
        now += 61 * 1000;
        (void)co_await queryOnce(store, "states", R"({"valveId":"v-7"})");
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "states", "valveId"), "ready");
        auto page = co_await queryOnce(store, "states", R"({"valveId":"v-7"})");
        EXPECT_EQ(page.explain.route, "index");
        EXPECT_EQ(page.count, 4u);
        EXPECT_TRUE(store.indexReport(kNs, "states").indexes.at(0).automatic);
    });
}

SEASTAR_TEST_F(DocStoreAutoIndexTest, UnselectiveConditionsAreNotIndexed) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        int64_t now = 1'000'000'000;
        store.setClock([&now] { return now; });
        co_await insertDocs(store, "states", valveDocs(800, 2));  // each value matches half
        for (int i = 0; i < 10; ++i) {
            (void)co_await queryOnce(store, "states", R"({"valveId":"v-1"})");
            now += 30 * 1000;
        }
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "states", "valveId"), "none");
        auto report = store.indexReport(kNs, "states");
        CO_ASSERT(report.usage.size() == 1u);
        EXPECT_FALSE(report.usage[0].recommended);
    });
}

SEASTAR_TEST_F(DocStoreAutoIndexTest, AnIdleAutomaticIndexIsDroppedAndAUsedOneIsKept) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        int64_t now = 1'000'000'000;
        store.setClock([&now] { return now; });
        co_await insertDocs(store, "c", valveDocs(600, 150));
        (void)co_await store.createIndex(kNs, "c", "valveId", /*automatic=*/true);
        (void)co_await store.createIndex(kNs, "c", "seq", /*automatic=*/true);
        (void)co_await store.createIndex(kNs, "c", "pad", /*automatic=*/false);
        co_await store.waitForIndexTasks();

        const int64_t day = 86400LL * 1000;
        now += 20 * day;
        EXPECT_EQ((co_await queryOnce(store, "c", R"({"valveId":"v-7"})")).explain.route, "index");
        now += 15 * day;  // valveId used 15 days ago; seq and pad not for 35
        co_await store.runIndexMaintenance();
        co_await store.waitForIndexTasks();

        EXPECT_EQ(indexState(store, "c", "valveId"), "ready");
        EXPECT_EQ(indexState(store, "c", "seq"), "none") << "unused past index_idle_days";
        EXPECT_EQ(indexState(store, "c", "pad"), "ready") << "a manually created index is never dropped for idleness";
        EXPECT_EQ((co_await queryOnce(store, "c", R"({"seq":7})")).explain.route, "scan");
    });
}

// The differential test. A randomised workload of inserts, updates, deletes
// and queries runs against the store while indexes are created, built and
// dropped underneath it. Throughout:
//   - every query answers identically with and without indexes, and
//   - the collection's contents equal an in-memory model updated with the
//     same Matcher / Updater (so writes that FIND their targets through an
//     index hit exactly the documents a scan would have).
SEASTAR_TEST_F(DocStoreIndexTest, IndexesNeverChangeAnAnswer) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        std::mt19937 rng(20261211);
        auto pick = [&](int n) { return static_cast<int>(rng() % static_cast<unsigned>(n)); };
        const std::vector<std::string> names = {"alpha", "beta", "gamma", "delta", "", "10", "5", "zeta"};
        std::map<std::string, Json> model;

        auto randomDoc = [&](const std::string& id) {
            std::string d = "{\"id\":\"" + id + "\",\"k\":" + std::to_string(pick(40));
            switch (pick(8)) {
                case 0:
                    break;  // no "s" at all
                case 1:
                    d += ",\"s\":null";
                    break;
                case 2:
                    d += ",\"s\":" + std::to_string(pick(12));
                    break;
                case 3:
                    d += ",\"s\":[\"alpha\"]";
                    break;
                default:
                    d += ",\"s\":\"" + names[static_cast<size_t>(pick(static_cast<int>(names.size())))] + "\"";
            }
            d += ",\"n\":" + std::to_string(pick(1000) / 4.0) + ",\"flag\":" + (pick(2) ? "true" : "false") + "}";
            return d;
        };
        auto randomQuery = [&]() -> std::string {
            switch (pick(12)) {
                case 0:
                    return "{\"k\":" + std::to_string(pick(40)) + "}";
                case 1:
                    return "{\"s\":\"" + names[static_cast<size_t>(pick(static_cast<int>(names.size())))] + "\"}";
                case 2:
                    return "{\"n\":{\"$gte\":" + std::to_string(pick(200)) + ",\"$lt\":" + std::to_string(pick(250)) + "}}";
                case 3:
                    return "{\"k\":{\"$gt\":" + std::to_string(pick(40)) + "},\"flag\":true}";
                case 4:
                    return "{\"s\":{\"$gte\":\"b\",\"$lt\":\"h\"}}";
                case 5:
                    return "{\"s\":null}";
                case 6:
                    return "{\"s\":" + std::to_string(pick(12)) + "}";
                case 7:
                    return "{\"k\":" + std::to_string(pick(40)) + ",\"s\":{\"$ne\":\"alpha\"}}";
                case 8:
                    return "{\"s\":{\"$lte\":\"5\"}}";
                case 9:
                    return "{\"k\":{\"$eq\":" + std::to_string(pick(40)) + "},\"n\":{\"$gt\":100}}";
                case 10:
                    return "{\"id\":\"d" + std::to_string(pick(900)) + "\",\"k\":{\"$gte\":0}}";
                default:
                    return "{\"n\":{\"$gt\":" + std::to_string(200 + pick(60)) + "}}";
            }
        };

        auto verifyQueries = [&](int howMany) -> seastar::future<> {
            for (int i = 0; i < howMany; ++i) {
                const std::string q = randomQuery();
                auto viaIndex = co_await queryOnce(store, "c", q, true);
                auto viaScan = co_await queryOnce(store, "c", q, false);
                EXPECT_EQ(viaIndex.documents, viaScan.documents) << "query " << q << " via " << viaIndex.explain.route;
                // The scan itself must agree with the model.
                const Matcher m = matcher(q);
                std::string expected;
                uint64_t n = 0;
                for (const auto& [id, doc] : model) {
                    if (m.matches(doc)) {
                        if (n++) {
                            expected.push_back(',');
                        }
                        expected += writeJson(doc);
                    }
                }
                EXPECT_EQ(viaScan.documents, expected) << "query " << q;
            }
        };
        auto verifyContents = [&]() -> seastar::future<> {
            std::string expected = "[";
            bool first = true;
            for (const auto& [id, doc] : model) {
                if (!first) {
                    expected.push_back(',');
                }
                first = false;
                expected += writeJson(doc);
            }
            expected.push_back(']');
            EXPECT_EQ(co_await queryAll(store, kNs, "c", "{}", false, 64 << 20), expected);
        };
        auto mutate = [&](int rounds) -> seastar::future<> {
            for (int r = 0; r < rounds; ++r) {
                const int kind = pick(10);
                if (kind < 5) {  // insert / replace a few documents
                    std::string docs;
                    const int n = 1 + pick(6);
                    for (int i = 0; i < n; ++i) {
                        const std::string id = "d" + std::to_string(pick(900));
                        const std::string d = randomDoc(id);
                        docs += (i ? "," : "") + d;
                        model[id] = parse(d);
                    }
                    co_await insertDocs(store, "c", docs);
                } else if (kind < 8) {  // update by query
                    const std::string q = randomQuery();
                    const char* updates[] = {R"({"$set":{"k":3}})",         R"({"$inc":{"n":1.5}})",
                                             R"({"$unset":{"s":""}})",      R"({"$set":{"s":"moved"}})",
                                             R"({"$set":{"s":7,"k":39}})",  R"({"$set":{"flag":false}})"};
                    const std::string u = updates[pick(6)];
                    const Matcher m = matcher(q);
                    const Updater up = updater(u);
                    auto res = co_await store.updateDocuments(kNs, "c", m, up);
                    EXPECT_EQ(res.status, Status::Ok) << q << " " << u << " — " << res.error;
                    uint64_t expectedCount = 0;
                    for (auto& [id, doc] : model) {
                        if (m.matches(doc)) {
                            ++expectedCount;
                            EXPECT_TRUE(up.apply(doc, store.nowMs()).has_value());
                        }
                    }
                    EXPECT_EQ(res.count, expectedCount) << "update " << q << " matched a different set";
                } else {  // delete by query
                    const std::string q = pick(3) ? "{\"k\":" + std::to_string(pick(40)) + "}" : randomQuery();
                    const Matcher m = matcher(q);
                    auto res = co_await store.deleteDocuments(kNs, "c", m);
                    uint64_t expectedCount = 0;
                    for (auto it = model.begin(); it != model.end();) {
                        if (m.matches(it->second)) {
                            ++expectedCount;
                            it = model.erase(it);
                        } else {
                            ++it;
                        }
                    }
                    EXPECT_EQ(res.count, expectedCount) << "delete " << q << " matched a different set";
                }
            }
        };

        // Seed.
        {
            std::string docs;
            for (int i = 0; i < 900; ++i) {
                const std::string id = "d" + std::to_string(i);
                const std::string d = randomDoc(id);
                docs += (i ? "," : "") + d;
                model[id] = parse(d);
            }
            co_await insertDocs(store, "c", docs);
        }

        // 1. No indexes.
        co_await mutate(30);
        co_await verifyQueries(40);
        co_await verifyContents();

        // 2. Indexes created while the workload keeps running (some queries
        //    and writes land while they are still building).
        (void)co_await store.createIndex(kNs, "c", "k");
        (void)co_await store.createIndex(kNs, "c", "s");
        co_await mutate(30);
        co_await verifyQueries(40);
        (void)co_await store.createIndex(kNs, "c", "n");
        co_await mutate(20);
        co_await store.waitForIndexTasks();
        EXPECT_EQ(indexState(store, "c", "k"), "ready");
        EXPECT_EQ(indexState(store, "c", "s"), "ready");
        EXPECT_EQ(indexState(store, "c", "n"), "ready");

        // 3. All ready, across a flush and a compaction.
        const auto indexQueriesBefore = store.stats().indexQueries;
        co_await mutate(40);
        co_await verifyQueries(60);
        co_await store.flush();
        co_await mutate(40);
        co_await verifyQueries(60);
        co_await store.compact();
        co_await verifyQueries(40);
        co_await verifyContents();
        EXPECT_GT(store.stats().indexQueries, indexQueriesBefore + 100) << "the indexes should actually be in use";

        // 4. One dropped while the workload continues.
        (void)co_await store.dropIndex(kNs, "c", "s");
        co_await mutate(30);
        co_await verifyQueries(40);
        co_await store.waitForIndexTasks();
        co_await verifyQueries(40);
        co_await verifyContents();
    });
}
