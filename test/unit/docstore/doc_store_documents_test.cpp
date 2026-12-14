// Document collections: the iot-core DocumentDb operations.

#include "docstore_seastar_util.hpp"

#include <format>
#include <seastar/core/when_all.hh>

using namespace timestar::docstore;
using namespace docstore_test;

class DocStoreDocumentsTest : public DocStoreFixture {};

namespace {

// The "id" of each document in a JSON array, in order.
std::vector<std::string> ids(const std::string& jsonArray) {
    std::vector<std::string> out;
    for (const auto& d : *parse(jsonArray).get_if<JsonArray>()) {
        out.push_back(*field(d, "id").get_if<std::string>());
    }
    return out;
}

seastar::future<DocWriteResult> insert(DocStore& store, std::string collection, std::string docs) {
    const std::string body = docsBody(docs);
    co_return co_await store.insertDocuments("proj", collection, body);
}

}  // namespace

SEASTAR_TEST_F(DocStoreDocumentsTest, InsertAssignsAnIdOnlyWhenThereIsNoUsableOne) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        const std::string body = R"({"document":{"name":"no id"}})";
        auto r = co_await store.insertDocuments("proj", "c", body);
        CO_ASSERT(r.status == Status::Ok);
        EXPECT_EQ(r.count, 1u);
        const auto doc = parse(r.documents);
        const auto& id = *field(doc, "id").get_if<std::string>();
        EXPECT_EQ(id.size(), 36u) << "a UUID";
        EXPECT_EQ(id[14], '4') << "version 4";

        // A given string id is kept; a non-string or empty one is replaced.
        auto many = co_await insert(store, "c", R"({"id":"mine","v":1},{"id":5,"v":2},{"id":"","v":3})");
        CO_ASSERT(many.status == Status::Ok);
        const auto got = ids("[" + many.documents + "]");
        CO_ASSERT(got.size() == 3u);
        EXPECT_EQ(got[0], "mine");
        EXPECT_EQ(got[1].size(), 36u);
        EXPECT_EQ(got[2].size(), 36u);
        EXPECT_NE(got[1], got[2]);
        EXPECT_EQ(countDocs(co_await queryAll(store, "proj", "c", "{}")), 4u);
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, InsertIsAnUpsertAndARepeatedIdKeepsTheLastCopy) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto r = co_await insert(store, "c", R"({"id":"a","v":1},{"id":"b","v":1},{"id":"a","v":2})");
        CO_ASSERT(r.status == Status::Ok);
        EXPECT_EQ(r.count, 3u) << "every input document is echoed back";
        EXPECT_EQ(r.written, 2u) << "but a repeated id is written once";
        EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"), R"([{"id":"a","v":2},{"id":"b","v":1}])");

        // Upsert replaces.
        (void)co_await insert(store, "c", R"({"id":"b","v":9,"extra":true})");
        EXPECT_EQ(co_await queryAll(store, "proj", "c", R"({"id":"b"})"), R"([{"id":"b","v":9,"extra":true}])");
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, AnInvalidDocumentFailsTheWholeInsert) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        auto r = co_await insert(store, "c", R"({"id":"a"},"not an object",{"id":"b"})");
        EXPECT_EQ(r.status, Status::BadRequest);
        EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"), "[]") << "nothing was written";

        const std::string noDoc = R"({"other":1})";
        EXPECT_EQ((co_await store.insertDocuments("proj", "c", noDoc)).status, Status::BadRequest);
        const std::string notJson = "{";
        EXPECT_EQ((co_await store.insertDocuments("proj", "c", notJson)).status, Status::BadRequest);
        const std::string longId = "{\"document\":{\"id\":\"" + std::string(kMaxSortKeyBytes + 1, 'x') + "\"}}";
        EXPECT_EQ((co_await store.insertDocuments("proj", "c", longId)).status, Status::BadRequest);
        const std::string huge =
            "{\"document\":{\"id\":\"big\",\"blob\":\"" + std::string(timestar::config().docstore.max_item_bytes, 'x') +
            "\"}}";
        EXPECT_EQ((co_await store.insertDocuments("proj", "c", huge)).status, Status::TooLarge);
    });
}

// A body that is already canonical is stored without being parsed. That is
// only a faster way to do what the general route does: the same documents,
// sent in a spelling the fast route cannot accept, must store the same bytes,
// echo the same result and leave the same collection behind.
SEASTAR_TEST_F(DocStoreDocumentsTest, FastInsertRouteStoresWhatTheGeneralRouteWould) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        const std::vector<std::string> docs = {
            R"({"id":"plain","n":1,"s":"text"})",
            R"({"z":1,"id":"id-not-first","a":{"deep":[1,2,{"k":null}]}})",
            R"({"id":"esc\"aped\\id","s":"q\"uote \n tab\t \u0001 é 日本"})",
            R"({"id":"numbers","big":1e+21,"small":1e-7,"neg":-2.25,"zero":0,"int":9007199254740991})",
            R"({"id":"dup","v":1})",
            R"({"id":"dup","v":2})",
            R"({"id":"empty-ish","o":{},"a":[],"t":true,"f":false})",
        };
        std::string canonicalBody = R"({"documents":[)";
        std::string spacedBody = R"({ "documents" : [)";  // same documents, not canonical
        for (size_t i = 0; i < docs.size(); ++i) {
            canonicalBody += (i ? "," : "") + docs[i];
            spacedBody += (i ? " , " : " ") + docs[i];
        }
        canonicalBody += "]}";
        spacedBody += " ] }";

        auto fast = co_await store.insertDocuments("proj", "fast", canonicalBody);
        auto general = co_await store.insertDocuments("proj", "general", spacedBody);
        CO_ASSERT(fast.status == Status::Ok);
        CO_ASSERT(general.status == Status::Ok);
        EXPECT_EQ(fast.documents, general.documents);
        EXPECT_EQ(fast.count, general.count);
        EXPECT_EQ(fast.written, general.written);
        EXPECT_EQ(fast.written, 6u) << "the repeated id is written once";
        const std::string a = co_await queryAll(store, "proj", "fast", "{}");
        EXPECT_EQ(a, co_await queryAll(store, "proj", "general", "{}"));
        EXPECT_NE(a.find(R"({"id":"dup","v":2})"), std::string::npos) << "the last copy of a repeated id wins";
        // The id of an escaped-id document is its unescaped value on both routes.
        EXPECT_EQ(countDocs(co_await queryAll(store, "proj", "fast", R"({"id":"esc\"aped\\id"})")), 1u);

        // Single-document form.
        const std::string one = R"({"document":{"id":"solo","v":[1,2,3]}})";
        const std::string oneSpaced = R"({"document": {"id":"solo","v":[1,2,3]}})";
        EXPECT_EQ((co_await store.insertDocuments("proj", "fast", one)).documents,
                  (co_await store.insertDocuments("proj", "general", oneSpaced)).documents);
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, FastInsertRouteAssignsIdsLikeTheGeneralRoute) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        // No id: one is appended as the last member, on both routes.
        for (const char* body : {R"({"documents":[{"name":"no id"},{}]})", R"({"documents": [{"name":"no id"},{}]})"}) {
            const std::string b = body;
            auto r = co_await store.insertDocuments("proj", "c", b);
            CO_ASSERT(r.status == Status::Ok);
            const auto echoed = parse("[" + r.documents + "]");
            const auto& arr = *echoed.get_if<JsonArray>();
            CO_ASSERT(arr.size() == 2u);
            const auto& id0 = *field(arr[0], "id").get_if<std::string>();
            const auto& id1 = *field(arr[1], "id").get_if<std::string>();
            EXPECT_EQ(id0.size(), 36u);
            EXPECT_EQ(r.documents, R"({"name":"no id","id":")" + id0 + R"("},{"id":")" + id1 + "\"}");
            // What was echoed is what was stored.
            EXPECT_EQ(co_await queryAll(store, "proj", "c", "{\"id\":\"" + id0 + "\"}"),
                      R"([{"name":"no id","id":")" + id0 + "\"}]");
        }
        // An id that is present but unusable is replaced where it stands.
        for (const char* body : {R"({"document":{"id":5,"v":1}})", R"({"document":{"id":"","v":1}})",
                                 R"({"document":{"id":null,"v":1}})"}) {
            const std::string b = body;
            auto r = co_await store.insertDocuments("proj", "c2", b);
            CO_ASSERT(r.status == Status::Ok);
            EXPECT_TRUE(r.documents.starts_with(R"({"id":")")) << r.documents;
            EXPECT_TRUE(r.documents.ends_with(R"(","v":1})")) << r.documents;
            EXPECT_EQ(r.documents.size(), std::string(R"({"id":"","v":1})").size() + 36);
        }
        // Errors are the general route's errors, whichever route saw the body first.
        const std::string notObject = R"({"documents":[{"id":"a"},"text"]})";
        EXPECT_EQ((co_await store.insertDocuments("proj", "c3", notObject)).status, Status::BadRequest);
        EXPECT_EQ(co_await queryAll(store, "proj", "c3", "{}"), "[]");
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, ReinsertingAnIdenticalDocumentWritesNothing) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        EXPECT_EQ((co_await insert(store, "c", R"({"id":"a","v":1})")).written, 1u);
        // The same document, spelled differently: still the same canonical bytes.
        EXPECT_EQ((co_await insert(store, "c", R"({ "id" : "a", "v" : 1.0 })")).written, 0u);
        EXPECT_EQ((co_await insert(store, "c", R"({"id":"a","v":2})")).written, 1u);
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, QueryReturnsMatchesInIdOrder) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await insert(store, "valves",
                              R"({"id":"v3","controller":{"type":"lorawan"},"n":3},)"
                              R"({"id":"v1","controller":{"type":"lorawan"},"n":1},)"
                              R"({"id":"v2","controller":{"type":"mqtt"},"n":2})");
        EXPECT_EQ(ids(co_await queryAll(store, "proj", "valves", "{}")), (std::vector<std::string>{"v1", "v2", "v3"}));
        EXPECT_EQ(ids(co_await queryAll(store, "proj", "valves", R"({"controller.type":"lorawan"})")),
                  (std::vector<std::string>{"v1", "v3"}));
        EXPECT_EQ(ids(co_await queryAll(store, "proj", "valves", R"({"n":{"$gte":2}})")),
                  (std::vector<std::string>{"v2", "v3"}));
        EXPECT_EQ(co_await queryAll(store, "proj", "valves", R"({"controller.type":"zigbee"})"), "[]");
        EXPECT_EQ(co_await queryAll(store, "proj", "empty-collection", "{}"), "[]");
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, APinnedIdIsOnePointReadPlusTheRestOfTheQuery) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await insert(store, "c", R"({"id":"a","v":1},{"id":"b","v":2})");
        const Matcher byId = matcher(R"({"id":"a"})");
        auto page = co_await store.queryDocuments("proj", "c", byId, QueryOptions{});
        EXPECT_EQ(page.documents, R"({"id":"a","v":1})");
        EXPECT_EQ(page.explain.route, "id");
        EXPECT_EQ(page.explain.examined, 1u) << "one item read, not the collection";

        EXPECT_EQ(co_await queryAll(store, "proj", "c", R"({"id":{"$eq":"b"},"v":2})"), R"([{"id":"b","v":2}])");
        EXPECT_EQ(co_await queryAll(store, "proj", "c", R"({"id":"b","v":3})"), "[]") << "the residual still applies";
        EXPECT_EQ(co_await queryAll(store, "proj", "c", R"({"id":"nope"})"), "[]");
        EXPECT_EQ(co_await queryAll(store, "proj", "c", R"({"id":""})"), "[]") << "no document has an empty id";
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, LargeResultsArriveInPagesWithEveryDocumentOnce) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        std::string docs;
        for (int i = 0; i < 600; ++i) {
            docs += std::format("{}{{\"id\":\"d{:04}\",\"kind\":\"{}\",\"pad\":\"{}\"}}", i ? "," : "", i,
                                i % 3 == 0 ? "keep" : "skip", std::string(200, 'p'));
        }
        CO_ASSERT((co_await insert(store, "big", docs)).status == Status::Ok);

        // Tiny pages force many round trips; a flush in the middle moves data
        // from the memtable to an SSTable between pages.
        const Matcher keep = matcher(R"({"kind":"keep"})");
        QueryOptions opts;
        opts.pageBytes = 4096;
        opts.scanBytes = 8192;
        std::vector<std::string> seen;
        int pages = 0;
        while (true) {
            auto page = co_await store.queryDocuments("proj", "big", keep, opts);
            CO_ASSERT(page.status == Status::Ok);
            for (auto& id : ids("[" + page.documents + "]")) {
                seen.push_back(id);
            }
            if (++pages == 5) {
                co_await store.flush();
            }
            if (!page.more) {
                break;
            }
            opts.after = page.nextAfter;
        }
        EXPECT_GT(pages, 10);
        CO_ASSERT(seen.size() == 200u);
        EXPECT_TRUE(std::is_sorted(seen.begin(), seen.end()));
        EXPECT_EQ(std::adjacent_find(seen.begin(), seen.end()), seen.end());
        EXPECT_EQ(seen.front(), "d0000");
        EXPECT_EQ(seen.back(), "d0597");
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, LimitStopsEarlyAndSaysWhereToContinue) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        std::string docs;
        for (int i = 0; i < 20; ++i) {
            docs += std::format("{}{{\"id\":\"d{:02}\"}}", i ? "," : "", i);
        }
        (void)co_await insert(store, "c", docs);
        const Matcher all = matcher("{}");
        QueryOptions opts;
        opts.limit = 7;
        auto first = co_await store.queryDocuments("proj", "c", all, opts);
        EXPECT_EQ(first.count, 7u);
        EXPECT_TRUE(first.more);
        EXPECT_EQ(first.nextAfter, "d06");
        opts.after = first.nextAfter;
        opts.limit = 100;
        auto rest = co_await store.queryDocuments("proj", "c", all, opts);
        EXPECT_EQ(rest.count, 13u);
        EXPECT_FALSE(rest.more);
        EXPECT_EQ(ids("[" + rest.documents + "]").front(), "d07");
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, UpdateWritesOnlyWhatChangesAndReturnsEverythingMatched) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await insert(store, "states",
                              R"({"id":"s1","valveId":"v1","open":false},)"
                              R"({"id":"s2","valveId":"v2","open":true},)"
                              R"({"id":"s3","valveId":"v1","open":true})");
        const Matcher m = matcher(R"({"valveId":"v1"})");
        const Updater u = updater(R"({"$set":{"open":true}})");
        auto r = co_await store.updateDocuments("proj", "states", m, u);
        CO_ASSERT(r.status == Status::Ok);
        EXPECT_EQ(r.count, 2u) << "both matched documents come back";
        EXPECT_EQ(r.written, 1u) << "s3 was already open";
        EXPECT_EQ("[" + r.documents + "]",
                  R"([{"id":"s1","valveId":"v1","open":true},{"id":"s3","valveId":"v1","open":true}])");
        EXPECT_EQ(co_await queryAll(store, "proj", "states", R"({"open":false})"), "[]");

        // No match: nothing happens.
        const Matcher none = matcher(R"({"valveId":"nope"})");
        auto empty = co_await store.updateDocuments("proj", "states", none, u);
        EXPECT_EQ(empty.status, Status::Ok);
        EXPECT_EQ(empty.count, 0u);
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, AFailedUpdateWritesNothingAtAll) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await insert(store, "c", R"({"id":"a","n":1},{"id":"b","n":"text"},{"id":"c","n":3})");
        const std::string before = co_await queryAll(store, "proj", "c", "{}");

        // $inc fails on "b"; "a" was already processed in memory but must not be written.
        const Matcher all = matcher("{}");
        auto bad = co_await store.updateDocuments("proj", "c", all, updater(R"({"$inc":{"n":1}})"));
        EXPECT_EQ(bad.status, Status::BadRequest);
        EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"), before);

        // The id is the item key: it cannot be changed or removed.
        auto rename = co_await store.updateDocuments("proj", "c", all, updater(R"({"$set":{"id":"z"}})"));
        EXPECT_EQ(rename.status, Status::BadRequest);
        EXPECT_NE(rename.error.find("id cannot be changed"), std::string::npos);
        auto unset = co_await store.updateDocuments("proj", "c", all, updater(R"({"$unset":{"id":""}})"));
        EXPECT_EQ(unset.status, Status::BadRequest);
        EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"), before);
    });
}

// iot-core's update was read-modify-write with no condition: two concurrent
// $inc could both read 5 and both write 6. Here the collection lock covers
// the whole read-modify-write.
SEASTAR_TEST_F(DocStoreDocumentsTest, ConcurrentIncrementsAreNeverLost) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await insert(store, "counters", R"({"id":"c1","n":0},{"id":"c2","n":0})");
        const Matcher byField = matcher(R"({"n":{"$gte":0}})");
        const Matcher byId = matcher(R"({"id":"c1"})");
        const Updater inc = updater(R"({"$inc":{"n":1}})");
        std::vector<seastar::future<DocWriteResult>> ops;
        for (int i = 0; i < 100; ++i) {
            ops.push_back(store.updateDocuments("proj", "counters", i % 2 ? byField : byId, inc));
        }
        auto results = co_await seastar::when_all_succeed(ops.begin(), ops.end());
        for (const auto& r : results) {
            EXPECT_EQ(r.status, Status::Ok);
        }
        // c1 is hit by all 100, c2 by the 50 field queries.
        EXPECT_EQ(co_await queryAll(store, "proj", "counters", "{}"), R"([{"id":"c1","n":100},{"id":"c2","n":50}])");
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, DeleteReturnsWhatItRemoved) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        (void)co_await insert(store, "c",
                              R"({"id":"a","date":"2026-01-01"},{"id":"b","date":"2026-02-01"},{"id":"c","date":"2026-03-01"})");
        // An id-only query is one delete.
        auto one = co_await store.deleteDocuments("proj", "c", matcher(R"({"id":"b"})"));
        EXPECT_EQ(one.documents, R"({"id":"b","date":"2026-02-01"})");
        auto again = co_await store.deleteDocuments("proj", "c", matcher(R"({"id":"b"})"));
        EXPECT_EQ(again.status, Status::Ok);
        EXPECT_EQ(again.count, 0u);

        auto old = co_await store.deleteDocuments("proj", "c", matcher(R"({"date":{"$lt":"2026-02-15"}})"));
        EXPECT_EQ(old.documents, R"({"id":"a","date":"2026-01-01"})");
        EXPECT_EQ(ids(co_await queryAll(store, "proj", "c", "{}")), (std::vector<std::string>{"c"}));

        // {} removes everything.
        auto all = co_await store.deleteDocuments("proj", "c", matcher("{}"));
        EXPECT_EQ(all.count, 1u);
        EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"), "[]");
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, CollectionsAndNamespacesAreIsolated) {
    co_await withStore([](DocStore& store) -> seastar::future<> {
        const std::string a = R"({"document":{"id":"same","from":"proj/c1"}})";
        const std::string b = R"({"document":{"id":"same","from":"proj/c2"}})";
        const std::string c = R"({"document":{"id":"same","from":"other/c1"}})";
        (void)co_await store.insertDocuments("proj", "c1", a);
        (void)co_await store.insertDocuments("proj", "c2", b);
        (void)co_await store.insertDocuments("other", "c1", c);
        EXPECT_EQ(co_await queryAll(store, "proj", "c1", "{}"), R"([{"id":"same","from":"proj/c1"}])");
        EXPECT_EQ(co_await queryAll(store, "proj", "c2", "{}"), R"([{"id":"same","from":"proj/c2"}])");
        EXPECT_EQ(co_await queryAll(store, "other", "c1", "{}"), R"([{"id":"same","from":"other/c1"}])");
        // A collection whose name extends another's is a different collection.
        EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"), "[]");
        (void)co_await store.deleteDocuments("proj", "c1", matcher("{}"));
        EXPECT_EQ(countDocs(co_await queryAll(store, "proj", "c2", "{}")), 1u);
        EXPECT_EQ(countDocs(co_await queryAll(store, "other", "c1", "{}")), 1u);
    });
}

SEASTAR_TEST_F(DocStoreDocumentsTest, DocumentsSurviveRestart) {
    {
        DocStore store;
        co_await store.start();
        (void)co_await insert(store, "c", R"({"id":"a","nested":{"k":[1,2,{"z":null}]},"s":"q\"uote"})");
        (void)co_await store.updateDocuments("proj", "c", matcher(R"({"id":"a"})"), updater(R"({"$push":{"nested.k":4}})"));
        co_await store.stop();
    }
    DocStore store;
    co_await store.start();
    EXPECT_EQ(co_await queryAll(store, "proj", "c", "{}"),
              R"([{"id":"a","nested":{"k":[1,2,{"z":null},4]},"s":"q\"uote"}])");
    co_await store.stop();
}

SEASTAR_TEST_F(DocStoreDocumentsTest, ManySmallCollectionsLeaveNoPerCollectionState) {
    // Production has ten thousand collections on a shard, nearly all tiny.
    co_await withStore([](DocStore& store) -> seastar::future<> {
        for (int i = 0; i < 300; ++i) {
            const std::string body =
                std::format(R"({{"documents":[{{"id":"n1","user":{}}},{{"id":"n2","user":{}}}]}})", i, i);
            (void)co_await store.insertDocuments("proj", std::format("notifications_new_{}", i), body);
        }
        for (int i = 0; i < 300; i += 7) {
            EXPECT_EQ(countDocs(co_await queryAll(store, "proj", std::format("notifications_new_{}", i),
                                                 std::format(R"({{"user":{}}})", i))),
                      2u);
        }
        EXPECT_EQ(store.activePartitionLocks(), 0u);
        EXPECT_EQ(store.trackedCollections(), 0u) << "small collections are never tracked for indexing";
    });
}
