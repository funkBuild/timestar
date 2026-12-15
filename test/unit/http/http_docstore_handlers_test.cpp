// The document store's HTTP surface: /kv (keyed tables) and /docdb (document
// collections), driven through the handlers with a real sharded store.

#include "../../../lib/http/docstore_http.hpp"
#include "../../../lib/http/http_docdb_handler.hpp"
#include "../../../lib/http/http_kv_handler.hpp"
#include "../../../lib/http/request_body.hpp"
#include "../docstore/docstore_seastar_util.hpp"
#include "shard_count.hpp"

#include <chrono>
#include <seastar/core/seastar.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/timer.hh>
#include <seastar/net/inet_address.hh>
#include <set>

using namespace timestar::docstore;
using namespace timestar::http;
using namespace docstore_test;
using op = seastar::httpd::operation_type;
using status_type = seastar::http::reply::status_type;

namespace {

struct Response {
    int status = 0;
    std::string body;
    std::string etag;
    std::string contentType;
};

struct Harness {
    seastar::sharded<DocStore> stores;
    std::unique_ptr<HttpKvHandler> kv;
    std::unique_ptr<HttpDocDbHandler> docdb;

    seastar::future<> start() {
        co_await stores.start();
        co_await stores.invoke_on_all([](DocStore& s) { return s.start(); });
        kv = std::make_unique<HttpKvHandler>(&stores);
        docdb = std::make_unique<HttpDocDbHandler>(&stores);
    }
    seastar::future<> stop() {
        co_await stores.invoke_on_all([](DocStore& s) { s.closeSubscribers(); });
        co_await docdb->stop();
        co_await stores.invoke_on_all([](DocStore& s) { return s.stop(); });
        co_await stores.stop();
    }

    static Response toResponse(std::unique_ptr<seastar::http::reply> rep) {
        Response r;
        r.status = static_cast<int>(rep->_status);
        r.body.assign(rep->_content.data(), rep->_content.size());
        if (auto it = rep->_headers.find("ETag"); it != rep->_headers.end()) {
            r.etag.assign(it->second.data(), it->second.size());
        }
        if (auto it = rep->_headers.find("Content-Type"); it != rep->_headers.end()) {
            r.contentType.assign(it->second.data(), it->second.size());
        }
        return r;
    }

    seastar::future<Response> kvCall(op method, std::vector<std::string> path, std::string body = {},
                                     std::vector<std::pair<std::string, std::string>> headers = {},
                                     std::vector<std::pair<std::string, std::string>> query = {}) {
        auto req = std::make_unique<seastar::http::request>();
        injectedBody(*req) = seastar::sstring(body.data(), body.size());
        for (auto& [k, v] : headers) {
            req->_headers[seastar::sstring(k)] = seastar::sstring(v);
        }
        seastar::http::request::query_parameters_type params;
        for (auto& [k, v] : query) {
            params[seastar::sstring(k)].push_back(seastar::sstring(v));
        }
        req->set_query_params(std::move(params));
        auto rep =
            co_await kv->handle(method, std::move(path), std::move(req), std::make_unique<seastar::http::reply>());
        co_return toResponse(std::move(rep));
    }

    seastar::future<Response> docCall(op method, std::vector<std::string> path, std::string body = {}) {
        auto req = std::make_unique<seastar::http::request>();
        injectedBody(*req) = seastar::sstring(body.data(), body.size());
        auto rep =
            co_await docdb->handle(method, std::move(path), std::move(req), std::make_unique<seastar::http::reply>());
        co_return toResponse(std::move(rep));
    }
};

template <class Body>
seastar::future<> withHarness(Body body) {
    Harness h;
    co_await h.start();
    std::exception_ptr failure;
    try {
        co_await body(h);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await h.stop();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

// Built by plain function calls rather than braced lists at the call site:
// GCC 15 crashes (ICE in gimple_add_tmp_var) on an initializer-list temporary
// passed straight into a co_await expression.
template <class... Parts>
std::vector<std::string> P(Parts&&... parts) {
    std::vector<std::string> out;
    (out.emplace_back(std::forward<Parts>(parts)), ...);
    return out;
}

using Pairs = std::vector<std::pair<std::string, std::string>>;
inline Pairs pairs() {
    return {};
}
template <class... Rest>
Pairs pairs(std::string key, std::string value, Rest&&... rest) {
    Pairs out;
    out.emplace_back(std::move(key), std::move(value));
    for (auto& kv : pairs(std::forward<Rest>(rest)...)) {
        out.push_back(std::move(kv));
    }
    return out;
}

const Pairs kJson = pairs("Content-Type", "application/json");

std::string errorCode(const Response& r) {
    const auto v = parse(r.body);
    const auto* obj = v.get_if<JsonObject>();
    auto it = obj->find(std::string_view("error_code"));
    return it == obj->end() ? "" : *it->second.get_if<std::string>();
}

}  // namespace

class DocStoreHttpTest : public DocStoreFixture {
protected:
    void configure(timestar::TimestarConfig& cfg) override { cfg.docstore.max_item_bytes = 64 * 1024; }
};

TEST(DocStoreHttpPathTest, RoutePathsSplitIntoDecodedSegments) {
    auto a = splitRoutePath("/ns/Table/part/items/sort");
    ASSERT_TRUE(a.has_value());
    EXPECT_EQ(*a, (std::vector<std::string>{"ns", "Table", "part", "items", "sort"}));
    EXPECT_EQ(*splitRoutePath("/ns/T/p/items/"), (std::vector<std::string>{"ns", "T", "p", "items", ""}));
    EXPECT_EQ(*splitRoutePath("/ns/T/p/items"), (std::vector<std::string>{"ns", "T", "p", "items"}));
    // An encoded slash stays inside its segment.
    EXPECT_EQ(*splitRoutePath("/ns/T/p/items/a%2Fb%20c"), (std::vector<std::string>{"ns", "T", "p", "items", "a/b c"}));
    EXPECT_EQ(*splitRoutePath(""), (std::vector<std::string>{""}));
}

TEST(DocStoreHttpPathTest, Base64) {
    EXPECT_EQ(base64Encode(""), "");
    EXPECT_EQ(base64Encode("f"), "Zg==");
    EXPECT_EQ(base64Encode("fo"), "Zm8=");
    EXPECT_EQ(base64Encode("foo"), "Zm9v");
    EXPECT_EQ(base64Encode("foobar"), "Zm9vYmFy");
    EXPECT_EQ(base64Encode(std::string("\x00\xff\x10", 3)), "AP8Q");
}

TEST(DocStoreHttpPathTest, SseEventFraming) {
    EXPECT_EQ(HttpDocDbHandler::formatSseEvent(R"({"seq":1})"), "event: change\ndata: {\"seq\":1}\n\n");
    EXPECT_EQ(HttpDocDbHandler::formatSseEvent(FeedSubscriber::kResync), "event: resync\ndata: {\"resync\":true}\n\n");
}

SEASTAR_TEST_F(DocStoreHttpTest, KvPutGetWithRevisions) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        const std::vector<std::string> item = {"prod", "DeviceShadow", "device-1", "items", "default"};
        auto missing = co_await h.kvCall(op::GET, item);
        EXPECT_EQ(missing.status, 404);
        EXPECT_EQ(errorCode(missing), "NOT_FOUND");

        auto created = co_await h.kvCall(op::PUT, item, R"({ "version" : 1 })", kJson);
        EXPECT_EQ(created.status, 201);
        EXPECT_EQ(created.etag, "\"1\"");
        EXPECT_EQ(created.body, R"({"status":"success","rev":1,"created":true})");

        auto got = co_await h.kvCall(op::GET, item);
        EXPECT_EQ(got.status, 200);
        EXPECT_EQ(got.body, R"({"version":1})") << "stored in canonical form";
        EXPECT_EQ(got.etag, "\"1\"");
        EXPECT_EQ(got.contentType, "application/json");

        auto replaced = co_await h.kvCall(op::PUT, item, R"({"version":2})", kJson);
        EXPECT_EQ(replaced.status, 200);
        EXPECT_EQ(replaced.body, R"({"status":"success","rev":2,"created":false})");

        auto bad = co_await h.kvCall(op::PUT, item, "{nope", kJson);
        EXPECT_EQ(bad.status, 400);
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, KvPreconditions) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        // A table with no sort key: the item is ".../item".
        const std::vector<std::string> item = {"prod", "ShadowSyncState", "device-1", "item"};
        auto headers = [](std::string name, std::string value) {
            return std::vector<std::pair<std::string, std::string>>{{std::move(name), std::move(value)}};
        };
        // Must not exist yet.
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "state-1", headers("If-None-Match", "*"))).status, 201);
        auto exists = co_await h.kvCall(op::PUT, item, "state-x", headers("If-None-Match", "*"));
        EXPECT_EQ(exists.status, 412);
        EXPECT_EQ(errorCode(exists), "CONDITION_FAILED");
        EXPECT_EQ(exists.etag, "\"1\"") << "a failed condition says what the item is at";

        // Compare-and-set on the revision.
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "state-2", headers("If-Match", "\"1\""))).status, 200);
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "state-3", headers("If-Match", "\"1\""))).status, 412);
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "state-3", headers("If-Match", "2"))).status, 200)
            << "the quotes are optional";
        EXPECT_EQ((co_await h.kvCall(op::GET, item)).body, "state-3");
        EXPECT_EQ((co_await h.kvCall(op::GET, item)).contentType, "application/octet-stream");

        // Malformed or conflicting preconditions are client errors, not writes.
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "x", headers("If-Match", "abc"))).status, 400);
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "x", headers("If-None-Match", "\"3\""))).status, 400);
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "x", pairs("If-Match", "3", "If-None-Match", "*"))).status, 400);
        EXPECT_EQ((co_await h.kvCall(op::GET, item)).body, "state-3");

        // Conditional delete.
        EXPECT_EQ((co_await h.kvCall(op::DELETE, item, "", headers("If-Match", "1"))).status, 412);
        auto gone = co_await h.kvCall(op::DELETE, item, "", headers("If-Match", "3"));
        EXPECT_EQ(gone.body, R"({"status":"success","deleted":true})");
        EXPECT_EQ((co_await h.kvCall(op::DELETE, item)).body, R"({"status":"success","deleted":false})");
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, KvDocumentCondition) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        const std::vector<std::string> item = {"prod", "DeviceShadow", "device-1", "items", "default"};
        (void)co_await h.kvCall(op::PUT, item, R"({"version":4,"reported":{"t":1}})", kJson);
        auto with = [](std::string query) {
            return std::vector<std::pair<std::string, std::string>>{{"Content-Type", "application/json"},
                                                                    {"If-Doc-Match", std::move(query)}};
        };
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, R"({"version":5})", with(R"({"version":5})"))).status, 412);
        EXPECT_EQ(
            (co_await h.kvCall(op::PUT, item, R"({"version":4,"reported":{"t":2}})", with(R"({"version":4})"))).status,
            200);
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "{}", with("{not json"))).status, 400);
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, "{}", with(R"({"version":{"$in":[4]}})"))).status, 400);
        EXPECT_EQ((co_await h.kvCall(op::GET, item)).body, R"({"version":4,"reported":{"t":2}})");
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, KvListAndDeleteAll) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        static const char* const kNames[] = {"alarms", "config", "default"};
        for (const char* name : kNames) {
            (void)co_await h.kvCall(op::PUT, P("prod", "DeviceShadow", "device-1", "items", name),
                                    std::string(R"({"name":")") + name + "\"}", kJson);
        }
        (void)co_await h.kvCall(op::PUT, P("prod", "Blobs", "device-1", "items", "raw"),
                                std::string("\x00\xff\x10", 3));
        (void)co_await h.kvCall(op::PUT, P("prod", "DeviceShadow", "device-2", "items", "default"), "{}", kJson);

        auto list = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"));
        EXPECT_EQ(list.status, 200);
        EXPECT_EQ(list.body, R"({"status":"success","items":[{"sortKey":"alarms","rev":1,"value":{"name":"alarms"}},)"
                             R"({"sortKey":"config","rev":1,"value":{"name":"config"}},)"
                             R"({"sortKey":"default","rev":1,"value":{"name":"default"}}],"count":3})");

        // Bytes are listed as base64.
        auto blobs = co_await h.kvCall(op::GET, P("prod", "Blobs", "device-1", "items"));
        EXPECT_EQ(blobs.body,
                  R"({"status":"success","items":[{"sortKey":"raw","rev":1,"valueBase64":"AP8Q"}],"count":1})");

        // Paging and prefix.
        auto page1 = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"), "", pairs(),
                                       pairs("limit", "2"));
        EXPECT_NE(page1.body.find(R"("count":2,"next":"config")"), std::string::npos) << page1.body;
        auto page2 = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"), "", {},
                                       pairs("limit", "2", "after", "config"));
        EXPECT_NE(page2.body.find(R"("count":1})"), std::string::npos) << page2.body;
        auto pfx = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"), "", pairs(),
                                     pairs("prefix", "de"));
        EXPECT_NE(pfx.body.find(R"("count":1})"), std::string::npos) << pfx.body;

        auto removed = co_await h.kvCall(op::DELETE, P("prod", "DeviceShadow", "device-1", "items"));
        EXPECT_EQ(removed.body, R"({"status":"success","deleted":3})");
        EXPECT_EQ((co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-2", "items", "default"))).status, 200);
        EXPECT_EQ((co_await h.kvCall(op::GET, P("prod", "Blobs", "device-1", "items", "raw"))).status, 200);
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, KvRejectsBadRequests) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        EXPECT_EQ((co_await h.kvCall(op::GET, P("prod", "T"))).status, 404);
        EXPECT_EQ((co_await h.kvCall(op::GET, P("prod", "T", "p", "rows", "x"))).status, 404);
        EXPECT_EQ((co_await h.kvCall(op::GET, P("prod", "T", "p", "item", "x"))).status, 404);
        EXPECT_EQ((co_await h.kvCall(op::PUT, P("prod", "T", "p", "items"), "x")).status, 400)
            << "a PUT needs an item path";
        EXPECT_EQ((co_await h.kvCall(op::GET, P("", "T", "p", "items", "x"))).status, 400);
        EXPECT_EQ((co_await h.kvCall(op::GET, P("prod", "T", "p", "items", std::string(2000, 'k')))).status, 400);
        // Larger than docstore.max_item_bytes (64 KB in this fixture).
        auto big = co_await h.kvCall(op::PUT, P("prod", "T", "p", "items", "big"), std::string(70 * 1024, 'x'));
        EXPECT_EQ(big.status, 413);
        EXPECT_EQ(errorCode(big), "TOO_LARGE");
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, DocumentLifecycle) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        const auto path = [](const char* action) { return std::vector<std::string>{"proj", "valves", action}; };

        auto inserted = co_await h.docCall(
            op::POST, path("insert"),
            R"({"documents":[{"id":"v2","controller":{"type":"mqtt"}},{"id":"v1","controller":{"type":"lorawan"}}]})");
        EXPECT_EQ(inserted.status, 200);
        EXPECT_EQ(inserted.body, R"({"status":"success","documents":[{"id":"v2","controller":{"type":"mqtt"}},)"
                                 R"({"id":"v1","controller":{"type":"lorawan"}}],"count":2,"written":2})");

        auto one = co_await h.docCall(op::POST, path("insert"), R"({"document":{"name":"no id"}})");
        EXPECT_EQ(one.status, 200);
        EXPECT_NE(one.body.find(R"("count":1,"written":1)"), std::string::npos);

        auto all = co_await h.docCall(op::POST, path("query"), R"({"query":{}})");
        EXPECT_EQ(all.status, 200);
        EXPECT_NE(all.body.find(R"("count":3)"), std::string::npos);

        auto lorawan =
            co_await h.docCall(op::POST, path("query"), R"({"query":{"controller.type":"lorawan"},"explain":true})");
        EXPECT_TRUE(lorawan.body.starts_with(
            R"({"status":"success","documents":[{"id":"v1","controller":{"type":"lorawan"}}],"count":1,)"
            R"("explain":{"route":"scan","examined":3,"examinedBytes":)"))
            << lorawan.body;
        EXPECT_TRUE(lorawan.body.ends_with(R"(,"returned":1}})")) << lorawan.body;

        auto limited = co_await h.docCall(op::POST, path("query"), R"({"query":{},"limit":2})");
        EXPECT_NE(limited.body.find(R"("count":2,"next":)"), std::string::npos) << limited.body;

        auto updated =
            co_await h.docCall(op::POST, path("update"), R"({"query":{"id":"v1"},"update":{"$set":{"open":true}}})");
        EXPECT_EQ(updated.body,
                  R"({"status":"success","documents":[{"id":"v1","controller":{"type":"lorawan"},"open":true}],)"
                  R"("count":1,"written":1})");

        auto deleted = co_await h.docCall(op::POST, path("delete"), R"({"query":{"id":"v2"}})");
        EXPECT_EQ(
            deleted.body,
            R"({"status":"success","documents":[{"id":"v2","controller":{"type":"mqtt"}}],"count":1,"written":1})");
        EXPECT_NE((co_await h.docCall(op::POST, path("query"), R"({"query":{}})")).body.find(R"("count":2)"),
                  std::string::npos);
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, DocumentErrorsAreVisible) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        const auto path = [](const char* action) { return std::vector<std::string>{"proj", "c", action}; };
        // The query dialect is validated: silence is never the answer to a bad query.
        auto unsupported = co_await h.docCall(op::POST, path("query"), R"({"query":{"status":{"$in":["a","b"]}}})");
        EXPECT_EQ(unsupported.status, 400);
        EXPECT_NE(unsupported.body.find("$in"), std::string::npos);
        EXPECT_EQ(errorCode(unsupported), "INVALID_REQUEST");
        EXPECT_EQ((co_await h.docCall(op::POST, path("query"), R"({})")).status, 400) << "query is required";
        EXPECT_EQ((co_await h.docCall(op::POST, path("query"), R"({"query":null})")).status, 400);
        EXPECT_EQ((co_await h.docCall(op::POST, path("query"), "not json")).status, 400);
        EXPECT_EQ((co_await h.docCall(op::POST, path("query"), R"({"query":{},"limit":0})")).status, 400);
        EXPECT_EQ((co_await h.docCall(op::POST, path("query"), R"({"query":{},"after":5})")).status, 400);
        EXPECT_EQ((co_await h.docCall(op::POST, path("update"), R"({"query":{}})")).status, 400)
            << "update is required";
        EXPECT_EQ((co_await h.docCall(op::POST, path("update"), R"({"query":{},"update":{"$bogus":{"a":1}}})")).status,
                  400);
        EXPECT_EQ((co_await h.docCall(op::POST, path("delete"), R"({})")).status, 400)
            << "no query is not 'everything': that is {}";
        EXPECT_EQ((co_await h.docCall(op::POST, path("insert"), R"({"document":"text"})")).status, 400);
        EXPECT_EQ((co_await h.docCall(op::POST, path("frobnicate"), "{}")).status, 404);
        EXPECT_EQ((co_await h.docCall(op::GET, path("query"))).status, 404);
        EXPECT_EQ((co_await h.docCall(op::POST, P("proj", "c"), "{}")).status, 404);
        EXPECT_EQ((co_await h.docCall(op::POST, P("", "c", "query"), R"({"query":{}})")).status, 400);
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, IndexReportEndpoint) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        auto untracked = co_await h.docCall(op::GET, P("proj", "c", "indexes"));
        EXPECT_EQ(untracked.status, 200);
        EXPECT_EQ(untracked.body,
                  R"({"status":"success","mode":"advise","tracked":false,"approxDocuments":0,"approxBytes":0,)"
                  R"("indexes":[],"usage":[]})");

        const unsigned owner = ownerShard("proj", "c");
        const std::string body = R"({"documents":[{"id":"a","k":1},{"id":"b","k":2}]})";
        (void)co_await h.stores.invoke_on(owner, [&body](DocStore& s) { return s.insertDocuments("proj", "c", body); });
        (void)co_await h.stores.invoke_on(owner, [](DocStore& s) { return s.createIndex("proj", "c", "k"); });
        co_await h.stores.invoke_on(owner, [](DocStore& s) { return s.waitForIndexTasks(); });

        auto report = co_await h.docCall(op::GET, P("proj", "c", "indexes"));
        const auto parsed = parse(report.body);
        const auto& indexes = *field(parsed, "indexes").get_if<JsonArray>();
        CO_ASSERT(indexes.size() == 1u);
        EXPECT_EQ(*field(indexes[0], "path").get_if<std::string>(), "k");
        EXPECT_EQ(*field(indexes[0], "state").get_if<std::string>(), "ready");
        EXPECT_FALSE(*field(indexes[0], "automatic").get_if<bool>());
        EXPECT_EQ(*field(indexes[0], "entries").get_if<double>(), 2);
    });
}

SEASTAR_TEST_F(DocStoreHttpTest, ListsANamespacesCollections) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        const auto none = co_await h.docCall(op::GET, P("p1"));
        EXPECT_EQ(none.status, 200);
        EXPECT_EQ(none.body, R"({"status":"success","collections":[],"count":0})");

        // Enough names to land on every shard, several documents each so that
        // the scan has something to skip, and neighbours on both sides.
        std::set<std::string> expected;
        const std::vector<std::string> namespaces = P("p1", "p0", "p10", "p2");
        for (int i = 0; i < 60; ++i) {
            const std::string name = "c" + std::to_string(i);
            expected.insert(name);
            const std::string docs = R"({"documents":[{"id":"a"},{"id":"b"},{"id":"c"}]})";
            for (const auto& ns : namespaces) {
                const std::string coll = ns == "p1" ? name : "other-" + name;
                EXPECT_EQ((co_await h.docCall(op::POST, P(ns, coll, "insert"), docs)).status, 200);
            }
        }
        const std::vector<std::string> oddNames = P("a/b", "quo\"te", "c1 x");
        for (const auto& odd : oddNames) {
            expected.insert(odd);
            EXPECT_EQ((co_await h.docCall(op::POST, P("p1", odd, "insert"), R"({"document":{"id":"x"}})")).status, 200);
        }
        // A keyed table's partition is not a collection; one that also holds
        // documents is.
        (void)co_await h.kvCall(op::PUT, P("p1", "T", "just-keyed", "items", "k"), "{}", kJson);
        (void)co_await h.kvCall(op::PUT, P("p1", "T", "c5", "items", "k"), "{}", kJson);
        // An emptied collection is gone.
        EXPECT_EQ((co_await h.docCall(op::POST, P("p1", "c7", "delete"), R"({"query":{}})")).status, 200);
        expected.erase("c7");

        const auto check = [&](const Response& r) {
            EXPECT_EQ(r.status, 200);
            const auto v = parse(r.body);
            std::vector<std::string> got;
            for (const auto& n : *field(v, "collections").get_if<JsonArray>()) {
                got.push_back(*n.get_if<std::string>());
            }
            EXPECT_EQ(got, std::vector<std::string>(expected.begin(), expected.end())) << "complete, and in order";
            EXPECT_EQ(*field(v, "count").get_if<double>(), static_cast<double>(expected.size()));
        };
        check(co_await h.docCall(op::GET, P("p1")));
        // The same once everything is in SSTables and compacted.
        co_await h.stores.invoke_on_all([](DocStore& s) { return s.flush(); });
        check(co_await h.docCall(op::GET, P("p1")));
        co_await h.stores.invoke_on_all([](DocStore& s) { return s.compact(); });
        check(co_await h.docCall(op::GET, P("p1")));

        EXPECT_EQ((co_await h.docCall(op::GET, P(""))).status, 400);
        EXPECT_EQ((co_await h.docCall(op::GET, P(std::string(kMaxNameBytes + 1, 'n')))).status, 400);
        EXPECT_EQ((co_await h.docCall(op::POST, P("p1"), "{}")).status, 404);
    });
}

// Requests are routed by (ns, collection) alone: whichever shard a collection
// lands on, the handler reaches it.
SEASTAR_TEST_F(DocStoreHttpTest, CollectionsOnEveryShardAreReachable) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        std::set<unsigned> owners;
        for (int i = 0; i < 40; ++i) {
            const std::string collection = "coll-" + std::to_string(i);
            owners.insert(ownerShard("proj", collection));
            auto ins = co_await h.docCall(op::POST, P("proj", collection, "insert"),
                                          "{\"document\":{\"id\":\"only\",\"n\":" + std::to_string(i) + "}}");
            EXPECT_EQ(ins.status, 200);
        }
        for (int i = 0; i < 40; ++i) {
            auto q = co_await h.docCall(op::POST, P("proj", "coll-" + std::to_string(i), "query"),
                                        R"({"query":{"id":"only"}})");
            EXPECT_EQ(q.body, "{\"status\":\"success\",\"documents\":[{\"id\":\"only\",\"n\":" + std::to_string(i) +
                                  "}],\"count\":1}");
        }
        EXPECT_EQ(owners.size(), std::min<size_t>(timestar::shardCount(), 40));
    });
}

namespace {

seastar::future<std::pair<std::unique_ptr<seastar::httpd::http_server>, seastar::socket_address>> startTestHttpServer(
    HttpDocDbHandler& handler, unsigned fixedShard, const char* name) {
    auto server = std::make_unique<seastar::httpd::http_server>(name);
    handler.registerRoutes(server->_routes);
    seastar::listen_options lo;
    lo.reuse_address = true;
    lo.lba = seastar::server_socket::load_balancing_algorithm::fixed;
    lo.fixed_cpu = fixedShard;
    co_await server->listen(seastar::socket_address(seastar::net::inet_address("127.0.0.1"), 0), lo);
    auto addr = server->listening_addresses().front();
    co_return std::make_pair(std::move(server), addr);
}

// Decode chunked transfer-encoding framing from a raw HTTP/1.1 response body
// (everything after "\r\n\r\n") into plain payload bytes.
std::string decodeChunkedPrefix(std::string_view raw) {
    const size_t headerEnd = raw.find("\r\n\r\n");
    if (headerEnd == std::string_view::npos) {
        return {};
    }
    std::string_view p = raw.substr(headerEnd + 4);
    std::string out;
    while (!p.empty()) {
        const size_t crlf = p.find("\r\n");
        if (crlf == std::string_view::npos) {
            break;
        }
        size_t chunkLen = 0;
        for (size_t i = 0; i < crlf; ++i) {
            char c = p[i];
            if (c == ';') {
                break;
            }
            chunkLen <<= 4;
            if (c >= '0' && c <= '9') {
                chunkLen |= static_cast<size_t>(c - '0');
            } else if (c >= 'a' && c <= 'f') {
                chunkLen |= static_cast<size_t>(10 + c - 'a');
            } else if (c >= 'A' && c <= 'F') {
                chunkLen |= static_cast<size_t>(10 + c - 'A');
            } else {
                return out;
            }
        }
        p.remove_prefix(crlf + 2);
        if (chunkLen == 0) {
            break;
        }
        if (p.size() < chunkLen) {
            out.append(p.data(), p.size());
            break;
        }
        out.append(p.data(), chunkLen);
        p.remove_prefix(chunkLen);
        if (p.size() >= 2 && p[0] == '\r' && p[1] == '\n') {
            p.remove_prefix(2);
        }
    }
    return out;
}

bool decodedContainsCompleteFrame(std::string_view wire, std::string_view needle) {
    const std::string body = decodeChunkedPrefix(wire);
    const size_t pos = body.find(needle);
    if (pos == std::string::npos) {
        return false;
    }
    if (needle.ends_with("\n\n")) {
        return true;
    }
    return body.find("\n\n", pos + needle.size()) != std::string::npos;
}

// Reads from a TCP stream until the decoded chunked body contains a complete
// SSE frame matching `needle`, EOF, or `timeout`. On timeout, shuts down the
// socket's input side so the in-flight `in.read()` settles before returning
// (preventing use-after-free of `in`/`sock` on cleanup).
seastar::future<bool> readUntilDecoded(seastar::connected_socket& sock, seastar::input_stream<char>& in,
                                       std::string& wire, std::string_view needle,
                                       std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    bool timedOut = false;
    seastar::timer<> timer([&sock, &timedOut] {
        timedOut = true;
        sock.shutdown_input();
    });
    timer.arm(timeout);
    while (!decodedContainsCompleteFrame(wire, needle)) {
        seastar::temporary_buffer<char> chunk;
        try {
            chunk = co_await in.read();
        } catch (...) {
            timer.cancel();
            if (timedOut) {
                co_return false;
            }
            throw;
        }
        if (chunk.empty()) {
            timer.cancel();
            co_return !timedOut && decodedContainsCompleteFrame(wire, needle);
        }
        wire.append(chunk.get(), chunk.size());
    }
    timer.cancel();
    co_return true;
}

// Reads until EOF or timeout. Always settles the pending `in.read()` before returning.
seastar::future<bool> readUntilEof(seastar::connected_socket& sock, seastar::input_stream<char>& in, std::string& wire,
                                   std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    bool timedOut = false;
    seastar::timer<> timer([&sock, &timedOut] {
        timedOut = true;
        sock.shutdown_input();
    });
    timer.arm(timeout);
    while (true) {
        seastar::temporary_buffer<char> chunk;
        try {
            chunk = co_await in.read();
        } catch (...) {
            timer.cancel();
            if (timedOut) {
                co_return false;
            }
            throw;
        }
        if (chunk.empty()) {
            timer.cancel();
            co_return !timedOut;
        }
        wire.append(chunk.get(), chunk.size());
    }
}

std::vector<Json> extractSseChangeEvents(std::string_view body) {
    std::vector<Json> events;
    constexpr std::string_view kPrefix = "event: change\ndata: ";
    size_t pos = 0;
    while ((pos = body.find(kPrefix, pos)) != std::string_view::npos) {
        pos += kPrefix.size();
        const size_t end = body.find("\n\n", pos);
        if (end == std::string_view::npos) {
            break;
        }
        events.push_back(parse(body.substr(pos, end - pos)));
        pos = end + 2;
    }
    return events;
}

// Pick a collection name whose owner shard differs from `thisShard` when
// running on multiple shards, so cross-shard subscribe/publish is covered.
std::string pickCollection(std::string_view ns, unsigned thisShard) {
    if (timestar::shardCount() > 1) {
        for (int i = 0; i < 64; ++i) {
            std::string c = "feed-" + std::to_string(i);
            if (ownerShard(ns, c) != thisShard) {
                return c;
            }
        }
    }
    return "feed-0";
}

seastar::future<bool> waitForZeroSubscribers(seastar::sharded<DocStore>& stores, unsigned localShard,
                                             unsigned ownerShardId) {
    for (int i = 0; i < 100; ++i) {
        const size_t localCnt =
            co_await stores.invoke_on(localShard, [](DocStore& s) { return s.localSubscriberCount(); });
        const size_t ownerCnt =
            co_await stores.invoke_on(ownerShardId, [](DocStore& s) { return s.feedSubscriberCount(); });
        if (localCnt == 0 && ownerCnt == 0) {
            co_return true;
        }
        co_await seastar::sleep(std::chrono::milliseconds(20));
    }
    co_return false;
}

}  // namespace

// Full HTTP-level SSE test for GET /docdb/{ns}/{collection}/subscribe:
// verifies the stream stays open after `retry: 5000`, emits `event: resync`,
// delivers live INSERT / UPDATE / DELETE `event: change` frames (including
// cross-shard delivery when smp > 1), and unregisters cleanly on shutdown.
SEASTAR_TEST_F(DocStoreHttpTest, SubscribeStreamsResyncAndLiveChangesOverHttp) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        const unsigned thisShard = seastar::this_shard_id();
        const std::string coll = pickCollection("proj", thisShard);
        const unsigned owner = ownerShard("proj", coll);

        auto [server, addr] = co_await startTestHttpServer(*h.docdb, thisShard, "docdb_sse_test");

        std::exception_ptr failure;
        try {
            auto sock = co_await seastar::connect(addr);
            auto in = sock.input();
            auto out = sock.output();

            std::exception_ptr streamFailure;
            try {
                const std::string req = "GET /docdb/proj/" + coll +
                                        "/subscribe HTTP/1.1\r\n"
                                        "Host: localhost\r\n"
                                        "Accept: text/event-stream\r\n"
                                        "Connection: close\r\n\r\n";
                co_await out.write(req.data(), req.size());
                co_await out.flush();

                std::string wire;
                // Must receive initial retry preamble AND event: resync without closing.
                const bool gotResync =
                    co_await readUntilDecoded(sock, in, wire, "event: resync\ndata: {\"resync\":true}\n\n");
                EXPECT_TRUE(gotResync) << "Did not receive initial resync frame; wire=" << wire;
                const size_t headerEnd = wire.find("\r\n\r\n");
                EXPECT_NE(headerEnd, std::string::npos) << wire;
                const std::string headers = headerEnd == std::string::npos ? "" : wire.substr(0, headerEnd);
                EXPECT_NE(headers.find("HTTP/1.1 200 OK"), std::string::npos) << headers;
                EXPECT_NE(headers.find("Content-Type: text/event-stream"), std::string::npos) << headers;
                EXPECT_NE(headers.find("Cache-Control: no-cache"), std::string::npos) << headers;
                EXPECT_NE(decodeChunkedPrefix(wire).find("retry: 5000\n\n"), std::string::npos) << wire;

                EXPECT_EQ(h.stores.local().localSubscriberCount(), 1u);
                EXPECT_EQ((co_await h.stores.invoke_on(owner, [](DocStore& s) { return s.feedSubscriberCount(); })),
                          1u);

                // 1. Live INSERT event
                auto ins = co_await h.docCall(op::POST, P("proj", coll, "insert"),
                                              R"({"document":{"id":"doc1","status":"open","v":1}})");
                EXPECT_EQ(ins.status, 200);
                EXPECT_TRUE(co_await readUntilDecoded(sock, in, wire, "\"operation\":\"INSERT\"")) << "wire=" << wire;

                // 2. Live UPDATE event
                auto upd = co_await h.docCall(op::POST, P("proj", coll, "update"),
                                              R"({"query":{"id":"doc1"},"update":{"$set":{"status":"closed","v":2}}})");
                EXPECT_EQ(upd.status, 200);
                EXPECT_TRUE(co_await readUntilDecoded(sock, in, wire, "\"operation\":\"UPDATE\"")) << "wire=" << wire;

                // 3. Live DELETE event
                auto del = co_await h.docCall(op::POST, P("proj", coll, "delete"), R"({"query":{"id":"doc1"}})");
                EXPECT_EQ(del.status, 200);
                EXPECT_TRUE(co_await readUntilDecoded(sock, in, wire, "\"operation\":\"DELETE\"")) << "wire=" << wire;

                // Verify decoded SSE body contains resync followed by parsed INSERT/UPDATE/DELETE payloads.
                const std::string body = decodeChunkedPrefix(wire);
                const size_t posResync = body.find("event: resync\ndata: {\"resync\":true}\n\n");
                const size_t posFirstChange = body.find("event: change\ndata: ");
                EXPECT_NE(posResync, std::string::npos) << body;
                EXPECT_NE(posFirstChange, std::string::npos) << body;
                EXPECT_LT(posResync, posFirstChange);

                const auto events = extractSseChangeEvents(body);
                EXPECT_EQ(events.size(), 3u) << body;
                if (events.size() == 3u) {
                    EXPECT_EQ(*field(events[0], "operation").get_if<std::string>(), "INSERT");
                    EXPECT_EQ(*field(events[0], "id").get_if<std::string>(), "doc1");
                    EXPECT_EQ(*field(field(events[0], "document"), "status").get_if<std::string>(), "open");
                    EXPECT_EQ(*field(field(events[0], "document"), "v").get_if<double>(), 1.0);
                    EXPECT_TRUE(field(events[0], "previous").holds<Json::null_t>());

                    EXPECT_EQ(*field(events[1], "operation").get_if<std::string>(), "UPDATE");
                    EXPECT_EQ(*field(events[1], "id").get_if<std::string>(), "doc1");
                    EXPECT_EQ(*field(field(events[1], "document"), "status").get_if<std::string>(), "closed");
                    EXPECT_EQ(*field(field(events[1], "document"), "v").get_if<double>(), 2.0);
                    EXPECT_EQ(*field(field(events[1], "previous"), "status").get_if<std::string>(), "open");
                    EXPECT_EQ(*field(field(events[1], "previous"), "v").get_if<double>(), 1.0);

                    EXPECT_EQ(*field(events[2], "operation").get_if<std::string>(), "DELETE");
                    EXPECT_EQ(*field(events[2], "id").get_if<std::string>(), "doc1");
                    EXPECT_TRUE(field(events[2], "document").holds<Json::null_t>());
                    EXPECT_EQ(*field(field(events[2], "previous"), "status").get_if<std::string>(), "closed");
                    EXPECT_EQ(*field(field(events[2], "previous"), "v").get_if<double>(), 2.0);
                }

                // Graceful shutdown closes the stream cleanly and unregisters both shards.
                h.docdb->beginShutdown();
                co_await h.stores.invoke_on_all([](DocStore& s) { s.closeSubscribers(); });
                EXPECT_TRUE(co_await readUntilEof(sock, in, wire));
                EXPECT_TRUE(co_await waitForZeroSubscribers(h.stores, thisShard, owner));
            } catch (...) {
                streamFailure = std::current_exception();
            }

            try {
                co_await out.close();
            } catch (...) {}
            try {
                co_await in.close();
            } catch (...) {}
            if (streamFailure) {
                std::rethrow_exception(streamFailure);
            }
        } catch (...) {
            failure = std::current_exception();
        }

        h.docdb->beginShutdown();
        co_await h.stores.invoke_on_all([](DocStore& s) { s.closeSubscribers(); });
        co_await server->stop();
        if (failure) {
            std::rethrow_exception(failure);
        }
    });
}

// Verifies both disconnect cleanup paths:
//  1) Reply destroyed before Seastar invokes the body writer (SubState::~SubState)
//  2) Client disconnects mid-stream (write failure inside write_body)
SEASTAR_TEST_F(DocStoreHttpTest, SubscribeCleansUpOnEarlyDisconnectAndUnusedReply) {
    co_await withHarness([](Harness& h) -> seastar::future<> {
        const unsigned thisShard = seastar::this_shard_id();
        const std::string coll = pickCollection("proj", thisShard);
        const unsigned owner = ownerShard("proj", coll);

        // Part 1: Reply destroyed without invoking _body_writer -> ~SubState cleans up.
        {
            auto req = std::make_unique<seastar::http::request>();
            auto rep = co_await h.docdb->handle(op::GET, P("proj", coll, "subscribe"), std::move(req),
                                                std::make_unique<seastar::http::reply>());
            EXPECT_EQ(static_cast<int>(rep->_status), 200);
            EXPECT_EQ(h.stores.local().localSubscriberCount(), 1u);
            EXPECT_EQ((co_await h.stores.invoke_on(owner, [](DocStore& s) { return s.feedSubscriberCount(); })), 1u);
        }
        EXPECT_TRUE(co_await waitForZeroSubscribers(h.stores, thisShard, owner))
            << "Destroying unused subscribe reply must unregister subscriber on both shards";

        // Part 2: Client disconnects mid-stream over real HTTP -> server cleans up.
        auto [server, addr] = co_await startTestHttpServer(*h.docdb, thisShard, "docdb_sse_disc_test");

        std::exception_ptr failure;
        try {
            // Scope sock/in/out so ~connected_socket() closes the underlying fd
            // immediately after the streams are closed.
            {
                auto sock = co_await seastar::connect(addr);
                auto in = sock.input();
                auto out = sock.output();

                std::exception_ptr streamFailure;
                try {
                    const std::string req = "GET /docdb/proj/" + coll +
                                            "/subscribe HTTP/1.1\r\n"
                                            "Host: localhost\r\n\r\n";
                    co_await out.write(req.data(), req.size());
                    co_await out.flush();

                    std::string wire;
                    EXPECT_TRUE(
                        co_await readUntilDecoded(sock, in, wire, "event: resync\ndata: {\"resync\":true}\n\n"));
                } catch (...) {
                    streamFailure = std::current_exception();
                }

                // Abruptly close the client streams; leaving this scope destroys `sock`.
                try {
                    co_await out.close();
                } catch (...) {}
                try {
                    co_await in.close();
                } catch (...) {}
                if (streamFailure) {
                    std::rethrow_exception(streamFailure);
                }
            }

            // Publish events so the server's socket writes observe the broken pipe/RST.
            for (int i = 0; i < 6; ++i) {
                auto ins = co_await h.docCall(op::POST, P("proj", coll, "insert"),
                                              "{\"document\":{\"id\":\"disc-" + std::to_string(i) + "\"}}");
                EXPECT_EQ(ins.status, 200);
                co_await seastar::sleep(std::chrono::milliseconds(30));
                const size_t localCnt = h.stores.local().localSubscriberCount();
                const size_t ownerCnt =
                    co_await h.stores.invoke_on(owner, [](DocStore& s) { return s.feedSubscriberCount(); });
                if (localCnt == 0 && ownerCnt == 0) {
                    break;
                }
            }
            EXPECT_TRUE(co_await waitForZeroSubscribers(h.stores, thisShard, owner))
                << "Client disconnect must unregister subscriber on both shards";
        } catch (...) {
            failure = std::current_exception();
        }

        h.docdb->beginShutdown();
        co_await h.stores.invoke_on_all([](DocStore& s) { s.closeSubscribers(); });
        co_await server->stop();
        if (failure) {
            std::rethrow_exception(failure);
        }
    });
}

// Regression for shutdown UAF in SubState::~SubState(): destroying an unused
// subscribe reply spawns a detached cross-shard unsubscribe that must keep
// connectionGate_ held until it completes, so an immediate Harness::stop()
// waits for the cross-shard RPC before stopping DocStore.
SEASTAR_TEST_F(DocStoreHttpTest, UnusedSubscribeReplyDestroyedRightBeforeStopIsSafe) {
    const unsigned thisShard = seastar::this_shard_id();
    const std::string coll = pickCollection("proj", thisShard);
    const unsigned owner = ownerShard("proj", coll);

    for (int iter = 0; iter < 10; ++iter) {
        Harness h;
        co_await h.start();
        {
            std::vector<std::unique_ptr<seastar::http::reply>> unusedReplies;
            for (int i = 0; i < 4; ++i) {
                auto req = std::make_unique<seastar::http::request>();
                auto rep = co_await h.docdb->handle(op::GET, P("proj", coll, "subscribe"), std::move(req),
                                                    std::make_unique<seastar::http::reply>());
                EXPECT_EQ(static_cast<int>(rep->_status), 200);
                unusedReplies.push_back(std::move(rep));
            }
            EXPECT_EQ(h.stores.local().localSubscriberCount(), 4u);
            EXPECT_EQ((co_await h.stores.invoke_on(owner, [](DocStore& s) { return s.feedSubscriberCount(); })), 4u);
            // Leaving this block destroys all 4 unused replies simultaneously,
            // firing 4 detached cross-shard unsubscribe RPCs right before stop().
        }
        // Immediately stop without waiting: docdb->stop() must drain the gate
        // held by the in-flight cross-shard unsubscribes before stores.stop().
        co_await h.stop();
    }
}
