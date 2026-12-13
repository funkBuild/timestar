// The document store's HTTP surface: /kv (keyed tables) and /docdb (document
// collections), driven through the handlers with a real sharded store.

#include "../../../lib/http/docstore_http.hpp"
#include "../../../lib/http/http_docdb_handler.hpp"
#include "../../../lib/http/http_kv_handler.hpp"
#include "../../../lib/http/request_body.hpp"
#include "../docstore/docstore_seastar_util.hpp"
#include "shard_count.hpp"

#include <seastar/core/sharded.hh>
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
        auto rep = co_await kv->handle(method, std::move(path), std::move(req), std::make_unique<seastar::http::reply>());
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
        EXPECT_EQ((co_await h.kvCall(op::PUT, item, R"({"version":4,"reported":{"t":2}})", with(R"({"version":4})")))
                      .status,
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
        (void)co_await h.kvCall(op::PUT, P("prod", "Blobs", "device-1", "items", "raw"), std::string("\x00\xff\x10", 3));
        (void)co_await h.kvCall(op::PUT, P("prod", "DeviceShadow", "device-2", "items", "default"), "{}", kJson);

        auto list = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"));
        EXPECT_EQ(list.status, 200);
        EXPECT_EQ(list.body,
                  R"({"status":"success","items":[{"sortKey":"alarms","rev":1,"value":{"name":"alarms"}},)"
                  R"({"sortKey":"config","rev":1,"value":{"name":"config"}},)"
                  R"({"sortKey":"default","rev":1,"value":{"name":"default"}}],"count":3})");

        // Bytes are listed as base64.
        auto blobs = co_await h.kvCall(op::GET, P("prod", "Blobs", "device-1", "items"));
        EXPECT_EQ(blobs.body, R"({"status":"success","items":[{"sortKey":"raw","rev":1,"valueBase64":"AP8Q"}],"count":1})");

        // Paging and prefix.
        auto page1 = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"), "", pairs(), pairs("limit", "2"));
        EXPECT_NE(page1.body.find(R"("count":2,"next":"config")"), std::string::npos) << page1.body;
        auto page2 = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"), "", {},
                                       pairs("limit", "2", "after", "config"));
        EXPECT_NE(page2.body.find(R"("count":1})"), std::string::npos) << page2.body;
        auto pfx = co_await h.kvCall(op::GET, P("prod", "DeviceShadow", "device-1", "items"), "", pairs(), pairs("prefix", "de"));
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
        EXPECT_EQ(inserted.body,
                  R"({"status":"success","documents":[{"id":"v2","controller":{"type":"mqtt"}},)"
                  R"({"id":"v1","controller":{"type":"lorawan"}}],"count":2,"written":2})");

        auto one = co_await h.docCall(op::POST, path("insert"), R"({"document":{"name":"no id"}})");
        EXPECT_EQ(one.status, 200);
        EXPECT_NE(one.body.find(R"("count":1,"written":1)"), std::string::npos);

        auto all = co_await h.docCall(op::POST, path("query"), R"({"query":{}})");
        EXPECT_EQ(all.status, 200);
        EXPECT_NE(all.body.find(R"("count":3)"), std::string::npos);

        auto lorawan = co_await h.docCall(op::POST, path("query"),
                                          R"({"query":{"controller.type":"lorawan"},"explain":true})");
        EXPECT_TRUE(lorawan.body.starts_with(
            R"({"status":"success","documents":[{"id":"v1","controller":{"type":"lorawan"}}],"count":1,)"
            R"("explain":{"route":"scan","examined":3,"examinedBytes":)"))
            << lorawan.body;
        EXPECT_TRUE(lorawan.body.ends_with(R"(,"returned":1}})")) << lorawan.body;

        auto limited = co_await h.docCall(op::POST, path("query"), R"({"query":{},"limit":2})");
        EXPECT_NE(limited.body.find(R"("count":2,"next":)"), std::string::npos) << limited.body;

        auto updated = co_await h.docCall(op::POST, path("update"),
                                          R"({"query":{"id":"v1"},"update":{"$set":{"open":true}}})");
        EXPECT_EQ(updated.body,
                  R"({"status":"success","documents":[{"id":"v1","controller":{"type":"lorawan"},"open":true}],)"
                  R"("count":1,"written":1})");

        auto deleted = co_await h.docCall(op::POST, path("delete"), R"({"query":{"id":"v2"}})");
        EXPECT_EQ(deleted.body,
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
        EXPECT_EQ((co_await h.docCall(op::POST, path("update"), R"({"query":{}})")).status, 400) << "update is required";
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
            auto q = co_await h.docCall(op::POST, P("proj", "coll-" + std::to_string(i), "query"), R"({"query":{"id":"only"}})");
            EXPECT_EQ(q.body, "{\"status\":\"success\",\"documents\":[{\"id\":\"only\",\"n\":" + std::to_string(i) +
                                  "}],\"count\":1}");
        }
        EXPECT_EQ(owners.size(), std::min<size_t>(timestar::shardCount(), 40));
    });
}
