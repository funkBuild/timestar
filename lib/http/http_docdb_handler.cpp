#include "http_docdb_handler.hpp"

#include "docstore_http.hpp"
#include "http_auth.hpp"
#include "logger.hpp"
#include "request_body.hpp"
#include "timestar_config.hpp"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <seastar/core/coroutine.hh>
#include <seastar/core/timer.hh>
#include <seastar/coroutine/maybe_yield.hh>

namespace timestar::http {

using timestar::docstore::DocStore;
using timestar::docstore::FeedSubscriber;
using timestar::docstore::Json;
using timestar::docstore::JsonObject;
using timestar::docstore::Matcher;
using timestar::docstore::QueryExplain;
using timestar::docstore::QueryOptions;
using timestar::docstore::QueryPage;
using timestar::docstore::Status;
using timestar::docstore::Updater;
using status_type = seastar::http::reply::status_type;

namespace {

class DocDbRouteHandler : public seastar::httpd::handler_base {
public:
    DocDbRouteHandler(HttpDocDbHandler* parent, seastar::httpd::operation_type method)
        : parent_(parent), method_(method) {}

    seastar::future<std::unique_ptr<seastar::http::reply>> handle(const seastar::sstring& /*path*/,
                                                                  std::unique_ptr<seastar::http::request> req,
                                                                  std::unique_ptr<seastar::http::reply> rep) override {
        auto segments = splitRoutePath(req->param.exists("path") ? std::string_view(req->param.at("path")) : "");
        if (!segments) {
            if (method_ == seastar::httpd::operation_type::POST) {
                seastar::sstring discard;
                (void)co_await readRequestBody(*req, timestar::config().docstore.max_body_bytes, discard);
            }
            replyJson(*rep, status_type::bad_request, jsonError("The request path is not validly percent-encoded"));
            co_return rep;
        }
        co_return co_await parent_->handle(method_, std::move(*segments), std::move(req), std::move(rep));
    }

private:
    HttpDocDbHandler* parent_;
    seastar::httpd::operation_type method_;
};

void appendU64(std::string& out, uint64_t v) {
    char buf[32];
    auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), v);
    out.append(buf, static_cast<size_t>(ptr - buf));
}

void appendExplain(std::string& out, const QueryExplain& e) {
    out.append(R"(,"explain":{"route":)");
    timestar::docstore::appendJsonString(out, e.route);
    if (!e.indexPath.empty()) {
        out.append(R"(,"index":)");
        timestar::docstore::appendJsonString(out, e.indexPath);
    }
    out.append(R"(,"examined":)");
    appendU64(out, e.examined);
    out.append(R"(,"examinedBytes":)");
    appendU64(out, e.examinedBytes);
    out.append(R"(,"returned":)");
    appendU64(out, e.returned);
    out.push_back('}');
}

void mergeExplain(QueryExplain& total, const QueryExplain& page) {
    total.route = page.route;
    total.indexPath = page.indexPath;
    total.examined += page.examined;
    total.examinedBytes += page.examinedBytes;
    total.returned += page.returned;
}

// {"query":{…}} -> compiled matcher. Returns an error message on failure.
std::optional<std::string> compileQuery(const JsonObject& body, std::optional<Matcher>& out) {
    auto it = body.find(std::string_view("query"));
    if (it == body.end() || it->second.holds<Json::null_t>()) {
        return "query is required";
    }
    auto compiled = Matcher::compile(it->second);
    if (!compiled) {
        return compiled.error();
    }
    out.emplace(std::move(*compiled));
    return std::nullopt;
}

std::string writeResultBody(const timestar::docstore::DocWriteResult& result) {
    std::string out;
    out.reserve(result.documents.size() + 96);
    out.append(R"({"status":"success","documents":[)");
    out.append(result.documents);
    out.append(R"(],"count":)");
    appendU64(out, result.count);
    out.append(R"(,"written":)");
    appendU64(out, result.written);
    out.push_back('}');
    return out;
}

}  // namespace

void HttpDocDbHandler::registerRoutes(seastar::httpd::routes& r, std::string_view authToken) {
    using op = seastar::httpd::operation_type;
    for (auto method : {op::GET, op::POST}) {
        std::unique_ptr<seastar::httpd::handler_base> handler = std::make_unique<DocDbRouteHandler>(this, method);
        if (!authToken.empty()) {
            handler = std::make_unique<AuthHandlerWrapper>(std::move(handler), std::string(authToken));
        }
        // seastar::httpd::routes takes ownership of the raw pointer.
        r.add(method, seastar::httpd::url("/docdb").remainder("path"), handler.release());
    }
    timestar::http_log.info("Registered document endpoints at /docdb (insert/query/update/delete/subscribe/indexes){}",
                            authToken.empty() ? "" : " (auth required)");
}

seastar::future<std::unique_ptr<seastar::http::reply>> HttpDocDbHandler::handle(
    seastar::httpd::operation_type method, std::vector<std::string> segments,
    std::unique_ptr<seastar::http::request> req, std::unique_ptr<seastar::http::reply> rep) {
    using op = seastar::httpd::operation_type;

    // Read a POST's body BEFORE any validation: a reply sent with the body
    // unread makes Seastar close the connection under a keep-alive client
    // (see HttpKvHandler::handle).
    seastar::sstring body;
    if (method == op::POST) {
        const auto bodyStatus = co_await readRequestBody(*req, timestar::config().docstore.max_body_bytes, body);
        if (bodyStatus == BodyStatus::TooLarge) {
            replyForStatus(*rep, Status::TooLarge, "The request body exceeds docstore.max_body_bytes");
            co_return rep;
        }
        if (bodyStatus == BodyStatus::Incomplete) {
            replyForStatus(*rep, Status::BadRequest, "The request body was incomplete");
            co_return rep;
        }
    }

    if (segments.size() == 1 && method == op::GET) {
        if (!timestar::docstore::validName(segments[0])) {
            replyForStatus(*rep, Status::BadRequest, "ns is 1 to 512 bytes without NUL");
            co_return rep;
        }
        co_return co_await handleCollections(std::move(segments[0]), std::move(rep));
    }
    if (segments.size() != 3) {
        replyJson(*rep, status_type::not_found,
                  jsonError("Expected /docdb/{ns} or "
                            "/docdb/{ns}/{collection}/{insert|query|update|delete|subscribe|indexes}",
                            "NOT_FOUND"));
        co_return rep;
    }
    std::string& ns = segments[0];
    std::string& collection = segments[1];
    const std::string& action = segments[2];
    if (!timestar::docstore::validName(ns) || !timestar::docstore::validName(collection)) {
        replyForStatus(*rep, Status::BadRequest, "ns and collection are 1 to 512 bytes without NUL");
        co_return rep;
    }

    if (method == op::GET) {
        if (action == "indexes") {
            co_return co_await handleIndexes(std::move(ns), std::move(collection), std::move(rep));
        }
        if (action == "subscribe") {
            co_return co_await handleSubscribe(std::move(ns), std::move(collection), std::move(rep));
        }
        replyJson(*rep, status_type::not_found, jsonError("Unknown document endpoint", "NOT_FOUND"));
        co_return rep;
    }

    const bool known = action == "insert" || action == "query" || action == "update" || action == "delete";
    if (!known) {
        replyJson(*rep, status_type::not_found, jsonError("Unknown document endpoint", "NOT_FOUND"));
        co_return rep;
    }
    if (action == "insert") {
        co_return co_await handleInsert(std::move(ns), std::move(collection), std::move(body), std::move(rep));
    }
    if (action == "query") {
        co_return co_await handleQuery(std::move(ns), std::move(collection), std::move(body), std::move(rep));
    }
    if (action == "update") {
        co_return co_await handleUpdate(std::move(ns), std::move(collection), std::move(body), std::move(rep));
    }
    co_return co_await handleDelete(std::move(ns), std::move(collection), std::move(body), std::move(rep));
}

seastar::future<HttpDocDbHandler::Reply> HttpDocDbHandler::handleInsert(std::string ns, std::string collection,
                                                                        seastar::sstring body, Reply rep) {
    // The documents are parsed on the owning shard, straight from these bytes.
    const std::string_view bodyView(body.data(), body.size());
    const unsigned owner = timestar::docstore::ownerShard(ns, collection);
    auto result = co_await store_->invoke_on(
        owner, [&ns, &collection, bodyView](DocStore& s) { return s.insertDocuments(ns, collection, bodyView); });
    if (result.status != Status::Ok) {
        replyForStatus(*rep, result.status, result.error);
        co_return rep;
    }
    replyJson(*rep, status_type::ok, writeResultBody(result));
    co_return rep;
}

seastar::future<HttpDocDbHandler::Reply> HttpDocDbHandler::handleQuery(std::string ns, std::string collection,
                                                                       seastar::sstring body, Reply rep) {
    Json root;
    if (auto err = timestar::docstore::parseJson(std::string_view(body.data(), body.size()), root)) {
        replyForStatus(*rep, Status::BadRequest, "Invalid JSON: " + *err);
        co_return rep;
    }
    const auto* obj = root.get_if<JsonObject>();
    if (!obj) {
        replyForStatus(*rep, Status::BadRequest, "The request body must be an object");
        co_return rep;
    }
    std::optional<Matcher> matcher;
    if (auto err = compileQuery(*obj, matcher)) {
        replyForStatus(*rep, Status::BadRequest, *err);
        co_return rep;
    }
    uint64_t limit = 0;
    if (auto it = obj->find(std::string_view("limit")); it != obj->end() && !it->second.holds<Json::null_t>()) {
        const auto* n = it->second.get_if<double>();
        if (!n || !(*n >= 1) || *n > 1e12 || std::floor(*n) != *n) {
            replyForStatus(*rep, Status::BadRequest, "limit must be a positive integer");
            co_return rep;
        }
        limit = static_cast<uint64_t>(*n);
    }
    std::optional<std::string> after;
    if (auto it = obj->find(std::string_view("after")); it != obj->end() && !it->second.holds<Json::null_t>()) {
        const auto* s = it->second.get_if<std::string>();
        if (!s) {
            replyForStatus(*rep, Status::BadRequest, "after must be a document id (string)");
            co_return rep;
        }
        after = *s;
    }
    bool explain = false;
    if (auto it = obj->find(std::string_view("explain")); it != obj->end()) {
        if (const auto* b = it->second.get_if<bool>()) {
            explain = *b;
        }
    }

    const auto& cfg = timestar::config().docstore;
    const unsigned owner = timestar::docstore::ownerShard(ns, collection);

    // The owner returns one bounded page per call; this shard asks again for
    // the next. No state is held on the owner between pages, and a large
    // result never exists in one piece on either shard.
    auto fetch = [store = store_, owner](const std::string& fns, const std::string& fcoll, const Matcher& m,
                                         QueryOptions opts) {
        return store->invoke_on(owner, [&fns, &fcoll, &m, opts = std::move(opts)](DocStore& s) {
            return s.queryDocuments(fns, fcoll, m, opts);
        });
    };
    QueryOptions opts;
    opts.limit = limit;
    opts.after = after;
    opts.pageBytes = cfg.page_bytes;
    opts.scanBytes = cfg.page_bytes * 4;

    QueryPage first = co_await fetch(ns, collection, *matcher, opts);
    if (first.status != Status::Ok) {
        replyForStatus(*rep, first.status, first.error);
        co_return rep;
    }
    const bool limitReached = limit != 0 && first.count >= limit;
    if (!first.more || limitReached) {
        std::string out;
        out.reserve(first.documents.size() + 160);
        out.append(R"({"status":"success","documents":[)");
        out.append(first.documents);
        out.append(R"(],"count":)");
        appendU64(out, first.count);
        if (first.more && limitReached) {
            out.append(R"(,"next":)");
            timestar::docstore::appendJsonString(out, first.nextAfter);
        }
        if (explain) {
            appendExplain(out, first.explain);
        }
        out.push_back('}');
        replyJson(*rep, status_type::ok, std::move(out));
        co_return rep;
    }

    // More than one page: stream it.
    auto gate = connectionGate_.try_hold();
    if (!gate) {
        replyForStatus(*rep, Status::Unavailable, "The server is shutting down");
        co_return rep;
    }
    rep->set_status(status_type::ok);
    rep->write_body("json",
                    [fetch, ns = std::move(ns), collection = std::move(collection), matcher = std::move(*matcher), opts,
                     first = std::move(first), limit, explain,
                     gate = std::move(*gate)](seastar::output_stream<char>&& os) mutable -> seastar::future<> {
                        auto out = std::move(os);
                        std::exception_ptr failure;
                        try {
                            QueryExplain total;
                            uint64_t count = 0;
                            bool wroteAny = false;
                            std::string next;
                            bool truncated = false;
                            co_await out.write(R"({"status":"success","documents":[)");
                            QueryPage page = std::move(first);
                            while (true) {
                                if (page.count > 0) {
                                    if (wroteAny) {
                                        co_await out.write(",");
                                    }
                                    co_await out.write(page.documents.data(), page.documents.size());
                                    wroteAny = true;
                                }
                                count += page.count;
                                mergeExplain(total, page.explain);
                                if (!page.more) {
                                    break;
                                }
                                if (limit != 0 && count >= limit) {
                                    truncated = true;
                                    next = page.nextAfter;
                                    break;
                                }
                                opts.after = page.nextAfter;
                                if (limit != 0) {
                                    opts.limit = limit - count;
                                }
                                page = co_await fetch(ns, collection, matcher, opts);
                                if (page.status != Status::Ok) {
                                    // The status line is already on the wire. Ending the
                                    // array and reporting the error in the trailer keeps
                                    // the body valid JSON and the failure visible.
                                    std::string tail = R"(],"status":"error","error":)";
                                    timestar::docstore::appendJsonString(
                                        tail, page.error.empty() ? "query failed" : page.error);
                                    tail.push_back('}');
                                    co_await out.write(tail);
                                    co_await out.close();
                                    co_return;
                                }
                            }
                            std::string tail = R"(],"count":)";
                            tail.append(std::to_string(count));
                            if (truncated) {
                                tail.append(R"(,"next":)");
                                timestar::docstore::appendJsonString(tail, next);
                            }
                            if (explain) {
                                appendExplain(tail, total);
                            }
                            tail.push_back('}');
                            co_await out.write(tail);
                        } catch (...) {
                            failure = std::current_exception();
                        }
                        co_await out.close();
                        if (failure) {
                            std::rethrow_exception(failure);
                        }
                    });
    rep->_headers["Content-Type"] = "application/json";
    co_return rep;
}

seastar::future<HttpDocDbHandler::Reply> HttpDocDbHandler::handleUpdate(std::string ns, std::string collection,
                                                                        seastar::sstring body, Reply rep) {
    Json root;
    if (auto err = timestar::docstore::parseJson(std::string_view(body.data(), body.size()), root)) {
        replyForStatus(*rep, Status::BadRequest, "Invalid JSON: " + *err);
        co_return rep;
    }
    const auto* obj = root.get_if<JsonObject>();
    if (!obj) {
        replyForStatus(*rep, Status::BadRequest, "The request body must be an object");
        co_return rep;
    }
    std::optional<Matcher> matcher;
    if (auto err = compileQuery(*obj, matcher)) {
        replyForStatus(*rep, Status::BadRequest, *err);
        co_return rep;
    }
    auto it = obj->find(std::string_view("update"));
    if (it == obj->end() || it->second.holds<Json::null_t>()) {
        replyForStatus(*rep, Status::BadRequest, "update is required");
        co_return rep;
    }
    auto updater = Updater::compile(it->second);
    if (!updater) {
        replyForStatus(*rep, Status::BadRequest, updater.error());
        co_return rep;
    }
    const unsigned owner = timestar::docstore::ownerShard(ns, collection);
    auto result = co_await store_->invoke_on(owner, [&ns, &collection, &matcher, &updater](DocStore& s) {
        return s.updateDocuments(ns, collection, *matcher, *updater);
    });
    if (result.status != Status::Ok) {
        replyForStatus(*rep, result.status, result.error);
        co_return rep;
    }
    replyJson(*rep, status_type::ok, writeResultBody(result));
    co_return rep;
}

seastar::future<HttpDocDbHandler::Reply> HttpDocDbHandler::handleDelete(std::string ns, std::string collection,
                                                                        seastar::sstring body, Reply rep) {
    Json root;
    if (auto err = timestar::docstore::parseJson(std::string_view(body.data(), body.size()), root)) {
        replyForStatus(*rep, Status::BadRequest, "Invalid JSON: " + *err);
        co_return rep;
    }
    const auto* obj = root.get_if<JsonObject>();
    if (!obj) {
        replyForStatus(*rep, Status::BadRequest, "The request body must be an object");
        co_return rep;
    }
    std::optional<Matcher> matcher;
    if (auto err = compileQuery(*obj, matcher)) {
        replyForStatus(*rep, Status::BadRequest, *err);
        co_return rep;
    }
    const unsigned owner = timestar::docstore::ownerShard(ns, collection);
    auto result = co_await store_->invoke_on(
        owner, [&ns, &collection, &matcher](DocStore& s) { return s.deleteDocuments(ns, collection, *matcher); });
    if (result.status != Status::Ok) {
        replyForStatus(*rep, result.status, result.error);
        co_return rep;
    }
    replyJson(*rep, status_type::ok, writeResultBody(result));
    co_return rep;
}

seastar::future<HttpDocDbHandler::Reply> HttpDocDbHandler::handleCollections(std::string ns, Reply rep) {
    // A namespace's collections are spread over every shard by name.
    auto all = co_await store_->map_reduce0(
        [&ns](DocStore& s) { return s.listCollections(ns); }, timestar::docstore::CollectionList{},
        [](timestar::docstore::CollectionList a, timestar::docstore::CollectionList b) {
            if (b.status != Status::Ok) {
                a.status = b.status;
            }
            a.names.insert(a.names.end(), b.names.begin(), b.names.end());
            return a;
        });
    if (all.status != Status::Ok) {
        // Part of a list would read as the whole of it.
        replyForStatus(*rep, all.status, "The document store is not open");
        co_return rep;
    }
    std::sort(all.names.begin(), all.names.end());
    std::string out = R"({"status":"success","collections":[)";
    bool first = true;
    for (const auto& name : all.names) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        timestar::docstore::appendJsonString(out, name);
        co_await seastar::coroutine::maybe_yield();
    }
    out.append(R"(],"count":)");
    appendU64(out, all.names.size());
    out.push_back('}');
    replyJson(*rep, status_type::ok, std::move(out));
    co_return rep;
}

seastar::future<HttpDocDbHandler::Reply> HttpDocDbHandler::handleIndexes(std::string ns, std::string collection,
                                                                         Reply rep) {
    const unsigned owner = timestar::docstore::ownerShard(ns, collection);
    auto report =
        co_await store_->invoke_on(owner, [&ns, &collection](DocStore& s) { return s.indexReport(ns, collection); });
    std::string out;
    out.append(R"({"status":"success","mode":)");
    timestar::docstore::appendJsonString(out, timestar::config().docstore.index_mode);
    out.append(R"(,"tracked":)");
    out.append(report.tracked ? "true" : "false");
    out.append(R"(,"approxDocuments":)");
    out.append(std::to_string(report.approxDocs));
    out.append(R"(,"approxBytes":)");
    out.append(std::to_string(report.approxBytes));
    out.append(R"(,"indexes":[)");
    bool first = true;
    for (const auto& i : report.indexes) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out.append(R"({"path":)");
        timestar::docstore::appendJsonString(out, i.path);
        out.append(R"(,"state":)");
        timestar::docstore::appendJsonString(out, i.state);
        out.append(R"(,"automatic":)");
        out.append(i.automatic ? "true" : "false");
        out.append(R"(,"createdAt":)");
        out.append(std::to_string(i.createdMs));
        out.append(R"(,"lastUsedAt":)");
        out.append(std::to_string(i.lastUsedMs));
        out.append(R"(,"entries":)");
        out.append(std::to_string(i.entries));
        out.append(R"(,"uses":)");
        out.append(std::to_string(i.uses));
        out.push_back('}');
    }
    out.append(R"(],"usage":[)");
    first = true;
    for (const auto& u : report.usage) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out.append(R"({"path":)");
        timestar::docstore::appendJsonString(out, u.path);
        out.append(R"(,"examined":)");
        timestar::docstore::appendJsNumber(out, std::round(u.examined));
        out.append(R"(,"matched":)");
        timestar::docstore::appendJsNumber(out, std::round(u.matched));
        out.append(R"(,"scans":)");
        timestar::docstore::appendJsNumber(out, std::round(u.scans * 100) / 100);
        out.append(R"(,"recommended":)");
        out.append(u.recommended ? "true" : "false");
        out.push_back('}');
    }
    out.append("]}");
    replyJson(*rep, status_type::ok, std::move(out));
    co_return rep;
}

std::string HttpDocDbHandler::formatSseEvent(std::string_view eventJson) {
    std::string out;
    out.reserve(eventJson.size() + 32);
    out.append(eventJson == FeedSubscriber::kResync ? "event: resync\ndata: " : "event: change\ndata: ");
    out.append(eventJson);
    out.append("\n\n");
    return out;
}

seastar::future<HttpDocDbHandler::Reply> HttpDocDbHandler::handleSubscribe(std::string ns, std::string collection,
                                                                           Reply rep) {
    if (stopping_ || connectionGate_.is_closed()) {
        replyForStatus(*rep, Status::Unavailable, "The server is shutting down");
        co_return rep;
    }
    auto gateOpt = connectionGate_.try_hold();
    if (!gateOpt) {
        replyForStatus(*rep, Status::Unavailable, "The server is shutting down");
        co_return rep;
    }
    const auto& cfg = timestar::config();
    DocStore& local = store_->local();
    auto subscriber = seastar::make_lw_shared<FeedSubscriber>(cfg.docstore.feed_queue_size);
    const uint64_t subscriberId = local.registerSubscriber(subscriber);
    const unsigned thisShard = seastar::this_shard_id();
    const unsigned owner = timestar::docstore::ownerShard(ns, collection);

    Status status = Status::Unavailable;
    bool ownerOpen = true;
    std::exception_ptr failure;
    try {
        auto [st, isOwnerOpen] =
            co_await store_->invoke_on(owner, [&ns, &collection, thisShard, subscriberId](DocStore& s) {
                if (!s.isOpen()) {
                    return std::pair<Status, bool>{Status::Unavailable, false};
                }
                return std::pair<Status, bool>{s.subscribe(ns, collection, thisShard, subscriberId), true};
            });
        status = st;
        ownerOpen = isOwnerOpen;
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure || status != Status::Ok) {
        local.unregisterSubscriber(subscriberId);
        if (failure) {
            std::rethrow_exception(failure);
        }
        const std::string_view errMsg =
            status == Status::Unavailable
                ? ((stopping_ || !local.isOpen() || !ownerOpen) ? "The server is shutting down"
                                                                : "Too many change-feed subscribers on this shard")
                : "";
        replyForStatus(*rep, status, errMsg);
        co_return rep;
    }

    // Shutdown may have started while awaiting the cross-shard subscribe RPC.
    if (stopping_ || subscriber->closed()) {
        subscriber->close();
        try {
            co_await store_->invoke_on(owner, [&ns, &collection, thisShard, subscriberId](DocStore& s) {
                s.unsubscribe(ns, collection, thisShard, subscriberId);
            });
        } catch (...) {
            timestar::http_log.warn("[DOCDB] Could not unregister change-feed subscriber {} during shutdown",
                                    subscriberId);
        }
        local.unregisterSubscriber(subscriberId);
        replyForStatus(*rep, Status::Unavailable, "The server is shutting down");
        co_return rep;
    }

    // Ensures the subscriber is unregistered on both shards even if Seastar
    // destroys the body writer without invoking it (e.g. client disconnects
    // while writing headers). Non-copyable / non-movable so a temporary cannot
    // be destroyed on the stack and close the live subscriber before write_body
    // even starts. Holds the connection gate until cleanup (including any
    // detached cross-shard unsubscribe) finishes.
    struct SubState {
        seastar::sharded<DocStore>* store;
        std::string ns;
        std::string collection;
        seastar::lw_shared_ptr<FeedSubscriber> subscriber;
        uint64_t subscriberId;
        unsigned thisShard;
        unsigned owner;
        seastar::gate::holder gate;
        bool cleanedUp = false;

        SubState(seastar::sharded<DocStore>* storeIn, std::string nsIn, std::string collectionIn,
                 seastar::lw_shared_ptr<FeedSubscriber> subscriberIn, uint64_t subscriberIdIn, unsigned thisShardIn,
                 unsigned ownerIn, seastar::gate::holder gateIn)
            : store(storeIn),
              ns(std::move(nsIn)),
              collection(std::move(collectionIn)),
              subscriber(std::move(subscriberIn)),
              subscriberId(subscriberIdIn),
              thisShard(thisShardIn),
              owner(ownerIn),
              gate(std::move(gateIn)) {}
        SubState(const SubState&) = delete;
        SubState& operator=(const SubState&) = delete;
        SubState(SubState&&) = delete;
        SubState& operator=(SubState&&) = delete;

        ~SubState() {
            if (cleanedUp) {
                return;
            }
            cleanedUp = true;
            subscriber->close();
            store->local().unregisterSubscriber(subscriberId);
            if (store->local().isOpen()) {
                try {
                    (void)store
                        ->invoke_on(owner, [ns = std::move(ns), collection = std::move(collection),
                                            thisShard = thisShard, subscriberId = subscriberId](
                                               DocStore& s) { s.unsubscribe(ns, collection, thisShard, subscriberId); })
                        .handle_exception([](std::exception_ptr) {})
                        .finally([g = std::move(gate)] {});
                } catch (...) {
                    // Best-effort in destructor; gate is released on exit.
                }
            }
        }
    };
    auto sub = seastar::make_lw_shared<SubState>(store_, std::move(ns), std::move(collection), std::move(subscriber),
                                                 subscriberId, thisShard, owner, std::move(*gateOpt));

    const unsigned heartbeatSec = std::max<uint32_t>(1, cfg.streaming.heartbeat_interval_seconds);
    rep->set_status(status_type::ok);
    rep->write_body(
        "text/event-stream",
        [sub = std::move(sub), heartbeatSec](seastar::output_stream<char>&& os) mutable -> seastar::future<> {
            auto out = std::move(os);
            // Only ever flushed, strictly after awaiting a write on `out`.
            seastar::output_stream<char>* connOut = sseConnectionStream(out);
            std::exception_ptr writeError;
            try {
                co_await out.write("retry: 5000\n\n");
                co_await sseFlushToSocket(out, connOut);

                bool heartbeatDue = false;
                seastar::timer<seastar::lowres_clock> heartbeat;
                heartbeat.set_callback([&heartbeatDue, subscriber = sub->subscriber] {
                    heartbeatDue = true;
                    subscriber->wake();
                });
                heartbeat.arm_periodic(std::chrono::seconds(heartbeatSec));

                while (!sub->subscriber->closed()) {
                    if (!sub->subscriber->empty()) {
                        // Drain all currently queued events before flushing
                        // to the socket once for the batch.
                        while (!sub->subscriber->empty() && !sub->subscriber->closed()) {
                            std::string frame = HttpDocDbHandler::formatSseEvent(sub->subscriber->pop());
                            co_await out.write(frame.data(), frame.size());
                        }
                        if (sub->subscriber->closed()) {
                            break;
                        }
                        co_await sseFlushToSocket(out, connOut);
                    }
                    if (heartbeatDue && !sub->subscriber->closed()) {
                        // Besides keeping intermediaries alive, this write is
                        // how a dead client is noticed on a quiet collection.
                        heartbeatDue = false;
                        co_await out.write(":heartbeat\n\n");
                        co_await sseFlushToSocket(out, connOut, /*probeConnection=*/true);
                        continue;
                    }
                    if (sub->subscriber->empty() && !sub->subscriber->closed()) {
                        co_await sub->subscriber->cv().wait();
                    }
                }
            } catch (...) {
                // The client went away (a write or flush failed); clean up
                // below and rethrow so Seastar closes the broken connection.
                writeError = std::current_exception();
            }
            sub->cleanedUp = true;
            sub->subscriber->close();
            try {
                co_await sub->store->invoke_on(sub->owner,
                                               [ns = sub->ns, collection = sub->collection, thisShard = sub->thisShard,
                                                subscriberId = sub->subscriberId](DocStore& s) {
                                                   s.unsubscribe(ns, collection, thisShard, subscriberId);
                                               });
            } catch (...) {
                timestar::http_log.warn("[DOCDB] Could not unregister change-feed subscriber {}", sub->subscriberId);
            }
            sub->store->local().unregisterSubscriber(sub->subscriberId);
            try {
                co_await out.close();
            } catch (...) {}
            if (writeError) {
                std::rethrow_exception(writeError);
            }
        });
    rep->_headers["Cache-Control"] = "no-cache";
    co_return rep;
}

}  // namespace timestar::http
