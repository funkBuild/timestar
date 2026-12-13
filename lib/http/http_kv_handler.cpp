#include "http_kv_handler.hpp"

#include "docstore_http.hpp"
#include "http_auth.hpp"
#include "logger.hpp"
#include "request_body.hpp"
#include "timestar_config.hpp"

#include <charconv>
#include <seastar/core/coroutine.hh>

namespace timestar::http {

using timestar::docstore::Condition;
using timestar::docstore::DocStore;
using timestar::docstore::ItemAddr;
using timestar::docstore::Matcher;
using timestar::docstore::Status;
using timestar::docstore::ValueFormat;
using status_type = seastar::http::reply::status_type;

namespace {

// Routes /kv/... to HttpKvHandler::handle with the decoded path segments.
class KvRouteHandler : public seastar::httpd::handler_base {
public:
    KvRouteHandler(HttpKvHandler* parent, seastar::httpd::operation_type method) : parent_(parent), method_(method) {}

    seastar::future<std::unique_ptr<seastar::http::reply>> handle(const seastar::sstring& /*path*/,
                                                                  std::unique_ptr<seastar::http::request> req,
                                                                  std::unique_ptr<seastar::http::reply> rep) override {
        auto segments = splitRoutePath(req->param.exists("path") ? std::string_view(req->param.at("path")) : "");
        if (!segments) {
            if (method_ == seastar::httpd::operation_type::PUT) {
                seastar::sstring discard;
                (void)co_await readRequestBody(*req, timestar::config().docstore.max_item_bytes, discard);
            }
            replyJson(*rep, status_type::bad_request, jsonError("The request path is not validly percent-encoded"));
            co_return rep;
        }
        co_return co_await parent_->handle(method_, std::move(*segments), std::move(req), std::move(rep));
    }

private:
    HttpKvHandler* parent_;
    seastar::httpd::operation_type method_;
};

// "<digits>" (optionally weak-prefixed) -> revision.
std::optional<uint64_t> parseEtag(std::string_view v) {
    if (v.starts_with("W/")) {
        v.remove_prefix(2);
    }
    if (v.size() >= 2 && v.front() == '"' && v.back() == '"') {
        v = v.substr(1, v.size() - 2);
    }
    uint64_t rev = 0;
    const auto res = std::from_chars(v.data(), v.data() + v.size(), rev);
    if (v.empty() || res.ec != std::errc{} || res.ptr != v.data() + v.size()) {
        return std::nullopt;
    }
    return rev;
}

struct ParsedCondition {
    Condition condition;
    std::optional<Matcher> matcher;  // owns the IfDocMatch query
    std::string error;
};

// Reads the precondition headers. At most one condition per request.
// `out.condition.match` points into `out`, so `out` must stay where it is.
void parseCondition(const seastar::http::request& req, bool allowIfAbsent, ParsedCondition& out) {
    const auto ifNoneMatch = req.get_header("If-None-Match");
    const auto ifMatch = req.get_header("If-Match");
    const auto ifDocMatch = req.get_header("If-Doc-Match");
    const int given = (ifNoneMatch.empty() ? 0 : 1) + (ifMatch.empty() ? 0 : 1) + (ifDocMatch.empty() ? 0 : 1);
    if (given > 1) {
        out.error = "Give at most one of If-None-Match, If-Match and If-Doc-Match";
        return;
    }
    if (!ifNoneMatch.empty()) {
        if (!allowIfAbsent || ifNoneMatch != "*") {
            out.error = "If-None-Match supports only \"*\" (the item must not exist), on PUT";
            return;
        }
        out.condition.kind = Condition::Kind::IfAbsent;
    } else if (!ifMatch.empty()) {
        auto rev = parseEtag(std::string_view(ifMatch.data(), ifMatch.size()));
        if (!rev) {
            out.error = "If-Match takes the revision from an ETag, e.g. \"7\"";
            return;
        }
        out.condition.kind = Condition::Kind::IfRev;
        out.condition.rev = *rev;
    } else if (!ifDocMatch.empty()) {
        timestar::docstore::Json query;
        if (auto err = timestar::docstore::parseJson(std::string_view(ifDocMatch.data(), ifDocMatch.size()), query)) {
            out.error = "If-Doc-Match is not valid JSON: " + *err;
            return;
        }
        auto compiled = Matcher::compile(query);
        if (!compiled) {
            out.error = "If-Doc-Match: " + compiled.error();
            return;
        }
        out.matcher.emplace(std::move(*compiled));
        out.condition.kind = Condition::Kind::IfDocMatch;
        out.condition.match = &*out.matcher;
    }
}

void appendU64(std::string& out, uint64_t v) {
    char buf[32];
    auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), v);
    out.append(buf, static_cast<size_t>(ptr - buf));
}

void setEtag(seastar::http::reply& rep, uint64_t rev) {
    char buf[36];
    buf[0] = '"';
    auto [ptr, ec] = std::to_chars(buf + 1, buf + sizeof(buf) - 1, rev);
    *ptr++ = '"';
    rep._headers["ETag"] = seastar::sstring(buf, static_cast<size_t>(ptr - buf));
}

bool isJsonContentType(std::string_view contentType) {
    // "application/json", optionally with parameters.
    static constexpr std::string_view kJson = "application/json";
    if (contentType.size() < kJson.size()) {
        return false;
    }
    for (size_t i = 0; i < kJson.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(contentType[i])) != kJson[i]) {
            return false;
        }
    }
    return contentType.size() == kJson.size() || contentType[kJson.size()] == ';' || contentType[kJson.size()] == ' ';
}

uint64_t parseLimit(const seastar::sstring& raw, uint64_t fallback, uint64_t maximum) {
    if (raw.empty()) {
        return fallback;
    }
    uint64_t v = 0;
    const auto res = std::from_chars(raw.data(), raw.data() + raw.size(), v);
    if (res.ec != std::errc{} || res.ptr != raw.data() + raw.size() || v == 0) {
        return fallback;
    }
    return std::min(v, maximum);
}

}  // namespace

void HttpKvHandler::registerRoutes(seastar::httpd::routes& r, std::string_view authToken) {
    using op = seastar::httpd::operation_type;
    for (auto method : {op::GET, op::PUT, op::DELETE}) {
        std::unique_ptr<seastar::httpd::handler_base> handler = std::make_unique<KvRouteHandler>(this, method);
        if (!authToken.empty()) {
            handler = std::make_unique<AuthHandlerWrapper>(std::move(handler), std::string(authToken));
        }
        // seastar::httpd::routes takes ownership of the raw pointer.
        r.add(method, seastar::httpd::url("/kv").remainder("path"), handler.release());
    }
    timestar::http_log.info("Registered keyed-table endpoints at /kv (GET/PUT/DELETE){}",
                            authToken.empty() ? "" : " (auth required)");
}

seastar::future<std::unique_ptr<seastar::http::reply>> HttpKvHandler::handle(
    seastar::httpd::operation_type method, std::vector<std::string> segments,
    std::unique_ptr<seastar::http::request> req, std::unique_ptr<seastar::http::reply> rep) {
    using op = seastar::httpd::operation_type;

    // Read a PUT's body BEFORE any validation. A reply sent with the body
    // still unread makes Seastar close the connection, and a keep-alive client
    // that has already queued its next request on that socket sees it fail —
    // an ordinary 400 or 412 would then break an unrelated request.
    seastar::sstring body;
    if (method == op::PUT) {
        const auto bodyStatus = co_await readRequestBody(*req, timestar::config().docstore.max_item_bytes, body);
        if (bodyStatus == BodyStatus::TooLarge) {
            replyForStatus(*rep, Status::TooLarge, "The item exceeds docstore.max_item_bytes");
            co_return rep;
        }
        if (bodyStatus == BodyStatus::Incomplete) {
            replyForStatus(*rep, Status::BadRequest, "The request body was incomplete");
            co_return rep;
        }
    }

    // {ns}/{table}/{partition}/items            the partition's items (list / delete all)
    // {ns}/{table}/{partition}/items/{sortKey}  one item
    // {ns}/{table}/{partition}/item             the item whose sort key is empty
    //
    // The empty sort key needs its own spelling: the router drops a trailing
    // slash, so ".../items/" arrives as ".../items".
    const bool emptyKeyItem = segments.size() == 4 && segments[3] == "item";
    const bool shaped = emptyKeyItem || ((segments.size() == 4 || segments.size() == 5) && segments[3] == "items");
    if (!shaped) {
        replyJson(
            *rep, status_type::not_found,
            jsonError("Expected /kv/{ns}/{table}/{partition}/items, .../items/{sortKey} or .../item", "NOT_FOUND"));
        co_return rep;
    }
    const bool isItem = emptyKeyItem || segments.size() == 5;
    ItemAddr addr{segments[0], segments[2], segments[1],
                  segments.size() == 5 ? std::string_view(segments[4]) : std::string_view{}};
    if (!timestar::docstore::validName(addr.ns) || !timestar::docstore::validName(addr.partition) ||
        !timestar::docstore::validName(addr.table) || !timestar::docstore::validSortKey(addr.sortKey)) {
        replyJson(*rep, status_type::bad_request,
                  jsonError("ns, table and partition are 1 to 512 bytes without NUL; a sort key is at most 1024 bytes",
                            "INVALID_REQUEST"));
        co_return rep;
    }

    // `segments` lives in this coroutine frame for the whole request, so the
    // views in `addr` stay valid across the cross-shard calls below.
    if (isItem) {
        if (method == op::GET) {
            co_return co_await getItem(addr, std::move(rep));
        }
        if (method == op::PUT) {
            co_return co_await putItem(addr, std::move(req), std::move(body), std::move(rep));
        }
        co_return co_await deleteItem(addr, std::move(req), std::move(rep));
    }
    if (method == op::GET) {
        co_return co_await listItems(addr, std::move(req), std::move(rep));
    }
    if (method == op::DELETE) {
        co_return co_await deleteAll(addr, std::move(rep));
    }
    replyJson(*rep, status_type::bad_request,
              jsonError("PUT needs an item path: .../items/{sortKey}, or .../item for the empty sort key",
                        "INVALID_REQUEST"));
    co_return rep;
}

seastar::future<HttpKvHandler::Reply> HttpKvHandler::getItem(ItemAddr addr, Reply rep) {
    const unsigned owner = timestar::docstore::ownerShard(addr.ns, addr.partition);
    auto item = co_await store_->invoke_on(owner, [addr](DocStore& s) { return s.get(addr); });
    if (!item) {
        replyForStatus(*rep, Status::NotFound, "No such item");
        co_return rep;
    }
    rep->set_status(status_type::ok);
    rep->_headers["Content-Type"] =
        item->format == ValueFormat::JsonDoc ? "application/json" : "application/octet-stream";
    setEtag(*rep, item->rev);
    rep->_content = seastar::sstring(item->payload.data(), item->payload.size());
    co_return rep;
}

seastar::future<HttpKvHandler::Reply> HttpKvHandler::putItem(ItemAddr addr, std::unique_ptr<seastar::http::request> req,
                                                             seastar::sstring body, Reply rep) {
    ParsedCondition cond;
    parseCondition(*req, true, cond);
    if (!cond.error.empty()) {
        replyForStatus(*rep, Status::BadRequest, cond.error);
        co_return rep;
    }
    const auto contentType = req->get_header("Content-Type");
    const ValueFormat format = isJsonContentType(std::string_view(contentType.data(), contentType.size()))
                                   ? ValueFormat::JsonDoc
                                   : ValueFormat::Opaque;
    const std::string_view payload(body.data(), body.size());
    const unsigned owner = timestar::docstore::ownerShard(addr.ns, addr.partition);
    const Condition condition = cond.condition;
    auto result = co_await store_->invoke_on(
        owner, [addr, format, payload, condition](DocStore& s) { return s.put(addr, format, payload, condition); });
    if (result.status != Status::Ok) {
        replyForStatus(*rep, result.status, result.error);
        if (result.status == Status::ConditionFailed && result.existed) {
            setEtag(*rep, result.rev);  // what the item is at now
        }
        co_return rep;
    }
    setEtag(*rep, result.rev);
    std::string out;
    out.reserve(64);
    out.append(R"({"status":"success","rev":)");
    appendU64(out, result.rev);
    out.append(result.existed ? R"(,"created":false})" : R"(,"created":true})");
    replyJson(*rep, result.existed ? status_type::ok : status_type::created, std::move(out));
    co_return rep;
}

seastar::future<HttpKvHandler::Reply> HttpKvHandler::deleteItem(ItemAddr addr,
                                                                std::unique_ptr<seastar::http::request> req,
                                                                Reply rep) {
    ParsedCondition cond;
    parseCondition(*req, false, cond);
    if (!cond.error.empty()) {
        replyForStatus(*rep, Status::BadRequest, cond.error);
        co_return rep;
    }
    const unsigned owner = timestar::docstore::ownerShard(addr.ns, addr.partition);
    const Condition condition = cond.condition;
    auto result =
        co_await store_->invoke_on(owner, [addr, condition](DocStore& s) { return s.remove(addr, condition); });
    if (result.status != Status::Ok) {
        replyForStatus(*rep, result.status, result.error);
        co_return rep;
    }
    replyJson(*rep, status_type::ok,
              result.existed ? R"({"status":"success","deleted":true})" : R"({"status":"success","deleted":false})");
    co_return rep;
}

seastar::future<HttpKvHandler::Reply> HttpKvHandler::listItems(ItemAddr addr,
                                                               std::unique_ptr<seastar::http::request> req, Reply rep) {
    const std::string prefix = req->get_query_param("prefix");
    std::optional<std::string> after;
    if (req->get_query_params().contains("after")) {
        after = std::string(req->get_query_param("after"));
    }
    const uint64_t limit = parseLimit(req->get_query_param("limit"), 1000, 10000);
    const uint64_t pageBytes = timestar::config().docstore.page_bytes;
    if (prefix.size() > timestar::docstore::kMaxSortKeyBytes) {
        replyForStatus(*rep, Status::BadRequest, "prefix is at most 1024 bytes");
        co_return rep;
    }
    const unsigned owner = timestar::docstore::ownerShard(addr.ns, addr.partition);
    auto page = co_await store_->invoke_on(owner, [addr, &prefix, &after, limit, pageBytes](DocStore& s) {
        return s.range(addr.ns, addr.partition, addr.table, prefix, after, limit, pageBytes);
    });

    size_t estBytes = 64 + page.items.size() * 48;
    for (const auto& item : page.items) {
        estBytes += item.sortKey.size() +
                    (item.format == ValueFormat::JsonDoc ? item.payload.size() : (item.payload.size() + 2) / 3 * 4);
    }
    std::string out;
    out.reserve(estBytes);
    out.append(R"({"status":"success","items":[)");
    bool first = true;
    for (const auto& item : page.items) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out.append(R"({"sortKey":)");
        timestar::docstore::appendJsonString(out, item.sortKey);
        out.append(R"(,"rev":)");
        appendU64(out, item.rev);
        if (item.format == ValueFormat::JsonDoc) {
            out.append(R"(,"value":)");
            out.append(item.payload);
        } else {
            out.append(R"(,"valueBase64":")");
            out.append(base64Encode(item.payload));
            out.push_back('"');
        }
        out.push_back('}');
    }
    out.append(R"(],"count":)");
    appendU64(out, page.items.size());
    if (page.more && !page.items.empty()) {
        out.append(R"(,"next":)");
        timestar::docstore::appendJsonString(out, page.items.back().sortKey);
    }
    out.push_back('}');
    replyJson(*rep, status_type::ok, std::move(out));
    co_return rep;
}

seastar::future<HttpKvHandler::Reply> HttpKvHandler::deleteAll(ItemAddr addr, Reply rep) {
    const unsigned owner = timestar::docstore::ownerShard(addr.ns, addr.partition);
    const uint64_t removed = co_await store_->invoke_on(
        owner, [addr](DocStore& s) { return s.removeRange(addr.ns, addr.partition, addr.table); });
    replyJson(*rep, status_type::ok, R"({"status":"success","deleted":)" + std::to_string(removed) + "}");
    co_return rep;
}

}  // namespace timestar::http
