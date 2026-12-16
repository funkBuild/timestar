#pragma once

// Document collections over HTTP (see docs/api-docdb.md): the iot-core
// DocumentDb API.
//
//   POST /docdb/{ns}/{collection}/insert     {"document":{…}} | {"documents":[…]}
//   POST /docdb/{ns}/{collection}/query      {"query":{…}, "limit"?, "after"?, "explain"?}
//   POST /docdb/{ns}/{collection}/update     {"query":{…}, "update":{…}}
//   POST /docdb/{ns}/{collection}/delete     {"query":{…}}
//   GET  /docdb/{ns}                         names of the namespace's collections
//   GET  /docdb/{ns}/{collection}/subscribe  server-sent change events
//   GET  /docdb/{ns}/{collection}/indexes    adaptive index state and usage
//
// Requests are routed by (ns, collection) alone, so the connection's shard
// forwards the body to the owning shard without parsing documents itself.

#include "doc_store.hpp"

#include <memory>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/sharded.hh>
#include <seastar/http/httpd.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::http {

class HttpDocDbHandler {
public:
    explicit HttpDocDbHandler(seastar::sharded<timestar::docstore::DocStore>* store) : store_(store) {}

    void registerRoutes(seastar::httpd::routes& r, std::string_view authToken = "");

    // Reject new streaming subscriptions before http_server::stop() drains
    // active connections (called together with DocStore::closeSubscribers()).
    void beginShutdown() { stopping_ = true; }

    // Waits for open change-feed connections to finish (graceful shutdown).
    seastar::future<> stop() {
        stopping_ = true;
        return connectionGate_.close();
    }

    // `segments` are the decoded path parts after /docdb.
    seastar::future<std::unique_ptr<seastar::http::reply>> handle(seastar::httpd::operation_type method,
                                                                  std::vector<std::string> segments,
                                                                  std::unique_ptr<seastar::http::request> req,
                                                                  std::unique_ptr<seastar::http::reply> rep);

    // One change-feed event as it goes on the wire.
    static std::string formatSseEvent(std::string_view eventJson);

private:
    using Reply = std::unique_ptr<seastar::http::reply>;
    seastar::future<Reply> handleInsert(std::string ns, std::string collection, seastar::sstring body, Reply rep);
    seastar::future<Reply> handleQuery(std::string ns, std::string collection, seastar::sstring body, Reply rep);
    seastar::future<Reply> handleUpdate(std::string ns, std::string collection, seastar::sstring body, Reply rep);
    seastar::future<Reply> handleDelete(std::string ns, std::string collection, seastar::sstring body, Reply rep);
    seastar::future<Reply> handleCollections(std::string ns, Reply rep);
    seastar::future<Reply> handleIndexes(std::string ns, std::string collection, Reply rep);
    seastar::future<Reply> handleSubscribe(std::string ns, std::string collection, Reply rep);

    seastar::sharded<timestar::docstore::DocStore>* store_;
    seastar::gate connectionGate_;
    bool stopping_ = false;
};

}  // namespace timestar::http
