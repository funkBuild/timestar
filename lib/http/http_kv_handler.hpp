#pragma once

// Keyed tables over HTTP (see docs/api-kv.md):
//
//   GET | PUT | DELETE  /kv/{ns}/{table}/{partition}/items/{sortKey}
//   GET | PUT | DELETE  /kv/{ns}/{table}/{partition}/item     (the empty sort key)
//   GET | DELETE        /kv/{ns}/{table}/{partition}/items
//
// An item is addressed by a partition key and a sort key. Conditional writes use standard preconditions —
// If-None-Match:
// * (must not exist), If-Match: "<rev>" (must be at that revision, as returned
// in ETag) — plus If-Doc-Match: <query> (the stored JSON must satisfy a
// document query). A failed condition is 412.

#include "doc_store.hpp"

#include <memory>
#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>
#include <seastar/http/httpd.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::http {

class HttpKvHandler {
public:
    explicit HttpKvHandler(seastar::sharded<timestar::docstore::DocStore>* store) : store_(store) {}

    void registerRoutes(seastar::httpd::routes& r, std::string_view authToken = "");

    // `segments` are the decoded path parts after /kv. Exposed so tests can
    // drive the handler without a route table.
    seastar::future<std::unique_ptr<seastar::http::reply>> handle(seastar::httpd::operation_type method,
                                                                  std::vector<std::string> segments,
                                                                  std::unique_ptr<seastar::http::request> req,
                                                                  std::unique_ptr<seastar::http::reply> rep);

private:
    using Reply = std::unique_ptr<seastar::http::reply>;
    seastar::future<Reply> getItem(timestar::docstore::ItemAddr addr, Reply rep);
    seastar::future<Reply> putItem(timestar::docstore::ItemAddr addr, std::unique_ptr<seastar::http::request> req,
                                   seastar::sstring body, Reply rep);
    seastar::future<Reply> deleteItem(timestar::docstore::ItemAddr addr, std::unique_ptr<seastar::http::request> req,
                                      Reply rep);
    seastar::future<Reply> listItems(timestar::docstore::ItemAddr addr, std::unique_ptr<seastar::http::request> req,
                                     Reply rep);
    seastar::future<Reply> deleteAll(timestar::docstore::ItemAddr addr, Reply rep);

    seastar::sharded<timestar::docstore::DocStore>* store_;
};

}  // namespace timestar::http
