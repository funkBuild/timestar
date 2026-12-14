#pragma once

// The DynamoDB protocol endpoint: a front-end of the table store that speaks
// DynamoDB's JSON 1.0 wire protocol, so existing clients (the AWS SDKs,
// dynamoose) work against TimeStar by changing their endpoint.
//
//   POST /dynamodb            X-Amz-Target: DynamoDB_20120810.<Operation>   (namespace "default")
//   POST /dynamodb/{ns}       the same, in another namespace
//   POST /                    the same as /dynamodb, for clients that cannot set a path
//
// Operations: GetItem PutItem UpdateItem DeleteItem Query Scan BatchGetItem
// BatchWriteItem TransactWriteItems CreateTable DescribeTable UpdateTable
// DeleteTable ListTables DescribeTimeToLive UpdateTimeToLive (and
// ListTagsOfResource / TagResource / UntagResource, which are accepted and do
// nothing). See docs/api-dynamodb.md for what is supported and where this
// server deliberately differs from DynamoDB.
//
// Errors use DynamoDB's names and shapes, because clients branch on them:
// ValidationException, ResourceNotFoundException, ResourceInUseException,
// ConditionalCheckFailedException, TransactionCanceledException with a reason
// per action. A feature this server does not have is a ValidationException
// that names it — never a silent approximation.
//
// Request signatures are not verified. When the server has an auth token, a
// request must carry it either as `Authorization: Bearer <token>` or as the
// access key id of its AWS signature (`Credential=<token>/...`), which is how
// an AWS SDK is given it.

#include "doc_store.hpp"

#include <memory>
#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>
#include <seastar/http/httpd.hh>
#include <string>
#include <string_view>

namespace timestar::http {

class HttpDynamoDbHandler {
public:
    explicit HttpDynamoDbHandler(seastar::sharded<timestar::docstore::DocStore>* store) : store_(store) {}

    void registerRoutes(seastar::httpd::routes& r, std::string_view authToken = "");

    struct Response {
        int status = 200;
        std::string body;
    };
    // One operation ("PutItem") with its JSON body, in namespace `ns`. This is
    // the whole protocol; the route handler only adds HTTP around it, so tests
    // drive it directly.
    seastar::future<Response> execute(std::string ns, std::string operation, std::string body);
    // Zero-copy body overload used by the HTTP route handler (keeps `body` alive across the call).
    seastar::future<Response> executeView(std::string_view ns, std::string_view operation, std::string_view body);

    static constexpr std::string_view kDefaultNamespace = "default";

    // Test seam: with direct routes off every request takes the general route
    // (parse the body, build the attribute values), which is the definition
    // the direct routes are compared against. Set before serving.
    void setDirectRoutes(bool enabled) { directRoutes_ = enabled; }

private:
    std::optional<seastar::future<Response>> tryExecuteFast(std::string_view ns, std::string_view operation,
                                                            std::string_view body);
    seastar::future<Response> executeOwned(std::string ns, std::string operation, std::string body);
    seastar::future<Response> executeViewSlow(std::string_view ns, std::string_view operation, std::string_view body);

    seastar::sharded<timestar::docstore::DocStore>* store_;
    bool directRoutes_ = true;
};

}  // namespace timestar::http
