// The table store through its DynamoDB protocol front-end: every test sends
// the JSON a DynamoDB client would send to HttpDynamoDbHandler::execute and
// reads the JSON it would get back, against a real sharded DocStore. The same
// requests are replayed against DynamoDB Local by the differential suite in
// test_api/dynamodb; these tests cover what that suite cannot — restarts,
// shard fan-out, transaction recovery, TTL with a controlled clock.

#include "../../../lib/docstore/table_ops.hpp"
#include "../../../lib/http/http_dynamodb_handler.hpp"
#include "../../../lib/utils/shard_count.hpp"
#include "docstore_seastar_util.hpp"

#include <algorithm>
#include <map>
#include <random>
#include <set>

using namespace timestar::docstore;
using namespace docstore_test;
using timestar::http::HttpDynamoDbHandler;
namespace table = timestar::docstore::table;

namespace {

// --- request text ---

std::string S(std::string_view v) {
    return "{\"S\":\"" + std::string(v) + "\"}";
}
std::string N(double v) {
    std::string out = "{\"N\":\"";
    table::appendPlainNumber(out, v);
    return out + "\"}";
}
// {"name":value,...} from name / already-encoded value pairs.
std::string obj(std::initializer_list<std::pair<std::string_view, std::string>> members) {
    std::string out = "{";
    for (const auto& [name, value] : members) {
        if (out.size() > 1) {
            out.push_back(',');
        }
        out.append("\"").append(name).append("\":").append(value);
    }
    return out + "}";
}
std::string str(std::string_view v) {
    return "\"" + std::string(v) + "\"";
}

struct Dynamo {
    std::unique_ptr<seastar::sharded<DocStore>> stores;
    std::unique_ptr<HttpDynamoDbHandler> handler;
    int64_t clockMs = 0;  // 0: the real clock

    seastar::future<> start() {
        stores = std::make_unique<seastar::sharded<DocStore>>();
        co_await stores->start();
        co_await stores->invoke_on_all([](DocStore& s) { return s.start(); });
        if (clockMs != 0) {
            co_await setClock(clockMs);
        }
        co_await table::TableOps(*stores).recover();
        handler = std::make_unique<HttpDynamoDbHandler>(stores.get());
    }
    seastar::future<> stop() {
        if (!stores) {
            co_return;
        }
        co_await stores->invoke_on_all([](DocStore& s) { return s.stop(); });
        co_await stores->stop();
        handler.reset();
        stores.reset();
    }
    seastar::future<> restart() {
        co_await stop();
        co_await start();
    }
    seastar::future<> setClock(int64_t ms) {
        clockMs = ms;
        co_await stores->invoke_on_all([ms](DocStore& s) { s.setClock([ms] { return ms; }); });
    }

    seastar::future<HttpDynamoDbHandler::Response> call(std::string operation, std::string body) {
        return handler->execute("default", std::move(operation), std::move(body));
    }
    // A request that must succeed; the response as JSON.
    seastar::future<Json> ok(std::string operation, std::string body) {
        auto response = co_await call(operation, body);
        EXPECT_EQ(response.status, 200) << operation << " " << body << "\n  -> " << response.body;
        co_return parse(response.body.empty() ? "{}" : response.body);
    }
    // A request that must be refused; "ExceptionName: message".
    seastar::future<std::string> error(std::string operation, std::string body) {
        auto response = co_await call(operation, body);
        EXPECT_EQ(response.status, 400) << operation << " " << body << "\n  -> " << response.body;
        if (response.status == 200) {
            co_return "(succeeded) " + response.body;
        }
        const Json doc = parse(response.body);
        const auto& o = *doc.get_if<JsonObject>();
        std::string type = *o.find(std::string_view("__type"))->second.get_if<std::string>();
        type.erase(0, type.find('#') + 1);
        co_return type + ": " + *o.find(std::string_view("message"))->second.get_if<std::string>();
    }

    seastar::future<> createTable(std::string name, std::string hashType = "S", std::string rangeType = "",
                                  std::string extra = "") {
        std::string body = "{\"TableName\":\"" + name +
                           "\",\"BillingMode\":\"PAY_PER_REQUEST\",\"KeySchema\":["
                           "{\"AttributeName\":\"pk\",\"KeyType\":\"HASH\"}";
        std::string definitions = "{\"AttributeName\":\"pk\",\"AttributeType\":\"" + hashType + "\"}";
        if (!rangeType.empty()) {
            body.append(",{\"AttributeName\":\"sk\",\"KeyType\":\"RANGE\"}");
            definitions.append(",{\"AttributeName\":\"sk\",\"AttributeType\":\"" + rangeType + "\"}");
        }
        body.append("],\"AttributeDefinitions\":[" + definitions + extra + "}");
        (void)co_await ok("CreateTable", body);
    }
};

// `extra` for createTable: more attribute definitions, then the indexes.
std::string withIndexes(std::string_view definitions, std::string_view indexes) {
    return std::string(definitions.empty() ? "" : ",") + std::string(definitions) + "],\"GlobalSecondaryIndexes\":[" +
           std::string(indexes) + "]";
}
const std::string kNoIndexes = "]";

std::string gsi(std::string_view name, std::string_view hash, std::string_view range = "") {
    std::string out = "{\"IndexName\":\"" + std::string(name) +
                      "\",\"Projection\":{\"ProjectionType\":\"ALL\"},"
                      "\"KeySchema\":[{\"AttributeName\":\"" +
                      std::string(hash) + "\",\"KeyType\":\"HASH\"}";
    if (!range.empty()) {
        out.append(",{\"AttributeName\":\"" + std::string(range) + "\",\"KeyType\":\"RANGE\"}");
    }
    return out + "]}";
}
std::string def(std::string_view name, std::string_view type) {
    return "{\"AttributeName\":\"" + std::string(name) + "\",\"AttributeType\":\"" + std::string(type) + "\"}";
}

template <class Body>
seastar::future<> withDynamo(Body body) {
    Dynamo dynamo;
    co_await dynamo.start();
    std::exception_ptr failure;
    try {
        co_await body(dynamo);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await dynamo.stop();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

std::string json(const Json& value) {
    return writeJson(value);
}
const Json& at(const Json& value, std::string_view name) {
    static const Json kMissing;
    const auto* o = value.get_if<JsonObject>();
    if (!o) {
        return kMissing;
    }
    const auto it = o->find(name);
    return it == o->end() ? kMissing : it->second;
}
bool has(const Json& value, std::string_view name) {
    const auto* o = value.get_if<JsonObject>();
    return o && o->find(name) != o->end();
}
size_t count(const Json& value, std::string_view name = "Items") {
    const auto* a = at(value, name).get_if<JsonArray>();
    return a ? a->size() : 0;
}
// The N or S of one attribute of each returned item, in order.
std::vector<std::string> column(const Json& response, std::string_view attribute) {
    std::vector<std::string> out;
    if (const auto* items = at(response, "Items").get_if<JsonArray>()) {
        for (const auto& item : *items) {
            const Json& typed = at(item, attribute);
            if (const auto* s = at(typed, "S").get_if<std::string>()) {
                out.push_back(*s);
            } else if (const auto* n = at(typed, "N").get_if<std::string>()) {
                out.push_back(*n);
            } else {
                out.push_back("?");
            }
        }
    }
    return out;
}

// Every page of a Query or Scan: the chosen attribute of each item, in order.
seastar::future<std::vector<std::string>> allPages(Dynamo& d, std::string operation, std::string bodyWithoutBrace,
                                                   std::string attribute, size_t* pages = nullptr) {
    std::vector<std::string> out;
    std::string startKey;
    size_t n = 0;
    while (true) {
        std::string body = bodyWithoutBrace;
        if (!startKey.empty()) {
            body.append(",\"ExclusiveStartKey\":" + startKey);
        }
        body.push_back('}');
        const Json page = co_await d.ok(operation, body);
        ++n;
        for (auto& v : column(page, attribute)) {
            out.push_back(std::move(v));
        }
        if (!has(page, "LastEvaluatedKey")) {
            break;
        }
        startKey = json(at(page, "LastEvaluatedKey"));
        if (n > 100000) {
            ADD_FAILURE() << "paging does not terminate";
            break;
        }
    }
    if (pages) {
        *pages = n;
    }
    co_return out;
}

bool multiShard() {
    if (timestar::shardCount() >= 2) {
        return true;
    }
    if (std::getenv("CI")) {
        ADD_FAILURE() << "Multi-shard test would be skipped in CI — run the suite with -c 2+";
    }
    return false;
}

}  // namespace

class TableProtocolTest : public DocStoreFixture {};

SEASTAR_TEST_F(TableProtocolTest, TablesAreCreatedDescribedListedAndDeleted) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        const std::string create =
            R"({"TableName":"Orders","BillingMode":"PAY_PER_REQUEST",)"
            R"("KeySchema":[{"AttributeName":"customer","KeyType":"HASH"},{"AttributeName":"placed","KeyType":"RANGE"}],)"
            R"("AttributeDefinitions":[{"AttributeName":"customer","AttributeType":"S"},)"
            R"({"AttributeName":"placed","AttributeType":"N"},{"AttributeName":"status","AttributeType":"S"}],)"
            R"("GlobalSecondaryIndexes":[{"IndexName":"by-status","KeySchema":[{"AttributeName":"status","KeyType":"HASH"},)"
            R"({"AttributeName":"placed","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]})";
        const Json created = co_await d.ok("CreateTable", create);
        const Json& description = at(created, "TableDescription");
        EXPECT_EQ(json(at(description, "TableName")), R"("Orders")");
        EXPECT_EQ(json(at(description, "TableStatus")), R"("ACTIVE")");
        EXPECT_EQ(json(at(description, "KeySchema")),
                  R"([{"AttributeName":"customer","KeyType":"HASH"},{"AttributeName":"placed","KeyType":"RANGE"}])");
        EXPECT_EQ(json(at(description, "AttributeDefinitions")),
                  R"([{"AttributeName":"customer","AttributeType":"S"},{"AttributeName":"placed","AttributeType":"N"},)"
                  R"({"AttributeName":"status","AttributeType":"S"}])");
        const auto* indexes = at(description, "GlobalSecondaryIndexes").get_if<JsonArray>();
        CO_ASSERT(indexes && indexes->size() == 1);
        EXPECT_EQ(json(at((*indexes)[0], "IndexStatus")), R"("ACTIVE")");
        EXPECT_EQ(json(at((*indexes)[0], "Projection")), R"({"ProjectionType":"ALL"})");

        EXPECT_EQ(co_await d.error("CreateTable", create), "ResourceInUseException: Cannot create preexisting table");
        const Json described = co_await d.ok("DescribeTable", R"({"TableName":"Orders"})");
        EXPECT_EQ(json(at(at(described, "Table"), "KeySchema")), json(at(description, "KeySchema")));

        co_await d.createTable("Alpha", "S", "", kNoIndexes);
        co_await d.createTable("Zulu", "N", "S", kNoIndexes);
        EXPECT_EQ(json(co_await d.ok("ListTables", "{}")), R"({"TableNames":["Alpha","Orders","Zulu"]})");
        EXPECT_EQ(json(co_await d.ok("ListTables", R"({"Limit":2})")),
                  R"({"TableNames":["Alpha","Orders"],"LastEvaluatedTableName":"Orders"})");
        EXPECT_EQ(json(co_await d.ok("ListTables", R"({"ExclusiveStartTableName":"Orders"})")),
                  R"({"TableNames":["Zulu"]})");

        const Json deleted = co_await d.ok("DeleteTable", R"({"TableName":"Orders"})");
        EXPECT_EQ(json(at(at(deleted, "TableDescription"), "TableStatus")), R"("DELETING")");
        EXPECT_EQ(co_await d.error("DescribeTable", R"({"TableName":"Orders"})"),
                  "ResourceNotFoundException: Cannot do operations on a non-existent table");
        EXPECT_EQ(co_await d.error("DeleteTable", R"({"TableName":"Orders"})"),
                  "ResourceNotFoundException: Cannot do operations on a non-existent table");
        EXPECT_EQ(
            co_await d.error("GetItem", R"({"TableName":"Orders","Key":{"customer":{"S":"c"},"placed":{"N":"1"}}})"),
            "ResourceNotFoundException: Cannot do operations on a non-existent table");

        // Declarations that this server cannot honour are refused by name.
        EXPECT_NE((co_await d.error("CreateTable", R"({"TableName":"ab","KeySchema":[],"AttributeDefinitions":[]})"))
                      .find("Invalid table/index name"),
                  std::string::npos);
        EXPECT_NE((co_await d.error("CreateTable",
                                    R"({"TableName":"NoDef","KeySchema":[{"AttributeName":"k","KeyType":"HASH"}],)"
                                    R"("AttributeDefinitions":[]})"))
                      .find("not defined in AttributeDefinitions"),
                  std::string::npos);
    });
}

SEASTAR_TEST_F(TableProtocolTest, ADroppedTablesDataDoesNotComeBackUnderTheSameName) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Things", "S", "", withIndexes(def("colour", "S"), gsi("by-colour", "colour")));
        for (int i = 0; i < 50; ++i) {
            (void)co_await d.ok("PutItem",
                                obj({{"TableName", str("Things")},
                                     {"Item", obj({{"pk", S("t" + std::to_string(i))}, {"colour", S("red")}})}}));
        }
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Things"})")), 50u);
        (void)co_await d.ok("DeleteTable", R"({"TableName":"Things"})");

        co_await d.createTable("Things", "S", "", withIndexes(def("colour", "S"), gsi("by-colour", "colour")));
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Things"})")), 0u);
        EXPECT_EQ(
            count(co_await d.ok(
                "Query", R"({"TableName":"Things","IndexName":"by-colour","KeyConditionExpression":"colour = :c",)"
                         R"("ExpressionAttributeValues":{":c":{"S":"red"}}})")),
            0u);
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Things","Key":{"pk":{"S":"t1"}}})"), "Item"));

        // And the old incarnation's bytes are gone from every shard.
        co_await d.stores->invoke_on_all([](DocStore& s) { return s.tables().waitForPurges(); });
        const uint64_t leftovers = co_await d.stores->map_reduce0(
            [](DocStore& s) -> seastar::future<uint64_t> {
                uint64_t n = 0;
                co_await s.lsm().scanRange(std::string(1, table::kTagItem), std::string(1, '\x22'),
                                           [&n](std::string_view, std::string_view) {
                                               ++n;
                                               return true;
                                           });
                co_return n;
            },
            uint64_t{0}, std::plus<uint64_t>());
        EXPECT_EQ(leftovers, 0u);
    });
}

SEASTAR_TEST_F(TableProtocolTest, ItemsKeepEveryTypeExactly) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Types", "S", "N", kNoIndexes);
        const std::string item =
            R"({"pk":{"S":"dev-1"},"sk":{"N":"7"},"name":{"S":"café \"q\" \\ \n"},"n":{"N":"-12.5"},)"
            R"("big":{"N":"1000000000000000000000"},"small":{"N":"0.0000001"},"yes":{"BOOL":true},"nil":{"NULL":true},)"
            R"("empty":{"S":""},"list":{"L":[{"N":"1"},{"S":"two"},{"L":[]},{"M":{}}]},)"
            R"("map":{"M":{"a":{"M":{"b":{"L":[{"BOOL":false}]}}},"$b":{"S":"not a binary"}}},)"
            R"("blob":{"B":"AAECAwQ="},"marker":{"M":{"$b":{"S":"AAEC"}}}})";
        (void)co_await d.ok("PutItem", R"({"TableName":"Types","Item":)" + item + "}");
        const Json got = co_await d.ok("GetItem", R"({"TableName":"Types","Key":{"pk":{"S":"dev-1"},"sk":{"N":"7"}}})");
        EXPECT_TRUE(deepEqual(at(got, "Item"), parse(item))) << json(got);
        // A binary stays a binary and a map that looks like one stays a map.
        EXPECT_EQ(json(at(at(got, "Item"), "blob")), R"({"B":"AAECAwQ="})");
        EXPECT_EQ(json(at(at(got, "Item"), "marker")), R"({"M":{"$b":{"S":"AAEC"}}})");

        // The sort key is a number: 7, 7.0 and 7e0 are the same key.
        EXPECT_TRUE(has(
            co_await d.ok("GetItem", R"({"TableName":"Types","Key":{"pk":{"S":"dev-1"},"sk":{"N":"7.0"}}})"), "Item"));
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Types","Key":{"pk":{"S":"dev-1"},"sk":{"N":"8"}}})"),
                         "Item"));

        // What cannot be held exactly, or at all, is refused.
        EXPECT_NE((co_await d.error(
                       "PutItem",
                       R"({"TableName":"Types","Item":{"pk":{"S":"a"},"sk":{"N":"1"},"x":{"N":"9007199254740993"}}})"))
                      .find("cannot be stored exactly"),
                  std::string::npos);
        EXPECT_EQ(co_await d.error("PutItem", R"({"TableName":"Types","Item":{"pk":{"S":"a"}}})"),
                  "ValidationException: One or more parameter values were invalid: Missing the key sk in the item");
        EXPECT_EQ(
            co_await d.error("PutItem", R"({"TableName":"Types","Item":{"pk":{"S":"a"},"sk":{"S":"1"}}})"),
            "ValidationException: One or more parameter values were invalid: Type mismatch for key sk expected: N "
            "actual: S");
        EXPECT_EQ(co_await d.error("GetItem", R"({"TableName":"Types","Key":{"pk":{"S":"a"}}})"),
                  "ValidationException: The provided key element does not match the schema");
        EXPECT_EQ(co_await d.error("GetItem", R"({"TableName":"Nope","Key":{"pk":{"S":"a"}}})"),
                  "ResourceNotFoundException: Cannot do operations on a non-existent table");

        // Delete returns what was there, once.
        const Json removed = co_await d.ok(
            "DeleteItem",
            R"({"TableName":"Types","Key":{"pk":{"S":"dev-1"},"sk":{"N":"7"}},"ReturnValues":"ALL_OLD"})");
        EXPECT_TRUE(deepEqual(at(removed, "Attributes"), parse(item)));
        EXPECT_EQ(json(co_await d.ok(
                      "DeleteItem",
                      R"({"TableName":"Types","Key":{"pk":{"S":"dev-1"},"sk":{"N":"7"}},"ReturnValues":"ALL_OLD"})")),
                  "{}");
    });
}

SEASTAR_TEST_F(TableProtocolTest, ConditionalWrites) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Locks", "S", "", kNoIndexes);
        const std::string createOnce =
            R"({"TableName":"Locks","Item":{"pk":{"S":"job"},"owner":{"S":"a"},"version":{"N":"1"}},)"
            R"j("ConditionExpression":"attribute_not_exists(pk)"})j";
        EXPECT_EQ(json(co_await d.ok("PutItem", createOnce)), "{}");
        EXPECT_EQ(co_await d.error("PutItem", createOnce),
                  "ConditionalCheckFailedException: The conditional request failed");

        // Optimistic concurrency on a version attribute.
        const auto bump = [](int expected, int next) {
            return R"({"TableName":"Locks","Item":{"pk":{"S":"job"},"owner":{"S":"b"},"version":{"N":")" +
                   std::to_string(next) +
                   R"("}},"ConditionExpression":"#v = :expected",)"
                   R"("ExpressionAttributeNames":{"#v":"version"},"ExpressionAttributeValues":{":expected":{"N":")" +
                   std::to_string(expected) + R"("}}})";
        };
        EXPECT_EQ(json(co_await d.ok("PutItem", bump(1, 2))), "{}");
        EXPECT_EQ(co_await d.error("PutItem", bump(1, 3)),
                  "ConditionalCheckFailedException: The conditional request failed");

        // The failing request can ask to see what it lost to.
        auto failed = co_await d.call(
            "PutItem",
            R"j({"TableName":"Locks","Item":{"pk":{"S":"job"}},"ConditionExpression":"attribute_not_exists(pk)",)j"
            R"("ReturnValuesOnConditionCheckFailure":"ALL_OLD"})");
        EXPECT_EQ(failed.status, 400);
        EXPECT_EQ(json(at(parse(failed.body), "Item")), R"({"pk":{"S":"job"},"owner":{"S":"b"},"version":{"N":"2"}})");

        // A lease: take it if free or expired.
        const std::string lease =
            R"({"TableName":"Locks","Key":{"pk":{"S":"lease"}},"UpdateExpression":"SET holder = :me, expiry = :expiry",)"
            R"("ConditionExpression":"attribute_not_exists(holder) OR expiry < :now",)"
            R"("ExpressionAttributeValues":{":me":{"S":"w1"},":expiry":{"N":"200"},":now":{"N":"100"}}})";
        EXPECT_EQ(json(co_await d.ok("UpdateItem", lease)), "{}");
        EXPECT_EQ(co_await d.error("UpdateItem", lease),
                  "ConditionalCheckFailedException: The conditional request failed");

        EXPECT_EQ(
            co_await d.error(
                "DeleteItem",
                R"({"TableName":"Locks","Key":{"pk":{"S":"job"}},)"
                R"("ConditionExpression":"#o = :o","ExpressionAttributeNames":{"#o":"owner"},"ExpressionAttributeValues":{":o":{"S":"a"}}})"),
            "ConditionalCheckFailedException: The conditional request failed");
        EXPECT_TRUE(has(co_await d.ok("GetItem", R"({"TableName":"Locks","Key":{"pk":{"S":"job"}}})"), "Item"));

        // Placeholders: defined ones must be used, used ones defined.
        EXPECT_NE((co_await d.error("PutItem", R"({"TableName":"Locks","Item":{"pk":{"S":"x"}},)"
                                               R"j("ConditionExpression":"attribute_not_exists(pk)",)j"
                                               R"("ExpressionAttributeValues":{":spare":{"N":"1"}}})"))
                      .find("unused in expressions: keys: {:spare}"),
                  std::string::npos);
        EXPECT_NE(
            (co_await d.error("PutItem", R"({"TableName":"Locks","Item":{"pk":{"S":"x"}},)"
                                         R"("ConditionExpression":"a = :nope"})"))
                .find("Invalid ConditionExpression: An expression attribute value used in expression is not defined"),
            std::string::npos);
        EXPECT_NE((co_await d.error("PutItem", R"({"TableName":"Locks","Item":{"pk":{"S":"x"}},)"
                                               R"("ExpressionAttributeNames":{"#a":"a"}})"))
                      .find("can only be specified when using expressions"),
                  std::string::npos);
    });
}

SEASTAR_TEST_F(TableProtocolTest, UpdateItem) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Counters", "S", "", kNoIndexes);
        const std::string key = R"("TableName":"Counters","Key":{"pk":{"S":"c1"}})";

        // An update creates the item, starting from its key.
        Json r = co_await d.ok(
            "UpdateItem",
            "{" + key +
                R"(,"UpdateExpression":"ADD hits :one SET label = :l",)"
                R"("ExpressionAttributeValues":{":one":{"N":"1"},":l":{"S":"first"}},"ReturnValues":"ALL_NEW"})");
        EXPECT_EQ(json(at(r, "Attributes")), R"({"pk":{"S":"c1"},"hits":{"N":"1"},"label":{"S":"first"}})");

        r = co_await d.ok("UpdateItem",
                          "{" + key +
                              R"(,"UpdateExpression":"ADD hits :one",)"
                              R"("ExpressionAttributeValues":{":one":{"N":"1"}},"ReturnValues":"UPDATED_NEW"})");
        EXPECT_EQ(json(at(r, "Attributes")), R"({"hits":{"N":"2"}})");

        r = co_await d.ok("UpdateItem",
                          "{" + key +
                              R"(,"UpdateExpression":"SET label = :l REMOVE hits",)"
                              R"("ExpressionAttributeValues":{":l":{"S":"second"}},"ReturnValues":"UPDATED_OLD"})");
        EXPECT_EQ(json(at(r, "Attributes")), R"({"hits":{"N":"2"},"label":{"S":"first"}})");

        r = co_await d.ok(
            "UpdateItem",
            "{" + key +
                R"(,"UpdateExpression":"SET cfg = :m",)"
                R"("ExpressionAttributeValues":{":m":{"M":{"lvl":{"N":"1"}}}},"ReturnValues":"ALL_OLD"})");
        EXPECT_EQ(json(at(r, "Attributes")), R"({"pk":{"S":"c1"},"label":{"S":"second"}})");

        r = co_await d.ok(
            "UpdateItem",
            "{" + key +
                R"(,"UpdateExpression":"SET cfg.lvl = cfg.lvl + :n, cfg.#k = :t",)"
                R"("ExpressionAttributeNames":{"#k":"a.b"},)"
                R"("ExpressionAttributeValues":{":n":{"N":"0.1"},":t":{"BOOL":true}},"ReturnValues":"UPDATED_NEW"})");
        EXPECT_EQ(json(at(r, "Attributes")), R"({"cfg":{"M":{"lvl":{"N":"1.1"},"a.b":{"BOOL":true}}}})");

        // Nothing to return, and nothing asked for.
        EXPECT_EQ(json(co_await d.ok("UpdateItem", "{" + key +
                                                       R"(,"UpdateExpression":"SET label = :l",)"
                                                       R"("ExpressionAttributeValues":{":l":{"S":"third"}}})")),
                  "{}");
        // With no expression an update only makes sure the item exists.
        EXPECT_EQ(json(co_await d.ok("UpdateItem",
                                     R"({"TableName":"Counters","Key":{"pk":{"S":"bare"}},"ReturnValues":"ALL_NEW"})")),
                  R"({"Attributes":{"pk":{"S":"bare"}}})");

        EXPECT_EQ(co_await d.error("UpdateItem", "{" + key +
                                                     R"(,"UpdateExpression":"SET pk = :l",)"
                                                     R"("ExpressionAttributeValues":{":l":{"S":"other"}}})"),
                  "ValidationException: One or more parameter values were invalid: Cannot update attribute pk. This "
                  "attribute is part of the key");
        EXPECT_EQ(co_await d.error("UpdateItem", "{" + key +
                                                     R"(,"UpdateExpression":"SET nope.child = :l",)"
                                                     R"("ExpressionAttributeValues":{":l":{"S":"x"}}})"),
                  "ValidationException: The document path provided in the update expression is invalid for update");
        EXPECT_NE(
            (co_await d.error("UpdateItem", "{" + key + R"(,"UpdateExpression":"SET a = ","ReturnValues":"NONE"})"))
                .find("Invalid UpdateExpression: Syntax error"),
            std::string::npos);
        EXPECT_EQ(
            co_await d.error("PutItem", R"({"TableName":"Counters","Item":{"pk":{"S":"z"}},"ReturnValues":"ALL_NEW"})"),
            "ValidationException: Return values set to invalid value");

        // The item is exactly what the successful updates left.
        r = co_await d.ok("GetItem", "{" + key + "}");
        EXPECT_EQ(json(at(r, "Item")),
                  R"({"pk":{"S":"c1"},"label":{"S":"third"},"cfg":{"M":{"lvl":{"N":"1.1"},"a.b":{"BOOL":true}}}})");
    });
}

SEASTAR_TEST_F(TableProtocolTest, QueryAPartition) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Events", "S", "N", kNoIndexes);
        co_await d.createTable("Files", "S", "S", kNoIndexes);
        for (int i = 1; i <= 20; ++i) {
            (void)co_await d.ok(
                "PutItem",
                obj({{"TableName", str("Events")},
                     {"Item",
                      obj({{"pk", S("dev")}, {"sk", N(i * 10)}, {"kind", S(i % 2 ? "odd" : "even")}, {"v", N(i)}})}}));
            (void)co_await d.ok("PutItem",
                                obj({{"TableName", str("Events")}, {"Item", obj({{"pk", S("other")}, {"sk", N(i)}})}}));
        }
        // Numbers sort as numbers: -5, 2.5 and 1000 land where they belong.
        for (double sk : {-5.0, 2.5, 1000.0}) {
            (void)co_await d.ok("PutItem",
                                obj({{"TableName", str("Events")}, {"Item", obj({{"pk", S("dev")}, {"sk", N(sk)}})}}));
        }
        const std::string q = R"("TableName":"Events","KeyConditionExpression":"pk = :p")";
        const std::string dev = R"(":p":{"S":"dev"})";
        auto values = [&](std::string more = "") { return R"(,"ExpressionAttributeValues":{)" + dev + more + "}"; };

        Json r = co_await d.ok("Query", "{" + q + values() + "}");
        EXPECT_EQ(json(at(r, "Count")), "23");
        EXPECT_EQ(json(at(r, "ScannedCount")), "23");
        EXPECT_FALSE(has(r, "LastEvaluatedKey"));
        const std::vector<std::string> ascending = column(r, "sk");
        EXPECT_EQ(ascending.front(), "-5");
        EXPECT_EQ(ascending[1], "2.5");
        EXPECT_EQ(ascending[2], "10");
        EXPECT_EQ(ascending.back(), "1000");

        r = co_await d.ok("Query", "{" + q + values() + R"(,"ScanIndexForward":false})");
        std::vector<std::string> descending = column(r, "sk");
        std::reverse(descending.begin(), descending.end());
        EXPECT_EQ(descending, ascending);

        // "The latest three".
        r = co_await d.ok("Query", "{" + q + values() + R"(,"ScanIndexForward":false,"Limit":3})");
        EXPECT_EQ(column(r, "sk"), (std::vector<std::string>{"1000", "200", "190"}));
        EXPECT_EQ(json(at(r, "LastEvaluatedKey")), R"({"pk":{"S":"dev"},"sk":{"N":"190"}})");

        // Range-key conditions.
        auto range = [&](std::string condition, std::string more) -> seastar::future<std::vector<std::string>> {
            const Json page = co_await d.ok("Query", R"({"TableName":"Events","KeyConditionExpression":"pk = :p AND )" +
                                                         condition + "\"" + values(more) + "}");
            co_return column(page, "sk");
        };
        EXPECT_EQ(co_await range("sk = :a", R"(,":a":{"N":"50"})"), (std::vector<std::string>{"50"}));
        EXPECT_EQ(co_await range("sk < :a", R"(,":a":{"N":"20"})"), (std::vector<std::string>{"-5", "2.5", "10"}));
        EXPECT_EQ(co_await range("sk <= :a", R"(,":a":{"N":"20"})"),
                  (std::vector<std::string>{"-5", "2.5", "10", "20"}));
        EXPECT_EQ(co_await range("sk > :a", R"(,":a":{"N":"190"})"), (std::vector<std::string>{"200", "1000"}));
        EXPECT_EQ(co_await range("sk >= :a", R"(,":a":{"N":"190"})"), (std::vector<std::string>{"190", "200", "1000"}));
        EXPECT_EQ(co_await range("sk BETWEEN :a AND :b", R"(,":a":{"N":"35"},":b":{"N":"60"})"),
                  (std::vector<std::string>{"40", "50", "60"}));
        EXPECT_EQ(co_await range("sk = :a", R"(,":a":{"N":"55"})"), std::vector<std::string>{});

        // Limit counts items examined, before the filter.
        r = co_await d.ok("Query", "{" + q + R"(,"FilterExpression":"kind = :k")" + values(R"(,":k":{"S":"odd"})") +
                                       R"(,"Limit":6})");
        EXPECT_EQ(json(at(r, "ScannedCount")), "6");
        EXPECT_EQ(column(r, "sk"), (std::vector<std::string>{"10", "30"}));  // of -5, 2.5, 10, 20, 30, 40
        EXPECT_EQ(json(at(r, "LastEvaluatedKey")), R"({"pk":{"S":"dev"},"sk":{"N":"40"}})");

        // Paged in either direction, every page size gives the unpaged answer.
        for (const bool forward : {true, false}) {
            std::vector<std::string> expected = ascending;
            if (!forward) {
                std::reverse(expected.begin(), expected.end());
            }
            for (int limit : {1, 2, 7, 22, 23, 24}) {
                size_t pages = 0;
                const auto paged = co_await allPages(d, "Query",
                                                     "{" + q + values() + ",\"Limit\":" + std::to_string(limit) +
                                                         ",\"ScanIndexForward\":" + (forward ? "true" : "false"),
                                                     "sk", &pages);
                EXPECT_EQ(paged, expected) << "limit " << limit << (forward ? " forward" : " reverse");
                EXPECT_GE(pages, static_cast<size_t>(23 / limit));
            }
        }

        // Count only, and projections.
        r = co_await d.ok("Query", "{" + q + values() + R"(,"Select":"COUNT"})");
        EXPECT_EQ(json(r), R"({"Count":23,"ScannedCount":23})");
        r = co_await d.ok("Query", R"({"TableName":"Events","KeyConditionExpression":"pk = :p AND sk = :a",)"
                                   R"("ProjectionExpression":"v, #k","ExpressionAttributeNames":{"#k":"kind"})" +
                                       values(R"(,":a":{"N":"30"})") + "}");
        EXPECT_EQ(json(at(r, "Items")), R"([{"kind":{"S":"odd"},"v":{"N":"3"}}])");

        // A string range key: prefixes and byte order.
        for (const char* path : {"a/1", "a/2", "a/10", "ab", "b/1", "a", "A"}) {
            (void)co_await d.ok("PutItem",
                                obj({{"TableName", str("Files")}, {"Item", obj({{"pk", S("fn")}, {"sk", S(path)}})}}));
        }
        auto files = [&](std::string condition, std::string more) -> seastar::future<std::vector<std::string>> {
            const Json page =
                co_await d.ok("Query", R"({"TableName":"Files","KeyConditionExpression":"pk = :p AND )" + condition +
                                           R"(","ExpressionAttributeValues":{":p":{"S":"fn"})" + more + "}}");
            co_return column(page, "sk");
        };
        EXPECT_EQ(co_await files("begins_with(sk, :a)", R"(,":a":{"S":"a/"})"),
                  (std::vector<std::string>{"a/1", "a/10", "a/2"}));
        EXPECT_EQ(co_await files("begins_with(sk, :a)", R"(,":a":{"S":"a"})"),
                  (std::vector<std::string>{"a", "a/1", "a/10", "a/2", "ab"}));
        EXPECT_EQ(co_await files("sk BETWEEN :a AND :b", R"(,":a":{"S":"a/1"},":b":{"S":"ab"})"),
                  (std::vector<std::string>{"a/1", "a/10", "a/2", "ab"}));
        EXPECT_EQ(co_await files("sk > :a", R"(,":a":{"S":"a/2"})"), (std::vector<std::string>{"ab", "b/1"}));
        EXPECT_EQ(co_await files("sk <= :a", R"(,":a":{"S":"a"})"), (std::vector<std::string>{"A", "a"}));

        // What a key condition may not say.
        EXPECT_EQ(co_await d.error("Query", R"({"TableName":"Events","KeyConditionExpression":"sk > :a",)"
                                            R"("ExpressionAttributeValues":{":a":{"N":"1"}}})"),
                  "ValidationException: Query condition missed key schema element: pk");
        EXPECT_EQ(co_await d.error("Query", R"({"TableName":"Events","KeyConditionExpression":"pk = :p AND sk = :a")" +
                                                values(R"(,":a":{"S":"text"})") + "}"),
                  "ValidationException: One or more parameter values were invalid: Condition parameter type does not "
                  "match schema type");
        EXPECT_NE((co_await d.error("Query",
                                    "{" + q + R"(,"FilterExpression":"sk > :a")" + values(R"(,":a":{"N":"1"})") + "}"))
                      .find("Filter Expression can only contain non-primary key attributes"),
                  std::string::npos);
        EXPECT_EQ(co_await d.error("Query", "{" + q + values() + R"(,"Limit":0})"),
                  "ValidationException: Limit must be greater than or equal to 1");
        EXPECT_NE((co_await d.error("Query", R"({"TableName":"Events"})")).find("KeyConditionExpression"),
                  std::string::npos);
        EXPECT_NE((co_await d.error("Query", "{" + q + values() + R"(,"KeyConditions":{}})")).find("legacy parameter"),
                  std::string::npos);
    });
}

SEASTAR_TEST_F(TableProtocolTest, GlobalSecondaryIndexes) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Users", "S", "",
                               withIndexes(def("email", "S") + "," + def("org", "S") + "," + def("joined", "N"),
                                           gsi("by-email", "email") + "," + gsi("by-org", "org", "joined")));
        // Spread over many partitions, hence over every shard.
        for (int i = 0; i < 60; ++i) {
            std::string item = obj({{"pk", S("user-" + std::to_string(i))},
                                    {"email", S("u" + std::to_string(i) + "@example.com")},
                                    {"org", S(i % 3 == 0 ? "acme" : "globex")},
                                    {"joined", N(1000 - i)}});
            (void)co_await d.ok("PutItem", obj({{"TableName", str("Users")}, {"Item", item}}));
        }
        // Not in either index: no email, and an org without a joined date.
        (void)co_await d.ok("PutItem", R"({"TableName":"Users","Item":{"pk":{"S":"sparse"},"org":{"S":"acme"}}})");

        const std::string byEmail =
            R"("TableName":"Users","IndexName":"by-email","KeyConditionExpression":"email = :e","ExpressionAttributeValues":{":e":{"S":")";
        Json r = co_await d.ok("Query", "{" + byEmail + R"(u7@example.com"}}})");
        EXPECT_EQ(column(r, "pk"), std::vector<std::string>{"user-7"});
        EXPECT_EQ(json(at(r, "ScannedCount")), "1");
        EXPECT_EQ(count(co_await d.ok("Query", "{" + byEmail + R"(nobody@example.com"}}})")), 0u);

        // An index with a range key returns its partition in that order, on
        // however many shards the items live.
        const std::string byOrg =
            R"("TableName":"Users","IndexName":"by-org","KeyConditionExpression":"org = :o","ExpressionAttributeValues":{":o":{"S":"acme"}})";
        r = co_await d.ok("Query", "{" + byOrg + "}");
        std::vector<std::string> joined = column(r, "joined");
        EXPECT_EQ(joined.size(), 20u);  // "sparse" is not there
        EXPECT_TRUE(std::is_sorted(joined.begin(), joined.end(), [](const std::string& a, const std::string& b) {
            return std::stod(a) < std::stod(b);
        }));
        for (const bool forward : {true, false}) {
            std::vector<std::string> expected = joined;
            if (!forward) {
                std::reverse(expected.begin(), expected.end());
            }
            for (int limit : {1, 3, 19, 20, 21}) {
                const auto paged = co_await allPages(d, "Query",
                                                     "{" + byOrg + ",\"Limit\":" + std::to_string(limit) +
                                                         ",\"ScanIndexForward\":" + (forward ? "true" : "false"),
                                                     "joined");
                EXPECT_EQ(paged, expected) << "limit " << limit << (forward ? " forward" : " reverse");
            }
        }
        r = co_await d.ok("Query", "{" + byOrg + R"(,"Limit":1})");
        EXPECT_EQ(json(at(r, "LastEvaluatedKey")), R"({"org":{"S":"acme"},"joined":{"N":"943"},"pk":{"S":"user-57"}})");
        r = co_await d.ok(
            "Query",
            R"({"TableName":"Users","IndexName":"by-org","KeyConditionExpression":"org = :o AND joined BETWEEN :a AND :b",)"
            R"("ExpressionAttributeValues":{":o":{"S":"acme"},":a":{"N":"990"},":b":{"N":"1000"}}})");
        EXPECT_EQ(column(r, "joined"), (std::vector<std::string>{"991", "994", "997", "1000"}));
        r = co_await d.ok("Query", R"({"TableName":"Users","IndexName":"by-org","KeyConditionExpression":"org = :o",)"
                                   R"j("FilterExpression":"begins_with(email, :p)","Select":"COUNT",)j"
                                   R"("ExpressionAttributeValues":{":o":{"S":"acme"},":p":{"S":"u1"}}})");
        EXPECT_EQ(json(r), R"({"Count":3,"ScannedCount":20})");  // u12, u15, u18

        // The index follows its item: changed, moved out, deleted.
        (void)co_await d.ok("UpdateItem",
                            R"({"TableName":"Users","Key":{"pk":{"S":"user-7"}},"UpdateExpression":"SET email = :e",)"
                            R"("ExpressionAttributeValues":{":e":{"S":"seven@example.com"}}})");
        EXPECT_EQ(count(co_await d.ok("Query", "{" + byEmail + R"(u7@example.com"}}})")), 0u);
        EXPECT_EQ(column(co_await d.ok("Query", "{" + byEmail + R"(seven@example.com"}}})"), "pk"),
                  std::vector<std::string>{"user-7"});
        (void)co_await d.ok("UpdateItem",
                            R"({"TableName":"Users","Key":{"pk":{"S":"user-7"}},"UpdateExpression":"REMOVE email"})");
        EXPECT_EQ(count(co_await d.ok("Query", "{" + byEmail + R"(seven@example.com"}}})")), 0u);
        (void)co_await d.ok("DeleteItem", R"({"TableName":"Users","Key":{"pk":{"S":"user-0"}}})");
        EXPECT_EQ(count(co_await d.ok("Query", "{" + byOrg + "}")), 19u);

        // Scanning an index returns exactly the items that are in it.
        size_t pages = 0;
        const auto scanned =
            co_await allPages(d, "Scan", R"({"TableName":"Users","IndexName":"by-email","Limit":7)", "pk", &pages);
        EXPECT_EQ(scanned.size(), 58u);  // 60, less user-7 (no email now) and user-0 (deleted)
        EXPECT_EQ(std::set<std::string>(scanned.begin(), scanned.end()).size(), 58u);
        EXPECT_GE(pages, 9u);

        // Index key attributes must have the declared type; reads have rules too.
        EXPECT_EQ(co_await d.error("PutItem", R"({"TableName":"Users","Item":{"pk":{"S":"bad"},"email":{"N":"5"}}})"),
                  "ValidationException: One or more parameter values were invalid: Type mismatch for Index Key email "
                  "Expected: S Actual: N IndexName: by-email");
        EXPECT_EQ(
            co_await d.error("UpdateItem",
                             R"({"TableName":"Users","Key":{"pk":{"S":"user-9"}},"UpdateExpression":"SET joined = :j",)"
                             R"("ExpressionAttributeValues":{":j":{"S":"yesterday"}}})"),
            "ValidationException: The update expression attempted to update the secondary index key to unsupported "
            "type");
        EXPECT_EQ(co_await d.error("Query", "{" + byOrg + R"(,"ConsistentRead":true})"),
                  "ValidationException: Consistent reads are not supported on global secondary indexes");
        EXPECT_EQ(
            co_await d.error("Query", R"({"TableName":"Users","IndexName":"nope","KeyConditionExpression":"a = :a",)"
                                      R"("ExpressionAttributeValues":{":a":{"S":"x"}}})"),
            "ValidationException: The table does not have the specified index: nope");
        EXPECT_EQ(co_await d.error("Query", "{" + byOrg + R"(,"ExclusiveStartKey":{"pk":{"S":"user-3"}}})"),
                  "ValidationException: The provided starting key is invalid");
    });
}

SEASTAR_TEST_F(TableProtocolTest, ScanReadsTheWholeTableAcrossShards) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Scanned", "S", "N", kNoIndexes);
        std::set<std::string> written;
        for (int p = 0; p < 40; ++p) {
            for (int s = 0; s < 3; ++s) {
                const std::string id = "p" + std::to_string(p) + "#" + std::to_string(s);
                written.insert(id);
                (void)co_await d.ok("PutItem", obj({{"TableName", str("Scanned")},
                                                    {"Item", obj({{"pk", S("p" + std::to_string(p))},
                                                                  {"sk", N(s)},
                                                                  {"id", S(id)},
                                                                  {"even", N(p % 2)}})}}));
            }
        }
        if (timestar::shardCount() >= 2) {
            // The table really is split.
            const auto perShard = co_await d.stores->map([](DocStore& s) { return s.tables().stats().writes; });
            EXPECT_GT(*std::min_element(perShard.begin(), perShard.end()), 0u);
        }

        Json r = co_await d.ok("Scan", R"({"TableName":"Scanned"})");
        EXPECT_EQ(json(at(r, "Count")), "120");
        EXPECT_FALSE(has(r, "LastEvaluatedKey"));

        // Every page size returns every item exactly once, and the pages
        // follow one order whatever their size.
        std::vector<std::string> reference;
        for (int limit : {1, 7, 50, 119, 120, 121, 1000}) {
            size_t pages = 0;
            const auto ids = co_await allPages(d, "Scan", R"({"TableName":"Scanned","Limit":)" + std::to_string(limit),
                                               "id", &pages);
            EXPECT_EQ(ids.size(), 120u) << "limit " << limit;
            EXPECT_EQ(std::set<std::string>(ids.begin(), ids.end()), written) << "limit " << limit;
            if (reference.empty()) {
                reference = ids;
            }
            EXPECT_EQ(ids, reference) << "limit " << limit;
        }

        // A filter does not change what is examined.
        r = co_await d.ok("Scan", R"({"TableName":"Scanned","FilterExpression":"even = :one AND sk > :zero",)"
                                  R"("ExpressionAttributeValues":{":one":{"N":"1"},":zero":{"N":"0"}}})");
        EXPECT_EQ(json(at(r, "Count")), "40");
        EXPECT_EQ(json(at(r, "ScannedCount")), "120");
        const auto filtered = co_await allPages(
            d, "Scan",
            R"({"TableName":"Scanned","Limit":11,"FilterExpression":"even = :one","ExpressionAttributeValues":{":one":{"N":"1"}})",
            "id");
        EXPECT_EQ(filtered.size(), 60u);

        r = co_await d.ok("Scan", R"({"TableName":"Scanned","Select":"COUNT"})");
        EXPECT_EQ(json(r), R"({"Count":120,"ScannedCount":120})");
        EXPECT_NE((co_await d.error("Scan", R"({"TableName":"Scanned","Segment":0,"TotalSegments":4})"))
                      .find("Parallel scan"),
                  std::string::npos);
    });
}

SEASTAR_TEST_F(TableProtocolTest, Batches) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Left", "S", "", kNoIndexes);
        co_await d.createTable("Right", "S", "N", kNoIndexes);
        std::string puts;
        for (int i = 0; i < 12; ++i) {
            puts.append(puts.empty() ? "" : ",");
            puts.append(R"({"PutRequest":{"Item":{"pk":{"S":"l)" + std::to_string(i) + R"("},"v":{"N":")" +
                        std::to_string(i) + R"("}}}})");
        }
        Json r =
            co_await d.ok("BatchWriteItem", R"({"RequestItems":{"Left":[)" + puts +
                                                R"(],"Right":[{"PutRequest":{"Item":{"pk":{"S":"r"},"sk":{"N":"1"}}}},)"
                                                R"({"PutRequest":{"Item":{"pk":{"S":"r"},"sk":{"N":"2"}}}}]}})");
        EXPECT_EQ(json(r), R"({"UnprocessedItems":{}})");
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Left"})")), 12u);

        r = co_await d.ok(
            "BatchGetItem",
            R"({"RequestItems":{"Left":{"Keys":[{"pk":{"S":"l3"}},{"pk":{"S":"l11"}},{"pk":{"S":"missing"}}],)"
            R"("ProjectionExpression":"v"},"Right":{"Keys":[{"pk":{"S":"r"},"sk":{"N":"2"}}]}}})");
        std::vector<std::string> left = column(parse("{\"Items\":" + json(at(at(r, "Responses"), "Left")) + "}"), "v");
        std::sort(left.begin(), left.end());
        EXPECT_EQ(left, (std::vector<std::string>{"11", "3"}));
        EXPECT_EQ(json(at(at(r, "Responses"), "Right")), R"([{"pk":{"S":"r"},"sk":{"N":"2"}}])");
        EXPECT_EQ(json(at(r, "UnprocessedKeys")), "{}");

        r = co_await d.ok(
            "BatchWriteItem",
            R"({"RequestItems":{"Left":[{"DeleteRequest":{"Key":{"pk":{"S":"l0"}}}},)"
            R"({"DeleteRequest":{"Key":{"pk":{"S":"l1"}}}},{"PutRequest":{"Item":{"pk":{"S":"new"}}}}]}})");
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Left"})")), 11u);

        EXPECT_EQ(
            co_await d.error("BatchWriteItem", R"({"RequestItems":{"Left":[{"PutRequest":{"Item":{"pk":{"S":"dup"}}}},)"
                                               R"({"DeleteRequest":{"Key":{"pk":{"S":"dup"}}}}]}})"),
            "ValidationException: Provided list of item keys contains duplicates");
        EXPECT_EQ(co_await d.error("BatchGetItem",
                                   R"({"RequestItems":{"Left":{"Keys":[{"pk":{"S":"a"}},{"pk":{"S":"a"}}]}}})"),
                  "ValidationException: Provided list of item keys contains duplicates");
        EXPECT_EQ(co_await d.error("BatchGetItem", R"({"RequestItems":{"Nope":{"Keys":[{"pk":{"S":"a"}}]}}})"),
                  "ResourceNotFoundException: Cannot do operations on a non-existent table");
        std::string many;
        for (int i = 0; i < 26; ++i) {
            many.append(many.empty() ? "" : ",");
            many.append(R"({"PutRequest":{"Item":{"pk":{"S":"m)" + std::to_string(i) + R"("}}}})");
        }
        EXPECT_EQ(co_await d.error("BatchWriteItem", R"({"RequestItems":{"Left":[)" + many + "]}}"),
                  "ValidationException: Too many items requested for the BatchWriteItem call");
    });
}

SEASTAR_TEST_F(TableProtocolTest, TransactionsAreAllOrNothing) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Accounts", "S", "", withIndexes(def("owner", "S"), gsi("by-owner", "owner")));
        co_await d.createTable("Ledger", "S", "N", kNoIndexes);
        // Accounts on (very likely) every shard.
        for (int i = 0; i < 16; ++i) {
            (void)co_await d.ok("PutItem", obj({{"TableName", str("Accounts")},
                                                {"Item", obj({{"pk", S("acct-" + std::to_string(i))},
                                                              {"balance", N(100)},
                                                              {"owner", S("o" + std::to_string(i % 2))}})}}));
        }
        auto transfer = [](int from, int to, int amount, int entry) {
            return R"({"TransactItems":[)"
                   R"({"Update":{"TableName":"Accounts","Key":{"pk":{"S":"acct-)" +
                   std::to_string(from) +
                   R"("}},"UpdateExpression":"SET balance = balance - :a","ConditionExpression":"balance >= :a",)"
                   R"("ExpressionAttributeValues":{":a":{"N":")" +
                   std::to_string(amount) +
                   R"("}}}},)"
                   R"({"Update":{"TableName":"Accounts","Key":{"pk":{"S":"acct-)" +
                   std::to_string(to) +
                   R"j("}},"UpdateExpression":"SET balance = balance + :a","ConditionExpression":"attribute_exists(pk)",)j"
                   R"("ExpressionAttributeValues":{":a":{"N":")" +
                   std::to_string(amount) +
                   R"("}}}},)"
                   R"({"Put":{"TableName":"Ledger","Item":{"pk":{"S":"ledger"},"sk":{"N":")" +
                   std::to_string(entry) + R"("},"amount":{"N":")" + std::to_string(amount) +
                   R"j("}},"ConditionExpression":"attribute_not_exists(pk)"}}]})j";
        };
        auto balance = [&](int account) -> seastar::future<std::string> {
            const Json r = co_await d.ok(
                "GetItem", R"({"TableName":"Accounts","Key":{"pk":{"S":"acct-)" + std::to_string(account) + R"("}}})");
            co_return json(at(at(at(r, "Item"), "balance"), "N"));
        };
        auto total = [&]() -> seastar::future<double> {
            const Json r = co_await d.ok("Scan", R"({"TableName":"Accounts"})");
            double sum = 0;
            for (const auto& b : column(r, "balance")) {
                sum += std::stod(b);
            }
            co_return sum;
        };

        // Sixteen transfers round the ring: every pair of neighbouring shards is exercised.
        for (int i = 0; i < 16; ++i) {
            EXPECT_EQ(json(co_await d.ok("TransactWriteItems", transfer(i, (i + 1) % 16, 30 + i, i))), "{}");
        }
        EXPECT_EQ(co_await total(), 1600.0);
        EXPECT_EQ(co_await balance(0), "\"115\"");  // -30, +45
        EXPECT_EQ(count(co_await d.ok("Query", R"({"TableName":"Ledger","KeyConditionExpression":"pk = :p",)"
                                               R"("ExpressionAttributeValues":{":p":{"S":"ledger"}}})")),
                  16u);

        // One failing condition cancels the lot, and says which.
        auto cancelled = co_await d.call("TransactWriteItems", transfer(1, 2, 100000, 99));
        EXPECT_EQ(cancelled.status, 400);
        const Json reasons = parse(cancelled.body);
        EXPECT_NE(json(at(reasons, "__type")).find("TransactionCanceledException"), std::string::npos);
        EXPECT_EQ(json(at(reasons, "message")),
                  R"("Transaction cancelled, please refer cancellation reasons for specific reasons )"
                  R"([ConditionalCheckFailed, None, None]")");
        EXPECT_EQ(
            json(at(reasons, "CancellationReasons")),
            R"([{"Code":"ConditionalCheckFailed","Message":"The conditional request failed"},{"Code":"None"},{"Code":"None"}])");
        EXPECT_EQ(co_await total(), 1600.0);
        EXPECT_FALSE(has(
            co_await d.ok("GetItem", R"({"TableName":"Ledger","Key":{"pk":{"S":"ledger"},"sk":{"N":"99"}}})"), "Item"));

        // A reused ledger entry fails the third action; the first two are not applied.
        const std::string before1 = co_await balance(3);
        cancelled = co_await d.call("TransactWriteItems", transfer(3, 4, 1, 0));
        EXPECT_EQ(
            json(at(parse(cancelled.body), "CancellationReasons")),
            R"([{"Code":"None"},{"Code":"None"},{"Code":"ConditionalCheckFailed","Message":"The conditional request failed"}])");
        EXPECT_EQ(co_await balance(3), before1);

        // ConditionCheck guards without writing; Delete takes part; the old item can be returned.
        EXPECT_EQ(
            json(co_await d.ok(
                "TransactWriteItems",
                R"({"TransactItems":[{"ConditionCheck":{"TableName":"Accounts","Key":{"pk":{"S":"acct-5"}},)"
                R"j("ConditionExpression":"attribute_exists(balance)"}},)j"
                R"({"Delete":{"TableName":"Accounts","Key":{"pk":{"S":"acct-6"}}}},)"
                R"({"Put":{"TableName":"Accounts","Item":{"pk":{"S":"acct-new"},"balance":{"N":"0"},"owner":{"S":"o9"}}}}]})")),
            "{}");
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Accounts","Key":{"pk":{"S":"acct-6"}}})"), "Item"));
        // Index entries are part of the transaction.
        EXPECT_EQ(count(co_await d.ok(
                      "Query",
                      R"({"TableName":"Accounts","IndexName":"by-owner","KeyConditionExpression":"#o = :o",)"
                      R"("ExpressionAttributeNames":{"#o":"owner"},"ExpressionAttributeValues":{":o":{"S":"o9"}}})")),
                  1u);
        EXPECT_EQ(count(co_await d.ok(
                      "Query",
                      R"({"TableName":"Accounts","IndexName":"by-owner","KeyConditionExpression":"#o = :o",)"
                      R"("ExpressionAttributeNames":{"#o":"owner"},"ExpressionAttributeValues":{":o":{"S":"o0"}}})")),
                  7u);  // eight even accounts, less acct-6

        cancelled = co_await d.call(
            "TransactWriteItems",
            R"({"TransactItems":[{"ConditionCheck":{"TableName":"Accounts","Key":{"pk":{"S":"acct-5"}},)"
            R"j("ConditionExpression":"attribute_not_exists(pk)","ReturnValuesOnConditionCheckFailure":"ALL_OLD"}}]})j");
        EXPECT_NE(json(at(parse(cancelled.body), "CancellationReasons")).find(R"("Item":{"pk":{"S":"acct-5"})"),
                  std::string::npos);

        EXPECT_EQ(
            co_await d.error("TransactWriteItems",
                             R"({"TransactItems":[{"Delete":{"TableName":"Accounts","Key":{"pk":{"S":"acct-1"}}}},)"
                             R"({"Put":{"TableName":"Accounts","Item":{"pk":{"S":"acct-1"}}}}]})"),
            "ValidationException: Transaction request cannot include multiple operations on one item");
        EXPECT_NE(
            (co_await d.error("TransactGetItems", R"({"TransactItems":[]})")).find("TransactGetItems is not supported"),
            std::string::npos);

        const uint64_t open = co_await d.stores->map_reduce0([](DocStore& s) { return s.tables().openTransactions(); },
                                                             uint64_t{0}, std::plus<uint64_t>());
        EXPECT_EQ(open, 0u);
        const uint64_t locks = co_await d.stores->map_reduce0([](DocStore& s) { return s.activePartitionLocks(); },
                                                              uint64_t{0}, std::plus<uint64_t>());
        EXPECT_EQ(locks, 0u);
    });
}

// A transaction that was decided (its intent is durable) but had not been
// applied when the process died is completed at the next start, on whichever
// shards its items belong to.
SEASTAR_TEST_F(TableProtocolTest, ADecidedTransactionIsCompletedAfterARestart) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Recover", "S", "", withIndexes(def("tag", "S"), gsi("by-tag", "tag")));
        (void)co_await d.ok("PutItem", R"({"TableName":"Recover","Item":{"pk":{"S":"stale"},"tag":{"S":"old"}}})");

        // What the prepare phase would have staged for: put a0..a7, delete "stale".
        table::TableOps ops(*d.stores);
        const table::SchemaPtr schema = ops.find("default", "Recover");
        CO_ASSERT(schema);
        std::vector<table::StagedWrite> staged;
        std::set<unsigned> shards;
        for (int i = 0; i < 8; ++i) {
            table::AttrValue item = table::AttrValue::ofMap();
            item.set("pk", table::AttrValue::ofString("a" + std::to_string(i)));
            item.set("tag", table::AttrValue::ofString("new"));
            const auto key = table::itemKeyFrom(*schema, item, false);
            CO_ASSERT(key.has_value());
            std::string payload;
            table::appendStoredItem(payload, item);
            timestar::index::IndexWriteBatch batch;
            batch.put(key->key, encodeValue(ValueFormat::JsonDoc, 1, payload));
            batch.put(*table::indexEntryKey(*schema, schema->indexes[0], item, key->key),
                      table::indexEntryValue(key->key));
            table::StagedWrite write;
            write.vshard = key->vshard;
            batch.serializeTo(write.batch);
            staged.push_back(std::move(write));
            shards.insert(table::TableOps::shardOf(*key));
        }
        {
            table::AttrValue stale = table::AttrValue::ofMap();
            stale.set("pk", table::AttrValue::ofString("stale"));
            stale.set("tag", table::AttrValue::ofString("old"));
            const auto key = table::itemKeyFrom(*schema, stale, false);
            timestar::index::IndexWriteBatch batch;
            batch.remove(key->key);
            batch.remove(*table::indexEntryKey(*schema, schema->indexes[0], stale, key->key));
            table::StagedWrite write;
            write.vshard = key->vshard;
            batch.serializeTo(write.batch);
            staged.push_back(std::move(write));
        }
        if (timestar::shardCount() >= 2) {
            EXPECT_GE(shards.size(), 2u);
        }
        // The intent survives a round trip through its record format.
        const std::string record = table::TableStore::encodeIntent(staged);
        const auto decoded = table::TableStore::decodeIntent(record);
        CO_ASSERT(decoded.has_value() && decoded->size() == staged.size());
        EXPECT_EQ((*decoded)[3].batch, staged[3].batch);
        EXPECT_FALSE(table::TableStore::decodeIntent(record.substr(0, record.size() - 1)).has_value());

        // Durable intent, nothing applied, then the process "dies".
        const unsigned home = timestar::shardCount() - 1;
        co_await d.stores->invoke_on(home,
                                     [&record](DocStore& s) { return s.tables().writeIntent(0xFEEDFACE, record); });
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Recover","Key":{"pk":{"S":"a3"}}})"), "Item"));

        co_await d.restart();

        for (int i = 0; i < 8; ++i) {
            const Json r = co_await d.ok(
                "GetItem", R"({"TableName":"Recover","Key":{"pk":{"S":"a)" + std::to_string(i) + R"("}}})");
            EXPECT_EQ(json(at(r, "Item")), R"({"pk":{"S":"a)" + std::to_string(i) + R"("},"tag":{"S":"new"}})");
        }
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Recover","Key":{"pk":{"S":"stale"}}})"), "Item"));
        const std::string byTag =
            R"({"TableName":"Recover","IndexName":"by-tag","KeyConditionExpression":"tag = :t","ExpressionAttributeValues":{":t":{"S":")";
        EXPECT_EQ(count(co_await d.ok("Query", byTag + R"(new"}}})")), 8u);
        EXPECT_EQ(count(co_await d.ok("Query", byTag + R"(old"}}})")), 0u);
        // The intent is gone: a second restart has nothing to replay.
        const uint64_t intents = co_await d.stores->map_reduce0(
            [](DocStore& s) { return s.tables().pendingIntents().then([](auto v) { return uint64_t{v.size()}; }); },
            uint64_t{0}, std::plus<uint64_t>());
        EXPECT_EQ(intents, 0u);
    });
}

SEASTAR_TEST_F(TableProtocolTest, AnExpiredItemDoesNotExist) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        const int64_t now = 1'800'000'000;  // seconds
        co_await d.setClock(now * 1000);
        co_await d.createTable("Sessions", "S", "", withIndexes(def("user", "S"), gsi("by-user", "user")));
        EXPECT_EQ(json(co_await d.ok("DescribeTimeToLive", R"({"TableName":"Sessions"})")),
                  R"({"TimeToLiveDescription":{"TimeToLiveStatus":"DISABLED"}})");
        const std::string enable =
            R"({"TableName":"Sessions","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"expires"}})";
        EXPECT_EQ(json(co_await d.ok("UpdateTimeToLive", enable)),
                  R"({"TimeToLiveSpecification":{"AttributeName":"expires","Enabled":true}})");
        EXPECT_EQ(co_await d.error("UpdateTimeToLive", enable), "ValidationException: TimeToLive is already enabled");
        EXPECT_EQ(json(co_await d.ok("DescribeTimeToLive", R"({"TableName":"Sessions"})")),
                  R"({"TimeToLiveDescription":{"AttributeName":"expires","TimeToLiveStatus":"ENABLED"}})");

        auto put = [&](std::string id, std::string expires) {
            return d.ok("PutItem", obj({{"TableName", str("Sessions")},
                                        {"Item", obj({{"pk", S(id)}, {"user", S("u")}, {"expires", expires}})}}));
        };
        (void)co_await put("live", N(static_cast<double>(now + 60)));
        (void)co_await put("soon", N(static_cast<double>(now + 10)));
        (void)co_await put("past", N(static_cast<double>(now - 5)));
        (void)co_await put("ancient", N(1000));  // more than five years back: not a deadline
        (void)co_await put("zero", N(0));
        (void)co_await put("text", S("not a time"));
        (void)co_await d.ok("PutItem", R"({"TableName":"Sessions","Item":{"pk":{"S":"none"},"user":{"S":"u"}}})");

        auto visible = [&]() -> seastar::future<std::vector<std::string>> {
            auto ids = column(co_await d.ok("Scan", R"({"TableName":"Sessions"})"), "pk");
            std::sort(ids.begin(), ids.end());
            co_return ids;
        };
        const std::string byUser =
            R"({"TableName":"Sessions","IndexName":"by-user","KeyConditionExpression":"#u = :u",)"
            R"("ExpressionAttributeNames":{"#u":"user"},"ExpressionAttributeValues":{":u":{"S":"u"}}})";
        EXPECT_EQ(co_await visible(), (std::vector<std::string>{"ancient", "live", "none", "soon", "text", "zero"}));
        EXPECT_EQ(count(co_await d.ok("Query", byUser)), 6u);
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Sessions","Key":{"pk":{"S":"past"}}})"), "Item"));

        // Time passes: "soon" goes, at the second its deadline says.
        co_await d.setClock((now + 9) * 1000);
        EXPECT_TRUE(has(co_await d.ok("GetItem", R"({"TableName":"Sessions","Key":{"pk":{"S":"soon"}}})"), "Item"));
        co_await d.setClock((now + 10) * 1000);
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Sessions","Key":{"pk":{"S":"soon"}}})"), "Item"));
        EXPECT_EQ(co_await visible(), (std::vector<std::string>{"ancient", "live", "none", "text", "zero"}));
        EXPECT_EQ(count(co_await d.ok("Query", byUser)), 5u);

        // For a condition, too: "create if absent" succeeds over an expired
        // item, and an update starts from nothing.
        EXPECT_EQ(json(co_await d.ok(
                      "PutItem", R"({"TableName":"Sessions","Item":{"pk":{"S":"past"},"user":{"S":"v"}},)"
                                 R"j("ConditionExpression":"attribute_not_exists(pk)","ReturnValues":"ALL_OLD"})j")),
                  "{}");
        Json r = co_await d.ok("UpdateItem",
                               R"({"TableName":"Sessions","Key":{"pk":{"S":"soon"}},"UpdateExpression":"SET n = :n",)"
                               R"("ExpressionAttributeValues":{":n":{"N":"1"}},"ReturnValues":"ALL_NEW"})");
        EXPECT_EQ(json(at(r, "Attributes")), R"({"pk":{"S":"soon"},"n":{"N":"1"}})");
        // "past" now belongs to another user and "soon" to none; their old
        // entries went with the expired items they pointed at.
        EXPECT_EQ(count(co_await d.ok("Query", byUser)), 5u);

        // The sweep removes what expired, and its index entries, for good.
        co_await d.setClock((now + 100) * 1000);
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Sessions","Key":{"pk":{"S":"live"}}})"), "Item"));
        const uint64_t swept = co_await d.stores->map_reduce0([](DocStore& s) { return s.tables().sweepExpired(); },
                                                              uint64_t{0}, std::plus<uint64_t>());
        EXPECT_EQ(swept, 1u);             // "live"
        co_await d.setClock(now * 1000);  // even with the clock put back it is gone
        EXPECT_FALSE(has(co_await d.ok("GetItem", R"({"TableName":"Sessions","Key":{"pk":{"S":"live"}}})"), "Item"));
        EXPECT_EQ(count(co_await d.ok("Query", byUser)), 4u);  // ancient, none, text, zero
        EXPECT_EQ(co_await visible(), (std::vector<std::string>{"ancient", "none", "past", "soon", "text", "zero"}));

        const std::string disable =
            R"({"TableName":"Sessions","TimeToLiveSpecification":{"Enabled":false,"AttributeName":"expires"}})";
        (void)co_await d.ok("UpdateTimeToLive", disable);
        EXPECT_EQ(co_await d.error("UpdateTimeToLive", disable), "ValidationException: TimeToLive is already disabled");
    });
}

SEASTAR_TEST_F(TableProtocolTest, EverythingSurvivesARestart) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Durable", "S", "N", withIndexes(def("g", "S"), gsi("by-g", "g")));
        co_await d.createTable("Dropped", "S", "", kNoIndexes);
        (void)co_await d.ok(
            "UpdateTimeToLive",
            R"({"TableName":"Durable","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}})");
        for (int i = 0; i < 30; ++i) {
            (void)co_await d.ok(
                "PutItem",
                obj({{"TableName", str("Durable")},
                     {"Item",
                      obj({{"pk", S("p" + std::to_string(i % 10))}, {"sk", N(i)}, {"g", S(i % 2 ? "x" : "y")}})}}));
        }
        (void)co_await d.ok("PutItem", R"({"TableName":"Dropped","Item":{"pk":{"S":"gone"}}})");
        (void)co_await d.ok("DeleteTable", R"({"TableName":"Dropped"})");
        const std::string describedBefore = json(co_await d.ok("DescribeTable", R"({"TableName":"Durable"})"));

        co_await d.restart();

        EXPECT_EQ(json(co_await d.ok("ListTables", "{}")), R"({"TableNames":["Durable"]})");
        EXPECT_EQ(json(co_await d.ok("DescribeTable", R"({"TableName":"Durable"})")), describedBefore);
        EXPECT_EQ(json(co_await d.ok("DescribeTimeToLive", R"({"TableName":"Durable"})")),
                  R"({"TimeToLiveDescription":{"AttributeName":"ttl","TimeToLiveStatus":"ENABLED"}})");
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Durable"})")), 30u);
        EXPECT_EQ(count(co_await d.ok("Query",
                                      R"({"TableName":"Durable","IndexName":"by-g","KeyConditionExpression":"g = :g",)"
                                      R"("ExpressionAttributeValues":{":g":{"S":"x"}}})")),
                  15u);
        // Every shard holds the same catalogue.
        const auto catalogues = co_await d.stores->map([](DocStore& s) {
            auto c = s.tables().encodedCatalogue();
            std::sort(c.begin(), c.end());
            return c;
        });
        for (const auto& catalogue : catalogues) {
            EXPECT_EQ(catalogue, catalogues.front());
            EXPECT_EQ(catalogue.size(), 1u);
        }
        // A new table gets a new id, not the dropped one's.
        co_await d.createTable("Dropped", "S", "", kNoIndexes);
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Dropped"})")), 0u);
    });
}

// A shard whose catalogue disagrees with shard 0's (a crash in the middle of
// CreateTable or DeleteTable) is brought into line at start-up.
SEASTAR_TEST_F(TableProtocolTest, ShardZeroDecidesWhichTablesExist) {
    if (!multiShard()) {
        co_return;
    }
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Agreed", "S", "", kNoIndexes);
        (void)co_await d.ok("PutItem", R"({"TableName":"Agreed","Item":{"pk":{"S":"x"}}})");
        // Shard 1 alone thinks there is a table "Orphan"; shard 0 alone has "Half".
        table::TableSchema orphan;
        orphan.id = 900;
        orphan.ns = "default";
        orphan.name = "Orphan";
        orphan.hash = {"pk", table::KeyType::String};
        co_await d.stores->invoke_on(1, [orphan](DocStore& s) { return s.tables().install(orphan); });
        table::TableSchema half = orphan;
        half.id = 901;
        half.name = "Half";
        co_await d.stores->invoke_on(0, [half](DocStore& s) { return s.tables().install(half); });

        co_await d.restart();

        EXPECT_EQ(json(co_await d.ok("ListTables", "{}")), R"({"TableNames":["Agreed","Half"]})");
        const auto names = co_await d.stores->map([](DocStore& s) {
            std::vector<std::string> out;
            for (const auto& schema : s.tables().list("default")) {
                out.push_back(schema->name);
            }
            return out;
        });
        for (const auto& shardNames : names) {
            EXPECT_EQ(shardNames, (std::vector<std::string>{"Agreed", "Half"}));
        }
        EXPECT_EQ(json(co_await d.ok("PutItem", R"({"TableName":"Half","Item":{"pk":{"S":"works"}}})")), "{}");
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Agreed"})")), 1u);
    });
}

SEASTAR_TEST_F(TableProtocolTest, AnIndexAddedLaterCoversTheItemsAlreadyThere) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Late", "S", "", kNoIndexes);
        for (int i = 0; i < 40; ++i) {
            (void)co_await d.ok(
                "PutItem",
                obj({{"TableName", str("Late")},
                     {"Item", obj({{"pk", S("i" + std::to_string(i))}, {"colour", S(i % 4 == 0 ? "red" : "blue")}})}}));
        }
        const std::string byColour =
            R"({"TableName":"Late","IndexName":"by-colour","KeyConditionExpression":"colour = :c",)"
            R"("ExpressionAttributeValues":{":c":{"S":"red"}}})";
        EXPECT_EQ(co_await d.error("Query", byColour),
                  "ValidationException: The table does not have the specified index: by-colour");

        const Json updated = co_await d.ok(
            "UpdateTable",
            R"({"TableName":"Late","AttributeDefinitions":[{"AttributeName":"colour","AttributeType":"S"}],)"
            R"("GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"by-colour",)"
            R"("KeySchema":[{"AttributeName":"colour","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]})");
        EXPECT_NE(json(at(at(updated, "TableDescription"), "GlobalSecondaryIndexes")).find(R"("IndexStatus":"ACTIVE")"),
                  std::string::npos);
        EXPECT_EQ(count(co_await d.ok("Query", byColour)), 10u);
        // And it is maintained from then on.
        (void)co_await d.ok("PutItem", R"({"TableName":"Late","Item":{"pk":{"S":"new"},"colour":{"S":"red"}}})");
        (void)co_await d.ok("DeleteItem", R"({"TableName":"Late","Key":{"pk":{"S":"i0"}}})");
        EXPECT_EQ(count(co_await d.ok("Query", byColour)), 10u);
        co_await d.restart();
        EXPECT_EQ(count(co_await d.ok("Query", byColour)), 10u);

        EXPECT_NE(
            (co_await d.error(
                 "UpdateTable",
                 R"({"TableName":"Late","AttributeDefinitions":[{"AttributeName":"colour","AttributeType":"S"}],)"
                 R"("GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"by-colour",)"
                 R"("KeySchema":[{"AttributeName":"colour","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]})"))
                .find("already exists"),
            std::string::npos);

        (void)co_await d.ok(
            "UpdateTable",
            R"({"TableName":"Late","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"by-colour"}}]})");
        EXPECT_EQ(co_await d.error("Query", byColour),
                  "ValidationException: The table does not have the specified index: by-colour");
        EXPECT_EQ(count(co_await d.ok("Scan", R"({"TableName":"Late"})")), 40u);
        const uint64_t entries = co_await d.stores->map_reduce0(
            [](DocStore& s) -> seastar::future<uint64_t> {
                uint64_t n = 0;
                co_await s.lsm().scanRange(std::string(1, table::kTagIndex), std::string(1, '\x22'),
                                           [&n](std::string_view, std::string_view) {
                                               ++n;
                                               return true;
                                           });
                co_return n;
            },
            uint64_t{0}, std::plus<uint64_t>());
        EXPECT_EQ(entries, 0u);
    });
}

// dynamoose sends AttributesToGet in BatchGetItem; iot-core's timeseries
// writer sends booleans as strings.
SEASTAR_TEST_F(TableProtocolTest, AttributesToGetAndBooleansSpelledAsStrings) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Plain", "S", "", kNoIndexes);
        const std::string key = R"("TableName":"Plain","Key":{"pk":{"S":"a"}})";
        auto expectBody = [&](std::string operation, std::string body, std::string expected) -> seastar::future<> {
            EXPECT_EQ((co_await d.call(operation, body)).body, expected) << operation << " " << body;
        };
        auto expectError = [&](std::string operation, std::string body, std::string_view message) -> seastar::future<> {
            const std::string err = co_await d.error(operation, body);
            EXPECT_NE(err.find(message), std::string::npos) << operation << " " << body << ": " << err;
        };
        co_await expectBody("PutItem",
                            R"({"TableName":"Plain","Item":{"pk":{"S":"a"},"t":{"BOOL":"true"},"f":{"BOOL":"False"},)"
                            R"("z":{"NULL":"true"},"m.n":{"L":[{"BOOL":"false"}]},"m":{"M":{"n":{"S":"nested"}}}}})",
                            "{}");
        co_await expectBody("GetItem", "{" + key + R"(,"AttributesToGet":["t"]})", R"({"Item":{"t":{"BOOL":true}}})");
        co_await expectBody("GetItem", "{" + key + R"(,"AttributesToGet":["f"]})", R"({"Item":{"f":{"BOOL":false}}})");
        co_await expectBody("GetItem", "{" + key + R"(,"AttributesToGet":["z","nope"]})",
                            R"({"Item":{"z":{"NULL":true}}})");
        // A name, never a path.
        co_await expectBody("GetItem", "{" + key + R"(,"AttributesToGet":["m.n"]})",
                            R"({"Item":{"m.n":{"L":[{"BOOL":false}]}}})");
        co_await expectBody("BatchGetItem",
                            R"({"RequestItems":{"Plain":{"Keys":[{"pk":{"S":"a"}}],"AttributesToGet":["t"]}}})",
                            R"({"Responses":{"Plain":[{"t":{"BOOL":true}}]},"UnprocessedKeys":{}})");
        co_await expectBody("Scan", R"({"TableName":"Plain","AttributesToGet":["t"]})",
                            R"({"Items":[{"t":{"BOOL":true}}],"Count":1,"ScannedCount":1})");
        co_await expectError("GetItem", "{" + key + R"(,"AttributesToGet":["t","t"]})", "two attributes with the same");
        co_await expectError("GetItem", "{" + key + R"(,"AttributesToGet":["t"],"ProjectionExpression":"t"})",
                             "Can not use both expression and non-expression parameters");
        co_await expectError("GetItem",
                             "{" + key + R"(,"AttributesToGet":["t"],"ExpressionAttributeNames":{"#t":"t"}})",
                             "ExpressionAttributeNames can only be specified when using expressions");
        co_await expectError("Scan", R"({"TableName":"Plain","AttributesToGet":["t"],"Select":"COUNT"})",
                             "Cannot specify the AttributesToGet when choosing to get only the Count");
        co_await expectError("PutItem", R"({"TableName":"Plain","Item":{"pk":{"S":"a"},"b":{"BOOL":"yes"}}})",
                             "must be true or false");
        co_await expectError("PutItem", R"({"TableName":"Plain","Item":{"pk":{"S":"a"},"b":{"NULL":"false"}}})",
                             "must have the value of true");
    });
}

SEASTAR_TEST_F(TableProtocolTest, WhatThisServerDoesNotDoItRefusesByName) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Plain", "S", "", kNoIndexes);
        auto refused = [&](std::string operation, std::string body, std::string_view naming) -> seastar::future<> {
            const std::string err = co_await d.error(operation, body);
            EXPECT_NE(err.find(naming), std::string::npos) << operation << ": " << err;
        };
        co_await refused("PutItem", R"({"TableName":"Plain","Item":{"pk":{"S":"a"}},"Expected":{}})",
                         "Expected is a legacy parameter");
        co_await refused("UpdateItem", R"({"TableName":"Plain","Key":{"pk":{"S":"a"}},"AttributeUpdates":{}})",
                         "AttributeUpdates is a legacy");
        co_await refused("Scan", R"({"TableName":"Plain","ScanFilter":{}})", "ScanFilter is a legacy");
        co_await refused("GetItem", R"({"TableName":"Plain","Key":{"pk":{"S":"a"}},"ReturnConsumedCapacity":"TOTAL"})",
                         "ReturnConsumedCapacity");
        co_await refused(
            "CreateTable",
            R"({"TableName":"Lsi","KeySchema":[{"AttributeName":"k","KeyType":"HASH"}],)"
            R"("AttributeDefinitions":[{"AttributeName":"k","AttributeType":"S"}],"LocalSecondaryIndexes":[{"IndexName":"x"}]})",
            "Local secondary indexes");
        co_await refused(
            "CreateTable",
            R"({"TableName":"Str","KeySchema":[{"AttributeName":"k","KeyType":"HASH"}],)"
            R"("AttributeDefinitions":[{"AttributeName":"k","AttributeType":"S"}],"StreamSpecification":{"StreamEnabled":true}})",
            "DynamoDB Streams");
        co_await refused(
            "CreateTable",
            R"({"TableName":"Proj","KeySchema":[{"AttributeName":"k","KeyType":"HASH"}],)"
            R"("AttributeDefinitions":[{"AttributeName":"k","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],)"
            R"("GlobalSecondaryIndexes":[{"IndexName":"gix","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],)"
            R"("Projection":{"ProjectionType":"KEYS_ONLY"}}]})",
            "index projection other than ALL");
        co_await refused("ExecuteStatement", R"({"Statement":"SELECT * FROM Plain"})",
                         "ExecuteStatement is not supported");
        EXPECT_NE((co_await d.error("NoSuchOperation", "{}")).find("UnknownOperationException"), std::string::npos);
        EXPECT_NE((co_await d.error("GetItem", "{not json")).find("SerializationException"), std::string::npos);
        EXPECT_NE((co_await d.error("GetItem", "[]")).find("SerializationException"), std::string::npos);
        EXPECT_NE((co_await d.error("GetItem", "{}")).find("TableName is required"), std::string::npos);
        // Accepted and ignored: tags have no meaning here.
        EXPECT_EQ(json(co_await d.ok("ListTagsOfResource", R"({"ResourceArn":"arn:aws:dynamodb:x:1:table/Plain"})")),
                  R"({"Tags":[]})");
        // A table can be named by its ARN.
        EXPECT_EQ(
            json(co_await d.ok(
                "PutItem",
                R"({"TableName":"arn:aws:dynamodb:timestar:000000000000:table/Plain","Item":{"pk":{"S":"arn"}}})")),
            "{}");
        EXPECT_TRUE(has(co_await d.ok("GetItem", R"({"TableName":"Plain","Key":{"pk":{"S":"arn"}}})"), "Item"));
    });
}

// Namespaces do not see each other's tables.
SEASTAR_TEST_F(TableProtocolTest, NamespacesAreSeparate) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Shared", "S", "", kNoIndexes);
        (void)co_await d.ok("PutItem", R"({"TableName":"Shared","Item":{"pk":{"S":"k"},"where":{"S":"default"}}})");
        const std::string create = R"({"TableName":"Shared","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],)"
                                   R"("AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]})";
        auto other =
            co_await d.handler->execute("staging", "GetItem", R"({"TableName":"Shared","Key":{"pk":{"S":"k"}}})");
        EXPECT_EQ(other.status, 400);
        EXPECT_EQ((co_await d.handler->execute("staging", "CreateTable", create)).status, 200);
        other = co_await d.handler->execute("staging", "GetItem", R"({"TableName":"Shared","Key":{"pk":{"S":"k"}}})");
        EXPECT_EQ(other.body, "{}");
        EXPECT_EQ((co_await d.handler->execute("staging", "ListTables", "{}")).body, R"({"TableNames":["Shared"]})");
        EXPECT_TRUE(has(co_await d.ok("GetItem", R"({"TableName":"Shared","Key":{"pk":{"S":"k"}}})"), "Item"));
    });
}

// An index read checks each entry against its item, from the item's text
// where it can. Parsing the item is the definition; both must select the same
// items, including when stale entries are lying about.
SEASTAR_TEST_F(TableProtocolTest, IndexReadsAgreeWhetherOrNotTheItemIsParsed) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Text", "S", "N",
                               withIndexes(def("colour", "S") + "," + def("weight", "N"),
                                           gsi("by-colour", "colour", "weight") + "," + gsi("by-weight", "weight")));
        // Values that need care in text: escapes, a NUL, numbers in several
        // spellings, an attribute of the wrong type, another that looks like
        // the key ("colour" nested inside a map).
        const std::vector<std::string> colours = {S("red"),
                                                  S("r\\\"e\\\\d"),
                                                  S("tab\\there"),
                                                  S("nul\\u0000byte"),
                                                  S("caf\u00e9"),
                                                  N(5),
                                                  "{\"BOOL\":true}",
                                                  "{\"M\":{\"colour\":{\"S\":\"red\"}}}",
                                                  ""};
        const std::vector<std::string> weights = {N(1), N(1.5), N(-2), N(1e21), N(0.000001), S("heavy"), ""};
        int n = 0;
        for (const auto& colour : colours) {
            for (const auto& weight : weights) {
                std::string item = "{\"pk\":" + S("p" + std::to_string(n % 7)) + ",\"sk\":" + N(n) +
                                   ",\"nested\":{\"M\":{\"colour\":{\"S\":\"red\"},\"weight\":{\"N\":\"1\"}}}";
                if (!colour.empty()) {
                    item += ",\"colour\":" + colour;
                }
                if (!weight.empty()) {
                    item += ",\"weight\":" + weight;
                }
                item += "}";
                ++n;
                // An item whose index attribute has the wrong type is refused;
                // the rest are stored.
                (void)co_await d.call("PutItem", "{\"TableName\":\"Text\",\"Item\":" + item + "}");
            }
        }
        // Stale entries: write index entries for items that have since changed,
        // straight into the LSM, so both routes have something to reject.
        table::TableOps ops(*d.stores);
        const table::SchemaPtr schema = ops.find("default", "Text");
        CO_ASSERT(schema);
        for (int i = 0; i < 20; ++i) {
            table::AttrValue ghost = table::AttrValue::ofMap();
            ghost.set("pk", table::AttrValue::ofString("p" + std::to_string(i % 7)));
            ghost.set("sk", table::AttrValue::ofNumber(i));
            ghost.set("colour", table::AttrValue::ofString("red"));
            ghost.set("weight", table::AttrValue::ofNumber(77));
            const auto key = table::itemKeyFrom(*schema, ghost, false);
            const std::string entry = *table::indexEntryKey(*schema, schema->indexes[0], ghost, key->key);
            const std::string value = table::indexEntryValue(key->key);
            co_await d.stores->invoke_on(table::TableOps::shardOf(*key),
                                         [&entry, &value](DocStore& s) { return s.lsm().put(entry, value); });
        }

        const std::vector<std::string> reads = {
            "{\"TableName\":\"Text\",\"IndexName\":\"by-colour\"}",
            "{\"TableName\":\"Text\",\"IndexName\":\"by-weight\"}",
            "{\"TableName\":\"Text\",\"IndexName\":\"by-colour\",\"KeyConditionExpression\":\"colour = :c\","
            "\"ExpressionAttributeValues\":{\":c\":{\"S\":\"red\"}}}",
            "{\"TableName\":\"Text\",\"IndexName\":\"by-weight\",\"KeyConditionExpression\":\"weight = :w\","
            "\"ExpressionAttributeValues\":{\":w\":{\"N\":\"1.5\"}}}",
        };
        for (const auto& body : reads) {
            const std::string operation = body.find("KeyCondition") == std::string::npos ? "Scan" : "Query";
            co_await d.stores->invoke_on_all([](DocStore& s) { s.tables().setForceParse(false); });
            const std::string viaText = json(co_await d.ok(operation, body));
            co_await d.stores->invoke_on_all([](DocStore& s) { s.tables().setForceParse(true); });
            const std::string viaParse = json(co_await d.ok(operation, body));
            EXPECT_EQ(viaText, viaParse) << body;
            EXPECT_GT(count(parse(viaText)), 0u) << body;
        }
        const uint64_t stale = co_await d.stores->map_reduce0(
            [](DocStore& s) { return s.tables().stats().staleIndexEntries; }, uint64_t{0}, std::plus<uint64_t>());
        EXPECT_GE(stale, 40u);  // the 20 ghosts, seen by both routes of the by-colour reads
    });
}

// The table store against a model: random puts, updates and deletes over many
// partitions (so every shard), then every way of reading must give the model's
// answer — get, partition queries in both directions with random page sizes,
// index queries, scans. An index is only a faster route to the same answer.
SEASTAR_TEST_F(TableProtocolTest, ReadsAgreeWithAModelOnEveryRoute) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Model", "S", "N",
                               withIndexes(def("colour", "S") + "," + def("weight", "N"),
                                           gsi("by-colour", "colour", "weight") + "," + gsi("by-weight", "weight")));
        struct Row {
            std::string colour;  // empty: absent
            int weight = -1;     // -1: absent
            int version = 0;
        };
        std::map<std::pair<std::string, int>, Row> model;
        std::mt19937_64 rng(20261211);
        static const char* kColours[] = {"red", "green", "blue"};
        auto keyJson = [](const std::string& pk, int sk) {
            return R"({"pk":{"S":")" + pk + R"("},"sk":{"N":")" + std::to_string(sk) + R"("}})";
        };

        for (int step = 0; step < 1500; ++step) {
            const std::string pk = "p" + std::to_string(rng() % 12);
            const int sk = static_cast<int>(rng() % 15);
            const auto modelKey = std::make_pair(pk, sk);
            const auto action = rng() % 10;
            if (action < 5) {
                Row row;
                row.colour = rng() % 5 == 0 ? "" : kColours[rng() % 3];
                row.weight = rng() % 5 == 0 ? -1 : static_cast<int>(rng() % 6);
                row.version = step;
                std::string item = R"({"pk":{"S":")" + pk + R"("},"sk":{"N":")" + std::to_string(sk) +
                                   R"("},"version":{"N":")" + std::to_string(step) + "\"}";
                if (!row.colour.empty()) {
                    item.append(R"(,"colour":{"S":")" + row.colour + "\"}");
                }
                if (row.weight >= 0) {
                    item.append(R"(,"weight":{"N":")" + std::to_string(row.weight) + "\"}");
                }
                item.push_back('}');
                (void)co_await d.ok("PutItem", R"({"TableName":"Model","Item":)" + item + "}");
                model[modelKey] = row;
            } else if (action < 8) {
                // Update: change or drop an indexed attribute; creates the item if absent.
                Row& row = model[modelKey];
                std::string expression;
                std::string values;
                if (rng() % 2) {
                    row.colour = kColours[rng() % 3];
                    expression = "SET colour = :c";
                    values = R"(":c":{"S":")" + row.colour + "\"}";
                } else if (row.weight >= 0 && rng() % 2) {
                    row.weight = -1;
                    expression = "REMOVE weight";
                } else {
                    row.weight = static_cast<int>(rng() % 6);
                    expression = "SET weight = :w";
                    values = R"(":w":{"N":")" + std::to_string(row.weight) + "\"}";
                }
                row.version = step;
                expression.append(expression.find("SET") == 0 ? ", version = :v" : " SET version = :v");
                values.append(values.empty() ? "" : ",").append(R"(":v":{"N":")" + std::to_string(step) + "\"}");
                (void)co_await d.ok("UpdateItem", R"({"TableName":"Model","Key":)" + keyJson(pk, sk) +
                                                      R"(,"UpdateExpression":")" + expression +
                                                      R"(","ExpressionAttributeValues":{)" + values + "}}");
            } else {
                (void)co_await d.ok("DeleteItem", R"({"TableName":"Model","Key":)" + keyJson(pk, sk) + "}");
                model.erase(modelKey);
            }
            // Flush part-way so the reads below cross memtable and SSTables.
            if (step == 700) {
                co_await d.stores->invoke_on_all([](DocStore& s) { return s.flush(); });
            }
        }
        CO_ASSERT(model.size() > 50);

        // "pk#sk@version" identifies exactly what was read.
        auto ident = [](const Json& response) {
            std::vector<std::string> out;
            const auto pks = column(response, "pk");
            const auto sks = column(response, "sk");
            const auto versions = column(response, "version");
            for (size_t i = 0; i < pks.size(); ++i) {
                out.push_back(pks[i] + "#" + sks[i] + "@" + versions[i]);
            }
            return out;
        };
        auto identOf = [](const std::pair<std::string, int>& key, const Row& row) {
            return key.first + "#" + std::to_string(key.second) + "@" + std::to_string(row.version);
        };
        auto pagedIdents = [&](std::string operation,
                               std::string bodyWithoutBrace) -> seastar::future<std::vector<std::string>> {
            std::vector<std::string> out;
            std::string startKey;
            while (true) {
                std::string body = bodyWithoutBrace + ",\"Limit\":" + std::to_string(1 + rng() % 9);
                if (!startKey.empty()) {
                    body.append(",\"ExclusiveStartKey\":" + startKey);
                }
                const Json page = co_await d.ok(operation, body + "}");
                for (auto& id : ident(page)) {
                    out.push_back(std::move(id));
                }
                if (!has(page, "LastEvaluatedKey")) {
                    break;
                }
                startKey = json(at(page, "LastEvaluatedKey"));
            }
            co_return out;
        };

        // Point reads.
        for (int pk = 0; pk < 12; ++pk) {
            for (int sk = 0; sk < 15; ++sk) {
                const std::string p = "p" + std::to_string(pk);
                const Json r = co_await d.ok("GetItem", R"({"TableName":"Model","Key":)" + keyJson(p, sk) + "}");
                const auto it = model.find({p, sk});
                CO_ASSERT(has(r, "Item") == (it != model.end()));
            }
        }

        // Each partition, both directions, random page sizes.
        for (int pk = 0; pk < 12; ++pk) {
            const std::string p = "p" + std::to_string(pk);
            std::vector<std::string> expected;
            for (const auto& [key, row] : model) {
                if (key.first == p) {
                    expected.push_back(identOf(key, row));
                }
            }
            const std::string q =
                R"({"TableName":"Model","KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":")" +
                p + "\"}}";
            EXPECT_EQ(co_await pagedIdents("Query", q), expected) << p;
            std::reverse(expected.begin(), expected.end());
            EXPECT_EQ(co_await pagedIdents("Query", q + R"(,"ScanIndexForward":false)"), expected) << p << " reversed";
        }

        // The whole table.
        {
            std::set<std::string> expected;
            for (const auto& [key, row] : model) {
                expected.insert(identOf(key, row));
            }
            const auto scanned = co_await pagedIdents("Scan", R"({"TableName":"Model")");
            EXPECT_EQ(scanned.size(), expected.size());
            EXPECT_EQ(std::set<std::string>(scanned.begin(), scanned.end()), expected);
        }

        // by-colour: one colour, ordered by weight; items lacking either attribute are absent.
        for (const char* colour : kColours) {
            std::vector<std::pair<int, std::string>> expected;
            for (const auto& [key, row] : model) {
                if (row.colour == colour && row.weight >= 0) {
                    expected.emplace_back(row.weight, identOf(key, row));
                }
            }
            const std::string q =
                R"({"TableName":"Model","IndexName":"by-colour","KeyConditionExpression":"colour = :c",)"
                R"("ExpressionAttributeValues":{":c":{"S":")" +
                std::string(colour) + "\"}}";
            const Json whole = co_await d.ok("Query", q + "}");
            const auto weights = column(whole, "weight");
            EXPECT_TRUE(std::is_sorted(weights.begin(), weights.end()))
                << colour;  // single digits: text order is numeric
            auto asSet = [](const std::vector<std::string>& v) {
                return std::multiset<std::string>(v.begin(), v.end());
            };
            std::vector<std::string> expectedIds;
            for (const auto& [weight, id] : expected) {
                expectedIds.push_back(id);
            }
            EXPECT_EQ(asSet(ident(whole)), asSet(expectedIds)) << colour;
            // Paged, in both directions, is the unpaged sequence.
            EXPECT_EQ(co_await pagedIdents("Query", q), ident(whole)) << colour;
            auto reversed = ident(whole);
            std::reverse(reversed.begin(), reversed.end());
            EXPECT_EQ(co_await pagedIdents("Query", q + R"(,"ScanIndexForward":false)"), reversed) << colour;

            // The same question asked of the table with a filter.
            const auto viaScan = co_await pagedIdents(
                "Scan", R"j({"TableName":"Model","FilterExpression":"colour = :c AND attribute_exists(weight)",)j"
                        R"("ExpressionAttributeValues":{":c":{"S":")" +
                            std::string(colour) + "\"}}");
            EXPECT_EQ(asSet(viaScan), asSet(expectedIds)) << colour;
        }

        // by-weight: a numeric index key.
        for (int weight = 0; weight < 6; ++weight) {
            std::multiset<std::string> expected;
            for (const auto& [key, row] : model) {
                if (row.weight == weight) {
                    expected.insert(identOf(key, row));
                }
            }
            const auto got = co_await pagedIdents(
                "Query", R"({"TableName":"Model","IndexName":"by-weight","KeyConditionExpression":"weight = :w",)"
                         R"("ExpressionAttributeValues":{":w":{"N":")" +
                             std::to_string(weight) + "\"}}");
            EXPECT_EQ(std::multiset<std::string>(got.begin(), got.end()), expected) << "weight " << weight;
        }

        // Scanning each index returns what it should hold, once.
        {
            std::multiset<std::string> expected;
            for (const auto& [key, row] : model) {
                if (!row.colour.empty() && row.weight >= 0) {
                    expected.insert(identOf(key, row));
                }
            }
            const auto got = co_await pagedIdents("Scan", R"({"TableName":"Model","IndexName":"by-colour")");
            EXPECT_EQ(std::multiset<std::string>(got.begin(), got.end()), expected);
        }

        // The indexes hold exactly one entry per item that belongs in them:
        // nothing missing (reads would be wrong) and nothing left behind by an
        // overwrite or a delete (reads would only be slower, and would never
        // say). Puts and deletes find the old entries from the item's text,
        // updates from the parsed item; both must have removed what they replaced.
        {
            uint64_t expected = 0;
            for (const auto& [key, row] : model) {
                expected += (!row.colour.empty() && row.weight >= 0) ? 1 : 0;  // by-colour
                expected += row.weight >= 0 ? 1 : 0;                           // by-weight
            }
            const uint64_t entries = co_await d.stores->map_reduce0(
                [](DocStore& s) -> seastar::future<uint64_t> {
                    uint64_t n = 0;
                    co_await s.lsm().scanRange(std::string(1, table::kTagIndex), std::string(1, '\x22'),
                                               [&n](std::string_view, std::string_view) {
                                                   ++n;
                                                   return true;
                                               });
                    co_return n;
                },
                uint64_t{0}, std::plus<uint64_t>());
            EXPECT_EQ(entries, expected);
        }
    });
}

// PutItem has a direct route: the item's text is rewritten into the stored
// form without building it (table_direct.hpp). It is only a faster way to the
// same answer, so the same requests are sent to a handler that takes it and to
// one that never does, on two tables with one declaration, and every response
// and every stored item must match.
SEASTAR_TEST_F(TableProtocolTest, DirectPutsAnswerAsTheGeneralRouteDoes) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        const std::string indexes =
            withIndexes(def("colour", "S") + "," + def("weight", "N"),
                        gsi("by-colour", "colour", "weight") + "," + gsi("by-weight", "weight"));
        co_await d.createTable("RouteA", "S", "N", indexes);
        co_await d.createTable("RouteB", "S", "N", indexes);
        HttpDynamoDbHandler general(d.stores.get());
        general.setDirectRoutes(false);
        const auto directPuts = [&d] {
            return d.stores->map_reduce0([](DocStore& s) { return s.tables().stats().directPuts; }, uint64_t{0},
                                         std::plus<uint64_t>());
        };

        // Sends one PutItem (its body without the table name) both ways.
        uint64_t compared = 0;
        const auto both = [&](std::string rest) -> seastar::future<> {
            const auto direct = co_await d.handler->execute("default", "PutItem", "{\"TableName\":\"RouteA\"" + rest);
            const auto plain = co_await general.execute("default", "PutItem", "{\"TableName\":\"RouteB\"" + rest);
            EXPECT_EQ(direct.status, plain.status) << rest;
            EXPECT_EQ(direct.body, plain.body) << rest;
            ++compared;
        };
        const auto item = [](std::string_view pk, double sk, std::string_view more = "") {
            return ",\"Item\":{\"pk\":" + S(pk) + ",\"sk\":" + N(sk) + std::string(more) + "}";
        };

        // --- what a client sends every day
        co_await both(item("a", 1, ",\"colour\":" + S("red") + ",\"weight\":" + N(2.5)) + "}");
        co_await both(item("a", 2,
                           ",\"colour\":" + S("blue") + ",\"nested\":{\"M\":{\"k\":{\"L\":[" + N(1) + "," + S("two") +
                               ",{\"NULL\":true},{\"BOOL\":false},{\"B\":\"aGk=\"}]}}}") +
                      "}");
        co_await both(item("b", 1) + ",\"ReturnValues\":\"ALL_OLD\"}");
        co_await both(item("a", 1, ",\"colour\":" + S("green")) + ",\"ReturnValues\":\"ALL_OLD\"}");
        // Whitespace as boto3 writes it, and a different member order.
        co_await both(
            ", \"ReturnValues\": \"ALL_OLD\", \"Item\": {\"sk\": {\"N\": \"3\"}, \"pk\": {\"S\": \"a\"}, "
            "\"weight\": {\"N\": \"7.50\"}} }");
        // Conditions, both outcomes, and the old item on failure.
        co_await both(item("c", 1) + R"j(,"ConditionExpression":"attribute_not_exists(pk)"})j");
        co_await both(item("c", 1, ",\"v\":" + N(2)) + R"j(,"ConditionExpression":"attribute_not_exists(pk)"})j");
        co_await both(
            item("c", 1, ",\"v\":" + N(3)) +
            R"j(,"ConditionExpression":"attribute_not_exists(pk)","ReturnValuesOnConditionCheckFailure":"ALL_OLD"})j");
        co_await both(
            item("c", 1, ",\"v\":" + N(4)) +
            R"j(,"ConditionExpression":"attribute_exists(pk) AND #s = :one","ExpressionAttributeNames":{"#s":"sk"},)j"
            R"j("ExpressionAttributeValues":{":one":{"N":"1"}}})j");
        // Unchanged means nothing written; numbers in other spellings are the same item.
        co_await both(item("c", 1, ",\"v\":" + N(4)) + "}");
        co_await both(
            ",\"Item\":{\"pk\":{\"S\":\"c\"},\"sk\":{\"N\":\"1.0\"},\"v\":{\"N\":\"4e0\"}},\"ReturnValues\":\"ALL_"
            "OLD\"}");
        // Names that need care.
        co_await both(item("d", 1,
                           ",\"$b\":" + S("x") + ",\"m\":{\"M\":{\"$b\":" + S("y") + "}},\"é\":" + N(1) +
                               ",\"q\\\"uote\":" + S("z")) +
                      "}");

        // --- what must be refused, in the same words
        co_await both(",\"Item\":{\"sk\":" + N(1) + "}}");                              // no hash key
        co_await both(",\"Item\":{\"pk\":" + S("a") + "}}");                            // no range key
        co_await both(",\"Item\":{\"pk\":" + N(1) + ",\"sk\":" + N(1) + "}}");          // key of the wrong type
        co_await both(",\"Item\":{\"pk\":" + S("") + ",\"sk\":" + N(1) + "}}");         // empty key
        co_await both(item("e", 1, ",\"colour\":" + N(5)) + "}");                       // index key of the wrong type
        co_await both(item("e", 1, ",\"colour\":" + S("")) + "}");                      // empty index key
        co_await both(item("e", 1, ",\"x\":{\"SS\":[\"a\"]}") + "}");                   // a set
        co_await both(item("e", 1, ",\"x\":{\"N\":\"0.1234567890123456789\"}") + "}");  // not a double
        co_await both(item("e", 1, ",\"x\":{\"N\":\"abc\"}") + "}");
        co_await both(item("e", 1, ",\"x\":{\"S\":5}") + "}");
        co_await both(item("e", 1, ",\"x\":{}") + "}");
        co_await both(item("e", 1, ",\"\":" + S("empty name")) + "}");
        co_await both(item("e", 1) + ",\"ReturnValues\":\"ALL_NEW\"}");
        co_await both(item("e", 1) + ",\"Expected\":{}}");
        co_await both(item("e", 1) + R"j(,"ConditionExpression":"size > :v"})j");
        co_await both(item("e", 1) + ",\"ExpressionAttributeValues\":{\":v\":" + N(1) + "}}");
        co_await both("}");  // no Item
        co_await both(",\"Item\":null}");
        co_await both(",\"Item\":[]}");
        co_await both(",\"Item\":{\"pk\":" + S("a") + ",\"sk\":" + N(1) + "},\"Item\":{\"pk\":" + S("z") +
                      ",\"sk\":" + N(1) + "}}");                     // Item twice
        co_await both(item("e", 1, ",\"pk\":" + S("again")) + "}");  // a name twice
        co_await both(item("e", 1) + ",\"junk\":}");                 // not JSON after the item
        co_await both(item("e", 1, ",\"big\":" + S(std::string(timestar::config().docstore.max_item_bytes, 'x'))) +
                      "}");  // over the item limit
        {
            // A table that does not exist, with an item the direct route accepts.
            const auto direct =
                co_await d.handler->execute("default", "PutItem", "{\"TableName\":\"Nowhere\"" + item("a", 1) + "}");
            const auto plain =
                co_await general.execute("default", "PutItem", "{\"TableName\":\"Nowhere\"" + item("a", 1) + "}");
            EXPECT_EQ(direct.status, 400);
            EXPECT_EQ(direct.body, plain.body);
        }

        // The requests above really did take the two routes.
        const uint64_t afterScripted = co_await directPuts();
        EXPECT_GE(afterScripted, 10u);
        (void)co_await general.execute("default", "PutItem", "{\"TableName\":\"RouteB\"" + item("zz", 1) + "}");
        EXPECT_EQ(co_await directPuts(), afterScripted) << "the general handler took the direct route";
        (void)co_await d.handler->execute("default", "PutItem", "{\"TableName\":\"RouteA\"" + item("zz", 1) + "}");
        EXPECT_EQ(co_await directPuts(), afterScripted + 1);

        // --- a random workload, then with the owner made to read each
        // directly written item in full (what it does when its declaration
        // names an index the coordinator's does not).
        std::mt19937_64 rng(4711);
        const std::vector<std::string> values = {S("red"),
                                                 S("blue"),
                                                 S("r\\\"e\\\\d"),
                                                 S("café"),
                                                 N(5),
                                                 N(1.5),
                                                 N(-2),
                                                 N(1e21),
                                                 N(0.000001),
                                                 "{\"BOOL\":true}",
                                                 "{\"NULL\":true}",
                                                 "{\"B\":\"AAEC\"}",
                                                 "{\"L\":[" + N(1) + "," + S("x") + "]}",
                                                 "{\"M\":{\"colour\":" + S("red") + ",\"$b\":" + S("x") + "}}",
                                                 "{\"M\":{\"$b\":" + N(1) + "}}",
                                                 "{\"N\":\"1.50\"}",
                                                 "{\"N\":\"1e2\"}",
                                                 ""};
        for (int round = 0; round < 2; ++round) {
            co_await d.stores->invoke_on_all([round](DocStore& s) { s.tables().setForceParse(round == 1); });
            for (int i = 0; i < 400; ++i) {
                std::string more;
                for (const char* name : {"colour", "weight", "other", "$b"}) {
                    const std::string& value = values[rng() % values.size()];
                    if (!value.empty()) {
                        more += ",\"" + std::string(name) + "\":" + value;
                    }
                }
                std::string rest = item("p" + std::to_string(rng() % 6), static_cast<double>(rng() % 5), more);
                switch (rng() % 5) {
                    case 0:
                        rest += ",\"ReturnValues\":\"ALL_OLD\"";
                        break;
                    case 1:
                        rest += R"j(,"ConditionExpression":"attribute_not_exists(pk)")j";
                        break;
                    case 2:
                        rest +=
                            R"j(,"ConditionExpression":"colour = :c","ExpressionAttributeValues":{":c":{"S":"red"}},)j"
                            R"j("ReturnValuesOnConditionCheckFailure":"ALL_OLD")j";
                        break;
                    default:
                        break;
                }
                co_await both(rest + "}");
            }
        }
        co_await d.stores->invoke_on_all([](DocStore& s) { s.tables().setForceParse(false); });
        EXPECT_GT(compared, 800u);

        // --- and the tables now hold the same items, by every route.
        const auto contents = [&d](std::string table, std::string more) -> seastar::future<std::string> {
            std::string all;
            std::string startKey;
            while (true) {
                std::string body = "{\"TableName\":\"" + table + "\"" + more;
                if (!startKey.empty()) {
                    body += ",\"ExclusiveStartKey\":" + startKey;
                }
                const Json page = co_await d.ok("Scan", body + "}");
                all += json(at(page, "Items"));
                if (!has(page, "LastEvaluatedKey")) {
                    break;
                }
                startKey = json(at(page, "LastEvaluatedKey"));
            }
            co_return all;
        };
        const std::string direct = co_await contents("RouteA", "");
        EXPECT_EQ(direct, co_await contents("RouteB", ""));
        EXPECT_GT(direct.size(), 1000u);
        for (const char* index : {"by-colour", "by-weight"}) {
            const std::string more = ",\"IndexName\":\"" + std::string(index) + "\"";
            const std::string viaDirect = co_await contents("RouteA", more);
            EXPECT_EQ(viaDirect, co_await contents("RouteB", more)) << index;
            EXPECT_GT(viaDirect.size(), 100u) << index;
        }
    });
}

// Updates, conditions, filters and projections have text routes: they read and
// edit an item's stored text instead of building it (table_expr_text.cpp), and
// PutItem has its direct route. All of them are only faster ways to the same
// answer. One seeded workload is run twice, on two tables with one
// declaration: once as the server runs it, once with every text route off
// (the store reads each item through the parser, the handler builds each
// request's item). Every response and every stored item must match.
SEASTAR_TEST_F(TableProtocolTest, EveryRequestAnswersTheSameOnTheTextAndValueRoutes) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        const int64_t nowMs = 1'800'000'000'000;
        co_await d.setClock(nowMs);
        const std::string indexes =
            withIndexes(def("colour", "S") + "," + def("weight", "N"),
                        gsi("by-colour", "colour", "weight") + "," + gsi("by-weight", "weight"));
        for (const char* table : {"OnText", "OnVals"}) {
            co_await d.createTable(table, "S", "N", indexes);
            (void)co_await d.ok("UpdateTimeToLive",
                                "{\"TableName\":\"" + std::string(table) +
                                    "\",\"TimeToLiveSpecification\":{\"AttributeName\":\"expires\",\"Enabled\":true}}");
        }

        // --- the workload: (operation, body after the table name)
        struct Request {
            std::string operation;
            std::string rest;
        };
        struct Expression {
            std::string text;
            std::string values;  // its ExpressionAttributeValues members, or empty
        };
        std::mt19937_64 rng(31337);
        const auto pick = [&rng](const std::vector<Expression>& pool) -> const Expression& {
            return pool[rng() % pool.size()];
        };
        const auto key = [&rng] {
            return "\"Key\":{\"pk\":" + S("p" + std::to_string(rng() % 5)) +
                   ",\"sk\":" + N(static_cast<double>(rng() % 4)) + "}";
        };
        const std::vector<Expression> conditions = {
            {"attribute_exists(pk)", ""},
            {"attribute_not_exists(pk)", ""},
            {"attribute_not_exists(colour)", ""},
            {"version < :lim", "\":lim\":" + N(40)},
            {"version >= :lim", "\":lim\":" + N(40)},
            {":lim > version", "\":lim\":" + N(40)},
            {"colour = :want", "\":want\":" + S("red")},
            {"colour <> :want", "\":want\":" + S("red")},
            {"colour > :want", "\":want\":" + S("blue")},
            {"flag = :yes", "\":yes\":{\"BOOL\":true}"},
            {"state.temp >= :lim", "\":lim\":" + N(20)},
            {"state.deep.x = :lim", "\":lim\":" + N(1)},
            {"attribute_exists(state.mode) AND NOT colour = :want", "\":want\":" + S("red")},
            {"attribute_not_exists(pk) OR version < :lim", "\":lim\":" + N(60)},
            {"size(tags) > :lim", "\":lim\":" + N(0)},
            {"begins_with(colour, :want)", "\":want\":" + S("r")},
            {"tags[0] = :want", "\":want\":" + S("a")},
            {"weight BETWEEN :lo AND :hi", "\":lo\":" + N(1) + ",\":hi\":" + N(3)},
            {"expires > :lim", "\":lim\":" + N(5)},
            {"weight = version", ""},
            {"contains(labels, :want)", "\":want\":" + S("a")},
            {"labels = :set", "\":set\":{\"SS\":[\"a\",\"b\"]}"},
        };
        const std::vector<Expression> updates = {
            {"SET state.temp = :n", "\":n\":" + N(21.5)},
            {"SET state.temp = :n ADD hits :one", "\":n\":" + N(-3) + ",\":one\":" + N(1)},
            {"SET colour = :c", "\":c\":" + S("red")},
            {"SET colour = :c", "\":c\":" + S("green")},
            {"SET weight = :n", "\":n\":" + N(2)},
            {"SET weight = :n, colour = :c", "\":n\":" + N(4) + ",\":c\":" + S("blue")},
            {"REMOVE colour", ""},
            {"REMOVE weight ADD hits :one", "\":one\":" + N(0.1)},
            {"REMOVE state.mode, state.absent", ""},
            {"ADD version :one", "\":one\":" + N(1)},
            {"SET state.deep.x = :n", "\":n\":" + N(9)},
            {"SET state = :m", "\":m\":{\"M\":{\"temp\":" + N(1) + ",\"$b\":" + S("marker") + "}}"},
            {"SET fresh = :m", "\":m\":{\"M\":{\"$b\":{\"B\":\"AAEC\"}}}"},
            {"SET note = :s", "\":s\":" + S("line\\nbreak \\\"quoted\\\" café")},
            {"SET expires = :n", "\":n\":" + N(static_cast<double>(nowMs / 1000 - 50))},
            {"SET expires = :n", "\":n\":" + N(static_cast<double>(nowMs / 1000 + 5000))},
            {"REMOVE expires", ""},
            {"ADD labels :set", "\":set\":{\"SS\":[\"b\",\"a\"]}"},
            {"ADD labels :set", "\":set\":{\"SS\":[\"c\"]}"},
            {"DELETE labels :set", "\":set\":{\"SS\":[\"a\",\"c\"]}"},
            {"SET state.ids = :set ADD hits :one", "\":set\":{\"NS\":[\"3\",\"1\"]},\":one\":" + N(1)},
            {"SET version = version + :one, copied = colour", "\":one\":" + N(1)},
            {"SET hits = if_not_exists(hits, :zero) + :one", "\":zero\":" + N(0) + ",\":one\":" + N(1)},
            {"SET weight = version, version = weight", ""},
            {"SET state.temp = state.temp - :n, saved = state", "\":n\":" + N(0.1)},
            // Shapes the text route leaves alone, and errors.
            {"SET colour = colour + :one", "\":one\":" + N(1)},
            {"SET tags[0] = :s", "\":s\":" + S("first")},
            {"REMOVE tags[1]", ""},
            {"SET hits = if_not_exists(hits, :one)", "\":one\":" + N(100)},
            {"SET nowhere.below = :n", "\":n\":" + N(1)},
            {"ADD colour :one", "\":one\":" + N(1)},
            {"SET colour = :n", "\":n\":" + N(5)},
            {"SET weight = :s", "\":s\":" + S("heavy")},
            {"SET colour = :s", "\":s\":" + S("")},
            {"SET pk = :s", "\":s\":" + S("moved")},
        };
        const std::vector<std::string> projections = {"",      "",           "pk, sk, version", "colour, weight, hits",
                                                      "state", "state.temp", "tags[0], colour", "expires, absent"};
        const std::vector<std::string> returns = {"", "", "NONE", "ALL_OLD", "ALL_NEW", "UPDATED_OLD", "UPDATED_NEW"};
        const auto valuesMember = [](std::initializer_list<std::string_view> parts) {
            std::string joined;
            for (const auto part : parts) {
                if (!part.empty()) {
                    joined += (joined.empty() ? "" : ",") + std::string(part);
                }
            }
            return joined.empty() ? std::string() : ",\"ExpressionAttributeValues\":{" + joined + "}";
        };

        std::vector<Request> requests;
        for (int step = 0; step < 2500; ++step) {
            const auto action = rng() % 20;
            if (action < 6) {
                std::string item = "\"pk\":" + S("p" + std::to_string(rng() % 5)) +
                                   ",\"sk\":" + N(static_cast<double>(rng() % 4)) + ",\"version\":" + N(step);
                if (rng() % 4) {
                    item += ",\"colour\":" + S(rng() % 2 ? "red" : "blue");
                }
                if (rng() % 4) {
                    item += ",\"weight\":" + N(static_cast<double>(rng() % 5));
                }
                if (rng() % 3) {
                    item += ",\"state\":{\"M\":{\"temp\":" + N(static_cast<double>(rng() % 40)) +
                            ",\"mode\":" + S("auto") + ",\"deep\":{\"M\":{\"x\":" + N(static_cast<double>(rng() % 3)) +
                            "}}}}";
                }
                if (rng() % 3) {
                    item += ",\"tags\":{\"L\":[" + S("a") + "," + S("b") + "]}";
                }
                if (rng() % 3 == 0) {
                    item += ",\"flag\":{\"BOOL\":" + std::string(rng() % 2 ? "true" : "false") + "}";
                }
                switch (rng() % 6) {
                    case 0:
                        item += ",\"expires\":" + N(static_cast<double>(nowMs / 1000 - 10));  // already past
                        break;
                    case 1:
                        item += ",\"expires\":" + N(static_cast<double>(nowMs / 1000 + 600));
                        break;
                    case 2:
                        item += ",\"expires\":" + S("soon");
                        break;
                    default:
                        break;
                }
                std::string rest = ",\"Item\":{" + item + "}";
                if (rng() % 3 == 0) {
                    const Expression& c = pick(conditions);
                    rest += ",\"ConditionExpression\":" + str(c.text) + valuesMember({c.values});
                    if (rng() % 2) {
                        rest += ",\"ReturnValuesOnConditionCheckFailure\":\"ALL_OLD\"";
                    }
                }
                if (rng() % 4 == 0) {
                    rest += ",\"ReturnValues\":\"ALL_OLD\"";
                }
                requests.push_back({"PutItem", rest + "}"});
            } else if (action < 13) {
                const Expression& u = pick(updates);
                std::string rest = "," + key() + ",\"UpdateExpression\":" + str(u.text);
                std::string conditionValues;
                if (rng() % 3 == 0) {
                    const Expression& c = pick(conditions);
                    rest += ",\"ConditionExpression\":" + str(c.text);
                    conditionValues = c.values;
                    if (rng() % 2) {
                        rest += ",\"ReturnValuesOnConditionCheckFailure\":\"ALL_OLD\"";
                    }
                }
                // The pools use different placeholder names except :lim/:n style overlaps, which only
                // matter if both are present with different values; then the request is refused both ways.
                rest += valuesMember({u.values, conditionValues});
                const std::string& rv = returns[rng() % returns.size()];
                if (!rv.empty()) {
                    rest += ",\"ReturnValues\":" + str(rv);
                }
                requests.push_back({"UpdateItem", rest + "}"});
            } else if (action < 14) {
                std::string rest = "," + key();
                if (rng() % 2) {
                    const Expression& c = pick(conditions);
                    rest += ",\"ConditionExpression\":" + str(c.text) + valuesMember({c.values});
                }
                if (rng() % 2) {
                    rest += ",\"ReturnValues\":\"ALL_OLD\"";
                }
                requests.push_back({"DeleteItem", rest + "}"});
            } else if (action < 16) {
                std::string rest = "," + key();
                const std::string& projection = projections[rng() % projections.size()];
                if (!projection.empty()) {
                    rest += ",\"ProjectionExpression\":" + str(projection);
                }
                requests.push_back({"GetItem", rest + "}"});
            } else if (action < 18) {
                const bool byIndex = rng() % 3 == 0;
                std::string rest = byIndex ? ",\"IndexName\":\"by-colour\",\"KeyConditionExpression\":\"colour = :p\""
                                           : ",\"KeyConditionExpression\":\"pk = :p\"";
                std::string filterValues;
                if (rng() % 3) {
                    const Expression& c = pick(conditions);
                    rest += ",\"FilterExpression\":" + str(c.text);
                    filterValues = c.values;
                }
                const std::string& projection = projections[rng() % projections.size()];
                if (!projection.empty()) {
                    rest += ",\"ProjectionExpression\":" + str(projection);
                }
                if (byIndex) {
                    rest += valuesMember({"\":p\":" + S(rng() % 2 ? "red" : "blue"), filterValues});
                } else {
                    rest += valuesMember({"\":p\":" + S("p" + std::to_string(rng() % 5)), filterValues});
                }
                requests.push_back({"Query", rest + "}"});
            } else if (action < 19) {
                const Expression& c = pick(conditions);
                requests.push_back({"Scan", ",\"FilterExpression\":" + str(c.text) + valuesMember({c.values}) + "}"});
            } else if (rng() % 2) {
                // Puts in a batch or a transaction, one of them now and then
                // written in a way the direct route leaves to the general one.
                const bool batch = rng() % 2;
                std::string entries;
                const size_t n = 1 + rng() % 4;
                for (size_t k = 0; k < n; ++k) {
                    const std::string item = "{\"pk\":" + S("p" + std::to_string(rng() % 5)) +
                                             ",\"sk\":" + N(static_cast<double>(rng() % 4)) +
                                             ",\"version\":" + N(step) + ",\"colour\":" +
                                             (rng() % 4   ? S("red")
                                              : rng() % 2 ? S("r\\/ed")
                                                          : N(1)) +
                                             ",\"weight\":" + N(static_cast<double>(rng() % 5)) + "}";
                    entries += (k ? "," : "") + (batch ? "{\"PutRequest\":{\"Item\":" + item + "}}"
                                                       : "{\"Put\":{\"TableName\":\"@\",\"Item\":" + item + "}}");
                }
                requests.push_back({batch ? "BatchWriteItem" : "TransactWriteItems", entries + (batch ? "]}}" : "]}")});
            } else {
                // A transaction: an update, guarded by a condition check on another item.
                const Expression& u = pick(updates);
                const Expression& c = pick(conditions);
                requests.push_back({"TransactWriteItems",
                                    "{\"Update\":{\"TableName\":\"@\"," + key() +
                                        ",\"UpdateExpression\":" + str(u.text) + valuesMember({u.values}) +
                                        "}},{\"ConditionCheck\":{\"TableName\":\"@\"," + key() +
                                        ",\"ConditionExpression\":" + str(c.text) + valuesMember({c.values}) + "}}]}"});
            }
        }

        const auto bodyFor = [](const Request& request, std::string_view table) {
            if (request.operation == "TransactWriteItems") {
                std::string body = "{\"TransactItems\":[" + request.rest;
                for (size_t at = body.find('@'); at != std::string::npos; at = body.find('@', at)) {
                    body.replace(at, 1, table);
                }
                return body;
            }
            if (request.operation == "BatchWriteItem") {
                return "{\"RequestItems\":{\"" + std::string(table) + "\":[" + request.rest;
            }
            return "{\"TableName\":\"" + std::string(table) + "\"" + request.rest;
        };
        struct Counters {
            uint64_t directPuts = 0, textUpdates = 0, textFilters = 0;
        };
        const auto counters = [&d]() -> seastar::future<Counters> {
            Counters total;
            for (unsigned shard = 0; shard < timestar::shardCount(); ++shard) {
                const auto one = co_await d.stores->invoke_on(shard, [](DocStore& s) {
                    const auto& stats = s.tables().stats();
                    return Counters{stats.directPuts, stats.textUpdates, stats.textFilters};
                });
                total.directPuts += one.directPuts;
                total.textUpdates += one.textUpdates;
                total.textFilters += one.textFilters;
            }
            co_return total;
        };

        // --- as the server runs it
        std::vector<HttpDynamoDbHandler::Response> onText;
        onText.reserve(requests.size());
        for (const auto& request : requests) {
            onText.push_back(co_await d.handler->execute("default", request.operation, bodyFor(request, "OnText")));
        }
        const Counters afterText = co_await counters();
        EXPECT_GT(afterText.directPuts, 300u);
        EXPECT_GT(afterText.textUpdates, 100u);
        EXPECT_GT(afterText.textFilters, 200u);

        // --- with every text route off
        HttpDynamoDbHandler values(d.stores.get());
        values.setDirectRoutes(false);
        co_await d.stores->invoke_on_all([](DocStore& s) { s.tables().setForceParse(true); });
        size_t succeeded = 0;
        size_t refused = 0;
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto onValues =
                co_await values.execute("default", requests[i].operation, bodyFor(requests[i], "OnVals"));
            EXPECT_EQ(onText[i].status, onValues.status) << requests[i].operation << " " << requests[i].rest;
            EXPECT_EQ(onText[i].body, onValues.body) << requests[i].operation << " " << requests[i].rest;
            if (onText[i].body != onValues.body) {
                break;  // one difference changes everything after it
            }
            (onValues.status == 200 ? succeeded : refused) += 1;
        }
        const Counters afterValues = co_await counters();
        EXPECT_EQ(afterValues.directPuts, afterText.directPuts) << "the value routes were not the only ones taken";
        EXPECT_EQ(afterValues.textUpdates, afterText.textUpdates);
        EXPECT_EQ(afterValues.textFilters, afterText.textFilters);
        // The workload is neither all successes nor all refusals.
        EXPECT_GT(succeeded, requests.size() / 2);
        EXPECT_GT(refused, requests.size() / 20);

        // --- and the two tables hold the same items and the same index entries.
        for (const bool parse : {true, false}) {
            co_await d.stores->invoke_on_all([parse](DocStore& s) { s.tables().setForceParse(parse); });
            for (const char* more : {"", ",\"IndexName\":\"by-colour\"", ",\"IndexName\":\"by-weight\""}) {
                const Json text = co_await d.ok("Scan", "{\"TableName\":\"OnText\"" + std::string(more) + "}");
                const Json value = co_await d.ok("Scan", "{\"TableName\":\"OnVals\"" + std::string(more) + "}");
                EXPECT_EQ(json(at(text, "Items")), json(at(value, "Items"))) << more;
                EXPECT_GT(count(text), 3u) << more;
            }
        }
    });
}

// Binary keys: ordered by unsigned byte (not by their base64), on the table
// and through an index, with zeros and prefixes among them, across a restart.
SEASTAR_TEST_F(TableProtocolTest, BinaryKeys) {
    co_await withDynamo([](Dynamo& d) -> seastar::future<> {
        co_await d.createTable("Bins", "B", "B", withIndexes(def("tag", "B"), gsi("by-tag", "tag", "sk")));
        const auto B = [](std::string_view bytes) { return "{\"B\":\"" + table::base64EncodeCanonical(bytes) + "\"}"; };
        std::mt19937_64 rng(12);
        std::map<std::string, std::set<std::string>> model;
        for (int i = 0; i < 300; ++i) {
            const std::string pk(1 + rng() % 2, static_cast<char>(rng() % 3 ? rng() % 3 : 0xFF));
            std::string sk(1 + rng() % 4, '\0');
            for (auto& c : sk) {
                c = static_cast<char>(rng() % 3 == 0 ? 0 : rng() % 3 == 0 ? 0xFF : rng());
            }
            model[pk].insert(sk);
            (void)co_await d.ok("PutItem", "{\"TableName\":\"Bins\",\"Item\":{\"pk\":" + B(pk) + ",\"sk\":" + B(sk) +
                                               ",\"tag\":" + B(pk) + "}}");
            if (i == 150) {
                co_await d.restart();
            }
        }
        const auto keys = [](const std::set<std::string>& from) {
            std::vector<std::string> out;
            for (const auto& bytes : from) {
                out.push_back(table::base64EncodeCanonical(bytes));
            }
            return out;
        };
        const auto query = [&](std::string condition, std::string values,
                               bool index) -> seastar::future<std::vector<std::string>> {
            std::vector<std::string> out;
            std::string startKey;
            while (true) {
                const Json page =
                    co_await d.ok("Query", "{\"TableName\":\"Bins\",\"Limit\":7,\"KeyConditionExpression\":\"" +
                                               condition + "\",\"ExpressionAttributeValues\":{" + values + "}" +
                                               (index ? ",\"IndexName\":\"by-tag\"" : "") +
                                               (startKey.empty() ? "" : ",\"ExclusiveStartKey\":" + startKey) + "}");
                for (const auto& item : *at(page, "Items").get_if<JsonArray>()) {
                    out.push_back(*at(at(item, "sk"), "B").get_if<std::string>());
                }
                if (!has(page, "LastEvaluatedKey")) {
                    co_return out;
                }
                startKey = json(at(page, "LastEvaluatedKey"));
            }
        };
        for (const auto& [pk, sks] : model) {
            for (const bool index : {false, true}) {
                const std::string hash = index ? "tag = :p" : "pk = :p";
                EXPECT_EQ(co_await query(hash, "\":p\":" + B(pk), index), keys(sks));
                const std::string mid = *std::next(sks.begin(), static_cast<long>(sks.size() / 2));
                EXPECT_EQ(co_await query(hash + " AND sk > :v", "\":p\":" + B(pk) + ",\":v\":" + B(mid), index),
                          keys({sks.upper_bound(mid), sks.end()}));
                const std::string first = mid.substr(0, 1);
                std::set<std::string> starting;
                for (const auto& sk : sks) {
                    if (sk.starts_with(first)) {
                        starting.insert(sk);
                    }
                }
                EXPECT_EQ(
                    co_await query(hash + " AND begins_with(sk, :v)", "\":p\":" + B(pk) + ",\":v\":" + B(first), index),
                    keys(starting));
            }
            const Json got = co_await d.ok(
                "GetItem", "{\"TableName\":\"Bins\",\"Key\":{\"pk\":" + B(pk) + ",\"sk\":" + B(*sks.begin()) + "}}");
            EXPECT_TRUE(has(got, "Item"));
        }
        // Unpadded base64 names the same key; a string does not.
        EXPECT_TRUE(has(co_await d.ok("PutItem", R"({"TableName":"Bins","Item":{"pk":{"B":"AAE"},"sk":{"B":"AA"}}})"),
                        "Item") ||
                    has(co_await d.ok("GetItem", R"({"TableName":"Bins","Key":{"pk":{"B":"AAE="},"sk":{"B":"AA=="}}})"),
                        "Item"));
        EXPECT_NE((co_await d.error("PutItem", R"({"TableName":"Bins","Item":{"pk":{"S":"x"},"sk":{"B":"AA=="}}})"))
                      .find("Type mismatch for key pk expected: B actual: S"),
                  std::string::npos);
        EXPECT_NE((co_await d.error("PutItem", R"({"TableName":"Bins","Item":{"pk":{"B":""},"sk":{"B":"AA=="}}})"))
                      .find("empty binary value"),
                  std::string::npos);
        EXPECT_NE(
            (co_await d.error("PutItem",
                              R"({"TableName":"Bins","Item":{"pk":{"B":"AA=="},"sk":{"B":"AA=="},"tag":{"S":"x"}}})"))
                .find("Type mismatch for Index Key tag"),
            std::string::npos);
    });
}
