#include "http_dynamodb_handler.hpp"

#include "docstore_http.hpp"
#include "http_auth.hpp"
#include "logger.hpp"
#include "request_body.hpp"
#include "shard_count.hpp"
#include "table_direct.hpp"
#include "table_ops.hpp"
#include "table_reserved_words.hpp"
#include "timestar_config.hpp"

#include <tsl/robin_set.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <random>
#include <ranges>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/later.hh>
#include <unordered_set>

namespace timestar::http {

namespace {

// Not `using namespace timestar::docstore`: it has its own Condition and
// IndexDef (the document store's), which are not the table store's.
using namespace timestar::docstore::table;
using timestar::docstore::appendJsonString;
using timestar::docstore::DocStore;
using timestar::docstore::Json;
using timestar::docstore::JsonArray;
using timestar::docstore::JsonObject;
using timestar::docstore::parseJson;
using timestar::docstore::prefixEnd;
using timestar::docstore::validName;
using Response = HttpDynamoDbHandler::Response;

// ================================================================= errors

struct ApiFailure {
    Response response;
};

constexpr std::string_view kDynamo = "com.amazonaws.dynamodb.v20120810#";

[[noreturn]] void failWith(std::string type, std::string_view message, std::string_view extra = {}, int status = 400) {
    Response r;
    r.status = status;
    r.body = "{\"__type\":";
    appendJsonString(r.body, type);
    r.body.append(",\"message\":");
    appendJsonString(r.body, message);
    r.body.append(extra);
    r.body.push_back('}');
    throw ApiFailure{std::move(r)};
}

[[noreturn]] void validation(std::string_view message) {
    failWith("com.amazon.coral.validate#ValidationException", message);
}
[[noreturn]] void serialization(std::string_view message) {
    failWith("com.amazon.coral.service#SerializationException", message);
}
[[noreturn]] void tableNotFound() {
    failWith(std::string(kDynamo) + "ResourceNotFoundException", "Cannot do operations on a non-existent table");
}
[[noreturn]] void unsupported(std::string_view feature) {
    validation(std::string(feature) + " is not supported by this server");
}

[[noreturn]] void failOp(const OpError& error) {
    switch (error.kind) {
        case OpError::Kind::NoSuchTable:
            failWith(std::string(kDynamo) + "ResourceNotFoundException", error.message);
        case OpError::Kind::TableExists:
            failWith(std::string(kDynamo) + "ResourceInUseException", error.message);
        case OpError::Kind::LimitExceeded:
            failWith(std::string(kDynamo) + "LimitExceededException", error.message);
        case OpError::Kind::Validation:
            break;
    }
    validation(error.message);
}

// ========================================================= request fields

const JsonObject& asObject(const Json& value, std::string_view what) {
    const auto* obj = value.get_if<JsonObject>();
    if (!obj) {
        serialization(std::string(what) + " must be a JSON object");
    }
    return *obj;
}

// The member, or nullptr when absent or null.
const Json* member(const JsonObject& obj, std::string_view name) {
    const auto it = obj.find(name);
    if (it == obj.end() || it->second.holds<std::nullptr_t>()) {
        return nullptr;
    }
    return &it->second;
}

const std::string* optString(const JsonObject& obj, std::string_view name) {
    const Json* v = member(obj, name);
    if (!v) {
        return nullptr;
    }
    const auto* s = v->get_if<std::string>();
    if (!s) {
        serialization(std::string(name) + " must be a string");
    }
    return s;
}

const std::string& requireString(const JsonObject& obj, std::string_view name) {
    const auto* s = optString(obj, name);
    if (!s) {
        validation("The parameter " + std::string(name) + " is required");
    }
    return *s;
}

std::optional<bool> optBool(const JsonObject& obj, std::string_view name) {
    const Json* v = member(obj, name);
    if (!v) {
        return std::nullopt;
    }
    const auto* b = v->get_if<bool>();
    if (!b) {
        serialization(std::string(name) + " must be true or false");
    }
    return *b;
}

std::optional<uint64_t> optPositiveInt(const JsonObject& obj, std::string_view name) {
    const Json* v = member(obj, name);
    if (!v) {
        return std::nullopt;
    }
    const auto* n = v->get_if<double>();
    if (!n || std::floor(*n) != *n) {
        serialization(std::string(name) + " must be an integer");
    }
    if (*n < 1) {
        validation(std::string(name) + " must be greater than or equal to 1");
    }
    return static_cast<uint64_t>(*n);
}

const JsonArray* optArray(const JsonObject& obj, std::string_view name) {
    const Json* v = member(obj, name);
    if (!v) {
        return nullptr;
    }
    const auto* a = v->get_if<JsonArray>();
    if (!a) {
        serialization(std::string(name) + " must be a list");
    }
    return a;
}

void rejectLegacy(const JsonObject& obj, std::initializer_list<std::string_view> names) {
    for (auto name : names) {
        if (member(obj, name)) {
            validation(std::string(name) +
                       " is a legacy parameter that this server does not support: use the expression parameters");
        }
    }
}

void checkAccounting(const JsonObject& obj) {
    if (const auto* v = optString(obj, "ReturnConsumedCapacity"); v && *v != "NONE") {
        unsupported("ReturnConsumedCapacity");
    }
    if (const auto* v = optString(obj, "ReturnItemCollectionMetrics"); v && *v != "NONE") {
        unsupported("ReturnItemCollectionMetrics");
    }
}

// A table name, or the table part of a table ARN.
std::string_view tableNameOf(const std::string& raw) {
    std::string_view name = raw;
    if (name.starts_with("arn:")) {
        const size_t at = name.find("table/");
        if (at != std::string_view::npos) {
            name.remove_prefix(at + 6);
            if (const size_t slash = name.find('/'); slash != std::string_view::npos) {
                name = name.substr(0, slash);
            }
        }
    }
    if (!validTableName(name)) {
        validation(
            "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may "
            "contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'");
    }
    return name;
}

SchemaPtr requireTable(TableOps& ops, std::string_view ns, const JsonObject& obj) {
    SchemaPtr schema = ops.find(ns, tableNameOf(requireString(obj, "TableName")));
    if (!schema) {
        tableNotFound();
    }
    return schema;
}

AttrValue attrMap(const Json& value) {
    AttrValue out;
    if (auto err = wireToAttrMap(value, out)) {
        validation(*err);
    }
    return out;
}

// ============================================================ expressions

void loadPlaceholders(const JsonObject& obj, Placeholders& ph) {
    if (const Json* names = member(obj, "ExpressionAttributeNames")) {
        const auto& map = asObject(*names, "ExpressionAttributeNames");
        if (map.empty()) {
            validation("ExpressionAttributeNames must not be empty");
        }
        ph.namesSupplied = true;
        ph.reserveNames(map.size());
        for (const auto& [placeholder, name] : map) {
            const auto* s = name.get_if<std::string>();
            if (!s) {
                serialization("ExpressionAttributeNames values must be strings");
            }
            if (placeholder.size() < 2 || placeholder[0] != '#') {
                validation("ExpressionAttributeNames contains invalid key: Syntax error; key: \"" + placeholder + "\"");
            }
            if (s->empty()) {
                validation("ExpressionAttributeNames contains invalid value: Empty attribute name for key " +
                           placeholder);
            }
            ph.addName(placeholder, *s);
        }
    }
    if (const Json* values = member(obj, "ExpressionAttributeValues")) {
        const auto& map = asObject(*values, "ExpressionAttributeValues");
        if (map.empty()) {
            validation("ExpressionAttributeValues must not be empty");
        }
        ph.valuesSupplied = true;
        ph.reserveValues(map.size());
        for (const auto& [placeholder, value] : map) {
            if (placeholder.size() < 2 || placeholder[0] != ':') {
                validation("ExpressionAttributeValues contains invalid key: Syntax error; key: \"" + placeholder +
                           "\"");
            }
            AttrValue parsed;
            if (auto err = wireToAttr(value, parsed)) {
                validation("ExpressionAttributeValues contains invalid value: " + *err + " for key " + placeholder);
            }
            ph.addValue(placeholder, std::move(parsed));
        }
    }
}

std::optional<Condition> parseCondition(const JsonObject& obj, std::string_view field, Placeholders& ph) {
    const auto* text = optString(obj, field);
    if (!text) {
        return std::nullopt;
    }
    auto parsed = Condition::parse(*text, ph);
    if (!parsed) {
        validation("Invalid " + std::string(field) + ": " + parsed.error());
    }
    return std::move(*parsed);
}

std::optional<std::vector<Path>> parseProjectionField(const JsonObject& obj, Placeholders& ph) {
    const auto* text = optString(obj, "ProjectionExpression");
    if (!text) {
        return std::nullopt;
    }
    auto parsed = parseProjection(*text, ph);
    if (!parsed) {
        validation("Invalid ProjectionExpression: " + parsed.error());
    }
    return std::move(*parsed);
}

void finishPlaceholders(const Placeholders& ph, bool anyExpression) {
    if (!anyExpression) {
        if (ph.namesSupplied) {
            validation("ExpressionAttributeNames can only be specified when using expressions");
        }
        if (ph.valuesSupplied) {
            validation("ExpressionAttributeValues can only be specified when using expressions");
        }
    }
    if (auto err = ph.unusedError()) {
        validation(*err);
    }
}

// AttributesToGet: the one legacy parameter in use (dynamoose still sends it in
// BatchGetItem). Top-level names, each taken as it stands: "a.b" is a name, not
// a path. An empty list asks for everything.
std::optional<std::vector<Path>> parseAttributesToGet(const JsonObject& obj) {
    const auto* names = optArray(obj, "AttributesToGet");
    if (!names) {
        return std::nullopt;
    }
    std::string expressions;
    for (std::string_view name : {"ProjectionExpression", "FilterExpression", "KeyConditionExpression"}) {
        if (member(obj, name)) {
            expressions.append(expressions.empty() ? "" : ", ").append(name);
        }
    }
    if (!expressions.empty()) {
        validation(
            "Can not use both expression and non-expression parameters in the same request: Non-expression "
            "parameters: {AttributesToGet} Expression parameters: {" +
            expressions + "}");
    }
    std::vector<Path> paths;
    std::unordered_set<std::string_view> seen;
    for (const auto& entry : *names) {
        const auto* name = entry.get_if<std::string>();
        if (!name) {
            serialization("AttributesToGet must be a list of strings");
        }
        if (name->empty()) {
            validation("Empty attribute name");
        }
        if (!seen.insert(*name).second) {
            validation("Cannot have two attributes with the same name");
        }
        paths.push_back({PathElement{.name = *name}});
    }
    if (paths.empty()) {
        return std::nullopt;
    }
    return paths;
}

// What the read returns of each item, in either spelling, and the end of the
// placeholder checks. `otherExpression`: the request has another expression.
std::optional<std::vector<Path>> loadProjection(const JsonObject& obj, Placeholders& ph, bool otherExpression) {
    auto names = parseAttributesToGet(obj);
    auto paths = parseProjectionField(obj, ph);
    finishPlaceholders(ph, otherExpression || paths.has_value());
    return paths ? std::move(paths) : std::move(names);
}

// The first attribute name of every path a condition reads.
void collectRootNames(const ConditionNode& node, std::vector<std::string_view>& out) {
    for (const auto& operand : node.operands) {
        if (operand.kind != Operand::Kind::Value && !operand.path.empty()) {
            out.push_back(operand.path.front().name);
        }
    }
    for (const auto& child : node.children) {
        collectRootNames(child, out);
    }
}

// ================================================================= writes

// Puts' items go from the request's text straight to their stored text where
// they can (table_direct.hpp); the rest of the request is parsed and handled
// as always, with a number standing where each such item was.

// Thrown when the direct route turns out not to be sure after all; the request
// is then run again on the general route.
struct DirectRouteUnsure {};

// The typed value of a key attribute, {"S":"x"} or {"N":"1"} as an SDK writes
// it. False for anything else, which is then parsed.
bool quickTyped(std::string_view typed, AttrValue& out) {
    if (typed.size() < 8 || typed[0] != '{' || typed[1] != '"' || !typed.substr(3).starts_with("\":\"") ||
        !typed.ends_with("\"}")) {
        return false;
    }
    const std::string_view text = typed.substr(6, typed.size() - 8);
    if (text.find_first_of("\"\\") != std::string_view::npos) {
        return false;
    }
    if (typed[2] == 'S') {
        out = AttrValue::ofString(std::string(text));
        return true;
    }
    if (typed[2] == 'N') {
        out = AttrValue::ofNumber(0);
        return !parseWireNumber(text, out.number);
    }
    return false;
}

// The attributes of a directly written item that the table's declaration
// names: its key and its index keys. That is everything a put reads of the
// new item, so the full attribute map is never built.
void fillDeclaredAttributes(const TableSchema& schema, const LiftedItem& direct, AttrValue& out) {
    out.type = AttrType::Map;
    out.map.clear();
    out.map.reserve(2 + schema.indexes.size() * 2);
    const auto add = [&](const std::string& name) {
        if (out.find(name)) {
            return;
        }
        for (const auto& attribute : direct.attributes) {
            if (attribute.name != name) {
                continue;
            }
            Json typed;
            AttrValue value;
            if (!quickTyped(attribute.typed, value) &&
                (parseJson(attribute.typed, typed) || wireToAttr(typed, value, 1))) {
                throw DirectRouteUnsure{};
            }
            out.map.emplace_back(name, std::move(value));
            return;
        }
    };
    add(schema.hash.name);
    if (schema.hasRange) {
        add(schema.range.name);
    }
    for (const auto& index : schema.indexes) {
        add(index.hash.name);
        if (index.hasRange) {
            add(index.range.name);
        }
    }
}

AttrValue declaredAttributes(const TableSchema& schema, const LiftedItem& direct) {
    AttrValue out = AttrValue::ofMap();
    fillDeclaredAttributes(schema, direct, out);
    return out;
}

// Everything one write points at, at a stable address.
struct WriteState {
    SchemaPtr schema;
    AttrValue item;          // Put: the item. Otherwise: the key attributes.
    std::string storedItem;  // Put, direct route: the item's stored text
    Placeholders placeholders;
    std::optional<Condition> condition;
    std::optional<Update> update;
    Update noUpdate;
    WriteRequest request;
};

ReturnValues parseReturnValues(const JsonObject& obj, WriteRequest::Kind kind) {
    const auto* text = optString(obj, "ReturnValues");
    if (!text || *text == "NONE") {
        return ReturnValues::None;
    }
    if (*text == "ALL_OLD") {
        return ReturnValues::AllOld;
    }
    if (kind == WriteRequest::Kind::Update) {
        if (*text == "ALL_NEW") {
            return ReturnValues::AllNew;
        }
        if (*text == "UPDATED_OLD") {
            return ReturnValues::UpdatedOld;
        }
        if (*text == "UPDATED_NEW") {
            return ReturnValues::UpdatedNew;
        }
    }
    validation("Return values set to invalid value");
}

std::unique_ptr<WriteState> buildWrite(TableOps& ops, std::string_view ns, const JsonObject& obj,
                                       WriteRequest::Kind kind, bool allowReturnValues, bool allowCondition,
                                       LiftedItems* lifted = nullptr, SchemaPtr tableOverride = nullptr) {
    rejectLegacy(obj, {"Expected", "ConditionalOperator", "AttributeUpdates"});
    auto state = std::make_unique<WriteState>();
    state->schema = tableOverride ? std::move(tableOverride) : requireTable(ops, ns, obj);
    const TableSchema& schema = *state->schema;
    WriteRequest& request = state->request;
    request.kind = kind;
    request.schema = &schema;

    if (kind == WriteRequest::Kind::Put) {
        const Json* item = member(obj, "Item");
        if (!item) {
            validation("The parameter Item is required");
        }
        if (const double* position = lifted ? item->get_if<double>() : nullptr) {
            LiftedItem& direct = lifted->items.at(static_cast<size_t>(*position));
            state->item = declaredAttributes(schema, direct);
            state->storedItem = std::move(direct.stored);
            request.storedItem = &state->storedItem;
        } else {
            state->item = attrMap(*item);
        }
        auto key = itemKeyFrom(schema, state->item, false);
        if (!key) {
            validation(key.error());
        }
        if (auto err = validateIndexKeys(schema, state->item)) {
            validation(*err);
        }
        request.key = std::move(*key);
        request.item = &state->item;
    } else {
        const Json* keyJson = member(obj, "Key");
        if (!keyJson) {
            validation("The parameter Key is required");
        }
        state->item = attrMap(*keyJson);
        auto key = itemKeyFrom(schema, state->item, true);
        if (!key) {
            validation(key.error());
        }
        request.key = std::move(*key);
        request.keyAttributes = &state->item;
    }

    loadPlaceholders(obj, state->placeholders);
    bool anyExpression = false;
    if (allowCondition) {
        state->condition = parseCondition(obj, "ConditionExpression", state->placeholders);
        if (state->condition) {
            anyExpression = true;
            request.condition = &*state->condition;
        }
    }
    if (kind == WriteRequest::Kind::ConditionCheck && !state->condition) {
        validation("The parameter ConditionExpression is required for a ConditionCheck");
    }
    if (kind == WriteRequest::Kind::Update) {
        request.update = &state->noUpdate;
        if (const auto* text = optString(obj, "UpdateExpression")) {
            auto parsed = Update::parse(*text, state->placeholders);
            if (!parsed) {
                validation("Invalid UpdateExpression: " + parsed.error());
            }
            state->update = std::move(*parsed);
            request.update = &*state->update;
            anyExpression = true;
            for (const auto& action : state->update->actions()) {
                const std::string& root = action.path.front().name;
                if (root == schema.hash.name || (schema.hasRange && root == schema.range.name)) {
                    validation("One or more parameter values were invalid: Cannot update attribute " + root +
                               ". This attribute is part of the key");
                }
            }
        }
    }
    finishPlaceholders(state->placeholders, anyExpression);

    if (allowReturnValues) {
        request.returnValues = parseReturnValues(obj, kind);
    }
    if (const auto* text = optString(obj, "ReturnValuesOnConditionCheckFailure")) {
        if (*text == "ALL_OLD") {
            request.returnOldOnConditionFailure = true;
        } else if (*text != "NONE") {
            validation("ReturnValuesOnConditionCheckFailure must be ALL_OLD or NONE");
        }
    }
    return state;
}

Response writeResponse(const WriteOutcome& outcome) {
    switch (outcome.status) {
        case WriteStatus::Ok: {
            Response r;
            if (outcome.attributes.empty()) {
                r.body = "{}";
            } else {
                r.body = "{\"Attributes\":" + outcome.attributes + "}";
            }
            return r;
        }
        case WriteStatus::ConditionFailed:
            failWith(std::string(kDynamo) + "ConditionalCheckFailedException", "The conditional request failed",
                     outcome.oldItem.empty() ? std::string() : ",\"Item\":" + outcome.oldItem);
        case WriteStatus::Invalid:
            validation(outcome.error);
        case WriteStatus::NoSuchTable:
            break;
    }
    tableNotFound();
}

seastar::future<Response> writeItem(TableOps& ops, std::string_view ns, const JsonObject& obj, WriteRequest::Kind kind,
                                    LiftedItems* lifted = nullptr) {
    checkAccounting(obj);
    const auto state = buildWrite(ops, ns, obj, kind, true, true, lifted);
    const WriteOutcome outcome = co_await ops.write(state->request);
    co_return writeResponse(outcome);
}

// ================================================================== reads

// `textRoutes` false: project by building the item (the definition; a test seam).
void appendItem(std::string& out, std::string_view stored, const std::optional<std::vector<Path>>& projection,
                bool textRoutes) {
    if (!projection) {
        if (!storedItemToWire(out, stored)) {
            throw std::runtime_error("stored item is not readable");
        }
        return;
    }
    // A projection of top-level attributes is read off the text.
    if (textRoutes && projectTextToWire(out, stored, *projection)) {
        return;
    }
    AttrValue item;
    if (!parseStoredItem(stored, item)) {
        throw std::runtime_error("stored item is not readable");
    }
    appendWireMap(out, project(item, *projection));
}

seastar::future<Response> getItem(TableOps& ops, std::string_view ns, const JsonObject& obj, bool textRoutes) {
    checkAccounting(obj);
    const SchemaPtr schema = requireTable(ops, ns, obj);
    const Json* keyJson = member(obj, "Key");
    if (!keyJson) {
        validation("The parameter Key is required");
    }
    const AttrValue keyAttrs = attrMap(*keyJson);
    const auto key = itemKeyFrom(*schema, keyAttrs, true);
    if (!key) {
        validation(key.error());
    }
    Placeholders ph;
    loadPlaceholders(obj, ph);
    const auto projection = loadProjection(obj, ph, false);

    const auto stored = co_await ops.get(*schema, *key);
    Response r;
    if (!stored) {
        r.body = "{}";
        co_return r;
    }
    r.body.reserve(stored->size() * 2 + 16);
    r.body = "{\"Item\":";
    appendItem(r.body, *stored, projection, textRoutes);
    r.body.push_back('}');
    co_return r;
}

struct ReadState {
    SchemaPtr schema;
    const IndexDef* index = nullptr;
    Placeholders placeholders;
    std::optional<Condition> keyCondition;
    std::optional<Condition> filter;
    std::optional<std::vector<Path>> projection;
    bool countOnly = false;
    bool textRoutes = true;
    ReadPlan plan;
};

const KeyAttr& hashAttr(const ReadState& state) {
    return state.index ? state.index->hash : state.schema->hash;
}

void loadIndex(ReadState& state, const JsonObject& obj) {
    const auto* indexName = optString(obj, "IndexName");
    if (!indexName) {
        return;
    }
    state.index = state.schema->findIndex(*indexName);
    if (!state.index) {
        validation("The table does not have the specified index: " + *indexName);
    }
    if (!state.index->ready) {
        validation("Cannot read from backfilling global secondary index: " + *indexName);
    }
    if (optBool(obj, "ConsistentRead").value_or(false)) {
        validation("Consistent reads are not supported on global secondary indexes");
    }
}

void loadSelect(ReadState& state, const JsonObject& obj) {
    const auto* select = optString(obj, "Select");
    if (!select) {
        return;
    }
    const std::string projection = member(obj, "AttributesToGet") ? "AttributesToGet" : "ProjectionExpression";
    if (*select == "COUNT") {
        if (state.projection) {
            validation("Cannot specify the " + projection + " when choosing to get only the Count");
        }
        state.countOnly = true;
    } else if (*select == "SPECIFIC_ATTRIBUTES") {
        if (!state.projection) {
            validation("Must specify the ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES");
        }
    } else if (*select == "ALL_ATTRIBUTES" || *select == "ALL_PROJECTED_ATTRIBUTES") {
        if (state.projection) {
            validation("Cannot specify the " + projection + " when choosing to get " + *select);
        }
        if (*select == "ALL_PROJECTED_ATTRIBUTES" && !state.index) {
            validation("ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName");
        }
    } else {
        validation("Select must be ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, SPECIFIC_ATTRIBUTES or COUNT");
    }
}

// Moves the range's near edge past ExclusiveStartKey.
void applyStartKey(ReadState& state, const JsonObject& obj) {
    static constexpr std::string_view kInvalid = "The provided starting key is invalid";
    const Json* startKey = member(obj, "ExclusiveStartKey");
    if (!startKey) {
        return;
    }
    const TableSchema& schema = *state.schema;
    const AttrValue attrs = attrMap(*startKey);
    std::string resume;
    if (!state.index) {
        auto key = itemKeyFrom(schema, attrs, true);
        if (!key) {
            validation(kInvalid);
        }
        resume = std::move(key->key);
    } else {
        std::vector<std::string_view> names{schema.hash.name, state.index->hash.name};
        if (schema.hasRange) {
            names.push_back(schema.range.name);
        }
        if (state.index->hasRange) {
            names.push_back(state.index->range.name);
        }
        std::sort(names.begin(), names.end());
        names.erase(std::unique(names.begin(), names.end()), names.end());
        if (attrs.map.size() != names.size()) {
            validation(kInvalid);
        }
        auto key = itemKeyFrom(schema, attrs, false);
        if (!key) {
            validation(kInvalid);
        }
        auto entry = indexEntryKey(schema, *state.index, attrs, key->key);
        if (!entry) {
            validation(kInvalid);
        }
        resume = std::move(*entry);
    }
    ReadRequest& request = state.plan.request;
    // A start key comes from an earlier page of the same read, so it lies
    // inside the range the key condition selects. One that does not is a
    // mistake, and DynamoDB says so rather than answering from somewhere else.
    if (state.keyCondition && (resume < request.start || resume >= request.end)) {
        validation("The provided starting key does not match the range key predicate");
    }
    if (request.reverse) {
        request.end = std::min(request.end, resume);
    } else {
        resume.push_back('\0');
        request.start = std::max(request.start, resume);
    }
}

seastar::future<Response> runRead(TableOps& ops, ReadState& state) {
    ReadRequest& request = state.plan.request;
    request.schema = state.schema.get();
    request.index = state.index;
    request.filter = state.filter ? &*state.filter : nullptr;
    request.wantItems = !state.countOnly;

    ReadResult result = co_await ops.read(state.plan);
    if (result.noSuchTable) {
        tableNotFound();
    }

    Response r;
    uint64_t count = 0;
    r.body.reserve(result.itemArena.size() * 2 + 128);
    r.body.push_back('{');
    if (!state.countOnly) {
        r.body.append("\"Items\":[");
    }
    for (const auto& entry : result.entries) {
        if (!entry.matched) {
            continue;
        }
        if (!state.countOnly) {
            if (count > 0) {
                r.body.push_back(',');
            }
            appendItem(r.body, result.itemOf(entry), state.projection, state.textRoutes);
        }
        ++count;
    }
    if (!state.countOnly) {
        r.body.append("],");
    }
    char numBuf[32];
    auto appendU64 = [&](uint64_t v) {
        auto [ptr, ec] = std::to_chars(numBuf, numBuf + sizeof(numBuf), v);
        r.body.append(numBuf, static_cast<size_t>(ptr - numBuf));
    };
    r.body.append("\"Count\":");
    appendU64(count);
    r.body.append(",\"ScannedCount\":");
    appendU64(result.scannedCount);
    if (result.truncated && !result.lastOrder.empty()) {
        AttrValue last = AttrValue::ofMap();
        const std::string& order = result.lastOrder;
        const bool ok = state.index ? decodeIndexOrderKey(*state.schema, *state.index, order, last)
                                    : decodeItemOrderKey(*state.schema, order, last);
        if (!ok) {
            throw std::runtime_error("a key could not be decoded for LastEvaluatedKey");
        }
        r.body.append(",\"LastEvaluatedKey\":");
        appendWireMap(r.body, last);
    }
    r.body.push_back('}');
    co_return r;
}

// The physical range a key condition selects.
void applyKeyCondition(ReadState& state, const KeyCondition& condition) {
    static constexpr std::string_view kTypeMismatch =
        "One or more parameter values were invalid: Condition parameter type does not match schema type";
    const TableSchema& schema = *state.schema;
    const bool viaIndex = state.index != nullptr;
    const bool hasRange = viaIndex ? state.index->hasRange : schema.hasRange;
    const KeyAttr& rangeAttr = viaIndex ? state.index->range : schema.range;

    std::string prefix;
    if (viaIndex) {
        const auto hashBytes = encodeKeyAttr(state.index->hash, condition.hash, true);
        if (!hashBytes) {
            validation(kTypeMismatch);
        }
        prefix = indexPrefix(schema.id, state.index->id) + *hashBytes;
    } else {
        auto partition = partitionKeyFor(schema, condition.hash);
        if (!partition) {
            validation(partition.error());
        }
        state.plan.shard = TableOps::shardOf(*partition);
        prefix = std::move(partition->partition);
    }

    ReadRequest& request = state.plan.request;
    request.start = prefix;
    request.end = prefixEnd(prefix);
    using Op = KeyCondition::RangeOp;
    if (condition.rangeOp == Op::None || !hasRange) {
        return;
    }
    // In the table a range key ends the key and is written raw; in an index it
    // is followed by the item's key, so it is terminated.
    auto at = [&](const AttrValue& value) {
        const auto bytes = encodeKeyAttr(rangeAttr, value, viaIndex);
        if (!bytes) {
            validation(kTypeMismatch);
        }
        return prefix + *bytes;
    };
    // The first key after every key that has exactly this range value.
    auto after = [&](const AttrValue& value) {
        std::string key = at(value);
        if (viaIndex) {
            return prefixEnd(key);
        }
        key.push_back('\0');
        return key;
    };
    switch (condition.rangeOp) {
        case Op::Eq:
            request.start = at(condition.low);
            request.end = after(condition.low);
            break;
        case Op::Lt:
            request.end = at(condition.low);
            break;
        case Op::Le:
            request.end = after(condition.low);
            break;
        case Op::Gt:
            request.start = after(condition.low);
            break;
        case Op::Ge:
            request.start = at(condition.low);
            break;
        case Op::Between:
            request.start = at(condition.low);
            request.end = after(condition.high);
            break;
        case Op::BeginsWith: {
            if (condition.low.type != AttrType::String && condition.low.type != AttrType::Binary) {
                validation(
                    "Invalid KeyConditionExpression: Incorrect operand type for operator or function; "
                    "operator or function: begins_with, operand type: " +
                    std::string(typeName(condition.low.type)));
            }
            if (keyTypeName(rangeAttr.type) != typeName(condition.low.type)) {
                validation(kTypeMismatch);
            }
            const std::string first = condition.low.type == AttrType::Binary
                                          ? base64Decode(condition.low.text).value_or(std::string())
                                          : condition.low.text;
            std::string start = prefix;
            if (viaIndex) {
                appendKeyStringEscaped(start, first);
            } else {
                start.append(first);
            }
            request.end = first.empty() ? prefixEnd(prefix) : prefixEnd(start);
            request.start = std::move(start);
            break;
        }
        case Op::None:
            break;
    }
}

seastar::future<Response> query(TableOps& ops, std::string_view ns, const JsonObject& obj, bool textRoutes) {
    checkAccounting(obj);
    rejectLegacy(obj, {"KeyConditions", "QueryFilter", "ConditionalOperator"});
    ReadState state;
    state.textRoutes = textRoutes;
    state.schema = requireTable(ops, ns, obj);
    loadIndex(state, obj);

    loadPlaceholders(obj, state.placeholders);
    state.keyCondition = parseCondition(obj, "KeyConditionExpression", state.placeholders);
    if (!state.keyCondition) {
        validation("Either the KeyConditions or KeyConditionExpression parameter must be specified in the request.");
    }
    state.filter = parseCondition(obj, "FilterExpression", state.placeholders);
    state.projection = loadProjection(obj, state.placeholders, true);
    loadSelect(state, obj);

    const KeyAttr& hash = hashAttr(state);
    const bool hasRange = state.index ? state.index->hasRange : state.schema->hasRange;
    const std::string& rangeName = state.index ? state.index->range.name : state.schema->range.name;
    const auto keyCondition =
        extractKeyCondition(*state.keyCondition, hash.name, hasRange ? std::string_view(rangeName) : "");
    if (!keyCondition) {
        validation(keyCondition.error());
    }
    if (state.filter) {
        std::vector<std::string_view> names;
        collectRootNames(state.filter->root(), names);
        for (auto name : names) {
            if (name == hash.name || (hasRange && name == rangeName)) {
                validation("Filter Expression can only contain non-primary key attributes: Primary key attribute: " +
                           std::string(name));
            }
        }
    }

    ReadRequest& request = state.plan.request;
    request.reverse = !optBool(obj, "ScanIndexForward").value_or(true);
    request.limit = optPositiveInt(obj, "Limit").value_or(0);
    applyKeyCondition(state, *keyCondition);
    applyStartKey(state, obj);
    co_return co_await runRead(ops, state);
}

seastar::future<Response> scan(TableOps& ops, std::string_view ns, const JsonObject& obj, bool textRoutes) {
    checkAccounting(obj);
    rejectLegacy(obj, {"ScanFilter", "ConditionalOperator"});
    if (member(obj, "Segment") || member(obj, "TotalSegments")) {
        unsupported("Parallel scan (Segment / TotalSegments)");
    }
    ReadState state;
    state.textRoutes = textRoutes;
    state.schema = requireTable(ops, ns, obj);
    loadIndex(state, obj);

    loadPlaceholders(obj, state.placeholders);
    state.filter = parseCondition(obj, "FilterExpression", state.placeholders);
    state.projection = loadProjection(obj, state.placeholders, state.filter.has_value());
    loadSelect(state, obj);

    ReadRequest& request = state.plan.request;
    request.limit = optPositiveInt(obj, "Limit").value_or(0);
    request.start = state.index ? indexPrefix(state.schema->id, state.index->id) : tableItemPrefix(state.schema->id);
    request.end = prefixEnd(request.start);
    applyStartKey(state, obj);
    co_return co_await runRead(ops, state);
}

// ================================================================ batches

seastar::future<Response> batchGetItem(TableOps& ops, std::string_view ns, const JsonObject& obj, bool textRoutes) {
    checkAccounting(obj);
    const Json* requestItems = member(obj, "RequestItems");
    if (!requestItems) {
        validation("The parameter RequestItems is required");
    }
    struct Table {
        std::string name;
        SchemaPtr schema;
        Placeholders placeholders;
        std::optional<std::vector<Path>> projection;
    };
    struct Get {
        size_t table = 0;
        ItemKey key;
        std::optional<std::string> stored;
    };
    std::vector<Table> tables;
    std::vector<Get> gets;
    const auto& byTable = asObject(*requestItems, "RequestItems");
    tables.reserve(byTable.size());
    for (const auto& [rawName, spec] : byTable) {
        const auto& table = asObject(spec, "RequestItems entry");
        Table t;
        t.name = std::string(tableNameOf(rawName));
        t.schema = ops.find(ns, t.name);
        if (!t.schema) {
            tableNotFound();
        }
        loadPlaceholders(table, t.placeholders);
        t.projection = loadProjection(table, t.placeholders, false);
        const auto* keys = optArray(table, "Keys");
        if (!keys || keys->empty()) {
            validation("The parameter Keys is required and must not be empty for table " + t.name);
        }
        tsl::robin_set<std::string> seen;
        seen.reserve(keys->size());
        for (const auto& keyJson : *keys) {
            const AttrValue attrs = attrMap(keyJson);
            auto key = itemKeyFrom(*t.schema, attrs, true);
            if (!key) {
                validation(key.error());
            }
            if (!seen.insert(key->key).second) {
                validation("Provided list of item keys contains duplicates");
            }
            Get get;
            get.table = tables.size();
            get.key = std::move(*key);
            gets.push_back(std::move(get));
        }
        tables.push_back(std::move(t));
    }
    if (gets.empty()) {
        validation("The parameter RequestItems must name at least one table");
    }
    if (gets.size() > 100) {
        validation("Too many items requested for the BatchGetItem call");
    }

    std::vector<std::pair<const TableSchema*, const ItemKey*>> batchKeys;
    batchKeys.reserve(gets.size());
    for (const auto& get : gets) {
        batchKeys.emplace_back(tables[get.table].schema.get(), &get.key);
    }
    auto fetched = co_await ops.batchGet(batchKeys);
    size_t estimatedBytes = 64;
    for (size_t i = 0; i < gets.size(); ++i) {
        gets[i].stored = std::move(fetched[i]);
        if (gets[i].stored) {
            estimatedBytes += gets[i].stored->size() * 2 + 16;
        }
    }

    Response r;
    r.body.reserve(estimatedBytes);
    r.body = "{\"Responses\":{";
    for (size_t t = 0; t < tables.size(); ++t) {
        if (t > 0) {
            r.body.push_back(',');
        }
        appendJsonString(r.body, tables[t].name);
        r.body.append(":[");
        bool first = true;
        for (const auto& get : gets) {
            if (get.table != t || !get.stored) {
                continue;
            }
            if (!first) {
                r.body.push_back(',');
            }
            first = false;
            appendItem(r.body, *get.stored, tables[t].projection, textRoutes);
        }
        r.body.push_back(']');
    }
    r.body.append("},\"UnprocessedKeys\":{}}");
    co_return r;
}

seastar::future<Response> batchWriteItem(TableOps& ops, std::string_view ns, const JsonObject& obj,
                                         LiftedItems* lifted = nullptr) {
    checkAccounting(obj);
    const Json* requestItems = member(obj, "RequestItems");
    if (!requestItems) {
        validation("The parameter RequestItems is required");
    }
    std::vector<std::unique_ptr<WriteState>> writes;
    writes.reserve(25);
    tsl::robin_set<std::string_view> seen;
    seen.reserve(25);
    for (const auto& [rawName, list] : asObject(*requestItems, "RequestItems")) {
        const auto* requests = list.get_if<JsonArray>();
        if (!requests || requests->empty()) {
            validation("The batch write request list for a table cannot be null or empty: " + rawName);
        }
        SchemaPtr tableSchema = ops.find(ns, tableNameOf(rawName));
        if (!tableSchema) {
            tableNotFound();
        }
        for (const auto& entry : *requests) {
            const auto& request = asObject(entry, "A write request");
            const Json* put = member(request, "PutRequest");
            const Json* del = member(request, "DeleteRequest");
            if ((put != nullptr) == (del != nullptr)) {
                validation(
                    "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the "
                    "supported datatypes: a write request must be a PutRequest or a DeleteRequest");
            }
            const auto& inner = asObject(put ? *put : *del, put ? "PutRequest" : "DeleteRequest");
            auto state = buildWrite(ops, ns, inner, put ? WriteRequest::Kind::Put : WriteRequest::Kind::Delete, false,
                                    false, lifted, tableSchema);
            if (!seen.insert(std::string_view(state->request.key.key)).second) {
                validation("Provided list of item keys contains duplicates");
            }
            writes.push_back(std::move(state));
        }
    }
    if (writes.empty()) {
        validation("The parameter RequestItems must name at least one table");
    }
    if (writes.size() > 25) {
        validation("Too many items requested for the BatchWriteItem call");
    }

    std::vector<const WriteRequest*> reqPtrs;
    reqPtrs.reserve(writes.size());
    for (const auto& w : writes) {
        reqPtrs.push_back(&w->request);
    }
    const std::vector<WriteOutcome> outcomes = co_await ops.batchWrite(reqPtrs);
    for (const auto& outcome : outcomes) {
        if (outcome.status != WriteStatus::Ok) {
            (void)writeResponse(outcome);  // throws the matching error
        }
    }
    Response r;
    r.body = "{\"UnprocessedItems\":{}}";
    co_return r;
}

Response transactResponse(bool committed, const std::vector<WriteOutcome>& outcomes) {
    Response r;
    if (committed) {
        r.body = "{}";
        return r;
    }

    std::string reasons = ",\"CancellationReasons\":[";
    std::string codes;
    for (size_t i = 0; i < outcomes.size(); ++i) {
        const auto& outcome = outcomes[i];
        std::string_view code = "None";
        std::string reason = "{\"Code\":\"None\"}";
        if (outcome.status == WriteStatus::ConditionFailed) {
            code = "ConditionalCheckFailed";
            reason = "{\"Code\":\"ConditionalCheckFailed\",\"Message\":\"The conditional request failed\"";
            if (!outcome.oldItem.empty()) {
                reason.append(",\"Item\":").append(outcome.oldItem);
            }
            reason.push_back('}');
        } else if (outcome.status != WriteStatus::Ok) {
            code = "ValidationError";
            reason = "{\"Code\":\"ValidationError\",\"Message\":";
            appendJsonString(reason, outcome.status == WriteStatus::NoSuchTable
                                         ? std::string("Cannot do operations on a non-existent table")
                                         : outcome.error);
            reason.push_back('}');
        }
        if (i > 0) {
            reasons.push_back(',');
            codes.append(", ");
        }
        reasons.append(reason);
        codes.append(code);
    }
    reasons.push_back(']');
    failWith(std::string(kDynamo) + "TransactionCanceledException",
             "Transaction cancelled, please refer cancellation reasons for specific reasons [" + codes + "]", reasons);
}

seastar::future<Response> transactWriteItems(TableOps& ops, std::string_view ns, const JsonObject& obj,
                                             LiftedItems* lifted = nullptr) {
    checkAccounting(obj);
    const auto* items = optArray(obj, "TransactItems");
    if (!items || items->empty()) {
        validation("The parameter TransactItems is required and must not be empty");
    }
    if (items->size() > 100) {
        validation("Member must have length less than or equal to 100");
    }
    std::vector<std::unique_ptr<WriteState>> states;
    states.reserve(items->size());
    tsl::robin_set<std::string_view> seen;
    seen.reserve(items->size());
    for (const auto& entry : *items) {
        const auto& item = asObject(entry, "A transaction item");
        static constexpr std::pair<std::string_view, WriteRequest::Kind> kKinds[] = {
            {"Put", WriteRequest::Kind::Put},
            {"Update", WriteRequest::Kind::Update},
            {"Delete", WriteRequest::Kind::Delete},
            {"ConditionCheck", WriteRequest::Kind::ConditionCheck},
        };
        const Json* action = nullptr;
        WriteRequest::Kind kind = WriteRequest::Kind::Put;
        size_t named = 0;
        for (const auto& [name, k] : kKinds) {
            if (const Json* found = member(item, name)) {
                action = found;
                kind = k;
                ++named;
            }
        }
        if (named != 1) {
            validation("A transaction item must hold exactly one of Put, Update, Delete or ConditionCheck");
        }
        auto state = buildWrite(ops, ns, asObject(*action, "A transaction action"), kind, false, true, lifted);
        if (kind == WriteRequest::Kind::Update && !state->update) {
            validation("The parameter UpdateExpression is required for an Update in a transaction");
        }
        if (!seen.insert(state->request.key.key).second) {
            validation("Transaction request cannot include multiple operations on one item");
        }
        states.push_back(std::move(state));
    }

    std::vector<WriteRequest> actions;
    actions.reserve(states.size());
    for (const auto& state : states) {
        actions.push_back(state->request);
    }
    const TransactResult result = co_await ops.transact(actions);
    co_return transactResponse(result.committed, result.outcomes);
}

// ================================================================= tables

void appendKeySchema(std::string& out, const KeyAttr& hash, bool hasRange, const KeyAttr& range) {
    out.append("\"KeySchema\":[{\"AttributeName\":");
    appendJsonString(out, hash.name);
    out.append(",\"KeyType\":\"HASH\"}");
    if (hasRange) {
        out.append(",{\"AttributeName\":");
        appendJsonString(out, range.name);
        out.append(",\"KeyType\":\"RANGE\"}");
    }
    out.push_back(']');
}

std::string describeTable(const TableSchema& schema, std::string_view status) {
    std::vector<const KeyAttr*> attrs{&schema.hash};
    auto addAttr = [&attrs](const KeyAttr& attr) {
        for (const KeyAttr* seen : attrs) {
            if (seen->name == attr.name) {
                return;
            }
        }
        attrs.push_back(&attr);
    };
    if (schema.hasRange) {
        addAttr(schema.range);
    }
    for (const auto& index : schema.indexes) {
        addAttr(index.hash);
        if (index.hasRange) {
            addAttr(index.range);
        }
    }

    const std::string arn = "arn:aws:dynamodb:timestar:000000000000:table/" + schema.name;
    static constexpr std::string_view kThroughput =
        "\"ProvisionedThroughput\":{\"NumberOfDecreasesToday\":0,\"ReadCapacityUnits\":0,\"WriteCapacityUnits\":0}";
    std::string out = "{\"AttributeDefinitions\":[";
    for (size_t i = 0; i < attrs.size(); ++i) {
        if (i > 0) {
            out.push_back(',');
        }
        out.append("{\"AttributeName\":");
        appendJsonString(out, attrs[i]->name);
        out.append(",\"AttributeType\":\"").append(keyTypeName(attrs[i]->type)).append("\"}");
    }
    out.append("],\"TableName\":");
    appendJsonString(out, schema.name);
    out.push_back(',');
    appendKeySchema(out, schema.hash, schema.hasRange, schema.range);
    out.append(",\"TableStatus\":\"").append(status).append("\"");
    char created[32];
    std::snprintf(created, sizeof(created), "%.3f", static_cast<double>(schema.createdMs) / 1000.0);
    out.append(",\"CreationDateTime\":").append(created);
    out.push_back(',');
    out.append(kThroughput);
    out.append(",\"TableSizeBytes\":0,\"ItemCount\":0,\"TableArn\":");
    appendJsonString(out, arn);
    out.append(",\"TableId\":\"").append(std::to_string(schema.id)).append("\"");
    out.append(",\"BillingModeSummary\":{\"BillingMode\":\"PAY_PER_REQUEST\"}");
    if (!schema.indexes.empty()) {
        out.append(",\"GlobalSecondaryIndexes\":[");
        for (size_t i = 0; i < schema.indexes.size(); ++i) {
            const auto& index = schema.indexes[i];
            if (i > 0) {
                out.push_back(',');
            }
            out.append("{\"IndexName\":");
            appendJsonString(out, index.name);
            out.push_back(',');
            appendKeySchema(out, index.hash, index.hasRange, index.range);
            out.append(",\"Projection\":{\"ProjectionType\":\"ALL\"},\"IndexStatus\":\"");
            out.append(index.ready ? "ACTIVE" : "CREATING");
            out.append("\",");
            if (!index.ready) {
                out.append("\"Backfilling\":true,");
            }
            out.append(kThroughput);
            out.append(",\"IndexSizeBytes\":0,\"ItemCount\":0,\"IndexArn\":");
            appendJsonString(out, arn + "/index/" + index.name);
            out.push_back('}');
        }
        out.push_back(']');
    }
    out.append(",\"DeletionProtectionEnabled\":false}");
    return out;
}

struct KeySchemaNames {
    std::string hash;
    std::string range;
};

KeySchemaNames parseKeySchema(const JsonObject& obj) {
    const auto* elements = optArray(obj, "KeySchema");
    if (!elements || elements->empty() || elements->size() > 2) {
        validation("KeySchema must hold a HASH key and at most one RANGE key");
    }
    KeySchemaNames out;
    for (const auto& element : *elements) {
        const auto& e = asObject(element, "A KeySchema element");
        const std::string& name = requireString(e, "AttributeName");
        const std::string& type = requireString(e, "KeyType");
        if (type == "HASH" && out.hash.empty()) {
            out.hash = name;
        } else if (type == "RANGE" && out.range.empty()) {
            out.range = name;
        } else {
            validation("Invalid KeySchema: the first element must be a HASH key and the second, if any, a RANGE key");
        }
    }
    if (out.hash.empty()) {
        validation("Invalid KeySchema: Some index key attribute have no definition");
    }
    if (out.hash == out.range) {
        validation("Both the Hash Key and the Range Key element in the KeySchema have the same name");
    }
    return out;
}

KeyAttr keyAttrFor(const JsonObject& request, const std::string& name) {
    const auto* definitions = optArray(request, "AttributeDefinitions");
    if (definitions) {
        for (const auto& definition : *definitions) {
            const auto& d = asObject(definition, "An AttributeDefinitions element");
            if (requireString(d, "AttributeName") != name) {
                continue;
            }
            const std::string& type = requireString(d, "AttributeType");
            if (type == "S") {
                return KeyAttr{name, KeyType::String};
            }
            if (type == "N") {
                return KeyAttr{name, KeyType::Number};
            }
            if (type == "B") {
                return KeyAttr{name, KeyType::Binary};
            }
            validation("AttributeType must be S, N or B");
        }
    }
    validation(
        "One or more parameter values were invalid: Some index key attributes are not defined in "
        "AttributeDefinitions. Keys: [" +
        name + "]");
}

IndexDef parseIndex(const JsonObject& request, const JsonObject& spec) {
    IndexDef index;
    index.name = requireString(spec, "IndexName");
    if (!validTableName(index.name)) {
        validation(
            "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may "
            "contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'");
    }
    const auto keys = parseKeySchema(spec);
    index.hash = keyAttrFor(request, keys.hash);
    if (!keys.range.empty()) {
        index.hasRange = true;
        index.range = keyAttrFor(request, keys.range);
    }
    if (const Json* projection = member(spec, "Projection")) {
        const auto* type = optString(asObject(*projection, "Projection"), "ProjectionType");
        if (type && *type != "ALL") {
            unsupported("An index projection other than ALL (" + *type + ")");
        }
    }
    return index;
}

void rejectStreams(const JsonObject& obj) {
    if (const Json* stream = member(obj, "StreamSpecification")) {
        if (optBool(asObject(*stream, "StreamSpecification"), "StreamEnabled").value_or(false)) {
            unsupported("DynamoDB Streams (StreamSpecification)");
        }
    }
}

seastar::future<Response> createTable(TableOps& ops, std::string_view ns, const JsonObject& obj) {
    TableSchema proposed;
    proposed.ns = std::string(ns);
    proposed.name = std::string(tableNameOf(requireString(obj, "TableName")));
    const auto keys = parseKeySchema(obj);
    proposed.hash = keyAttrFor(obj, keys.hash);
    if (!keys.range.empty()) {
        proposed.hasRange = true;
        proposed.range = keyAttrFor(obj, keys.range);
    }
    if (const auto* local = optArray(obj, "LocalSecondaryIndexes"); local && !local->empty()) {
        unsupported("Local secondary indexes");
    }
    rejectStreams(obj);
    if (const auto* indexes = optArray(obj, "GlobalSecondaryIndexes")) {
        if (indexes->size() > kMaxIndexesPerTable) {
            failWith(std::string(kDynamo) + "LimitExceededException", "Index limit exceeded for this table");
        }
        for (const auto& spec : *indexes) {
            IndexDef index = parseIndex(obj, asObject(spec, "A GlobalSecondaryIndexes element"));
            if (proposed.findIndex(index.name)) {
                validation("One or more parameter values were invalid: Duplicate index name: " + index.name);
            }
            proposed.indexes.push_back(std::move(index));
        }
    }
    auto created = co_await ops.createTable(std::move(proposed));
    if (!created) {
        failOp(created.error());
    }
    Response r;
    r.body = "{\"TableDescription\":" + describeTable(*created, "ACTIVE") + "}";
    co_return r;
}

seastar::future<Response> updateTable(TableOps& ops, std::string_view ns, const JsonObject& obj) {
    const std::string name(tableNameOf(requireString(obj, "TableName")));
    if (!ops.find(ns, name)) {
        tableNotFound();
    }
    rejectStreams(obj);
    if (const auto* updates = optArray(obj, "GlobalSecondaryIndexUpdates")) {
        size_t structural = 0;
        for (const auto& entry : *updates) {
            const auto& update = asObject(entry, "A GlobalSecondaryIndexUpdates element");
            structural += member(update, "Create") != nullptr;
            structural += member(update, "Delete") != nullptr;
        }
        if (structural > 1) {
            failWith(std::string(kDynamo) + "LimitExceededException",
                     "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per "
                     "table");
        }
        for (const auto& entry : *updates) {
            const auto& update = asObject(entry, "A GlobalSecondaryIndexUpdates element");
            if (const Json* create = member(update, "Create")) {
                auto result =
                    co_await ops.createIndex(std::string(ns), name, parseIndex(obj, asObject(*create, "Create")));
                if (!result) {
                    failOp(result.error());
                }
            } else if (const Json* del = member(update, "Delete")) {
                auto result = co_await ops.deleteIndex(std::string(ns), name,
                                                       requireString(asObject(*del, "Delete"), "IndexName"));
                if (!result) {
                    failOp(result.error());
                }
            }
            // "Update" changes provisioned throughput, which does not exist here.
        }
    }
    const SchemaPtr schema = ops.find(ns, name);
    if (!schema) {
        tableNotFound();
    }
    Response r;
    r.body = "{\"TableDescription\":" + describeTable(*schema, "ACTIVE") + "}";
    co_return r;
}

seastar::future<Response> updateTimeToLive(TableOps& ops, std::string_view ns, const JsonObject& obj) {
    const SchemaPtr schema = requireTable(ops, ns, obj);
    const Json* specJson = member(obj, "TimeToLiveSpecification");
    if (!specJson) {
        validation("The parameter TimeToLiveSpecification is required");
    }
    const auto& spec = asObject(*specJson, "TimeToLiveSpecification");
    const auto enabled = optBool(spec, "Enabled");
    if (!enabled) {
        validation("The parameter TimeToLiveSpecification.Enabled is required");
    }
    const std::string& attribute = requireString(spec, "AttributeName");
    if (attribute.empty()) {
        validation("TimeToLiveSpecification.AttributeName must not be empty");
    }
    if (*enabled && !schema->ttlAttribute.empty()) {
        validation("TimeToLive is already enabled");
    }
    if (!*enabled && schema->ttlAttribute.empty()) {
        validation("TimeToLive is already disabled");
    }
    if (!*enabled && schema->ttlAttribute != attribute) {
        validation("TimeToLive is active on a different AttributeName: current AttributeName is " +
                   schema->ttlAttribute);
    }
    auto result = co_await ops.setTtl(schema->ns, schema->name, *enabled ? attribute : std::string());
    if (!result) {
        failOp(result.error());
    }
    Response r;
    r.body = "{\"TimeToLiveSpecification\":{\"AttributeName\":";
    appendJsonString(r.body, attribute);
    r.body.append(*enabled ? ",\"Enabled\":true}}" : ",\"Enabled\":false}}");
    co_return r;
}

Response describeTimeToLive(TableOps& ops, std::string_view ns, const JsonObject& obj) {
    const SchemaPtr schema = requireTable(ops, ns, obj);
    Response r;
    if (schema->ttlAttribute.empty()) {
        r.body = "{\"TimeToLiveDescription\":{\"TimeToLiveStatus\":\"DISABLED\"}}";
    } else {
        r.body = "{\"TimeToLiveDescription\":{\"AttributeName\":";
        appendJsonString(r.body, schema->ttlAttribute);
        r.body.append(",\"TimeToLiveStatus\":\"ENABLED\"}}");
    }
    return r;
}

Response listTables(TableOps& ops, std::string_view ns, const JsonObject& obj) {
    const uint64_t limit = std::min<uint64_t>(optPositiveInt(obj, "Limit").value_or(100), 100);
    const auto* after = optString(obj, "ExclusiveStartTableName");
    Response r;
    r.body = "{\"TableNames\":[";
    uint64_t listed = 0;
    std::string last;
    bool more = false;
    for (const auto& schema : ops.list(ns)) {
        if (after && schema->name <= *after) {
            continue;
        }
        if (listed == limit) {
            more = true;
            break;
        }
        if (listed++ > 0) {
            r.body.push_back(',');
        }
        appendJsonString(r.body, schema->name);
        last = schema->name;
    }
    r.body.push_back(']');
    if (more) {
        r.body.append(",\"LastEvaluatedTableName\":");
        appendJsonString(r.body, last);
    }
    r.body.push_back('}');
    return r;
}

std::string newRequestId() {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    static constexpr char kAlphabet[] = "0123456789ABCDEFGHIJKLMNOPQRSTUV";
    std::string id(52, '0');
    uint64_t bits = 0;
    int have = 0;
    for (auto& c : id) {
        if (have < 5) {
            bits = rng();
            have = 64;
        }
        c = kAlphabet[bits & 31];
        bits >>= 5;
        have -= 5;
    }
    return id;
}

// The server's token, presented as a Bearer token or as the access key id of
// an AWS signature.
bool authorized(const seastar::http::request& req, const std::string& token) {
    const auto header = req.get_header("Authorization");
    const std::string_view value(header.data(), header.size());
    static constexpr std::string_view kCredential = "Credential=";
    if (const size_t at = value.find(kCredential); at != std::string_view::npos) {
        std::string_view accessKey = value.substr(at + kCredential.size());
        accessKey = accessKey.substr(0, accessKey.find('/'));
        return constantTimeEquals(accessKey, token);
    }
    return checkAuth(req, token) == nullptr;
}

class DynamoRouteHandler : public seastar::httpd::handler_base {
public:
    DynamoRouteHandler(HttpDynamoDbHandler* parent, std::string authToken)
        : parent_(parent), authToken_(std::move(authToken)) {}

    seastar::future<std::unique_ptr<seastar::http::reply>> handle(const seastar::sstring& /*path*/,
                                                                  std::unique_ptr<seastar::http::request> req,
                                                                  std::unique_ptr<seastar::http::reply> rep) override {
        // The body is read before anything is decided (see "Read a request
        // body before replying" in CLAUDE.md).
        seastar::sstring body;
        const auto bodyStatus = co_await readRequestBody(*req, timestar::config().docstore.max_body_bytes, body);
        Response response;
        if (bodyStatus != BodyStatus::Ok) {
            response.status = 400;
            response.body = bodyStatus == BodyStatus::TooLarge
                                ? "{\"__type\":\"com.amazon.coral.service#SerializationException\",\"message\":\"The "
                                  "request body exceeds docstore.max_body_bytes\"}"
                                : "{\"__type\":\"com.amazon.coral.service#SerializationException\",\"message\":\"The "
                                  "request body was incomplete\"}";
        } else if (!authToken_.empty() && !authorized(*req, authToken_)) {
            response.status = 400;
            response.body =
                "{\"__type\":\"com.amazon.coral.service#UnrecognizedClientException\",\"message\":\"The "
                "security token included in the request is invalid.\"}";
        } else {
            static constexpr std::string_view kTargetPrefix = "DynamoDB_20120810.";
            const auto target = req->get_header("X-Amz-Target");
            std::string_view operation(target.data(), target.size());
            if (operation.starts_with(kTargetPrefix)) {
                operation.remove_prefix(kTargetPrefix.size());
            } else {
                operation = {};
            }
            std::string ns(HttpDynamoDbHandler::kDefaultNamespace);
            if (req->param.exists("ns")) {
                std::string_view raw = req->param.at("ns");
                while (!raw.empty() && raw.front() == '/') {
                    raw.remove_prefix(1);
                }
                if (!raw.empty()) {
                    ns.assign(raw);
                }
            }
            response = co_await parent_->executeView(ns, operation, std::string_view(body.data(), body.size()));
        }
        using status = seastar::http::reply::status_type;
        rep->set_status(response.status == 200
                            ? status::ok
                            : (response.status == 400 ? status::bad_request : status::internal_server_error));
        rep->_headers["Content-Type"] = "application/x-amz-json-1.0";
        rep->_headers["x-amzn-RequestId"] = newRequestId();
        rep->_content = std::move(response.body);
        co_return rep;
    }

private:
    HttpDynamoDbHandler* parent_;
    std::string authToken_;
};

}  // namespace

void HttpDynamoDbHandler::registerRoutes(seastar::httpd::routes& r, std::string_view authToken) {
    using op = seastar::httpd::operation_type;
    // seastar::httpd::routes takes ownership of the raw pointers.
    r.add(op::POST, seastar::httpd::url("/dynamodb").remainder("ns"),
          new DynamoRouteHandler(this, std::string(authToken)));
    r.add(op::POST, seastar::httpd::url("/"), new DynamoRouteHandler(this, std::string(authToken)));
    timestar::http_log.info("Registered DynamoDB protocol endpoint at POST /dynamodb[/{{ns}}] and POST /{}",
                            authToken.empty() ? "" : " (auth required)");
}

// ================================================= zero-DOM direct routes
//
// Strict, fallback-safe direct parsers for the common shapes of GetItem,
// plain PutItem (after liftItems), and plain DeleteItem. Any escape, non-ASCII
// byte, unknown/duplicate field, ARN table name, binary key, expression, or
// validation error returns false so the request falls back untouched to the
// general Glaze DOM route, which remains the single source of truth for every
// error message and edge case.

namespace {

inline void skipWs(const char*& p, const char* end) {
    while (p < end && (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n')) {
        ++p;
    }
}

// Reads a JSON string containing only plain printable ASCII with no escapes.
inline bool readPlainString(const char*& p, const char* end, std::string_view& out) {
    if (p >= end || *p != '"') {
        return false;
    }
    ++p;
    const char* const start = p;
    while (p < end) {
        const unsigned char c = static_cast<unsigned char>(*p);
        if (c == '"') {
            out = std::string_view(start, static_cast<size_t>(p - start));
            ++p;
            return true;
        }
        if (c < 0x20 || c >= 0x80 || c == '\\') {
            return false;
        }
        ++p;
    }
    return false;
}

inline bool consumeLiteral(const char*& p, const char* end, std::string_view lit) {
    if (static_cast<size_t>(end - p) < lit.size() || std::memcmp(p, lit.data(), lit.size()) != 0) {
        return false;
    }
    p += lit.size();
    return true;
}

inline bool readQuickScalarKeyValue(const char*& p, const char* end, RawKeyAttr& attr) {
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    std::string_view tag;
    if (!readPlainString(p, end, tag) || tag.size() != 1) {
        return false;
    }
    const char kind = tag[0];
    if (kind != 'S' && kind != 'N') {
        return false;
    }
    skipWs(p, end);
    if (p >= end || *p != ':') {
        return false;
    }
    ++p;
    skipWs(p, end);
    std::string_view val;
    if (!readPlainString(p, end, val)) {
        return false;
    }
    skipWs(p, end);
    if (p >= end || *p != '}') {
        return false;
    }
    ++p;
    if (kind == 'S') {
        attr.type = AttrType::String;
        attr.text = val;
        return true;
    }
    attr.type = AttrType::Number;
    return !parseWireNumber(val, attr.number);
}

inline bool readQuickKeyObject(const char*& p, const char* end, std::array<RawKeyAttr, 2>& attrs, size_t& count) {
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    count = 0;
    if (p >= end || *p == '}') {
        return false;  // empty Key -> general route for ValidationException
    }
    for (;;) {
        if (count >= 2) {
            return false;
        }
        std::string_view name;
        if (!readPlainString(p, end, name) || name.empty()) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        attrs[count].name = name;
        if (!readQuickScalarKeyValue(p, end, attrs[count])) {
            return false;
        }
        ++count;
        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        return true;
    }
}

inline bool isIdentStart(char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
}

inline bool isIdentChar(char c) {
    return isIdentStart(c) || (c >= '0' && c <= '9');
}

bool isDynamoReservedWord(std::string_view name) {
    if (name.empty() || name.size() > 32) {
        return false;
    }
    char upper[32];
    for (size_t i = 0; i < name.size(); ++i) {
        char c = name[i];
        if (c >= 'a' && c <= 'z') {
            c = static_cast<char>(c - ('a' - 'A'));
        }
        upper[i] = c;
    }
    const std::string_view key(upper, name.size());
    return std::binary_search(std::begin(kReservedWords), std::end(kReservedWords), key);
}

bool parsePlainProjectionList(std::string_view expr, std::array<std::string_view, 8>& out, size_t& count) {
    const char* p = expr.data();
    const char* const end = p + expr.size();
    count = 0;
    skipWs(p, end);
    if (p >= end) {
        return false;
    }
    for (;;) {
        if (count >= out.size() || p >= end || !isIdentStart(*p)) {
            return false;
        }
        const char* const start = p;
        ++p;
        while (p < end && isIdentChar(*p)) {
            ++p;
        }
        const std::string_view name(start, static_cast<size_t>(p - start));
        if (isDynamoReservedWord(name)) {
            return false;
        }
        for (size_t i = 0; i < count; ++i) {
            if (out[i] == name) {
                return false;  // duplicate -> general route for exact overlap error
            }
        }
        out[count++] = name;
        skipWs(p, end);
        if (p == end) {
            return true;
        }
        if (*p != ',') {
            return false;  // '.', '[', etc. -> general route
        }
        ++p;
        skipWs(p, end);
    }
}

bool parseFastKeyRequest(std::string_view body, bool allowReturnValues, bool allowProjection,
                         std::string_view& tableName, std::array<RawKeyAttr, 2>& keyAttrs, size_t& keyCount,
                         ReturnValues& returnValues, std::array<std::string_view, 8>& projNames, size_t& projCount) {
    const char* p = body.data();
    const char* const end = p + body.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kTable = 1u << 0;
    constexpr uint32_t kKey = 1u << 1;
    constexpr uint32_t kConsistent = 1u << 2;
    constexpr uint32_t kCap = 1u << 3;
    constexpr uint32_t kMetrics = 1u << 4;
    constexpr uint32_t kRetVal = 1u << 5;
    constexpr uint32_t kProj = 1u << 6;
    returnValues = ReturnValues::None;
    keyCount = 0;
    projCount = 0;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "TableName") {
            if ((seen & kTable) || !readPlainString(p, end, tableName) || tableName.starts_with("arn:") ||
                !validTableName(tableName)) {
                return false;
            }
            seen |= kTable;
        } else if (field == "Key") {
            if ((seen & kKey) || !readQuickKeyObject(p, end, keyAttrs, keyCount)) {
                return false;
            }
            seen |= kKey;
        } else if (field == "ConsistentRead") {
            if (seen & kConsistent) {
                return false;
            }
            if (!consumeLiteral(p, end, "true") && !consumeLiteral(p, end, "false") &&
                !consumeLiteral(p, end, "null")) {
                return false;
            }
            seen |= kConsistent;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else if (field == "ReturnItemCollectionMetrics") {
            if (seen & kMetrics) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kMetrics;
        } else if (allowReturnValues && field == "ReturnValues") {
            if (seen & kRetVal) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                std::string_view v;
                if (!readPlainString(p, end, v)) {
                    return false;
                }
                if (v == "NONE") {
                    returnValues = ReturnValues::None;
                } else if (v == "ALL_OLD") {
                    returnValues = ReturnValues::AllOld;
                } else {
                    return false;
                }
            }
            seen |= kRetVal;
        } else if (allowProjection && field == "ProjectionExpression") {
            if (seen & kProj) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                std::string_view expr;
                if (!readPlainString(p, end, expr) || !parsePlainProjectionList(expr, projNames, projCount)) {
                    return false;
                }
            }
            seen |= kProj;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        return p == end && (seen & kTable) && (seen & kKey);
    }
}

bool parseSimpleHashEqExpr(std::string_view expr, std::string_view& attrName, std::string_view& placeholder) {
    const char* p = expr.data();
    const char* const end = p + expr.size();
    skipWs(p, end);
    if (p >= end || !isIdentStart(*p)) {
        return false;
    }
    const char* const nameStart = p++;
    while (p < end && isIdentChar(*p)) {
        ++p;
    }
    attrName = std::string_view(nameStart, static_cast<size_t>(p - nameStart));
    if (isDynamoReservedWord(attrName)) {
        return false;
    }
    skipWs(p, end);
    if (p >= end || *p != '=') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p != ':') {
        return false;
    }
    const char* const phStart = p++;
    if (p >= end || !isIdentChar(*p)) {
        return false;
    }
    while (p < end && isIdentChar(*p)) {
        ++p;
    }
    placeholder = std::string_view(phStart, static_cast<size_t>(p - phStart));
    skipWs(p, end);
    return p == end;
}

bool parseFastSimpleQueryRequest(std::string_view body, std::string_view& tableName, std::string_view& indexName,
                                 bool& hasIndex, RawKeyAttr& hashAttr, bool& reverse, uint64_t& limit) {
    const char* p = body.data();
    const char* const end = p + body.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kTable = 1u << 0;
    constexpr uint32_t kKeyCond = 1u << 1;
    constexpr uint32_t kVals = 1u << 2;
    constexpr uint32_t kForward = 1u << 3;
    constexpr uint32_t kLimit = 1u << 4;
    constexpr uint32_t kConsistent = 1u << 5;
    constexpr uint32_t kCap = 1u << 6;
    constexpr uint32_t kMetrics = 1u << 7;
    constexpr uint32_t kIndex = 1u << 8;

    std::string_view exprAttrName;
    std::string_view exprPlaceholder;
    std::string_view valPlaceholder;
    indexName = {};
    hasIndex = false;
    bool consistentRead = false;
    reverse = false;
    limit = 0;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "TableName") {
            if ((seen & kTable) || !readPlainString(p, end, tableName) || tableName.starts_with("arn:") ||
                !validTableName(tableName)) {
                return false;
            }
            seen |= kTable;
        } else if (field == "IndexName") {
            if (seen & kIndex) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                if (!readPlainString(p, end, indexName) || indexName.empty()) {
                    return false;
                }
                hasIndex = true;
            }
            seen |= kIndex;
        } else if (field == "KeyConditionExpression") {
            std::string_view expr;
            if ((seen & kKeyCond) || !readPlainString(p, end, expr) ||
                !parseSimpleHashEqExpr(expr, exprAttrName, exprPlaceholder)) {
                return false;
            }
            seen |= kKeyCond;
        } else if (field == "ExpressionAttributeValues") {
            if (seen & kVals) {
                return false;
            }
            if (p >= end || *p != '{') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (!readPlainString(p, end, valPlaceholder) || valPlaceholder.size() < 2 || valPlaceholder[0] != ':') {
                return false;
            }
            skipWs(p, end);
            if (p >= end || *p != ':') {
                return false;
            }
            ++p;
            if (!readQuickScalarKeyValue(p, end, hashAttr)) {
                return false;
            }
            skipWs(p, end);
            if (p >= end || *p != '}') {
                return false;  // more than 1 placeholder -> general route
            }
            ++p;
            seen |= kVals;
        } else if (field == "ScanIndexForward") {
            if (seen & kForward) {
                return false;
            }
            if (consumeLiteral(p, end, "true") || consumeLiteral(p, end, "null")) {
                reverse = false;
            } else if (consumeLiteral(p, end, "false")) {
                reverse = true;
            } else {
                return false;
            }
            seen |= kForward;
        } else if (field == "Limit") {
            if (seen & kLimit) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                if (p >= end || *p < '1' || *p > '9') {
                    return false;
                }
                auto [ptr, ec] = std::from_chars(p, end, limit);
                if (ec != std::errc{} || ptr == p || limit < 1) {
                    return false;
                }
                if (ptr < end && (*ptr == '.' || *ptr == 'e' || *ptr == 'E')) {
                    return false;
                }
                p = ptr;
            }
            seen |= kLimit;
        } else if (field == "ConsistentRead") {
            if (seen & kConsistent) {
                return false;
            }
            if (consumeLiteral(p, end, "true")) {
                consistentRead = true;
            } else if (!consumeLiteral(p, end, "false") && !consumeLiteral(p, end, "null")) {
                return false;
            }
            seen |= kConsistent;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else if (field == "ReturnItemCollectionMetrics") {
            if (seen & kMetrics) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kMetrics;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        if (p != end || !(seen & kTable) || !(seen & kKeyCond) || !(seen & kVals)) {
            return false;
        }
        if (hasIndex && consistentRead) {
            return false;  // general route for exact ValidationException
        }
        if (exprPlaceholder != valPlaceholder) {
            return false;
        }
        hashAttr.name = exprAttrName;
        return true;
    }
}

inline bool readQuickScalarAttrValue(const char*& p, const char* end, AttrValue& out) {
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    std::string_view tag;
    if (!readPlainString(p, end, tag)) {
        return false;
    }
    skipWs(p, end);
    if (p >= end || *p != ':') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (tag == "S") {
        std::string_view val;
        if (!readPlainString(p, end, val)) {
            return false;
        }
        out = AttrValue::ofString(std::string(val));
    } else if (tag == "N") {
        std::string_view val;
        double num = 0.0;
        if (!readPlainString(p, end, val) || parseWireNumber(val, num)) {
            return false;
        }
        out = AttrValue::ofNumber(num);
    } else if (tag == "BOOL") {
        if (consumeLiteral(p, end, "true")) {
            out = AttrValue::ofBool(true);
        } else if (consumeLiteral(p, end, "false")) {
            out = AttrValue::ofBool(false);
        } else {
            return false;
        }
    } else if (tag == "NULL") {
        if (!consumeLiteral(p, end, "true")) {
            return false;
        }
        out = AttrValue{};
        out.type = AttrType::Null;
    } else {
        return false;
    }
    skipWs(p, end);
    if (p >= end || *p != '}') {
        return false;
    }
    ++p;
    return true;
}

bool parseFastExprAttrNames(const char*& p, const char* end, Placeholders& placeholders) {
    if (consumeLiteral(p, end, "null")) {
        return true;
    }
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;  // empty -> general route for ValidationException
    }
    placeholders.namesSupplied = true;
    for (;;) {
        std::string_view k, v;
        if (!readPlainString(p, end, k) || k.size() < 2 || k[0] != '#') {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);
        if (!readPlainString(p, end, v) || v.empty()) {
            return false;
        }
        if (placeholders.hasName(k)) {
            return false;  // duplicate key -> general route
        }
        placeholders.addName(std::string(k), std::string(v));
        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        return true;
    }
}

bool parseFastScalarExprAttrValues(const char*& p, const char* end, Placeholders& placeholders) {
    if (consumeLiteral(p, end, "null")) {
        return true;
    }
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;  // empty -> general route for ValidationException
    }
    placeholders.valuesSupplied = true;
    for (;;) {
        std::string_view k;
        if (!readPlainString(p, end, k) || k.size() < 2 || k[0] != ':') {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        AttrValue val;
        if (!readQuickScalarAttrValue(p, end, val)) {
            return false;
        }
        if (placeholders.hasValue(k)) {
            return false;  // duplicate key -> general route
        }
        placeholders.addValue(std::string(k), std::move(val));
        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        return true;
    }
}

struct FastBatchGetRequest {
    std::string_view tableName;
    std::array<std::array<RawKeyAttr, 2>, 100> keys;
    std::array<uint8_t, 100> keyCounts{};
    size_t numKeys = 0;
    std::array<std::string_view, 8> projNames;
    size_t projCount = 0;
};

bool parseFastBatchGetRequest(std::string_view body, FastBatchGetRequest& out) {
    const char* p = body.data();
    const char* const end = p + body.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kReqItems = 1u << 0;
    constexpr uint32_t kCap = 1u << 1;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "RequestItems") {
            if ((seen & kReqItems) || p >= end || *p != '{') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (!readPlainString(p, end, out.tableName) || out.tableName.starts_with("arn:") ||
                !validTableName(out.tableName)) {
                return false;
            }
            skipWs(p, end);
            if (p >= end || *p != ':') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (p >= end || *p != '{') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (p >= end || *p == '}') {
                return false;
            }
            uint32_t tseen = 0;
            constexpr uint32_t kKeys = 1u << 0;
            constexpr uint32_t kConsistent = 1u << 1;
            constexpr uint32_t kProj = 1u << 2;
            for (;;) {
                std::string_view tfield;
                if (!readPlainString(p, end, tfield)) {
                    return false;
                }
                skipWs(p, end);
                if (p >= end || *p != ':') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                if (tfield == "Keys") {
                    if ((tseen & kKeys) || p >= end || *p != '[') {
                        return false;
                    }
                    ++p;
                    skipWs(p, end);
                    if (p >= end || *p == ']') {
                        return false;  // empty Keys -> general route
                    }
                    out.numKeys = 0;
                    for (;;) {
                        if (out.numKeys >= 100) {
                            return false;
                        }
                        size_t kc = 0;
                        if (!readQuickKeyObject(p, end, out.keys[out.numKeys], kc)) {
                            return false;
                        }
                        out.keyCounts[out.numKeys++] = static_cast<uint8_t>(kc);
                        skipWs(p, end);
                        if (p < end && *p == ',') {
                            ++p;
                            skipWs(p, end);
                            continue;
                        }
                        if (p >= end || *p != ']') {
                            return false;
                        }
                        ++p;
                        break;
                    }
                    tseen |= kKeys;
                } else if (tfield == "ConsistentRead") {
                    if (tseen & kConsistent) {
                        return false;
                    }
                    if (!consumeLiteral(p, end, "true") && !consumeLiteral(p, end, "false") &&
                        !consumeLiteral(p, end, "null")) {
                        return false;
                    }
                    tseen |= kConsistent;
                } else if (tfield == "ProjectionExpression") {
                    if (tseen & kProj) {
                        return false;
                    }
                    if (!consumeLiteral(p, end, "null")) {
                        std::string_view expr;
                        if (!readPlainString(p, end, expr) ||
                            !parsePlainProjectionList(expr, out.projNames, out.projCount)) {
                            return false;
                        }
                    }
                    tseen |= kProj;
                } else {
                    return false;
                }
                skipWs(p, end);
                if (p < end && *p == ',') {
                    ++p;
                    skipWs(p, end);
                    continue;
                }
                if (p >= end || *p != '}') {
                    return false;
                }
                ++p;
                break;
            }
            if (!(tseen & kKeys)) {
                return false;
            }
            skipWs(p, end);
            if (p >= end || *p != '}') {
                return false;  // >1 table in RequestItems -> general route
            }
            ++p;
            seen |= kReqItems;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        return p == end && (seen & kReqItems) && out.numKeys > 0;
    }
}

struct FastUpdateRequest {
    std::string_view tableName;
    std::array<RawKeyAttr, 2> keyAttrs;
    size_t keyCount = 0;
    std::string_view updateExpr;
    bool hasUpdateExpr = false;
    std::string_view condExpr;
    bool hasCondExpr = false;
    Placeholders placeholders;
    ReturnValues returnValues = ReturnValues::None;
    bool returnOldOnCondFail = false;
};

bool parseFastUpdateRequest(std::string_view body, FastUpdateRequest& out) {
    const char* p = body.data();
    const char* const end = p + body.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kTable = 1u << 0;
    constexpr uint32_t kKey = 1u << 1;
    constexpr uint32_t kUpd = 1u << 2;
    constexpr uint32_t kCond = 1u << 3;
    constexpr uint32_t kNames = 1u << 4;
    constexpr uint32_t kVals = 1u << 5;
    constexpr uint32_t kRetVal = 1u << 6;
    constexpr uint32_t kRetCondFail = 1u << 7;
    constexpr uint32_t kCap = 1u << 8;
    constexpr uint32_t kMetrics = 1u << 9;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "TableName") {
            if ((seen & kTable) || !readPlainString(p, end, out.tableName) || out.tableName.starts_with("arn:") ||
                !validTableName(out.tableName)) {
                return false;
            }
            seen |= kTable;
        } else if (field == "Key") {
            if ((seen & kKey) || !readQuickKeyObject(p, end, out.keyAttrs, out.keyCount)) {
                return false;
            }
            seen |= kKey;
        } else if (field == "UpdateExpression") {
            if (seen & kUpd) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                if (!readPlainString(p, end, out.updateExpr)) {
                    return false;
                }
                out.hasUpdateExpr = true;
            }
            seen |= kUpd;
        } else if (field == "ConditionExpression") {
            if (seen & kCond) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                if (!readPlainString(p, end, out.condExpr)) {
                    return false;
                }
                out.hasCondExpr = true;
            }
            seen |= kCond;
        } else if (field == "ExpressionAttributeNames") {
            if ((seen & kNames) || !parseFastExprAttrNames(p, end, out.placeholders)) {
                return false;
            }
            seen |= kNames;
        } else if (field == "ExpressionAttributeValues") {
            if ((seen & kVals) || !parseFastScalarExprAttrValues(p, end, out.placeholders)) {
                return false;
            }
            seen |= kVals;
        } else if (field == "ReturnValues") {
            if (seen & kRetVal) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                std::string_view v;
                if (!readPlainString(p, end, v)) {
                    return false;
                }
                if (v == "NONE") {
                    out.returnValues = ReturnValues::None;
                } else if (v == "ALL_OLD") {
                    out.returnValues = ReturnValues::AllOld;
                } else if (v == "ALL_NEW") {
                    out.returnValues = ReturnValues::AllNew;
                } else if (v == "UPDATED_OLD") {
                    out.returnValues = ReturnValues::UpdatedOld;
                } else if (v == "UPDATED_NEW") {
                    out.returnValues = ReturnValues::UpdatedNew;
                } else {
                    return false;
                }
            }
            seen |= kRetVal;
        } else if (field == "ReturnValuesOnConditionCheckFailure") {
            if (seen & kRetCondFail) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                std::string_view v;
                if (!readPlainString(p, end, v)) {
                    return false;
                }
                if (v == "ALL_OLD") {
                    out.returnOldOnCondFail = true;
                } else if (v != "NONE") {
                    return false;
                }
            }
            seen |= kRetCondFail;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else if (field == "ReturnItemCollectionMetrics") {
            if (seen & kMetrics) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kMetrics;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        return p == end && (seen & kTable) && (seen & kKey);
    }
}

struct FastPutRest {
    std::string_view tableName;
    size_t itemPos = 0;
    std::string_view condExpr;
    bool hasCondExpr = false;
    Placeholders placeholders;
    ReturnValues returnValues = ReturnValues::None;
    bool returnOldOnCondFail = false;
};

bool parseFastPutRest(std::string_view rest, FastPutRest& out) {
    const char* p = rest.data();
    const char* const end = p + rest.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kTable = 1u << 0;
    constexpr uint32_t kItem = 1u << 1;
    constexpr uint32_t kCond = 1u << 2;
    constexpr uint32_t kNames = 1u << 3;
    constexpr uint32_t kVals = 1u << 4;
    constexpr uint32_t kCap = 1u << 5;
    constexpr uint32_t kMetrics = 1u << 6;
    constexpr uint32_t kRetVal = 1u << 7;
    constexpr uint32_t kRetCondFail = 1u << 8;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "TableName") {
            if ((seen & kTable) || !readPlainString(p, end, out.tableName) || out.tableName.starts_with("arn:") ||
                !validTableName(out.tableName)) {
                return false;
            }
            seen |= kTable;
        } else if (field == "Item") {
            if (seen & kItem) {
                return false;
            }
            auto [ptr, ec] = std::from_chars(p, end, out.itemPos);
            if (ec != std::errc{} || ptr == p) {
                return false;
            }
            p = ptr;
            seen |= kItem;
        } else if (field == "ConditionExpression") {
            if (seen & kCond) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                if (!readPlainString(p, end, out.condExpr)) {
                    return false;
                }
                out.hasCondExpr = true;
            }
            seen |= kCond;
        } else if (field == "ExpressionAttributeNames") {
            if ((seen & kNames) || !parseFastExprAttrNames(p, end, out.placeholders)) {
                return false;
            }
            seen |= kNames;
        } else if (field == "ExpressionAttributeValues") {
            if ((seen & kVals) || !parseFastScalarExprAttrValues(p, end, out.placeholders)) {
                return false;
            }
            seen |= kVals;
        } else if (field == "ReturnValues") {
            if (seen & kRetVal) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                std::string_view v;
                if (!readPlainString(p, end, v)) {
                    return false;
                }
                if (v == "NONE") {
                    out.returnValues = ReturnValues::None;
                } else if (v == "ALL_OLD") {
                    out.returnValues = ReturnValues::AllOld;
                } else {
                    return false;
                }
            }
            seen |= kRetVal;
        } else if (field == "ReturnValuesOnConditionCheckFailure") {
            if (seen & kRetCondFail) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                std::string_view v;
                if (!readPlainString(p, end, v)) {
                    return false;
                }
                if (v == "ALL_OLD") {
                    out.returnOldOnCondFail = true;
                } else if (v != "NONE") {
                    return false;
                }
            }
            seen |= kRetCondFail;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else if (field == "ReturnItemCollectionMetrics") {
            if (seen & kMetrics) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kMetrics;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        return p == end && (seen & kTable) && (seen & kItem);
    }
}

struct FastBatchWriteOp {
    bool isDelete = false;
    size_t itemPos = 0;
    std::array<RawKeyAttr, 2> delKeyAttrs;
    size_t delKeyCount = 0;
};

struct FastBatchWriteRest {
    std::string_view tableName;
    std::array<FastBatchWriteOp, 25> ops;
    size_t opCount = 0;
};

bool parseFastBatchWriteRest(std::string_view rest, FastBatchWriteRest& out) {
    const char* p = rest.data();
    const char* const end = p + rest.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kReqItems = 1u << 0;
    constexpr uint32_t kCap = 1u << 1;
    constexpr uint32_t kMetrics = 1u << 2;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "RequestItems") {
            if ((seen & kReqItems) || p >= end || *p != '{') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (!readPlainString(p, end, out.tableName) || out.tableName.starts_with("arn:") ||
                !validTableName(out.tableName)) {
                return false;
            }
            skipWs(p, end);
            if (p >= end || *p != ':') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (p >= end || *p != '[') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (p >= end || *p == ']') {
                return false;
            }
            out.opCount = 0;
            for (;;) {
                if (out.opCount >= 25 || p >= end || *p != '{') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                std::string_view kind;
                if (!readPlainString(p, end, kind)) {
                    return false;
                }
                skipWs(p, end);
                if (p >= end || *p != ':') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                if (p >= end || *p != '{') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                FastBatchWriteOp& op = out.ops[out.opCount];
                if (kind == "PutRequest") {
                    std::string_view innerField;
                    if (!readPlainString(p, end, innerField) || innerField != "Item") {
                        return false;
                    }
                    skipWs(p, end);
                    if (p >= end || *p != ':') {
                        return false;
                    }
                    ++p;
                    skipWs(p, end);
                    auto [ptr, ec] = std::from_chars(p, end, op.itemPos);
                    if (ec != std::errc{} || ptr == p) {
                        return false;
                    }
                    p = ptr;
                    op.isDelete = false;
                } else if (kind == "DeleteRequest") {
                    std::string_view innerField;
                    if (!readPlainString(p, end, innerField) || innerField != "Key") {
                        return false;
                    }
                    skipWs(p, end);
                    if (p >= end || *p != ':') {
                        return false;
                    }
                    ++p;
                    if (!readQuickKeyObject(p, end, op.delKeyAttrs, op.delKeyCount)) {
                        return false;
                    }
                    op.isDelete = true;
                } else {
                    return false;
                }
                skipWs(p, end);
                if (p >= end || *p != '}') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                if (p >= end || *p != '}') {
                    return false;
                }
                ++p;
                ++out.opCount;
                skipWs(p, end);
                if (p < end && *p == ',') {
                    ++p;
                    skipWs(p, end);
                    continue;
                }
                if (p >= end || *p != ']') {
                    return false;
                }
                ++p;
                break;
            }
            skipWs(p, end);
            if (p >= end || *p != '}') {
                return false;  // >1 table -> general route
            }
            ++p;
            seen |= kReqItems;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else if (field == "ReturnItemCollectionMetrics") {
            if (seen & kMetrics) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kMetrics;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        return p == end && (seen & kReqItems) && out.opCount > 0;
    }
}

struct FastTransactOp {
    WriteRequest::Kind kind = WriteRequest::Kind::Put;
    std::string_view tableName;
    size_t itemPos = 0;
    std::array<RawKeyAttr, 2> keyAttrs;
    size_t keyCount = 0;
    std::string_view updateExpr;
    bool hasUpdateExpr = false;
    std::string_view condExpr;
    bool hasCondExpr = false;
    Placeholders placeholders;
    bool returnOldOnCondFail = false;
};

struct FastTransactWriteRest {
    static constexpr size_t kMaxFastOps = 16;
    std::array<FastTransactOp, kMaxFastOps> ops;
    size_t opCount = 0;
};

bool parseFastTransactWriteRest(std::string_view text, bool hasLifted, FastTransactWriteRest& out) {
    const char* p = text.data();
    const char* const end = p + text.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kItems = 1u << 0;
    constexpr uint32_t kCap = 1u << 1;
    constexpr uint32_t kMetrics = 1u << 2;
    out.opCount = 0;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "TransactItems") {
            if ((seen & kItems) || p >= end || *p != '[') {
                return false;
            }
            ++p;
            skipWs(p, end);
            if (p >= end || *p == ']') {
                return false;
            }
            for (;;) {
                if (out.opCount >= FastTransactWriteRest::kMaxFastOps || p >= end || *p != '{') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                std::string_view kindStr;
                if (!readPlainString(p, end, kindStr)) {
                    return false;
                }
                FastTransactOp& op = out.ops[out.opCount];
                if (kindStr == "Put") {
                    op.kind = WriteRequest::Kind::Put;
                } else if (kindStr == "Update") {
                    op.kind = WriteRequest::Kind::Update;
                } else if (kindStr == "Delete") {
                    op.kind = WriteRequest::Kind::Delete;
                } else if (kindStr == "ConditionCheck") {
                    op.kind = WriteRequest::Kind::ConditionCheck;
                } else {
                    return false;
                }
                skipWs(p, end);
                if (p >= end || *p != ':') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                if (p >= end || *p != '{') {
                    return false;
                }
                ++p;
                skipWs(p, end);
                if (p >= end || *p == '}') {
                    return false;
                }

                uint32_t aseen = 0;
                constexpr uint32_t kATable = 1u << 0;
                constexpr uint32_t kAItem = 1u << 1;
                constexpr uint32_t kAKey = 1u << 2;
                constexpr uint32_t kAUpd = 1u << 3;
                constexpr uint32_t kACond = 1u << 4;
                constexpr uint32_t kANames = 1u << 5;
                constexpr uint32_t kAVals = 1u << 6;
                constexpr uint32_t kARetFail = 1u << 7;

                for (;;) {
                    std::string_view af;
                    if (!readPlainString(p, end, af)) {
                        return false;
                    }
                    skipWs(p, end);
                    if (p >= end || *p != ':') {
                        return false;
                    }
                    ++p;
                    skipWs(p, end);

                    if (af == "TableName") {
                        if ((aseen & kATable) || !readPlainString(p, end, op.tableName) ||
                            op.tableName.starts_with("arn:") || !validTableName(op.tableName)) {
                            return false;
                        }
                        aseen |= kATable;
                    } else if (op.kind == WriteRequest::Kind::Put && af == "Item") {
                        if (!hasLifted || (aseen & kAItem)) {
                            return false;
                        }
                        auto [ptr, ec] = std::from_chars(p, end, op.itemPos);
                        if (ec != std::errc{} || ptr == p) {
                            return false;
                        }
                        p = ptr;
                        aseen |= kAItem;
                    } else if (op.kind != WriteRequest::Kind::Put && af == "Key") {
                        if ((aseen & kAKey) || !readQuickKeyObject(p, end, op.keyAttrs, op.keyCount)) {
                            return false;
                        }
                        aseen |= kAKey;
                    } else if (op.kind == WriteRequest::Kind::Update && af == "UpdateExpression") {
                        if (aseen & kAUpd) {
                            return false;
                        }
                        if (!consumeLiteral(p, end, "null")) {
                            if (!readPlainString(p, end, op.updateExpr)) {
                                return false;
                            }
                            op.hasUpdateExpr = true;
                        }
                        aseen |= kAUpd;
                    } else if (af == "ConditionExpression") {
                        if (aseen & kACond) {
                            return false;
                        }
                        if (!consumeLiteral(p, end, "null")) {
                            if (!readPlainString(p, end, op.condExpr)) {
                                return false;
                            }
                            op.hasCondExpr = true;
                        }
                        aseen |= kACond;
                    } else if (af == "ExpressionAttributeNames") {
                        if ((aseen & kANames) || !parseFastExprAttrNames(p, end, op.placeholders)) {
                            return false;
                        }
                        aseen |= kANames;
                    } else if (af == "ExpressionAttributeValues") {
                        if ((aseen & kAVals) || !parseFastScalarExprAttrValues(p, end, op.placeholders)) {
                            return false;
                        }
                        aseen |= kAVals;
                    } else if (af == "ReturnValuesOnConditionCheckFailure") {
                        if (aseen & kARetFail) {
                            return false;
                        }
                        if (!consumeLiteral(p, end, "null")) {
                            std::string_view v;
                            if (!readPlainString(p, end, v)) {
                                return false;
                            }
                            if (v == "ALL_OLD") {
                                op.returnOldOnCondFail = true;
                            } else if (v != "NONE") {
                                return false;
                            }
                        }
                        aseen |= kARetFail;
                    } else {
                        return false;
                    }

                    skipWs(p, end);
                    if (p < end && *p == ',') {
                        ++p;
                        skipWs(p, end);
                        continue;
                    }
                    if (p >= end || *p != '}') {
                        return false;
                    }
                    ++p;
                    break;
                }

                if (!(aseen & kATable)) {
                    return false;
                }
                if (op.kind == WriteRequest::Kind::Put && !(aseen & kAItem)) {
                    return false;
                }
                if (op.kind != WriteRequest::Kind::Put && !(aseen & kAKey)) {
                    return false;
                }
                if (op.kind == WriteRequest::Kind::Update && !op.hasUpdateExpr) {
                    return false;
                }
                if (op.kind == WriteRequest::Kind::ConditionCheck && !op.hasCondExpr) {
                    return false;
                }

                skipWs(p, end);
                if (p >= end || *p != '}') {
                    return false;  // more than one action key in transaction item
                }
                ++p;
                ++out.opCount;
                skipWs(p, end);
                if (p < end && *p == ',') {
                    ++p;
                    skipWs(p, end);
                    continue;
                }
                if (p >= end || *p != ']') {
                    return false;
                }
                ++p;
                break;
            }
            seen |= kItems;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else if (field == "ReturnItemCollectionMetrics") {
            if (seen & kMetrics) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kMetrics;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        return p == end && (seen & kItems) && out.opCount > 0;
    }
}

bool parseFastSimpleScanRequest(std::string_view body, std::string_view& tableName, uint64_t& limit,
                                std::array<std::string_view, 8>& projNames, size_t& projCount) {
    const char* p = body.data();
    const char* const end = p + body.size();
    skipWs(p, end);
    if (p >= end || *p != '{') {
        return false;
    }
    ++p;
    skipWs(p, end);
    if (p >= end || *p == '}') {
        return false;
    }
    uint32_t seen = 0;
    constexpr uint32_t kTable = 1u << 0;
    constexpr uint32_t kLimit = 1u << 1;
    constexpr uint32_t kProj = 1u << 2;
    constexpr uint32_t kConsistent = 1u << 3;
    constexpr uint32_t kCap = 1u << 4;
    constexpr uint32_t kMetrics = 1u << 5;
    limit = 0;
    projCount = 0;

    for (;;) {
        std::string_view field;
        if (!readPlainString(p, end, field)) {
            return false;
        }
        skipWs(p, end);
        if (p >= end || *p != ':') {
            return false;
        }
        ++p;
        skipWs(p, end);

        if (field == "TableName") {
            if ((seen & kTable) || !readPlainString(p, end, tableName) || tableName.starts_with("arn:") ||
                !validTableName(tableName)) {
                return false;
            }
            seen |= kTable;
        } else if (field == "Limit") {
            if (seen & kLimit) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                if (p >= end || *p < '1' || *p > '9') {
                    return false;
                }
                auto [ptr, ec] = std::from_chars(p, end, limit);
                if (ec != std::errc{} || ptr == p || limit < 1) {
                    return false;
                }
                if (ptr < end && (*ptr == '.' || *ptr == 'e' || *ptr == 'E')) {
                    return false;
                }
                p = ptr;
            }
            seen |= kLimit;
        } else if (field == "ProjectionExpression") {
            if (seen & kProj) {
                return false;
            }
            if (!consumeLiteral(p, end, "null")) {
                std::string_view expr;
                if (!readPlainString(p, end, expr) || !parsePlainProjectionList(expr, projNames, projCount)) {
                    return false;
                }
            }
            seen |= kProj;
        } else if (field == "ConsistentRead") {
            if (seen & kConsistent) {
                return false;
            }
            if (!consumeLiteral(p, end, "true") && !consumeLiteral(p, end, "false") &&
                !consumeLiteral(p, end, "null")) {
                return false;
            }
            seen |= kConsistent;
        } else if (field == "ReturnConsumedCapacity") {
            if (seen & kCap) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kCap;
        } else if (field == "ReturnItemCollectionMetrics") {
            if (seen & kMetrics) {
                return false;
            }
            std::string_view v;
            if (!consumeLiteral(p, end, "null") && (!readPlainString(p, end, v) || v != "NONE")) {
                return false;
            }
            seen |= kMetrics;
        } else {
            return false;
        }

        skipWs(p, end);
        if (p < end && *p == ',') {
            ++p;
            skipWs(p, end);
            continue;
        }
        if (p >= end || *p != '}') {
            return false;
        }
        ++p;
        skipWs(p, end);
        return p == end && (seen & kTable);
    }
}

Response formatInternalError(std::string_view operation, const std::exception& e) {
    timestar::http_log.error("DynamoDB endpoint: {} failed: {}", operation, e.what());
    Response internal;
    internal.status = 500;
    internal.body = "{\"__type\":\"com.amazonaws.dynamodb.v20120810#InternalServerError\",\"message\":";
    appendJsonString(internal.body, e.what());
    internal.body.push_back('}');
    return internal;
}

Response formatShutdownError() {
    Response internal;
    internal.status = 500;
    internal.body =
        "{\"__type\":\"com.amazonaws.dynamodb.v20120810#InternalServerError\",\"message\":\"The "
        "server is shutting down\"}";
    return internal;
}

Response formatFastGetViewResponse(std::string_view payload, bool found) {
    Response r;
    if (!found) {
        r.body = "{}";
        return r;
    }
    r.body.reserve(payload.size() * 2 + 16);
    r.body = "{\"Item\":";
    if (!storedItemToWire(r.body, payload)) {
        throw std::runtime_error("stored item is not readable");
    }
    r.body.push_back('}');
    return r;
}

Response formatFastProjectedGetViewResponse(std::string_view payload, bool found, const std::string_view* projNames,
                                            size_t projCount) {
    Response r;
    if (!found) {
        r.body = "{}";
        return r;
    }
    r.body.reserve(128);
    r.body = "{\"Item\":";
    if (!projectTopLevelTextToWire(r.body, payload, projNames, projCount)) {
        AttrValue item;
        if (!parseStoredItem(payload, item)) {
            throw std::runtime_error("stored item is not readable");
        }
        std::vector<Path> paths;
        paths.reserve(projCount);
        for (size_t i = 0; i < projCount; ++i) {
            paths.push_back({PathElement{.name = std::string(projNames[i])}});
        }
        appendWireMap(r.body, project(item, paths));
    }
    r.body.push_back('}');
    return r;
}

Response formatFastGetResponse(const std::optional<std::string>& stored) {
    return formatFastGetViewResponse(stored ? std::string_view(*stored) : std::string_view(), stored.has_value());
}

Response formatFastProjectedGetResponse(const std::optional<std::string>& stored, const std::string_view* projNames,
                                        size_t projCount) {
    return formatFastProjectedGetViewResponse(stored ? std::string_view(*stored) : std::string_view(),
                                              stored.has_value(), projNames, projCount);
}

void appendFastProjectedOrWireItem(std::string& out, std::string_view payload, const std::string_view* projNames,
                                   size_t projCount) {
    if (projCount == 0) {
        if (!storedItemToWire(out, payload)) {
            throw std::runtime_error("stored item is not readable");
        }
        return;
    }
    if (!projectTopLevelTextToWire(out, payload, projNames, projCount)) {
        AttrValue item;
        if (!parseStoredItem(payload, item)) {
            throw std::runtime_error("stored item is not readable");
        }
        std::vector<Path> paths;
        paths.reserve(projCount);
        for (size_t i = 0; i < projCount; ++i) {
            paths.push_back({PathElement{.name = std::string(projNames[i])}});
        }
        appendWireMap(out, project(item, paths));
    }
}

// Parallel shard-side BatchGetItem: groups keys by owning shard, reads via
// tryGetView (zero-coroutine when cached), and transcodes/projects each shard's
// items directly into a single comma-separated wire JSON fragment in parallel.
seastar::future<Response> runFastBatchGet(seastar::sharded<DocStore>& stores, SchemaPtr schema, std::string tableName,
                                          std::vector<ItemKey> keys, std::vector<std::string> projOwned) {
    try {
        std::array<std::string_view, 8> projViews;
        for (size_t i = 0; i < projOwned.size(); ++i) {
            projViews[i] = projOwned[i];
        }
        const size_t projCount = projOwned.size();
        const unsigned nShards = timestar::shardCount();

        auto encodeShard = [schemaPtr = schema.get(), projPtr = projViews.data(), projCount](
                               DocStore& store,
                               const std::vector<const ItemKey*>& shardKeys) -> seastar::future<std::string> {
            auto& tables = store.tables();
            std::string frag;
            frag.reserve(shardKeys.size() * (projCount == 0 ? 512 : 96));
            bool first = true;
            bool allCached = true;
            for (const ItemKey* k : shardKeys) {
                std::string_view payload;
                bool found = false;
                if (!tables.tryGetView(*schemaPtr, k->key, payload, found)) {
                    allCached = false;
                    break;
                }
                if (!found) {
                    continue;
                }
                if (!first) {
                    frag.push_back(',');
                }
                first = false;
                appendFastProjectedOrWireItem(frag, payload, projPtr, projCount);
            }
            if (allCached) {
                return seastar::make_ready_future<std::string>(std::move(frag));
            }
            return [](TableStore& ts, const TableSchema* s, const std::vector<const ItemKey*>& ks,
                      const std::string_view* pNames, size_t pCount) -> seastar::future<std::string> {
                std::string out;
                out.reserve(ks.size() * (pCount == 0 ? 512 : 96));
                bool firstItem = true;
                for (const ItemKey* k : ks) {
                    const auto stored = co_await ts.get(*s, *k);
                    if (!stored) {
                        continue;
                    }
                    if (!firstItem) {
                        out.push_back(',');
                    }
                    firstItem = false;
                    appendFastProjectedOrWireItem(out, *stored, pNames, pCount);
                }
                co_return out;
            }(tables, schemaPtr, shardKeys, projPtr, projCount);
        };

        struct ShardGroup {
            unsigned shard = 0;
            std::vector<const ItemKey*> items;
            std::string fragment;
        };
        std::vector<ShardGroup> groups;
        groups.reserve(std::min<size_t>(nShards, keys.size()));
        for (const auto& k : keys) {
            const unsigned s = TableOps::shardOf(k);
            auto it = std::find_if(groups.begin(), groups.end(), [s](const ShardGroup& g) { return g.shard == s; });
            if (it == groups.end()) {
                groups.push_back(ShardGroup{s, {}, {}});
                it = groups.end() - 1;
                it->items.reserve((keys.size() + nShards - 1) / std::max(1u, nShards));
            }
            it->items.push_back(&k);
        }

        if (groups.size() == 1) {
            groups[0].fragment = co_await stores.invoke_on(
                groups[0].shard,
                [&encodeShard, &items = groups[0].items](DocStore& store) { return encodeShard(store, items); });
        } else {
            co_await seastar::parallel_for_each(groups, [&stores, &encodeShard](ShardGroup& g) {
                return stores
                    .invoke_on(g.shard,
                               [&encodeShard, &items = g.items](DocStore& store) { return encodeShard(store, items); })
                    .then([&g](std::string frag) { g.fragment = std::move(frag); });
            });
        }

        size_t totalBytes = 64 + tableName.size();
        for (const auto& g : groups) {
            totalBytes += g.fragment.size() + 1;
        }
        Response r;
        r.body.reserve(totalBytes);
        r.body = "{\"Responses\":{";
        appendJsonString(r.body, tableName);
        r.body.append(":[");
        bool firstFrag = true;
        for (const auto& g : groups) {
            if (g.fragment.empty()) {
                continue;
            }
            if (!firstFrag) {
                r.body.push_back(',');
            }
            firstFrag = false;
            r.body.append(g.fragment);
        }
        r.body.append("]},\"UnprocessedKeys\":{}}");
        co_return r;
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("BatchGetItem", e);
    }
}

seastar::future<Response> finishFastProjectedGetLocal(SchemaPtr schema, ItemKey key, std::vector<std::string> projOwned,
                                                      seastar::future<std::optional<std::string>> fut) {
    (void)schema;
    (void)key;
    try {
        const auto stored = co_await std::move(fut);
        std::array<std::string_view, 8> views;
        for (size_t i = 0; i < projOwned.size(); ++i) {
            views[i] = projOwned[i];
        }
        co_return formatFastProjectedGetResponse(stored, views.data(), projOwned.size());
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("GetItem", e);
    }
}

seastar::future<Response> finishFastProjectedGetRemote(seastar::sharded<DocStore>& stores, unsigned target,
                                                       SchemaPtr schema, ItemKey key,
                                                       std::vector<std::string> projOwned) {
    try {
        const auto stored = co_await stores.invoke_on(
            target, [&schema = *schema, &key](DocStore& store) { return store.tables().get(schema, key); });
        std::array<std::string_view, 8> views;
        for (size_t i = 0; i < projOwned.size(); ++i) {
            views[i] = projOwned[i];
        }
        co_return formatFastProjectedGetResponse(stored, views.data(), projOwned.size());
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("GetItem", e);
    }
}

Response formatFastSimpleQueryResponse(const TableSchema& schema, const IndexDef* index, const ReadPage& page,
                                       const std::string_view* projNames, size_t projCount) {
    if (page.noSuchTable) {
        tableNotFound();
    }
    Response r;
    uint64_t count = 0;
    r.body.reserve(projCount == 0 ? (page.itemArena.size() * 2 + 128) : (page.entries.size() * 96 + 128));
    r.body.append("{\"Items\":[");
    for (const auto& entry : page.entries) {
        if (!entry.matched) {
            continue;
        }
        if (count > 0) {
            r.body.push_back(',');
        }
        if (entry.alreadyWire) {
            r.body.append(page.itemOf(entry));
        } else {
            appendFastProjectedOrWireItem(r.body, page.itemOf(entry), projNames, projCount);
        }
        ++count;
    }
    char numBuf[32];
    auto appendU64 = [&](uint64_t v) {
        auto [ptr, ec] = std::to_chars(numBuf, numBuf + sizeof(numBuf), v);
        r.body.append(numBuf, static_cast<size_t>(ptr - numBuf));
    };
    r.body.append("],\"Count\":");
    appendU64(count);
    r.body.append(",\"ScannedCount\":");
    appendU64(page.scannedCount);
    if (page.more && !page.lastOrder.empty()) {
        AttrValue last = AttrValue::ofMap();
        const bool ok = index ? decodeIndexOrderKey(schema, *index, page.lastOrder, last)
                              : decodeItemOrderKey(schema, page.lastOrder, last);
        if (!ok) {
            throw std::runtime_error("a key could not be decoded for LastEvaluatedKey");
        }
        r.body.append(",\"LastEvaluatedKey\":");
        appendWireMap(r.body, last);
    }
    r.body.push_back('}');
    return r;
}

seastar::future<Response> runFastSimpleQuery(seastar::sharded<DocStore>& stores, SchemaPtr schema, ReadPlan plan,
                                             std::vector<std::string> projOwned = {}) {
    try {
        std::array<std::string_view, 8> projViews;
        for (size_t i = 0; i < projOwned.size(); ++i) {
            projViews[i] = projOwned[i];
        }
        plan.request.schema = schema.get();
        plan.request.filter = nullptr;
        plan.request.wantItems = true;
        if (!projOwned.empty()) {
            plan.request.projectTopLevel = projViews.data();
            plan.request.projectTopLevelCount = projOwned.size();
        } else if (!plan.shard) {
            // For multi-shard fan-out reads (index queries / Scans), encode
            // matched items to wire JSON in parallel on each owning shard.
            // Single-shard remote queries keep the 2-shard scan+transcode
            // pipeline (owning shard scans while coordinator transcodes).
            plan.request.encodeToWire = true;
        }
        ReadResult result;
        if (plan.shard && *plan.shard == seastar::this_shard_id()) {
            ReadPage page = co_await stores.local().tables().read(plan.request, true);
            result.noSuchTable = page.noSuchTable;
            result.entries = std::move(page.entries);
            result.itemArena = std::move(page.itemArena);
            result.scannedCount = page.scannedCount;
            result.lastOrder = std::move(page.lastOrder);
            result.truncated = page.more;
        } else {
            TableOps ops(stores);
            result = co_await ops.read(plan);
        }
        if (result.noSuchTable) {
            tableNotFound();
        }
        Response r;
        uint64_t count = 0;
        const bool allWire = plan.request.encodeToWire || !projOwned.empty();
        r.body.reserve(allWire ? (result.itemArena.size() + result.entries.size() + 128)
                               : (result.itemArena.size() * 2 + 128));
        r.body.append("{\"Items\":[");
        for (const auto& entry : result.entries) {
            if (!entry.matched) {
                continue;
            }
            if (count > 0) {
                r.body.push_back(',');
            }
            if (entry.alreadyWire) {
                r.body.append(result.itemOf(entry));
            } else {
                appendFastProjectedOrWireItem(r.body, result.itemOf(entry), projViews.data(), projOwned.size());
            }
            ++count;
        }
        char numBuf[32];
        auto appendU64 = [&](uint64_t v) {
            auto [ptr, ec] = std::to_chars(numBuf, numBuf + sizeof(numBuf), v);
            r.body.append(numBuf, static_cast<size_t>(ptr - numBuf));
        };
        r.body.append("],\"Count\":");
        appendU64(count);
        r.body.append(",\"ScannedCount\":");
        appendU64(result.scannedCount);
        if (result.truncated && !result.lastOrder.empty()) {
            AttrValue last = AttrValue::ofMap();
            const bool ok = plan.request.index
                                ? decodeIndexOrderKey(*schema, *plan.request.index, result.lastOrder, last)
                                : decodeItemOrderKey(*schema, result.lastOrder, last);
            if (!ok) {
                throw std::runtime_error("a key could not be decoded for LastEvaluatedKey");
            }
            r.body.append(",\"LastEvaluatedKey\":");
            appendWireMap(r.body, last);
        }
        r.body.push_back('}');
        co_return r;
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("Query", e);
    }
}

seastar::future<Response> runFastUpdate(seastar::sharded<DocStore>& stores, SchemaPtr schema, ItemKey key,
                                        AttrValue keyMap, Update update, std::optional<Condition> condition,
                                        ReturnValues returnValues, bool returnOldOnCondFail) {
    try {
        TableOps ops(stores);
        WriteRequest request;
        request.kind = WriteRequest::Kind::Update;
        request.schema = schema.get();
        request.key = std::move(key);
        request.keyAttributes = &keyMap;
        request.update = &update;
        request.condition = condition ? &*condition : nullptr;
        request.returnValues = returnValues;
        request.returnOldOnConditionFailure = returnOldOnCondFail;
        const WriteOutcome outcome = co_await ops.write(request);
        co_return writeResponse(outcome);
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("UpdateItem", e);
    }
}

seastar::future<Response> finishFastGetLocal(SchemaPtr schema, ItemKey key,
                                             seastar::future<std::optional<std::string>> fut) {
    (void)schema;
    (void)key;
    try {
        const auto stored = co_await std::move(fut);
        co_return formatFastGetResponse(stored);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("GetItem", e);
    }
}

seastar::future<Response> finishFastGetRemote(seastar::sharded<DocStore>& stores, unsigned target, SchemaPtr schema,
                                              ItemKey key) {
    try {
        const auto stored = co_await stores.invoke_on(
            target, [&schema = *schema, &key](DocStore& store) { return store.tables().get(schema, key); });
        co_return formatFastGetResponse(stored);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("GetItem", e);
    }
}

seastar::future<Response> finishFastWriteLocal(seastar::future<WriteOutcome> fut, std::string_view operation) {
    try {
        const WriteOutcome outcome = co_await std::move(fut);
        co_return writeResponse(outcome);
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError(operation, e);
    }
}

seastar::future<Response> runFastPut(seastar::sharded<DocStore>& stores, SchemaPtr schema, ItemKey key, AttrValue item,
                                     std::string storedItem, std::optional<Condition> condition,
                                     ReturnValues returnValues, bool returnOldOnCondFail) {
    try {
        WriteRequest request;
        request.kind = WriteRequest::Kind::Put;
        request.schema = schema.get();
        request.key = std::move(key);
        request.item = &item;
        request.storedItem = &storedItem;
        request.condition = condition ? &*condition : nullptr;
        request.returnValues = returnValues;
        request.returnOldOnConditionFailure = returnOldOnCondFail;
        const unsigned target = TableOps::shardOf(request.key);
        const WriteOutcome outcome = (target == seastar::this_shard_id())
                                         ? co_await stores.local().tables().write(request)
                                         : co_await TableOps(stores).write(request);
        co_return writeResponse(outcome);
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("PutItem", e);
    }
}

struct OwnedBatchWriteItem {
    WriteRequest::Kind kind = WriteRequest::Kind::Put;
    ItemKey key;
    AttrValue item;
    std::string storedItem;
};

seastar::future<Response> finishFastBatchWriteLocal(seastar::future<std::vector<WriteOutcome>> fut) {
    try {
        const std::vector<WriteOutcome> outcomes = co_await std::move(fut);
        for (const auto& outcome : outcomes) {
            if (outcome.status != WriteStatus::Ok) {
                (void)writeResponse(outcome);
            }
        }
        Response r;
        r.body = "{\"UnprocessedItems\":{}}";
        co_return r;
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("BatchWriteItem", e);
    }
}

thread_local std::vector<std::vector<OwnedBatchWriteItem>> g_bwOwnedPool;

seastar::future<Response> runFastBatchWrite(seastar::sharded<DocStore>& stores, SchemaPtr schema,
                                            std::vector<OwnedBatchWriteItem> items, bool allLocal) {
    struct RecycleGuard {
        std::vector<OwnedBatchWriteItem>& vec;
        ~RecycleGuard() {
            if (g_bwOwnedPool.size() < 64 && vec.capacity() <= 128) {
                for (auto& it : vec) {
                    it.storedItem.clear();
                    it.item.map.clear();
                    it.key.key.clear();
                    it.key.partition.clear();
                }
                g_bwOwnedPool.push_back(std::move(vec));
            }
        }
    } recycleGuard{items};
    try {
        std::vector<WriteRequest> reqs(items.size());
        std::vector<const WriteRequest*> reqPtrs;
        reqPtrs.reserve(items.size());
        for (size_t i = 0; i < items.size(); ++i) {
            reqs[i].kind = items[i].kind;
            reqs[i].schema = schema.get();
            // Swap (not move-destroy) key buffers so reqs[i] borrows them and
            // returns their heap capacity back into items[i] before recycling.
            reqs[i].key.vshard = items[i].key.vshard;
            reqs[i].key.key.swap(items[i].key.key);
            reqs[i].key.partition.swap(items[i].key.partition);
            if (items[i].kind == WriteRequest::Kind::Put) {
                reqs[i].item = &items[i].item;
                reqs[i].storedItem = &items[i].storedItem;
            }
            reqPtrs.push_back(&reqs[i]);
        }
        const std::vector<WriteOutcome> outcomes = allLocal ? co_await stores.local().tables().batchWrite(reqPtrs)
                                                            : co_await TableOps(stores).batchWrite(reqPtrs);
        for (size_t i = 0; i < items.size(); ++i) {
            items[i].key.key.swap(reqs[i].key.key);
            items[i].key.partition.swap(reqs[i].key.partition);
        }
        for (const auto& outcome : outcomes) {
            if (outcome.status != WriteStatus::Ok) {
                (void)writeResponse(outcome);
            }
        }
        Response r;
        r.body = "{\"UnprocessedItems\":{}}";
        co_return r;
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("BatchWriteItem", e);
    }
}

struct OwnedTransactItem {
    WriteRequest::Kind kind = WriteRequest::Kind::Put;
    SchemaPtr schema;
    ItemKey key;
    AttrValue item;          // Put: declared attrs; Update: key attrs
    std::string storedItem;  // Put: direct stored text
    std::optional<Update> update;
    std::optional<Condition> condition;
    bool returnOldOnCondFail = false;
};

seastar::future<Response> finishFastTransactLocal(seastar::future<std::pair<bool, std::vector<WriteOutcome>>> fut) {
    try {
        const auto [committed, outcomes] = co_await std::move(fut);
        co_return transactResponse(committed, outcomes);
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("TransactWriteItems", e);
    }
}

seastar::future<Response> runFastTransact(seastar::sharded<DocStore>& stores, std::vector<OwnedTransactItem> items) {
    try {
        std::vector<WriteRequest> actions(items.size());
        for (size_t i = 0; i < items.size(); ++i) {
            auto& wr = actions[i];
            wr.kind = items[i].kind;
            wr.schema = items[i].schema.get();
            wr.key = std::move(items[i].key);
            if (items[i].kind == WriteRequest::Kind::Put) {
                wr.item = &items[i].item;
                wr.storedItem = &items[i].storedItem;
            } else {
                wr.keyAttributes = &items[i].item;
            }
            wr.update = items[i].update ? &*items[i].update : nullptr;
            wr.condition = items[i].condition ? &*items[i].condition : nullptr;
            wr.returnOldOnConditionFailure = items[i].returnOldOnCondFail;
        }
        TableOps ops(stores);
        const TransactResult result = co_await ops.transact(actions);
        co_return transactResponse(result.committed, result.outcomes);
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("TransactWriteItems", e);
    }
}

seastar::future<Response> runFastPlainDelete(seastar::sharded<DocStore>& stores, SchemaPtr schema, ItemKey key,
                                             ReturnValues returnValues) {
    try {
        TableOps ops(stores);
        WriteRequest request;
        request.kind = WriteRequest::Kind::Delete;
        request.schema = schema.get();
        request.key = std::move(key);
        request.returnValues = returnValues;
        const WriteOutcome outcome = co_await ops.write(request);
        co_return writeResponse(outcome);
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        co_return formatShutdownError();
    } catch (const std::exception& e) {
        co_return formatInternalError("DeleteItem", e);
    }
}

}  // namespace

std::optional<seastar::future<HttpDynamoDbHandler::Response>> HttpDynamoDbHandler::tryExecuteFast(
    std::string_view ns, std::string_view operation, std::string_view body) {
    // Synchronous zero-DOM fast paths for GetItem (including plain top-level
    // projections), simple single-partition Query, plain DeleteItem, and scalar
    // UpdateItem when directRoutes_ is enabled. None of these paths retain any
    // string_view into ns/operation/body past return, so both execute() and
    // executeView() can invoke this before allocating a coroutine frame.
    if (!directRoutes_ || body.empty() || !validName(ns)) {
        return std::nullopt;
    }
    if (operation == "GetItem") {
        std::string_view tableName;
        std::array<RawKeyAttr, 2> keyAttrs;
        size_t keyCount = 0;
        ReturnValues rv = ReturnValues::None;
        std::array<std::string_view, 8> projNames;
        size_t projCount = 0;
        if (parseFastKeyRequest(body, false, true, tableName, keyAttrs, keyCount, rv, projNames, projCount)) {
            if (SchemaPtr schema = store_->local().tables().find(ns, tableName)) {
                static thread_local ItemKey keyScratch;
                if (tryBuildItemKey(*schema, keyAttrs.data(), keyCount, false, keyScratch)) {
                    const unsigned target = TableOps::shardOf(keyScratch);
                    if (target == seastar::this_shard_id()) {
                        try {
                            std::string_view payload;
                            bool found = false;
                            if (store_->local().tables().tryGetView(*schema, keyScratch.key, payload, found)) {
                                auto resp = projCount == 0 ? formatFastGetViewResponse(payload, found)
                                                           : formatFastProjectedGetViewResponse(
                                                                 payload, found, projNames.data(), projCount);
                                if (seastar::need_preempt()) [[unlikely]] {
                                    return seastar::maybe_yield().then(
                                        [r = std::move(resp)]() mutable { return std::move(r); });
                                }
                                return seastar::make_ready_future<Response>(std::move(resp));
                            }
                            ItemKey keyCopy = keyScratch;
                            auto fut = store_->local().tables().get(*schema, keyCopy);
                            if (projCount == 0) {
                                return finishFastGetLocal(std::move(schema), std::move(keyCopy), std::move(fut));
                            }
                            std::vector<std::string> projOwned;
                            projOwned.reserve(projCount);
                            for (size_t i = 0; i < projCount; ++i) {
                                projOwned.emplace_back(projNames[i]);
                            }
                            return finishFastProjectedGetLocal(std::move(schema), std::move(keyCopy),
                                                               std::move(projOwned), std::move(fut));
                        } catch (const seastar::gate_closed_exception&) {
                            return seastar::make_ready_future<Response>(formatShutdownError());
                        } catch (const std::exception& e) {
                            return seastar::make_ready_future<Response>(formatInternalError("GetItem", e));
                        }
                    }
                    ItemKey keyCopy = keyScratch;
                    if (projCount == 0) {
                        return finishFastGetRemote(*store_, target, std::move(schema), std::move(keyCopy));
                    }
                    std::vector<std::string> projOwned;
                    projOwned.reserve(projCount);
                    for (size_t i = 0; i < projCount; ++i) {
                        projOwned.emplace_back(projNames[i]);
                    }
                    return finishFastProjectedGetRemote(*store_, target, std::move(schema), std::move(keyCopy),
                                                        std::move(projOwned));
                }
            }
        }
    } else if (operation == "BatchGetItem") {
        FastBatchGetRequest req;
        if (parseFastBatchGetRequest(body, req)) {
            if (SchemaPtr schema = store_->local().tables().find(ns, req.tableName)) {
                static thread_local std::vector<ItemKey> batchKeysScratch;
                static thread_local tsl::robin_set<std::string_view> seenBatchKeys;
                batchKeysScratch.resize(req.numKeys);
                seenBatchKeys.clear();
                seenBatchKeys.reserve(req.numKeys);
                const unsigned localShard = seastar::this_shard_id();
                bool ok = true;
                bool allLocal = true;
                for (size_t i = 0; i < req.numKeys; ++i) {
                    if (!tryBuildItemKey(*schema, req.keys[i].data(), req.keyCounts[i], false, batchKeysScratch[i]) ||
                        !seenBatchKeys.insert(batchKeysScratch[i].key).second) {
                        ok = false;
                        break;
                    }
                    if (TableOps::shardOf(batchKeysScratch[i]) != localShard) {
                        allLocal = false;
                    }
                }
                if (ok) {
                    if (allLocal) {
                        try {
                            Response r;
                            r.body.reserve(req.numKeys * (req.projCount == 0 ? 512 : 128) + 64 + req.tableName.size());
                            r.body = "{\"Responses\":{";
                            appendJsonString(r.body, req.tableName);
                            r.body.append(":[");
                            bool first = true;
                            bool allCached = true;
                            auto& tables = store_->local().tables();
                            for (size_t i = 0; i < req.numKeys; ++i) {
                                std::string_view payload;
                                bool found = false;
                                if (!tables.tryGetView(*schema, batchKeysScratch[i].key, payload, found)) {
                                    allCached = false;
                                    break;
                                }
                                if (!found) {
                                    continue;
                                }
                                if (!first) {
                                    r.body.push_back(',');
                                }
                                first = false;
                                appendFastProjectedOrWireItem(r.body, payload, req.projNames.data(), req.projCount);
                            }
                            if (allCached) {
                                r.body.append("]},\"UnprocessedKeys\":{}}");
                                if (seastar::need_preempt()) [[unlikely]] {
                                    return seastar::maybe_yield().then(
                                        [resp = std::move(r)]() mutable { return std::move(resp); });
                                }
                                return seastar::make_ready_future<Response>(std::move(r));
                            }
                        } catch (const seastar::gate_closed_exception&) {
                            return seastar::make_ready_future<Response>(formatShutdownError());
                        } catch (const std::exception& e) {
                            return seastar::make_ready_future<Response>(formatInternalError("BatchGetItem", e));
                        }
                    }
                    std::vector<ItemKey> keysOwned(batchKeysScratch.begin(),
                                                   batchKeysScratch.begin() + static_cast<ptrdiff_t>(req.numKeys));
                    std::vector<std::string> projOwned;
                    projOwned.reserve(req.projCount);
                    for (size_t i = 0; i < req.projCount; ++i) {
                        projOwned.emplace_back(req.projNames[i]);
                    }
                    return runFastBatchGet(*store_, std::move(schema), std::string(req.tableName), std::move(keysOwned),
                                           std::move(projOwned));
                }
            }
        }
    } else if (operation == "Query") {
        std::string_view tableName;
        std::string_view indexName;
        bool hasIndex = false;
        RawKeyAttr hashAttr;
        bool reverse = false;
        uint64_t limit = 0;
        if (parseFastSimpleQueryRequest(body, tableName, indexName, hasIndex, hashAttr, reverse, limit)) {
            if (SchemaPtr schema = store_->local().tables().find(ns, tableName)) {
                if (!hasIndex) {
                    ItemKey partKey;
                    if (tryBuildPartitionKey(*schema, hashAttr, partKey)) {
                        ReadPlan plan;
                        plan.shard = TableOps::shardOf(partKey);
                        plan.request.schema = schema.get();
                        plan.request.reverse = reverse;
                        plan.request.limit = limit;
                        plan.request.wantItems = true;
                        plan.request.end = prefixEnd(partKey.partition);
                        plan.request.start = std::move(partKey.partition);
                        if (*plan.shard == seastar::this_shard_id()) {
                            try {
                                ReadPage page;
                                if (store_->local().tables().tryReadSync(plan.request, true, page)) {
                                    auto resp = formatFastSimpleQueryResponse(*schema, nullptr, page, nullptr, 0);
                                    if (seastar::need_preempt()) [[unlikely]] {
                                        return seastar::maybe_yield().then(
                                            [r = std::move(resp)]() mutable { return std::move(r); });
                                    }
                                    return seastar::make_ready_future<Response>(std::move(resp));
                                }
                            } catch (ApiFailure& failure) {
                                return seastar::make_ready_future<Response>(std::move(failure.response));
                            } catch (const seastar::gate_closed_exception&) {
                                return seastar::make_ready_future<Response>(formatShutdownError());
                            } catch (const std::exception& e) {
                                return seastar::make_ready_future<Response>(formatInternalError("Query", e));
                            }
                        }
                        return runFastSimpleQuery(*store_, std::move(schema), std::move(plan));
                    }
                } else if (const IndexDef* idx = schema->findIndex(indexName); idx && idx->ready) {
                    ReadPlan plan;
                    if (tryBuildIndexPartitionKey(*schema, *idx, hashAttr, plan.request.start)) {
                        plan.request.end = prefixEnd(plan.request.start);
                        plan.request.index = idx;
                        plan.request.reverse = reverse;
                        plan.request.limit = limit;
                        if (timestar::shardCount() <= 1) {
                            plan.shard = 0;
                        }
                        return runFastSimpleQuery(*store_, std::move(schema), std::move(plan));
                    }
                }
            }
        }
    } else if (operation == "Scan") {
        std::string_view tableName;
        uint64_t limit = 0;
        std::array<std::string_view, 8> projNames;
        size_t projCount = 0;
        if (parseFastSimpleScanRequest(body, tableName, limit, projNames, projCount)) {
            if (SchemaPtr schema = store_->local().tables().find(ns, tableName)) {
                ReadPlan plan;
                plan.request.limit = limit;
                plan.request.start = tableItemPrefix(schema->id);
                plan.request.end = prefixEnd(plan.request.start);
                if (timestar::shardCount() <= 1) {
                    plan.shard = 0;
                    plan.request.schema = schema.get();
                    plan.request.wantItems = true;
                    try {
                        ReadPage page;
                        if (store_->local().tables().tryReadSync(plan.request, true, page)) {
                            auto resp =
                                formatFastSimpleQueryResponse(*schema, nullptr, page, projNames.data(), projCount);
                            if (seastar::need_preempt()) [[unlikely]] {
                                return seastar::maybe_yield().then(
                                    [r = std::move(resp)]() mutable { return std::move(r); });
                            }
                            return seastar::make_ready_future<Response>(std::move(resp));
                        }
                    } catch (ApiFailure& failure) {
                        return seastar::make_ready_future<Response>(std::move(failure.response));
                    } catch (const seastar::gate_closed_exception&) {
                        return seastar::make_ready_future<Response>(formatShutdownError());
                    } catch (const std::exception& e) {
                        return seastar::make_ready_future<Response>(formatInternalError("Scan", e));
                    }
                }
                std::vector<std::string> projOwned;
                projOwned.reserve(projCount);
                for (size_t i = 0; i < projCount; ++i) {
                    projOwned.emplace_back(projNames[i]);
                }
                return runFastSimpleQuery(*store_, std::move(schema), std::move(plan), std::move(projOwned));
            }
        }
    } else if (operation == "PutItem") {
        static thread_local LiftedItems liftedScratch;
        static thread_local std::vector<LiftedItem> liftedPool;
        struct LiftedGuard {
            LiftedItems& lifted;
            std::vector<LiftedItem>& pool;
            ~LiftedGuard() { recycleLiftedItems(lifted, pool); }
        } guard{liftedScratch, liftedPool};

        if (liftItems(body, ItemPlacement::PutItem, liftedScratch, liftedPool)) {
            FastPutRest putRest;
            if (parseFastPutRest(liftedScratch.rest, putRest) && putRest.itemPos < liftedScratch.items.size()) {
                if (SchemaPtr schema = store_->local().tables().find(ns, putRest.tableName)) {
                    std::optional<Condition> condition;
                    bool condOk = true;
                    if (putRest.hasCondExpr) {
                        auto parsed = Condition::parse(putRest.condExpr, putRest.placeholders);
                        if (!parsed) {
                            condOk = false;
                        } else {
                            condition = std::move(*parsed);
                        }
                    } else if (putRest.placeholders.namesSupplied || putRest.placeholders.valuesSupplied) {
                        condOk = false;
                    }
                    if (condOk && putRest.placeholders.unusedError().has_value()) {
                        condOk = false;
                    }
                    if (condOk) {
                        try {
                            static thread_local AttrValue putAttrScratch = AttrValue::ofMap();
                            static thread_local WriteRequest putReqScratch;
                            LiftedItem& direct = liftedScratch.items[putRest.itemPos];
                            fillDeclaredAttributes(*schema, direct, putAttrScratch);
                            if (tryBuildItemKeyFromMap(*schema, putAttrScratch, putReqScratch.key) &&
                                !validateIndexKeys(*schema, putAttrScratch)) {
                                putReqScratch.kind = WriteRequest::Kind::Put;
                                putReqScratch.schema = schema.get();
                                putReqScratch.keyAttributes = nullptr;
                                putReqScratch.rawKeyAttrs = nullptr;
                                putReqScratch.rawKeyCount = 0;
                                putReqScratch.item = &putAttrScratch;
                                putReqScratch.storedItem = &direct.stored;
                                putReqScratch.update = nullptr;
                                putReqScratch.condition = condition ? &*condition : nullptr;
                                putReqScratch.returnValues = putRest.returnValues;
                                putReqScratch.returnOldOnConditionFailure = putRest.returnOldOnCondFail;

                                const unsigned target = TableOps::shardOf(putReqScratch.key);
                                if (target == seastar::this_shard_id()) {
                                    if (auto fut = store_->local().tables().tryWriteFast(putReqScratch)) {
                                        if (fut->available()) {
                                            try {
                                                auto resp = writeResponse(fut->get());
                                                if (seastar::need_preempt()) [[unlikely]] {
                                                    return seastar::maybe_yield().then(
                                                        [r = std::move(resp)]() mutable { return std::move(r); });
                                                }
                                                return seastar::make_ready_future<Response>(std::move(resp));
                                            } catch (ApiFailure& failure) {
                                                return seastar::make_ready_future<Response>(
                                                    std::move(failure.response));
                                            } catch (const seastar::gate_closed_exception&) {
                                                return seastar::make_ready_future<Response>(formatShutdownError());
                                            } catch (const std::exception& e) {
                                                return seastar::make_ready_future<Response>(
                                                    formatInternalError("PutItem", e));
                                            }
                                        }
                                        return finishFastWriteLocal(std::move(*fut), "PutItem");
                                    }
                                }
                                ItemKey keyCopy = putReqScratch.key;
                                AttrValue itemCopy = std::move(putAttrScratch);
                                putAttrScratch = AttrValue::ofMap();
                                return runFastPut(*store_, std::move(schema), std::move(keyCopy), std::move(itemCopy),
                                                  std::move(direct.stored), std::move(condition), putRest.returnValues,
                                                  putRest.returnOldOnCondFail);
                            }
                        } catch (const DirectRouteUnsure&) {
                            // Fall through to general route.
                        }
                    }
                }
            }
        }
    } else if (operation == "BatchWriteItem") {
        static thread_local LiftedItems liftedScratch;
        static thread_local std::vector<LiftedItem> liftedPool;
        struct LiftedGuard {
            LiftedItems& lifted;
            std::vector<LiftedItem>& pool;
            ~LiftedGuard() { recycleLiftedItems(lifted, pool); }
        } guard{liftedScratch, liftedPool};

        const bool hasPut = body.find("\"PutRequest\"") != std::string_view::npos;
        const bool liftedOk = hasPut && liftItems(body, ItemPlacement::BatchWriteItem, liftedScratch, liftedPool);
        const std::string_view rest = liftedOk ? std::string_view(liftedScratch.rest) : body;
        FastBatchWriteRest bw;
        if ((!hasPut || liftedOk) && parseFastBatchWriteRest(rest, bw)) {
            if (SchemaPtr schema = store_->local().tables().find(ns, bw.tableName)) {
                try {
                    static thread_local std::array<AttrValue, 25> bwAttrScratch;
                    static thread_local std::array<WriteRequest, 25> bwReqScratch;
                    static thread_local std::vector<const WriteRequest*> bwReqPtrsScratch;
                    static thread_local tsl::robin_set<std::string_view> seenBatchWriteKeys;
                    bwReqPtrsScratch.clear();
                    bwReqPtrsScratch.reserve(bw.opCount);
                    seenBatchWriteKeys.clear();
                    seenBatchWriteKeys.reserve(bw.opCount);
                    const unsigned localShard = seastar::this_shard_id();
                    bool ok = true;
                    bool allLocal = true;
                    for (size_t i = 0; i < bw.opCount; ++i) {
                        const auto& op = bw.ops[i];
                        WriteRequest& wr = bwReqScratch[i];
                        wr.schema = schema.get();
                        wr.keyAttributes = nullptr;
                        wr.rawKeyAttrs = nullptr;
                        wr.rawKeyCount = 0;
                        wr.update = nullptr;
                        wr.condition = nullptr;
                        wr.returnValues = ReturnValues::None;
                        wr.returnOldOnConditionFailure = false;
                        if (!op.isDelete) {
                            if (!liftedOk || op.itemPos >= liftedScratch.items.size()) {
                                ok = false;
                                break;
                            }
                            LiftedItem& direct = liftedScratch.items[op.itemPos];
                            fillDeclaredAttributes(*schema, direct, bwAttrScratch[i]);
                            if (!tryBuildItemKeyFromMap(*schema, bwAttrScratch[i], wr.key) ||
                                validateIndexKeys(*schema, bwAttrScratch[i])) {
                                ok = false;
                                break;
                            }
                            wr.kind = WriteRequest::Kind::Put;
                            wr.item = &bwAttrScratch[i];
                            wr.storedItem = &direct.stored;
                        } else {
                            if (!tryBuildItemKey(*schema, op.delKeyAttrs.data(), op.delKeyCount, true, wr.key)) {
                                ok = false;
                                break;
                            }
                            wr.kind = WriteRequest::Kind::Delete;
                            wr.item = nullptr;
                            wr.storedItem = nullptr;
                        }
                        if (!seenBatchWriteKeys.insert(wr.key.key).second) {
                            ok = false;
                            break;
                        }
                        if (TableOps::shardOf(wr.key) != localShard) {
                            allLocal = false;
                        }
                        bwReqPtrsScratch.push_back(&wr);
                    }
                    if (ok) {
                        if (allLocal) {
                            if (auto fut = store_->local().tables().tryBatchWriteFast(bwReqPtrsScratch)) {
                                if (fut->available()) {
                                    try {
                                        const auto outcomes = fut->get();
                                        for (const auto& outcome : outcomes) {
                                            if (outcome.status != WriteStatus::Ok) {
                                                (void)writeResponse(outcome);
                                            }
                                        }
                                        Response r;
                                        r.body = "{\"UnprocessedItems\":{}}";
                                        if (seastar::need_preempt()) [[unlikely]] {
                                            return seastar::maybe_yield().then(
                                                [resp = std::move(r)]() mutable { return std::move(resp); });
                                        }
                                        return seastar::make_ready_future<Response>(std::move(r));
                                    } catch (ApiFailure& failure) {
                                        return seastar::make_ready_future<Response>(std::move(failure.response));
                                    } catch (const seastar::gate_closed_exception&) {
                                        return seastar::make_ready_future<Response>(formatShutdownError());
                                    } catch (const std::exception& e) {
                                        return seastar::make_ready_future<Response>(
                                            formatInternalError("BatchWriteItem", e));
                                    }
                                }
                                return finishFastBatchWriteLocal(std::move(*fut));
                            }
                        }
                        std::vector<OwnedBatchWriteItem> owned;
                        if (!g_bwOwnedPool.empty()) {
                            owned = std::move(g_bwOwnedPool.back());
                            g_bwOwnedPool.pop_back();
                        }
                        owned.resize(bw.opCount);
                        for (size_t i = 0; i < bw.opCount; ++i) {
                            auto& item = owned[i];
                            item.kind = bwReqScratch[i].kind;
                            item.key.vshard = bwReqScratch[i].key.vshard;
                            item.key.key.assign(bwReqScratch[i].key.key);
                            item.key.partition.assign(bwReqScratch[i].key.partition);
                            if (!bw.ops[i].isDelete) {
                                // Swap rather than move-destroy so pooled buffers stay warm in
                                // both bwAttrScratch/liftedPool and g_bwOwnedPool.
                                item.item.type = AttrType::Map;
                                item.item.map.swap(bwAttrScratch[i].map);
                                bwAttrScratch[i].map.clear();
                                item.storedItem.swap(liftedScratch.items[bw.ops[i].itemPos].stored);
                                liftedScratch.items[bw.ops[i].itemPos].stored.clear();
                            } else {
                                item.item.map.clear();
                                item.storedItem.clear();
                            }
                        }
                        return runFastBatchWrite(*store_, std::move(schema), std::move(owned), allLocal);
                    }
                } catch (const DirectRouteUnsure&) {
                    // Fall through to general route.
                }
            }
        }
    } else if (operation == "TransactWriteItems") {
        static thread_local LiftedItems liftedScratch;
        static thread_local std::vector<LiftedItem> liftedPool;
        struct LiftedGuard {
            LiftedItems& lifted;
            std::vector<LiftedItem>& pool;
            ~LiftedGuard() { recycleLiftedItems(lifted, pool); }
        } guard{liftedScratch, liftedPool};

        const bool maybePut = body.find("\"Put\"") != std::string_view::npos;
        const bool liftedOk = maybePut && liftItems(body, ItemPlacement::TransactWriteItems, liftedScratch, liftedPool);
        const std::string_view rest = liftedOk ? std::string_view(liftedScratch.rest) : body;
        FastTransactWriteRest tx;
        if (parseFastTransactWriteRest(rest, liftedOk, tx)) {
            try {
                static thread_local std::array<AttrValue, FastTransactWriteRest::kMaxFastOps> txAttrScratch;
                static thread_local std::array<WriteRequest, FastTransactWriteRest::kMaxFastOps> txReqScratch;
                static thread_local std::vector<const WriteRequest*> txReqPtrsScratch;
                static thread_local std::vector<std::string_view> txPartsScratch;
                static thread_local tsl::robin_set<std::string_view> seenTxKeys;
                std::array<SchemaPtr, FastTransactWriteRest::kMaxFastOps> txSchemas;
                std::array<std::optional<Update>, FastTransactWriteRest::kMaxFastOps> txUpdates;
                std::array<std::optional<Condition>, FastTransactWriteRest::kMaxFastOps> txConds;
                txReqPtrsScratch.clear();
                txReqPtrsScratch.reserve(tx.opCount);
                seenTxKeys.clear();
                seenTxKeys.reserve(tx.opCount);
                const unsigned localShard = seastar::this_shard_id();
                bool ok = true;
                bool allLocal = true;
                for (size_t i = 0; i < tx.opCount; ++i) {
                    auto& op = tx.ops[i];
                    SchemaPtr schema = store_->local().tables().find(ns, op.tableName);
                    if (!schema) {
                        ok = false;
                        break;
                    }
                    WriteRequest& wr = txReqScratch[i];
                    wr.kind = op.kind;
                    wr.schema = schema.get();
                    wr.keyAttributes = nullptr;
                    wr.rawKeyAttrs = nullptr;
                    wr.rawKeyCount = 0;
                    wr.item = nullptr;
                    wr.storedItem = nullptr;
                    wr.update = nullptr;
                    wr.condition = nullptr;
                    wr.returnValues = ReturnValues::None;
                    wr.returnOldOnConditionFailure = op.returnOldOnCondFail;

                    if (op.kind == WriteRequest::Kind::Put) {
                        if (!liftedOk || op.itemPos >= liftedScratch.items.size()) {
                            ok = false;
                            break;
                        }
                        LiftedItem& direct = liftedScratch.items[op.itemPos];
                        fillDeclaredAttributes(*schema, direct, txAttrScratch[i]);
                        if (!tryBuildItemKeyFromMap(*schema, txAttrScratch[i], wr.key) ||
                            validateIndexKeys(*schema, txAttrScratch[i])) {
                            ok = false;
                            break;
                        }
                        wr.item = &txAttrScratch[i];
                        wr.storedItem = &direct.stored;
                    } else {
                        if (!tryBuildItemKey(*schema, op.keyAttrs.data(), op.keyCount, true, wr.key)) {
                            ok = false;
                            break;
                        }
                        if (op.kind == WriteRequest::Kind::Update) {
                            wr.rawKeyAttrs = op.keyAttrs.data();
                            wr.rawKeyCount = static_cast<uint8_t>(op.keyCount);
                        }
                    }

                    bool anyExpr = false;
                    if (op.hasCondExpr) {
                        auto parsed = Condition::parse(op.condExpr, op.placeholders);
                        if (!parsed) {
                            ok = false;
                            break;
                        }
                        txConds[i] = std::move(*parsed);
                        wr.condition = &*txConds[i];
                        anyExpr = true;
                    }
                    if (op.kind == WriteRequest::Kind::Update) {
                        auto parsed = Update::parse(op.updateExpr, op.placeholders);
                        if (!parsed) {
                            ok = false;
                            break;
                        }
                        txUpdates[i] = std::move(*parsed);
                        wr.update = &*txUpdates[i];
                        anyExpr = true;
                        for (const auto& action : txUpdates[i]->actions()) {
                            const std::string& root = action.path.front().name;
                            if (root == schema->hash.name || (schema->hasRange && root == schema->range.name)) {
                                ok = false;
                                break;
                            }
                        }
                        if (!ok) {
                            break;
                        }
                    }
                    if ((!anyExpr && (op.placeholders.namesSupplied || op.placeholders.valuesSupplied)) ||
                        op.placeholders.unusedError().has_value()) {
                        ok = false;
                        break;
                    }
                    if (!seenTxKeys.insert(wr.key.key).second) {
                        ok = false;
                        break;
                    }
                    if (TableOps::shardOf(wr.key) != localShard) {
                        allLocal = false;
                    }
                    txSchemas[i] = std::move(schema);
                    txReqPtrsScratch.push_back(&wr);
                }
                if (ok) {
                    if (allLocal && !hasTxnStepHook()) {
                        txPartsScratch.clear();
                        txPartsScratch.reserve(tx.opCount);
                        for (size_t i = 0; i < tx.opCount; ++i) {
                            txPartsScratch.push_back(txReqScratch[i].key.partition);
                        }
                        std::sort(txPartsScratch.begin(), txPartsScratch.end());
                        txPartsScratch.erase(std::unique(txPartsScratch.begin(), txPartsScratch.end()),
                                             txPartsScratch.end());
                        if (auto fut =
                                store_->local().tables().tryTransactSingleShardFast(txPartsScratch, txReqPtrsScratch)) {
                            if (fut->available()) {
                                try {
                                    const auto [committed, outcomes] = fut->get();
                                    auto resp = transactResponse(committed, outcomes);
                                    if (seastar::need_preempt()) [[unlikely]] {
                                        return seastar::maybe_yield().then(
                                            [r = std::move(resp)]() mutable { return std::move(r); });
                                    }
                                    return seastar::make_ready_future<Response>(std::move(resp));
                                } catch (ApiFailure& failure) {
                                    return seastar::make_ready_future<Response>(std::move(failure.response));
                                } catch (const seastar::gate_closed_exception&) {
                                    return seastar::make_ready_future<Response>(formatShutdownError());
                                } catch (const std::exception& e) {
                                    return seastar::make_ready_future<Response>(
                                        formatInternalError("TransactWriteItems", e));
                                }
                            }
                            return finishFastTransactLocal(std::move(*fut));
                        }
                    }
                    std::vector<OwnedTransactItem> owned;
                    owned.reserve(tx.opCount);
                    for (size_t i = 0; i < tx.opCount; ++i) {
                        OwnedTransactItem item;
                        item.kind = tx.ops[i].kind;
                        item.schema = std::move(txSchemas[i]);
                        item.key = txReqScratch[i].key;
                        if (tx.ops[i].kind == WriteRequest::Kind::Put) {
                            item.item = std::move(txAttrScratch[i]);
                            txAttrScratch[i] = AttrValue::ofMap();
                            item.storedItem = std::move(liftedScratch.items[tx.ops[i].itemPos].stored);
                        } else if (tx.ops[i].kind == WriteRequest::Kind::Update) {
                            item.item = AttrValue::ofMap();
                            item.item.map.reserve(tx.ops[i].keyCount);
                            for (size_t k = 0; k < tx.ops[i].keyCount; ++k) {
                                const auto& ka = tx.ops[i].keyAttrs[k];
                                AttrValue v = ka.type == AttrType::Number ? AttrValue::ofNumber(ka.number)
                                                                          : AttrValue::ofString(std::string(ka.text));
                                item.item.map.emplace_back(std::string(ka.name), std::move(v));
                            }
                        }
                        item.update = std::move(txUpdates[i]);
                        item.condition = std::move(txConds[i]);
                        item.returnOldOnCondFail = tx.ops[i].returnOldOnCondFail;
                        owned.push_back(std::move(item));
                    }
                    return runFastTransact(*store_, std::move(owned));
                }
            } catch (const DirectRouteUnsure&) {
                // Fall through to general route.
            }
        }
    } else if (operation == "UpdateItem") {
        FastUpdateRequest req;
        if (parseFastUpdateRequest(body, req)) {
            if (SchemaPtr schema = store_->local().tables().find(ns, req.tableName)) {
                static thread_local WriteRequest updReqScratch;
                if (tryBuildItemKey(*schema, req.keyAttrs.data(), req.keyCount, true, updReqScratch.key)) {
                    bool anyExpr = false;
                    std::optional<Condition> condition;
                    if (req.hasCondExpr) {
                        auto parsed = Condition::parse(req.condExpr, req.placeholders);
                        if (!parsed) {
                            return std::nullopt;
                        }
                        condition = std::move(*parsed);
                        anyExpr = true;
                    }
                    Update update;
                    if (req.hasUpdateExpr) {
                        auto parsed = Update::parse(req.updateExpr, req.placeholders);
                        if (!parsed) {
                            return std::nullopt;
                        }
                        update = std::move(*parsed);
                        anyExpr = true;
                        for (const auto& action : update.actions()) {
                            const std::string& root = action.path.front().name;
                            if (root == schema->hash.name || (schema->hasRange && root == schema->range.name)) {
                                return std::nullopt;  // general route for exact ValidationException
                            }
                        }
                    }
                    if (!anyExpr && (req.placeholders.namesSupplied || req.placeholders.valuesSupplied)) {
                        return std::nullopt;
                    }
                    if (req.placeholders.unusedError().has_value()) {
                        return std::nullopt;
                    }
                    const unsigned target = TableOps::shardOf(updReqScratch.key);
                    if (target == seastar::this_shard_id()) {
                        updReqScratch.kind = WriteRequest::Kind::Update;
                        updReqScratch.schema = schema.get();
                        updReqScratch.keyAttributes = nullptr;
                        updReqScratch.rawKeyAttrs = req.keyAttrs.data();
                        updReqScratch.rawKeyCount = static_cast<uint8_t>(req.keyCount);
                        updReqScratch.item = nullptr;
                        updReqScratch.storedItem = nullptr;
                        updReqScratch.update = &update;
                        updReqScratch.condition = condition ? &*condition : nullptr;
                        updReqScratch.returnValues = req.returnValues;
                        updReqScratch.returnOldOnConditionFailure = req.returnOldOnCondFail;
                        if (auto fut = store_->local().tables().tryWriteFast(updReqScratch)) {
                            if (fut->available()) {
                                try {
                                    auto resp = writeResponse(fut->get());
                                    if (seastar::need_preempt()) [[unlikely]] {
                                        return seastar::maybe_yield().then(
                                            [r = std::move(resp)]() mutable { return std::move(r); });
                                    }
                                    return seastar::make_ready_future<Response>(std::move(resp));
                                } catch (ApiFailure& failure) {
                                    return seastar::make_ready_future<Response>(std::move(failure.response));
                                } catch (const seastar::gate_closed_exception&) {
                                    return seastar::make_ready_future<Response>(formatShutdownError());
                                } catch (const std::exception& e) {
                                    return seastar::make_ready_future<Response>(formatInternalError("UpdateItem", e));
                                }
                            }
                            return finishFastWriteLocal(std::move(*fut), "UpdateItem");
                        }
                    }
                    ItemKey keyCopy = updReqScratch.key;
                    AttrValue keyMap = AttrValue::ofMap();
                    keyMap.map.reserve(req.keyCount);
                    for (size_t i = 0; i < req.keyCount; ++i) {
                        AttrValue v = req.keyAttrs[i].type == AttrType::Number
                                          ? AttrValue::ofNumber(req.keyAttrs[i].number)
                                          : AttrValue::ofString(std::string(req.keyAttrs[i].text));
                        keyMap.map.emplace_back(std::string(req.keyAttrs[i].name), std::move(v));
                    }
                    return runFastUpdate(*store_, std::move(schema), std::move(keyCopy), std::move(keyMap),
                                         std::move(update), std::move(condition), req.returnValues,
                                         req.returnOldOnCondFail);
                }
            }
        }
    } else if (operation == "DeleteItem") {
        std::string_view tableName;
        std::array<RawKeyAttr, 2> keyAttrs;
        size_t keyCount = 0;
        ReturnValues rv = ReturnValues::None;
        std::array<std::string_view, 8> projNames;
        size_t projCount = 0;
        if (parseFastKeyRequest(body, true, false, tableName, keyAttrs, keyCount, rv, projNames, projCount)) {
            if (SchemaPtr schema = store_->local().tables().find(ns, tableName)) {
                static thread_local WriteRequest delReqScratch;
                if (tryBuildItemKey(*schema, keyAttrs.data(), keyCount, true, delReqScratch.key)) {
                    const unsigned target = TableOps::shardOf(delReqScratch.key);
                    if (target == seastar::this_shard_id()) {
                        delReqScratch.kind = WriteRequest::Kind::Delete;
                        delReqScratch.schema = schema.get();
                        delReqScratch.keyAttributes = nullptr;
                        delReqScratch.rawKeyAttrs = nullptr;
                        delReqScratch.rawKeyCount = 0;
                        delReqScratch.item = nullptr;
                        delReqScratch.storedItem = nullptr;
                        delReqScratch.update = nullptr;
                        delReqScratch.condition = nullptr;
                        delReqScratch.returnValues = rv;
                        delReqScratch.returnOldOnConditionFailure = false;
                        if (auto fut = store_->local().tables().tryWriteFast(delReqScratch)) {
                            if (fut->available()) {
                                try {
                                    auto resp = writeResponse(fut->get());
                                    if (seastar::need_preempt()) [[unlikely]] {
                                        return seastar::maybe_yield().then(
                                            [r = std::move(resp)]() mutable { return std::move(r); });
                                    }
                                    return seastar::make_ready_future<Response>(std::move(resp));
                                } catch (ApiFailure& failure) {
                                    return seastar::make_ready_future<Response>(std::move(failure.response));
                                } catch (const seastar::gate_closed_exception&) {
                                    return seastar::make_ready_future<Response>(formatShutdownError());
                                } catch (const std::exception& e) {
                                    return seastar::make_ready_future<Response>(formatInternalError("DeleteItem", e));
                                }
                            }
                            return finishFastWriteLocal(std::move(*fut), "DeleteItem");
                        }
                    }
                    ItemKey keyCopy = delReqScratch.key;
                    return runFastPlainDelete(*store_, std::move(schema), std::move(keyCopy), rv);
                }
            }
        }
    }
    return std::nullopt;
}

seastar::future<HttpDynamoDbHandler::Response> HttpDynamoDbHandler::executeOwned(std::string ns, std::string operation,
                                                                                 std::string body) {
    co_return co_await executeViewSlow(ns, operation, body);
}

seastar::future<HttpDynamoDbHandler::Response> HttpDynamoDbHandler::execute(std::string ns, std::string operation,
                                                                            std::string body) {
    if (auto fast = tryExecuteFast(ns, operation, body)) {
        return std::move(*fast);
    }
    return executeOwned(std::move(ns), std::move(operation), std::move(body));
}

seastar::future<HttpDynamoDbHandler::Response> HttpDynamoDbHandler::executeView(std::string_view ns,
                                                                                std::string_view operation,
                                                                                std::string_view body) {
    if (auto fast = tryExecuteFast(ns, operation, body)) {
        return std::move(*fast);
    }
    return executeViewSlow(ns, operation, body);
}

seastar::future<HttpDynamoDbHandler::Response> HttpDynamoDbHandler::executeViewSlow(std::string_view ns,
                                                                                    std::string_view operation,
                                                                                    std::string_view body) {
    Response internal;
    try {
        if (!validName(ns)) {
            validation("Invalid namespace: 1 to 512 bytes, no NUL");
        }
        Json doc;
        if (body.empty()) {
            body = "{}";
        }
        std::optional<ItemPlacement> placement;
        if (operation == "PutItem") {
            placement = ItemPlacement::PutItem;
        } else if (operation == "BatchWriteItem") {
            placement = ItemPlacement::BatchWriteItem;
        } else if (operation == "TransactWriteItems") {
            placement = ItemPlacement::TransactWriteItems;
        }
        LiftedItems lifted;
        if (directRoutes_ && placement && liftItems(body, *placement, lifted)) {
            // The items are most of a put: only the rest of the request is parsed.
            if (!parseJson(lifted.rest, doc) && doc.is_object()) {
                try {
                    TableOps ops(*store_);
                    const JsonObject& obj = doc.get_object();
                    switch (*placement) {
                        case ItemPlacement::PutItem:
                            co_return co_await writeItem(ops, ns, obj, WriteRequest::Kind::Put, &lifted);
                        case ItemPlacement::BatchWriteItem:
                            co_return co_await batchWriteItem(ops, ns, obj, &lifted);
                        case ItemPlacement::TransactWriteItems:
                            co_return co_await transactWriteItems(ops, ns, obj, &lifted);
                    }
                } catch (const DirectRouteUnsure&) {
                    // Thrown before anything is written; take the general route.
                }
            }
            doc = Json{};
        }
        if (auto err = parseJson(body, doc)) {
            serialization("The request body is not valid JSON: " + *err);
        }
        const JsonObject& obj = asObject(doc, "The request body");
        TableOps ops(*store_);

        if (operation == "GetItem") {
            co_return co_await getItem(ops, ns, obj, directRoutes_);
        }
        if (operation == "PutItem") {
            co_return co_await writeItem(ops, ns, obj, WriteRequest::Kind::Put);
        }
        if (operation == "UpdateItem") {
            co_return co_await writeItem(ops, ns, obj, WriteRequest::Kind::Update);
        }
        if (operation == "DeleteItem") {
            co_return co_await writeItem(ops, ns, obj, WriteRequest::Kind::Delete);
        }
        if (operation == "Query") {
            co_return co_await query(ops, ns, obj, directRoutes_);
        }
        if (operation == "Scan") {
            co_return co_await scan(ops, ns, obj, directRoutes_);
        }
        if (operation == "BatchGetItem") {
            co_return co_await batchGetItem(ops, ns, obj, directRoutes_);
        }
        if (operation == "BatchWriteItem") {
            co_return co_await batchWriteItem(ops, ns, obj);
        }
        if (operation == "TransactWriteItems") {
            co_return co_await transactWriteItems(ops, ns, obj);
        }
        if (operation == "CreateTable") {
            co_return co_await createTable(ops, ns, obj);
        }
        if (operation == "DescribeTable") {
            Response r;
            r.body = "{\"Table\":" + describeTable(*requireTable(ops, ns, obj), "ACTIVE") + "}";
            co_return r;
        }
        if (operation == "DeleteTable") {
            auto removed =
                co_await ops.deleteTable(std::string(ns), std::string(tableNameOf(requireString(obj, "TableName"))));
            if (!removed) {
                failOp(removed.error());
            }
            Response r;
            r.body = "{\"TableDescription\":" + describeTable(*removed, "DELETING") + "}";
            co_return r;
        }
        if (operation == "UpdateTable") {
            co_return co_await updateTable(ops, ns, obj);
        }
        if (operation == "ListTables") {
            co_return listTables(ops, ns, obj);
        }
        if (operation == "UpdateTimeToLive") {
            co_return co_await updateTimeToLive(ops, ns, obj);
        }
        if (operation == "DescribeTimeToLive") {
            co_return describeTimeToLive(ops, ns, obj);
        }
        if (operation == "ListTagsOfResource") {
            Response r;
            r.body = "{\"Tags\":[]}";
            co_return r;
        }
        if (operation == "TagResource" || operation == "UntagResource") {
            Response r;
            r.body = "{}";
            co_return r;
        }
        if (operation == "TransactGetItems" || operation == "ExecuteStatement" ||
            operation == "BatchExecuteStatement" || operation == "ExecuteTransaction") {
            unsupported(operation);
        }
        failWith("com.amazon.coral.service#UnknownOperationException",
                 "An unknown operation was requested: " +
                     (operation.empty() ? std::string("(none)") : std::string(operation)));
    } catch (ApiFailure& failure) {
        co_return std::move(failure.response);
    } catch (const seastar::gate_closed_exception&) {
        internal.status = 500;
        internal.body =
            "{\"__type\":\"com.amazonaws.dynamodb.v20120810#InternalServerError\",\"message\":\"The "
            "server is shutting down\"}";
    } catch (const std::exception& e) {
        timestar::http_log.error("DynamoDB endpoint: {} failed: {}", operation, e.what());
        internal.status = 500;
        internal.body = "{\"__type\":\"com.amazonaws.dynamodb.v20120810#InternalServerError\",\"message\":";
        appendJsonString(internal.body, e.what());
        internal.body.push_back('}');
    }
    co_return internal;
}

}  // namespace timestar::http
