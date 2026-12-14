#include "table_store.hpp"

#include "doc_raw.hpp"

#include <algorithm>
#include <array>
#include <seastar/core/coroutine.hh>
#include <seastar/core/preempt.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/log.hh>
#include <stdexcept>

namespace timestar::docstore {
extern seastar::logger docstore_log;
}

namespace timestar::docstore::table {

namespace {

// DynamoDB does not expire an item whose TTL lies more than five years back:
// such a value is taken to be something other than a deadline (0, a counter).
constexpr int64_t kTtlHorizonSeconds = 5LL * 365 * 24 * 3600;
constexpr size_t kChunkRows = 512;
constexpr size_t kChunkBytes = 256 * 1024;
constexpr auto kTtlSweepInterval = std::chrono::seconds(60);

bool ttlExpired(double ttlSeconds, int64_t nowSeconds) {
    return ttlSeconds <= static_cast<double>(nowSeconds) &&
           ttlSeconds > static_cast<double>(nowSeconds - kTtlHorizonSeconds);
}

// The partition prefix of an item key: everything up to the end of the hash key.
std::string partitionOfItemKey(const TableSchema& schema, std::string_view key) {
    size_t i = kItemOrderOffset + 2;
    if (schema.hash.type == KeyType::Number) {
        return std::string(key.substr(0, std::min(key.size(), i + 8)));
    }
    while (i + 1 < key.size()) {
        if (key[i] != '\0') {
            ++i;
        } else if (key[i + 1] == '\0') {
            return std::string(key.substr(0, i + 2));
        } else {
            i += 2;
        }
    }
    return std::string(key);
}

std::vector<std::string> quotedPath(const std::string& attribute) {
    std::string quoted;
    appendJsonString(quoted, attribute);
    return {std::move(quoted)};
}

// An index read checks every entry against its item. That needs one or two
// top-level attributes, which the text walker can fetch without building the
// item. Undecided means "parse it and ask indexEntryKey", which is the
// definition; the two routes are compared in table_protocol_test.cpp
// (IndexReadsAgreeWhetherOrNotTheItemIsParsed).
enum class TextEntry : uint8_t { Undecided, None, Some };

TextEntry keyAttrFromText(const KeyAttr& attr, const std::vector<std::string>& path, std::string_view payload,
                          std::string& out) {
    const raw::Value value = raw::lookup(payload, path);
    switch (value.kind) {
        case raw::Kind::Unsupported:
            return TextEntry::Undecided;
        case raw::Kind::String: {
            if (attr.type != KeyType::String) {
                return TextEntry::None;
            }
            std::string scratch;
            const auto bytes = raw::stringBytes(value, scratch);
            if (!bytes) {
                return TextEntry::Undecided;
            }
            appendKeyStringTerminated(out, *bytes);
            return TextEntry::Some;
        }
        case raw::Kind::Number: {
            if (attr.type != KeyType::Number) {
                return TextEntry::None;
            }
            const auto number = raw::numberValue(value);
            if (!number) {
                return TextEntry::Undecided;
            }
            appendKeyNumber(out, *number);
            return TextEntry::Some;
        }
        case raw::Kind::Container:
            // A binary is stored as an object; nothing else in one is a key.
            return attr.type == KeyType::Binary ? TextEntry::Undecided : TextEntry::None;
        default:
            return TextEntry::None;  // absent, or a type no index key can have
    }
}

const std::vector<std::string>& ttlPathFor(const TableSchema& schema, std::vector<std::string>& scratch) {
    if (!schema.quotedTtlPath.empty()) {
        return schema.quotedTtlPath;
    }
    scratch = quotedPath(schema.ttlAttribute);
    return scratch;
}

TextEntry indexEntryFromText(const TableSchema& schema, const IndexDef& index, std::string_view payload,
                             std::string_view itemKey, std::string& out) {
    out.clear();
    appendIndexPrefix(out, schema.id, index.id);
    std::vector<std::string> hashScratch;
    const auto& hashPath =
        !index.quotedHashPath.empty() ? index.quotedHashPath : (hashScratch = quotedPath(index.hash.name));
    TextEntry part = keyAttrFromText(index.hash, hashPath, payload, out);
    if (part != TextEntry::Some) {
        return part;
    }
    if (index.hasRange) {
        std::vector<std::string> rangeScratch;
        const auto& rangePath =
            !index.quotedRangePath.empty() ? index.quotedRangePath : (rangeScratch = quotedPath(index.range.name));
        part = keyAttrFromText(index.range, rangePath, payload, out);
        if (part != TextEntry::Some) {
            return part;
        }
    }
    out.append(itemKey.substr(kItemOrderOffset));
    return TextEntry::Some;
}

// True when every index key attribute of `owner` is one `coordinator` names
// as a key or index key: a put's reduced item (WriteRequest::storedItem) then
// carries everything this shard's declaration asks of the new item.
bool namesEveryIndexAttribute(const TableSchema& coordinator, const TableSchema& owner) {
    const auto known = [&](const std::string& name) {
        if (name == coordinator.hash.name || (coordinator.hasRange && name == coordinator.range.name)) {
            return true;
        }
        for (const auto& index : coordinator.indexes) {
            if (name == index.hash.name || (index.hasRange && name == index.range.name)) {
                return true;
            }
        }
        return false;
    };
    for (const auto& index : owner.indexes) {
        if (!known(index.hash.name) || (index.hasRange && !known(index.range.name))) {
            return false;
        }
    }
    return true;
}

}  // namespace

namespace {
TxnStepHook txnStepHook = nullptr;
}  // namespace

void setTxnStepHook(TxnStepHook hook) {
    txnStepHook = hook;
}
bool hasTxnStepHook() {
    return txnStepHook != nullptr;
}
void txnStep(TxnStep step) {
    if (txnStepHook) [[unlikely]] {
        txnStepHook(step);
    }
}

TableStore::TableStore(index::LsmStore& lsm, PartitionLocks& locks, seastar::gate& gate, std::function<int64_t()> nowMs)
    : lsm_(lsm), locks_(locks), gate_(gate), nowMs_(std::move(nowMs)) {}

TableStore::~TableStore() = default;

seastar::future<> TableStore::load() {
    std::vector<TableSchema> schemas;
    co_await lsm_.prefixScan(schemaScanPrefix(), [&](std::string_view key, std::string_view value) {
        if (auto schema = TableSchema::decode(value)) {
            schemas.push_back(std::move(*schema));
        } else {
            docstore_log.error("Table store: undecodable table declaration ({} byte key) ignored", key.size());
        }
        return true;
    });
    for (auto& schema : schemas) {
        const auto id = schema.id;
        byName_[schema.ns][schema.name] = id;
        live_[id] = Live{seastar::make_lw_shared<const TableSchema>(std::move(schema)),
                         seastar::make_lw_shared<seastar::gate>()};
    }

    std::vector<uint32_t> dropped;
    co_await lsm_.prefixScan(dropScanPrefix(), [&](std::string_view key, std::string_view) {
        if (key.size() == 5) {
            uint32_t id = 0;
            for (size_t i = 1; i < 5; ++i) {
                id = (id << 8) | static_cast<unsigned char>(key[i]);
            }
            dropped.push_back(id);
        }
        return true;
    });
    for (uint32_t id : dropped) {
        startPurge(id, seastar::make_lw_shared<seastar::gate>());
    }

    ttlTimer_.set_callback([this] {
        (void)seastar::try_with_gate(gate_, [this] {
            return sweepExpired().discard_result();
        }).handle_exception([](std::exception_ptr ep) { docstore_log.warn("Table TTL sweep failed: {}", ep); });
    });
    ttlTimer_.arm_periodic(kTtlSweepInterval);
}

void TableStore::shutdown() {
    ttlTimer_.cancel();
    txns_.clear();
}

seastar::future<> TableStore::sync() {
    if (syncAlways_) {
        return lsm_.syncDurable();
    }
    return seastar::make_ready_future<>();
}

// ============================================================== catalogue

SchemaPtr TableStore::find(std::string_view ns, std::string_view name) const {
    const auto nsIt = byName_.find(ns);
    if (nsIt == byName_.end()) {
        return nullptr;
    }
    const auto it = nsIt->second.find(name);
    if (it == nsIt->second.end()) {
        return nullptr;
    }
    const auto live = live_.find(it->second);
    return live == live_.end() ? nullptr : live->second.schema;
}

std::vector<SchemaPtr> TableStore::list(std::string_view ns) const {
    std::vector<SchemaPtr> out;
    for (const auto& [id, live] : live_) {
        if (live.schema->ns == ns) {
            out.push_back(live.schema);
        }
    }
    std::sort(out.begin(), out.end(), [](const SchemaPtr& a, const SchemaPtr& b) { return a->name < b->name; });
    return out;
}

std::vector<std::string> TableStore::encodedCatalogue() const {
    std::vector<std::string> out;
    out.reserve(live_.size());
    for (const auto& [id, live] : live_) {
        out.push_back(live.schema->encode());
    }
    return out;
}

seastar::future<> TableStore::install(TableSchema schema) {
    const auto hold = gate_.hold();
    schema.prepareTextPaths();
    co_await lsm_.put(schemaKey(schema.ns, schema.name), schema.encode());
    co_await lsm_.syncDurable();
    const uint32_t id = schema.id;
    const std::string ns = schema.ns;
    const std::string name = schema.name;
    auto ptr = seastar::make_lw_shared<const TableSchema>(std::move(schema));
    if (auto it = live_.find(id); it != live_.end()) {
        it.value().schema = std::move(ptr);
    } else {
        live_[id] = Live{std::move(ptr), seastar::make_lw_shared<seastar::gate>()};
    }
    byName_[ns][name] = id;
}

seastar::future<> TableStore::uninstall(std::string ns, std::string name) {
    const auto hold = gate_.hold();
    const auto nsIt = byName_.find(ns);
    if (nsIt == byName_.end()) {
        co_return;
    }
    const auto it = nsIt->second.find(name);
    if (it == nsIt->second.end()) {
        co_return;
    }
    const uint32_t id = it->second;
    index::IndexWriteBatch batch;
    batch.remove(schemaKey(ns, name));
    batch.put(dropKey(id), "d");
    co_await lsm_.writeBatch(std::move(batch));
    co_await lsm_.syncDurable();

    seastar::lw_shared_ptr<seastar::gate> users;
    if (auto live = live_.find(id); live != live_.end()) {
        users = live->second.users;
        live_.erase(live);
    }
    if (auto nIt = byName_.find(ns); nIt != byName_.end()) {
        nIt->second.erase(name);
        if (nIt->second.empty()) {
            byName_.erase(nIt);
        }
    }
    startPurge(id, users ? users : seastar::make_lw_shared<seastar::gate>());
}

seastar::future<uint32_t> TableStore::allocateTableId() {
    const std::string key = metaKey("nextTableId");
    uint32_t next = 1;
    if (auto stored = co_await lsm_.get(key); stored && stored->size() == 5) {
        next = 0;
        for (size_t i = 1; i < 5; ++i) {
            next = (next << 8) | static_cast<unsigned char>((*stored)[i]);
        }
    }
    std::string value(1, 'n');  // never the one-NUL-byte tombstone
    for (int shift = 24; shift >= 0; shift -= 8) {
        value.push_back(static_cast<char>(((next + 1) >> shift) & 0xFF));
    }
    co_await lsm_.put(key, value);
    co_await lsm_.syncDurable();
    co_return next;
}

void TableStore::startPurge(uint32_t tableId, seastar::lw_shared_ptr<seastar::gate> users) {
    ++purgesRunning_;
    (void)seastar::try_with_gate(
        gate_, [this, tableId, users = std::move(users)]() mutable { return purgeTable(tableId, std::move(users)); })
        .handle_exception([tableId](std::exception_ptr ep) {
            docstore_log.warn("Purging dropped table {} did not finish ({}); it resumes at the next start", tableId,
                              ep);
        })
        .finally([this] {
            if (--purgesRunning_ == 0) {
                purgesIdle_.broadcast();
            }
        });
}

seastar::future<> TableStore::purgeTable(uint32_t tableId, seastar::lw_shared_ptr<seastar::gate> users) {
    // Whoever was already using the table finishes first, so nothing is
    // written under this id after the ranges are cleared.
    if (!users->is_closed()) {
        co_await users->close();
    }
    const std::string items = tableItemPrefix(tableId);
    co_await deleteRange(items, prefixEnd(items));
    const std::string indexes = tableIndexPrefix(tableId);
    co_await deleteRange(indexes, prefixEnd(indexes));
    co_await lsm_.remove(dropKey(tableId));
    ++stats_.tablesPurged;
}

seastar::future<> TableStore::deleteRange(std::string start, std::string end) {
    while (true) {
        index::IndexWriteBatch batch;
        std::string last;
        co_await lsm_.scanRange(start, end, [&](std::string_view key, std::string_view) {
            batch.remove(std::string(key));
            if (batch.count() >= 1000) {
                last.assign(key);
                return false;
            }
            return true;
        });
        if (batch.empty()) {
            co_return;
        }
        co_await lsm_.writeBatch(std::move(batch));
        if (last.empty()) {
            co_return;
        }
        // Shutting down: stop here. A purge resumes at the next start.
        if (gate_.is_closed()) {
            throw seastar::gate_closed_exception();
        }
        start = std::move(last);
        start.push_back('\0');
        co_await seastar::coroutine::maybe_yield();
    }
}

seastar::future<> TableStore::waitForPurges() {
    while (purgesRunning_ > 0) {
        co_await purgesIdle_.wait();
    }
}

// ================================================================== items

bool TableStore::expired(const TableSchema& schema, const AttrValue& item) const {
    if (schema.ttlAttribute.empty()) {
        return false;
    }
    const AttrValue* ttl = item.find(schema.ttlAttribute);
    return ttl && ttl->type == AttrType::Number && ttlExpired(ttl->number, nowMs_() / 1000);
}

std::optional<std::string> TableStore::finishGet(const TableSchema& schema, std::optional<std::string> stored) {
    if (!stored) {
        return std::nullopt;
    }
    const auto view = decodeValue(*stored);
    if (!view) {
        throw std::runtime_error("table store: malformed item envelope");
    }
    if (!schema.ttlAttribute.empty()) {
        std::vector<std::string> ttlScratch;
        const auto ttl = raw::lookup(view->payload, ttlPathFor(schema, ttlScratch));
        if (ttl.kind == raw::Kind::Number) {
            const auto seconds = raw::numberValue(ttl);
            if (seconds && ttlExpired(*seconds, nowMs_() / 1000)) {
                ++stats_.expiredSkipped;
                return std::nullopt;
            }
        }
    }
    // The envelope's header is dropped in place: one move of the bytes
    // instead of a second allocation and copy.
    stored->erase(0, static_cast<size_t>(view->payload.data() - stored->data()));
    return stored;
}

seastar::future<std::optional<std::string>> TableStore::getSlow(const TableSchema& schema,
                                                                seastar::future<std::optional<std::string>> fut) {
    const auto hold = gate_.hold();
    auto stored = co_await std::move(fut);
    co_return finishGet(schema, std::move(stored));
}

bool TableStore::tryGetView(const TableSchema& schema, std::string_view physicalKey, std::string_view& payloadOut,
                            bool& found) {
    if (gate_.is_closed()) {
        throw seastar::gate_closed_exception();
    }
    std::string_view rawVal;
    bool rawFound = false;
    if (!lsm_.tryGetView(physicalKey, rawVal, rawFound)) {
        return false;
    }
    ++stats_.gets;
    if (!rawFound) {
        found = false;
        payloadOut = {};
        return true;
    }
    const auto view = decodeValue(rawVal);
    if (!view) {
        throw std::runtime_error("table store: malformed item envelope");
    }
    if (!schema.ttlAttribute.empty()) {
        std::vector<std::string> ttlScratch;
        const auto ttl = raw::lookup(view->payload, ttlPathFor(schema, ttlScratch));
        if (ttl.kind == raw::Kind::Number) {
            const auto seconds = raw::numberValue(ttl);
            if (seconds && ttlExpired(*seconds, nowMs_() / 1000)) {
                ++stats_.expiredSkipped;
                found = false;
                payloadOut = {};
                return true;
            }
        }
    }
    found = true;
    payloadOut = view->payload;
    return true;
}

seastar::future<std::optional<std::string>> TableStore::get(const TableSchema& schema, const ItemKey& key) {
    if (gate_.is_closed()) {
        return seastar::make_exception_future<std::optional<std::string>>(seastar::gate_closed_exception());
    }
    ++stats_.gets;
    auto fut = lsm_.get(key.key);
    if (fut.available() && !fut.failed()) {
        try {
            return seastar::make_ready_future<std::optional<std::string>>(finishGet(schema, fut.get()));
        } catch (...) {
            return seastar::make_exception_future<std::optional<std::string>>(std::current_exception());
        }
    }
    return getSlow(schema, std::move(fut));
}

seastar::future<std::vector<std::optional<std::string>>> TableStore::batchGet(
    const std::vector<std::pair<const TableSchema*, const ItemKey*>>& keys) {
    const auto hold = gate_.hold();
    std::vector<std::optional<std::string>> out;
    out.reserve(keys.size());
    for (const auto& [schema, key] : keys) {
        out.push_back(co_await get(*schema, *key));
        if (seastar::need_preempt()) {
            co_await seastar::coroutine::maybe_yield();
        }
    }
    co_return out;
}

// An update made on the item's stored text (Update::applyToText) instead of
// on its values: no item is built on the way in or written out again. True
// when the request has been decided here — `out` is its outcome and `batch`
// its writes; false, with both untouched, when any step is not sure, and the
// caller then takes the value route, which is the definition. With
// setForceParse(true) it always answers false, so the model tests run every
// update both ways.
bool TableStore::updateOnText(const WriteRequest& request, const TableSchema& schema, const ValueView& view,
                              index::IndexWriteBatch& batch, WriteOutcome& out) {
    if (forceParse_ || !request.update || request.returnValues == ReturnValues::UpdatedOld ||
        request.returnValues == ReturnValues::UpdatedNew) {
        return false;
    }
    const std::string_view old = view.payload;
    const std::string& key = request.key.key;
    // An expired item does not exist; an update then starts from the key alone.
    if (!schema.ttlAttribute.empty()) {
        std::vector<std::string> ttlScratch;
        const auto ttl = raw::lookup(old, ttlPathFor(schema, ttlScratch));
        if (ttl.kind == raw::Kind::Unsupported) {
            return false;
        }
        if (ttl.kind == raw::Kind::Number) {
            const auto seconds = raw::numberValue(ttl);
            if (!seconds || ttlExpired(*seconds, nowMs_() / 1000)) {
                return false;
            }
        }
    }
    std::optional<bool> holds;
    if (request.condition) {
        holds = request.condition->matchesText(old);
        if (!holds) {
            return false;
        }
        if (!*holds) {
            if (request.returnOldOnConditionFailure && !storedItemToWire(out.oldItem, old)) {
                out.oldItem.clear();
                return false;
            }
            ++stats_.conditionFailures;
            out.status = WriteStatus::ConditionFailed;
            return true;
        }
    }

    std::string payload;
    payload.reserve(old.size() + 64);
    if (!request.update->applyToText(old, payload) || payload.size() > maxItemBytes_) {
        return false;
    }

    // The new item's index key attributes must be ones validateIndexKeys
    // accepts (absent, or of the declared type and not an empty string); the
    // entries are then read from the two texts.
    struct EntryChange {
        std::string before;
        std::string after;
        bool hadBefore = false;
        bool hasAfter = false;
    };
    static constexpr size_t kInlineIndexes = 4;
    const size_t nIndexes = schema.indexes.size();
    std::array<EntryChange, kInlineIndexes> inlineChanges;
    std::vector<EntryChange> overflowChanges;
    EntryChange* changes = inlineChanges.data();
    if (nIndexes > kInlineIndexes) {
        overflowChanges.resize(nIndexes);
        changes = overflowChanges.data();
    }
    size_t changeCount = 0;
    const auto& updateActions = request.update->actions();
    for (const auto& index : schema.indexes) {
        std::vector<std::string> hashScratch, rangeScratch;
        const auto& hashPath =
            !index.quotedHashPath.empty() ? index.quotedHashPath : (hashScratch = quotedPath(index.hash.name));
        const auto& rangePath = index.hasRange
                                    ? (!index.quotedRangePath.empty() ? index.quotedRangePath
                                                                      : (rangeScratch = quotedPath(index.range.name)))
                                    : rangeScratch;
        bool indexTouched = false;
        for (const auto& action : updateActions) {
            const std::string& root = action.path.front().name;
            if (root == index.hash.name || (index.hasRange && root == index.range.name)) {
                indexTouched = true;
                break;
            }
        }
        const auto acceptable = [&](const KeyAttr& attr, const std::vector<std::string>& path, std::string_view doc) {
            const raw::Value value = raw::lookup(doc, path);
            switch (value.kind) {
                case raw::Kind::Missing:
                    return true;
                case raw::Kind::String:
                    return attr.type == KeyType::String && !value.text.empty();
                case raw::Kind::Number:
                    return attr.type == KeyType::Number;
                default:
                    return false;
            }
        };
        if (!indexTouched) {
            // None of the update's actions touched this index's key attributes,
            // so before and after entries are guaranteed identical; only verify
            // the existing attribute types remain valid for validateIndexKeys.
            if (!acceptable(index.hash, hashPath, old) ||
                (index.hasRange && !acceptable(index.range, rangePath, old))) {
                return false;
            }
            continue;
        }
        if (!acceptable(index.hash, hashPath, payload) ||
            (index.hasRange && !acceptable(index.range, rangePath, payload))) {
            return false;
        }
        EntryChange& change = changes[changeCount];
        const TextEntry before = indexEntryFromText(schema, index, old, key, change.before);
        const TextEntry after = indexEntryFromText(schema, index, payload, key, change.after);
        if (before == TextEntry::Undecided || after == TextEntry::Undecided) {
            return false;
        }
        change.hadBefore = before == TextEntry::Some;
        change.hasAfter = after == TextEntry::Some;
        ++changeCount;
    }

    std::string attributes;
    if (request.returnValues == ReturnValues::AllOld || request.returnValues == ReturnValues::AllNew) {
        const std::string_view source = request.returnValues == ReturnValues::AllOld ? old : std::string_view(payload);
        if (!storedItemToWire(attributes, source)) {
            return false;
        }
    }

    // Decided. Unchanged means nothing written.
    ++stats_.textUpdates;
    if (payload != old) {
        batch.put(key, encodeValue(ValueFormat::JsonDoc, view.rev + 1, payload));
    }
    for (size_t i = 0; i < changeCount; ++i) {
        auto& change = changes[i];
        if (change.hadBefore == change.hasAfter && (!change.hadBefore || change.before == change.after)) {
            continue;
        }
        if (change.hadBefore) {
            batch.remove(std::move(change.before));
        }
        if (change.hasAfter) {
            batch.put(std::move(change.after), indexEntryValue(key));
        }
    }
    out.attributes = std::move(attributes);
    return true;
}

WriteOutcome TableStore::prepareFromRaw(const WriteRequest& request, const TableSchema& schema, bool rawFound,
                                        std::string_view rawVal, index::IndexWriteBatch& batch) {
    WriteOutcome out;
    const std::string& key = request.key.key;

    std::optional<ValueView> view;
    AttrValue oldItem = AttrValue::ofMap();
    bool present = false;  // physically there
    bool exists = false;   // there, and not past its TTL
    // The existing item is parsed only when its attributes are needed: for a
    // condition, as the base of an update, or to be returned. A plain put or
    // delete needs just its TTL and its index entries, which the text walker
    // provides (falling back to the parser when it cannot say).
    bool oldParsed = false;
    auto parseOld = [&] {
        if (!oldParsed) {
            if (!parseStoredItem(view->payload, oldItem)) {
                throw std::runtime_error("table store: stored item is not readable");
            }
            oldParsed = true;
        }
    };
    // A condition is read from the item's text when the text route can
    // decide it (Condition::matchesText), which spares building the item.
    bool conditionDecided = false;
    bool conditionHolds = true;
    if (rawFound) {
        view = decodeValue(rawVal);
        if (!view) {
            throw std::runtime_error("table store: stored item is not readable");
        }
        present = true;
        // An update of a few attributes is made on the text itself.
        if (request.kind == WriteRequest::Kind::Update && updateOnText(request, schema, *view, batch, out)) {
            return out;
        }
        const bool needAttributes =
            forceParse_ || request.kind == WriteRequest::Kind::Update ||
            (request.returnValues != ReturnValues::None && request.returnValues != ReturnValues::AllOld);
        if (needAttributes) {
            parseOld();
            exists = !expired(schema, oldItem);
        } else {
            exists = true;
            if (!schema.ttlAttribute.empty()) {
                std::vector<std::string> ttlScratch;
                const auto ttl = raw::lookup(view->payload, ttlPathFor(schema, ttlScratch));
                if (ttl.kind == raw::Kind::Number) {
                    const auto seconds = raw::numberValue(ttl);
                    exists = !(seconds && ttlExpired(*seconds, nowMs_() / 1000));
                } else if (ttl.kind == raw::Kind::Unsupported) {
                    parseOld();
                    exists = !expired(schema, oldItem);
                }
            }
            if (exists && request.condition && !oldParsed) {
                if (const auto verdict = request.condition->matchesText(view->payload)) {
                    conditionDecided = true;
                    conditionHolds = *verdict;
                } else {
                    parseOld();
                }
            }
        }
    }
    static const AttrValue kNoItem = AttrValue::ofMap();
    // The existing item as values. Only read where it has been parsed (or
    // does not exist): a condition decided from text never looks at it.
    const AttrValue& current = exists ? oldItem : kNoItem;
    // The existing item in the wire form, for ALL_OLD and a failed condition.
    const auto appendOldItem = [&](std::string& to) {
        if (oldParsed) {
            appendWireMap(to, oldItem);
        } else if (!storedItemToWire(to, view->payload)) {
            throw std::runtime_error("table store: stored item is not readable");
        }
    };

    if (request.condition) {
        const bool holds = conditionDecided ? conditionHolds : request.condition->matches(current);
        if (!holds) {
            ++stats_.conditionFailures;
            out.status = WriteStatus::ConditionFailed;
            if (request.returnOldOnConditionFailure && exists) {
                appendOldItem(out.oldItem);
            }
            return out;
        }
    }
    if (request.kind == WriteRequest::Kind::ConditionCheck) {
        return out;
    }

    AttrValue updated;
    const AttrValue* newItem = nullptr;
    std::string payload;
    std::string_view newPayload;
    bool havePayload = false;
    // The index entries of the item being replaced, where they have to be
    // taken before an update consumes it.
    std::vector<std::optional<std::string>> entriesBefore;
    if (request.kind == WriteRequest::Kind::Put) {
        newItem = request.item;
        if (request.storedItem) {
            ++stats_.directPuts;
            newPayload = *request.storedItem;
            havePayload = true;
            // The reduced item covers the coordinator's declaration. Ours may
            // name more (an index added since): then read the whole item.
            if (forceParse_ || !namesEveryIndexAttribute(*request.schema, schema)) {
                if (!parseStoredItem(newPayload, updated)) {
                    throw std::runtime_error("table store: a directly written item is not readable");
                }
                newItem = &updated;
            }
        }
        // Checked by the coordinator against its copy of the declaration;
        // this shard's may already carry an index that one does not.
        if (auto err = validateIndexKeys(schema, *newItem)) {
            out.status = WriteStatus::Invalid;
            out.error = std::move(*err);
            return out;
        }
    } else if (request.kind == WriteRequest::Kind::Update) {
        if (present) {
            entriesBefore.reserve(schema.indexes.size());
            for (const auto& index : schema.indexes) {
                entriesBefore.push_back(indexEntryKey(schema, index, oldItem, key));
            }
        }
        // The old item is the base of the new one. It is copied only when it
        // has to be returned afterwards.
        const bool keepOld =
            request.returnValues == ReturnValues::AllOld || request.returnValues == ReturnValues::UpdatedOld;
        if (!exists) {
            if (request.keyAttributes) {
                updated = *request.keyAttributes;
            } else if (request.rawKeyAttrs) {
                updated = AttrValue::ofMap();
                updated.map.reserve(request.rawKeyCount);
                for (size_t i = 0; i < request.rawKeyCount; ++i) {
                    const auto& rk = request.rawKeyAttrs[i];
                    AttrValue v = rk.type == AttrType::Number ? AttrValue::ofNumber(rk.number)
                                                              : AttrValue::ofString(std::string(rk.text));
                    updated.map.emplace_back(std::string(rk.name), std::move(v));
                }
            }
        } else if (keepOld) {
            updated = oldItem;
        } else {
            updated = std::move(oldItem);
        }
        if (auto err = request.update->apply(updated)) {
            out.status = WriteStatus::Invalid;
            out.error = std::move(*err);
            return out;
        }
        if (validateIndexKeys(schema, updated)) {
            out.status = WriteStatus::Invalid;
            out.error = "The update expression attempted to update the secondary index key to unsupported type";
            return out;
        }
        newItem = &updated;
    }

    if (newItem) {
        if (!havePayload) {
            payload.reserve(view ? view->payload.size() + 64 : 256);
            appendStoredItem(payload, *newItem);
            newPayload = payload;
        }
        if (newPayload.size() > maxItemBytes_) {
            out.status = WriteStatus::Invalid;
            out.error = request.kind == WriteRequest::Kind::Update
                            ? "Item size to update has exceeded the maximum allowed size"
                            : "Item size has exceeded the maximum allowed size";
            return out;
        }
        // Unchanged means nothing written (an expired item is rewritten: its
        // index entries and its revision must become those of a live item).
        if (!exists || newPayload != view->payload) {
            batch.put(key, encodeValue(ValueFormat::JsonDoc, present ? view->rev + 1 : 1, newPayload));
        }
    } else if (present) {
        batch.remove(key);
    }

    if (!schema.indexes.empty()) {
        // prepareFromRaw is strictly synchronous (never yields), so reusing
        // thread-local scratch strings avoids 2-4 heap allocs per PutItem
        // overwrite when index entries are unchanged.
        static thread_local std::string idxBeforeScratch;
        static thread_local std::string idxAfterScratch;
        size_t indexPosition = 0;
        for (const auto& index : schema.indexes) {
            bool hasBefore = false;
            std::string_view beforeView;
            std::optional<std::string> movedBefore;
            if (!entriesBefore.empty()) {
                movedBefore = std::move(entriesBefore[indexPosition]);
                if (movedBefore) {
                    hasBefore = true;
                    beforeView = *movedBefore;
                }
            } else if (present) {
                TextEntry verdict = TextEntry::Undecided;
                if (!oldParsed) {
                    verdict = indexEntryFromText(schema, index, view->payload, key, idxBeforeScratch);
                    if (verdict == TextEntry::Some) {
                        hasBefore = true;
                        beforeView = idxBeforeScratch;
                    }
                }
                if (verdict == TextEntry::Undecided) {
                    parseOld();
                    hasBefore = indexEntryKeyInto(schema, index, oldItem, key, idxBeforeScratch);
                    if (hasBefore) {
                        beforeView = idxBeforeScratch;
                    }
                }
            }
            ++indexPosition;
            const bool hasAfter = newItem && indexEntryKeyInto(schema, index, *newItem, key, idxAfterScratch);
            if (hasBefore == hasAfter && (!hasBefore || beforeView == idxAfterScratch)) {
                continue;
            }
            if (hasBefore) {
                if (movedBefore) {
                    batch.remove(std::move(*movedBefore));
                } else {
                    batch.remove(std::string(beforeView));
                }
            }
            if (hasAfter) {
                batch.put(std::string(idxAfterScratch), indexEntryValue(key));
            }
        }
    }

    switch (request.returnValues) {
        case ReturnValues::None:
            break;
        case ReturnValues::AllOld:
            if (exists) {
                appendOldItem(out.attributes);
            }
            break;
        case ReturnValues::AllNew:
            if (newItem) {
                appendWireMap(out.attributes, *newItem);
            }
            break;
        case ReturnValues::UpdatedOld:
        case ReturnValues::UpdatedNew: {
            // Each attribute the update names, whole, where the path it
            // names exists in the item being returned. (DynamoDB Local returns
            // the whole top-level attribute for a nested path, and so do we.)
            const bool wantOld = request.returnValues == ReturnValues::UpdatedOld;
            if (request.update && (wantOld ? exists : newItem != nullptr)) {
                const AttrValue& source = wantOld ? oldItem : *newItem;
                const std::vector<Path> paths = request.update->paths();
                AttrValue selected = AttrValue::ofMap();
                for (const auto& [name, value] : source.map) {
                    for (const auto& path : paths) {
                        if (path.front().name == name && resolvePath(source, path)) {
                            selected.map.emplace_back(name, value);
                            break;
                        }
                    }
                }
                if (!selected.map.empty()) {
                    appendWireMap(out.attributes, selected);
                }
            }
            break;
        }
    }
    return out;
}

seastar::future<WriteOutcome> TableStore::prepareSlow(const WriteRequest& request, const TableSchema& schema,
                                                      index::IndexWriteBatch& batch) {
    auto storedOwned = co_await lsm_.get(request.key.key);
    co_return prepareFromRaw(request, schema, storedOwned.has_value(),
                             storedOwned ? std::string_view(*storedOwned) : std::string_view(), batch);
}

seastar::future<WriteOutcome> TableStore::prepare(const WriteRequest& request, const TableSchema& schema,
                                                  index::IndexWriteBatch& batch) {
    std::string_view rawVal;
    bool rawFound = false;
    if (lsm_.tryGetView(request.key.key, rawVal, rawFound)) {
        try {
            return seastar::make_ready_future<WriteOutcome>(prepareFromRaw(request, schema, rawFound, rawVal, batch));
        } catch (...) {
            return seastar::make_exception_future<WriteOutcome>(std::current_exception());
        }
    }
    return prepareSlow(request, schema, batch);
}

seastar::future<WriteOutcome> TableStore::finishWriteSlow(seastar::lw_shared_ptr<seastar::gate> users,
                                                          PartitionLocks::Holder lock, WriteOutcome out,
                                                          seastar::future<> wbFut) {
    const auto hold = gate_.hold();
    const auto user = users->hold();
    {
        auto heldLock = std::move(lock);
        co_await std::move(wbFut);
    }
    // The lock is released before the fsync so a partition's writes share rounds.
    co_await sync();
    co_return out;
}

seastar::future<WriteOutcome> TableStore::writeSlow(const WriteRequest& request, SchemaPtr schema,
                                                    seastar::lw_shared_ptr<seastar::gate> users,
                                                    seastar::future<PartitionLocks::Holder> lockFut) {
    const auto hold = gate_.hold();
    const auto user = users->hold();
    index::IndexWriteBatch batch;
    batch.reserve(1 + schema->indexes.size() * 2);
    WriteOutcome out;
    bool wrote = false;
    {
        auto lock = co_await std::move(lockFut);
        std::string_view rawVal;
        bool rawFound = false;
        if (lsm_.tryGetView(request.key.key, rawVal, rawFound)) {
            out = prepareFromRaw(request, *schema, rawFound, rawVal, batch);
        } else {
            out = co_await prepareSlow(request, *schema, batch);
        }
        wrote = out.status == WriteStatus::Ok && !batch.empty();
        if (wrote) {
            co_await lsm_.writeBatch(std::move(batch));
        }
    }
    // The lock is released before the fsync so a partition's writes share rounds.
    if (wrote) {
        co_await sync();
    }
    co_return out;
}

std::optional<seastar::future<WriteOutcome>> TableStore::tryWriteFast(const WriteRequest& request) {
    if (gate_.is_closed()) {
        return seastar::make_exception_future<WriteOutcome>(seastar::gate_closed_exception());
    }
    const auto live = live_.find(request.schema->id);
    if (live == live_.end()) {
        WriteOutcome out;
        out.status = WriteStatus::NoSuchTable;
        return seastar::make_ready_future<WriteOutcome>(std::move(out));
    }
    if (live->second.users->is_closed()) {
        return seastar::make_exception_future<WriteOutcome>(seastar::gate_closed_exception());
    }
    if (locks_.isLocked(request.key.partition)) {
        return std::nullopt;
    }
    std::string_view rawVal;
    bool rawFound = false;
    if (!lsm_.tryGetView(request.key.key, rawVal, rawFound)) {
        return std::nullopt;
    }
    const TableSchema& schema = *live->second.schema;
    ++stats_.writes;
    try {
        index::IndexWriteBatch batch;
        batch.reserve(1 + schema.indexes.size() * 2);
        WriteOutcome out = prepareFromRaw(request, schema, rawFound, rawVal, batch);
        const bool wrote = out.status == WriteStatus::Ok && !batch.empty();
        if (!wrote) {
            return seastar::make_ready_future<WriteOutcome>(std::move(out));
        }
        auto wbFut = lsm_.writeBatch(std::move(batch));
        if (wbFut.available() && !wbFut.failed() && !syncAlways_) {
            return seastar::make_ready_future<WriteOutcome>(std::move(out));
        }
        // Only hold the partition lock while wbFut is pending; sync() runs after
        // releasing the lock so concurrent writes to the same partition share rounds.
        PartitionLocks::Holder lock;
        if (!wbFut.available()) {
            if (auto acquired = locks_.tryAcquire(request.key.partition)) {
                lock = std::move(*acquired);
            }
        }
        return finishWriteSlow(live->second.users, std::move(lock), std::move(out), std::move(wbFut));
    } catch (...) {
        return seastar::make_exception_future<WriteOutcome>(std::current_exception());
    }
}

seastar::future<WriteOutcome> TableStore::write(const WriteRequest& request) {
    if (auto fast = tryWriteFast(request)) {
        return std::move(*fast);
    }
    const auto live = live_.find(request.schema->id);
    if (live == live_.end()) {
        WriteOutcome out;
        out.status = WriteStatus::NoSuchTable;
        return seastar::make_ready_future<WriteOutcome>(std::move(out));
    }
    ++stats_.writes;
    auto lockFut = locks_.acquire(request.key.partition);
    return writeSlow(request, live->second.schema, live->second.users, std::move(lockFut));
}

seastar::future<std::vector<WriteOutcome>> TableStore::finishBatchWriteSlow(
    std::vector<seastar::lw_shared_ptr<seastar::gate>> users, std::vector<PartitionLocks::Holder> locks,
    std::vector<WriteOutcome> outcomes, seastar::future<> wbFut) {
    const auto hold = gate_.hold();
    std::vector<seastar::gate::holder> holders;
    holders.reserve(users.size());
    for (auto& u : users) {
        holders.push_back(u->hold());
    }
    {
        auto heldLocks = std::move(locks);
        co_await std::move(wbFut);
    }
    co_await sync();
    co_return outcomes;
}

std::optional<seastar::future<std::vector<WriteOutcome>>> TableStore::tryBatchWriteFast(
    const std::vector<const WriteRequest*>& requests) {
    if (gate_.is_closed()) {
        return seastar::make_exception_future<std::vector<WriteOutcome>>(seastar::gate_closed_exception());
    }
    if (requests.empty()) {
        return seastar::make_ready_future<std::vector<WriteOutcome>>();
    }
    if (requests.size() > 25) {
        return std::nullopt;
    }
    if (!locks_.empty()) {
        for (const WriteRequest* req : requests) {
            if (locks_.isLocked(req->key.partition)) {
                return std::nullopt;
            }
        }
    }
    // Verify all tables and cache hits before mutating stats or returning.
    struct ResolvedItem {
        const Live* live = nullptr;
        std::string_view rawVal;
        bool rawFound = false;
    };
    std::array<ResolvedItem, 25> resolved;
    size_t liveWrites = 0;
    for (size_t i = 0; i < requests.size(); ++i) {
        const WriteRequest& req = *requests[i];
        const auto it = live_.find(req.schema->id);
        if (it == live_.end()) {
            resolved[i].live = nullptr;
            continue;
        }
        if (it->second.users->is_closed()) {
            return seastar::make_exception_future<std::vector<WriteOutcome>>(seastar::gate_closed_exception());
        }
        if (!lsm_.tryGetView(req.key.key, resolved[i].rawVal, resolved[i].rawFound)) {
            return std::nullopt;
        }
        resolved[i].live = &it->second;
        ++liveWrites;
    }
    stats_.writes += liveWrites;
    try {
        std::vector<WriteOutcome> outcomes(requests.size());
        index::IndexWriteBatch batch;
        batch.reserve(requests.size() * 2);
        for (size_t i = 0; i < requests.size(); ++i) {
            if (!resolved[i].live) {
                outcomes[i].status = WriteStatus::NoSuchTable;
                continue;
            }
            const size_t mark = batch.count();
            outcomes[i] = prepareFromRaw(*requests[i], *resolved[i].live->schema, resolved[i].rawFound,
                                         resolved[i].rawVal, batch);
            if (outcomes[i].status != WriteStatus::Ok) {
                batch.truncate(mark);
            }
        }
        if (batch.empty()) {
            return seastar::make_ready_future<std::vector<WriteOutcome>>(std::move(outcomes));
        }
        auto wbFut = lsm_.writeBatch(std::move(batch));
        if (wbFut.available() && !wbFut.failed() && !syncAlways_) {
            return seastar::make_ready_future<std::vector<WriteOutcome>>(std::move(outcomes));
        }
        std::vector<PartitionLocks::Holder> heldLocks;
        if (!wbFut.available()) {
            std::array<std::string_view, 25> parts;
            for (size_t i = 0; i < requests.size(); ++i) {
                parts[i] = requests[i]->key.partition;
            }
            auto endIt = parts.begin() + static_cast<ptrdiff_t>(requests.size());
            std::sort(parts.begin(), endIt);
            endIt = std::unique(parts.begin(), endIt);
            heldLocks.reserve(static_cast<size_t>(endIt - parts.begin()));
            for (auto it = parts.begin(); it != endIt; ++it) {
                if (auto acquired = locks_.tryAcquire(*it)) {
                    heldLocks.push_back(std::move(*acquired));
                }
            }
        }
        std::vector<seastar::lw_shared_ptr<seastar::gate>> users;
        users.reserve(liveWrites);
        for (size_t i = 0; i < requests.size(); ++i) {
            if (resolved[i].live) {
                users.push_back(resolved[i].live->users);
            }
        }
        return finishBatchWriteSlow(std::move(users), std::move(heldLocks), std::move(outcomes), std::move(wbFut));
    } catch (...) {
        return seastar::make_exception_future<std::vector<WriteOutcome>>(std::current_exception());
    }
}

seastar::future<std::vector<WriteOutcome>> TableStore::batchWrite(const std::vector<const WriteRequest*>& requests) {
    if (auto fast = tryBatchWriteFast(requests)) {
        return std::move(*fast);
    }
    return batchWriteSlow(requests);
}

seastar::future<std::vector<WriteOutcome>> TableStore::batchWriteSlow(
    const std::vector<const WriteRequest*>& requests) {
    const auto hold = gate_.hold();
    std::vector<WriteOutcome> outcomes(requests.size());
    if (requests.empty()) {
        co_return outcomes;
    }

    // Collect distinct partitions in sorted key order to prevent deadlock with
    // concurrent transactions.
    std::vector<std::string_view> partitions;
    partitions.reserve(requests.size());
    for (const WriteRequest* req : requests) {
        partitions.push_back(req->key.partition);
    }
    std::sort(partitions.begin(), partitions.end());
    partitions.erase(std::unique(partitions.begin(), partitions.end()), partitions.end());

    bool wrote = false;
    {
        std::vector<PartitionLocks::Holder> heldLocks;
        heldLocks.reserve(partitions.size());
        for (std::string_view p : partitions) {
            heldLocks.push_back(co_await locks_.acquire(p));
        }

        // Hold table gates across prepare/write.
        std::vector<seastar::gate::holder> tableHolders;
        tableHolders.reserve(requests.size());
        index::IndexWriteBatch batch;
        batch.reserve(requests.size() * 2);

        index::IndexWriteBatch one;
        one.reserve(4);
        for (size_t i = 0; i < requests.size(); ++i) {
            const WriteRequest& req = *requests[i];
            const auto live = live_.find(req.schema->id);
            if (live == live_.end()) {
                outcomes[i].status = WriteStatus::NoSuchTable;
                continue;
            }
            tableHolders.push_back(live->second.users->hold());
            const SchemaPtr schema = live->second.schema;
            ++stats_.writes;

            one.clear();
            std::string_view rawVal;
            bool rawFound = false;
            if (lsm_.tryGetView(req.key.key, rawVal, rawFound)) {
                outcomes[i] = prepareFromRaw(req, *schema, rawFound, rawVal, one);
            } else {
                outcomes[i] = co_await prepareSlow(req, *schema, one);
            }
            if (outcomes[i].status == WriteStatus::Ok && !one.empty()) {
                batch.appendMove(std::move(one));
            }
        }
        wrote = !batch.empty();
        if (wrote) {
            co_await lsm_.writeBatch(std::move(batch));
        }
    }
    if (wrote) {
        co_await sync();
    }
    co_return outcomes;
}

seastar::future<std::pair<bool, std::vector<WriteOutcome>>> TableStore::finishTransactSingleShardSlow(
    std::vector<seastar::lw_shared_ptr<seastar::gate>> users, std::vector<PartitionLocks::Holder> locks,
    std::vector<WriteOutcome> outcomes, seastar::future<> wbFut) {
    const auto hold = gate_.hold();
    std::vector<seastar::gate::holder> holders;
    holders.reserve(users.size());
    for (auto& u : users) {
        holders.push_back(u->hold());
    }
    {
        auto heldLocks = std::move(locks);
        co_await std::move(wbFut);
        // Keep partition locks until durable in "always" mode.
        co_await sync();
    }
    co_return std::make_pair(true, std::move(outcomes));
}

std::optional<seastar::future<std::pair<bool, std::vector<WriteOutcome>>>> TableStore::tryTransactSingleShardFast(
    const std::vector<std::string_view>& partitions, const std::vector<const WriteRequest*>& actions) {
    if (gate_.is_closed()) {
        return seastar::make_exception_future<std::pair<bool, std::vector<WriteOutcome>>>(
            seastar::gate_closed_exception());
    }
    if (actions.size() > 16) {
        return std::nullopt;
    }
    if (!locks_.empty()) {
        for (std::string_view p : partitions) {
            if (locks_.isLocked(p)) {
                return std::nullopt;
            }
        }
    }
    struct ResolvedAction {
        const Live* live = nullptr;
        std::string_view rawVal;
        bool rawFound = false;
    };
    std::array<ResolvedAction, 16> resolved;
    for (size_t i = 0; i < actions.size(); ++i) {
        const WriteRequest* action = actions[i];
        const auto it = live_.find(action->schema->id);
        if (it == live_.end()) {
            resolved[i].live = nullptr;
            continue;
        }
        if (it->second.users->is_closed()) {
            return seastar::make_exception_future<std::pair<bool, std::vector<WriteOutcome>>>(
                seastar::gate_closed_exception());
        }
        if (!lsm_.tryGetView(action->key.key, resolved[i].rawVal, resolved[i].rawFound)) {
            return std::nullopt;
        }
        resolved[i].live = &it->second;
    }
    ++stats_.transactions;
    try {
        std::vector<WriteOutcome> outcomes;
        outcomes.reserve(actions.size());
        index::IndexWriteBatch batch;
        batch.reserve(actions.size() * 2);
        bool allOk = true;
        for (size_t i = 0; i < actions.size(); ++i) {
            if (!resolved[i].live) {
                WriteOutcome out;
                out.status = WriteStatus::NoSuchTable;
                outcomes.push_back(std::move(out));
                allOk = false;
                continue;
            }
            const size_t mark = batch.count();
            WriteOutcome out =
                prepareFromRaw(*actions[i], *resolved[i].live->schema, resolved[i].rawFound, resolved[i].rawVal, batch);
            if (out.status != WriteStatus::Ok) {
                allOk = false;
                batch.truncate(mark);
            } else if (!allOk) {
                batch.truncate(mark);
            }
            outcomes.push_back(std::move(out));
        }
        if (!allOk) {
            return seastar::make_ready_future<std::pair<bool, std::vector<WriteOutcome>>>(
                std::make_pair(false, std::move(outcomes)));
        }
        if (batch.empty()) {
            return seastar::make_ready_future<std::pair<bool, std::vector<WriteOutcome>>>(
                std::make_pair(true, std::move(outcomes)));
        }
        auto wbFut = lsm_.writeBatch(std::move(batch));
        if (wbFut.available() && !wbFut.failed() && !syncAlways_) {
            return seastar::make_ready_future<std::pair<bool, std::vector<WriteOutcome>>>(
                std::make_pair(true, std::move(outcomes)));
        }
        std::vector<PartitionLocks::Holder> heldLocks;
        heldLocks.reserve(partitions.size());
        for (std::string_view p : partitions) {
            if (auto acquired = locks_.tryAcquire(p)) {
                heldLocks.push_back(std::move(*acquired));
            }
        }
        std::vector<seastar::lw_shared_ptr<seastar::gate>> users;
        users.reserve(actions.size());
        for (size_t i = 0; i < actions.size(); ++i) {
            if (resolved[i].live) {
                users.push_back(resolved[i].live->users);
            }
        }
        return finishTransactSingleShardSlow(std::move(users), std::move(heldLocks), std::move(outcomes),
                                             std::move(wbFut));
    } catch (...) {
        return seastar::make_exception_future<std::pair<bool, std::vector<WriteOutcome>>>(std::current_exception());
    }
}

seastar::future<std::pair<bool, std::vector<WriteOutcome>>> TableStore::transactSingleShard(
    const std::vector<std::string>& partitions, const std::vector<const WriteRequest*>& actions) {
    if (actions.size() <= 16) {
        std::vector<std::string_view> partViews;
        partViews.reserve(partitions.size());
        for (const auto& p : partitions) {
            partViews.push_back(p);
        }
        if (auto fast = tryTransactSingleShardFast(partViews, actions)) {
            return std::move(*fast);
        }
    }
    return transactSingleShardSlow(partitions, actions);
}

seastar::future<std::pair<bool, std::vector<WriteOutcome>>> TableStore::transactSingleShardSlow(
    const std::vector<std::string>& partitions, const std::vector<const WriteRequest*>& actions) {
    const auto hold = gate_.hold();
    std::vector<WriteOutcome> outcomes;
    outcomes.reserve(actions.size());
    ++stats_.transactions;

    bool committed = false;
    bool wrote = false;
    {
        std::vector<PartitionLocks::Holder> heldLocks;
        heldLocks.reserve(partitions.size());
        for (const auto& p : partitions) {
            heldLocks.push_back(co_await locks_.acquire(p));
        }

        std::vector<seastar::gate::holder> tableHolders;
        tableHolders.reserve(actions.size());
        index::IndexWriteBatch batch;
        batch.reserve(actions.size() * 2);
        bool allOk = true;

        index::IndexWriteBatch one;
        one.reserve(4);
        for (const WriteRequest* action : actions) {
            const auto live = live_.find(action->schema->id);
            if (live == live_.end()) {
                WriteOutcome out;
                out.status = WriteStatus::NoSuchTable;
                outcomes.push_back(std::move(out));
                allOk = false;
                continue;
            }
            tableHolders.push_back(live->second.users->hold());
            const SchemaPtr schema = live->second.schema;

            one.clear();
            std::string_view rawVal;
            bool rawFound = false;
            WriteOutcome out = lsm_.tryGetView(action->key.key, rawVal, rawFound)
                                   ? prepareFromRaw(*action, *schema, rawFound, rawVal, one)
                                   : co_await prepareSlow(*action, *schema, one);
            if (out.status != WriteStatus::Ok) {
                allOk = false;
            } else if (allOk && !one.empty()) {
                batch.appendMove(std::move(one));
            }
            outcomes.push_back(std::move(out));
        }
        if (allOk) {
            committed = true;
            wrote = !batch.empty();
            if (wrote) {
                co_await lsm_.writeBatch(std::move(batch));
                // In "always" mode, keep partition locks until durable so a
                // subsequent multi-shard transaction (whose txnSyncBase() is a
                // no-op in "always" mode) cannot observe uncommitted state.
                co_await sync();
            }
        }
    }
    co_return std::make_pair(committed, std::move(outcomes));
}

inline void appendPageItem(ReadPage& page, ReadEntry& entry, const ReadRequest& request, std::string_view payload) {
    entry.itemOffset = static_cast<uint32_t>(page.itemArena.size());
    if (request.projectTopLevel && request.projectTopLevelCount > 0) {
        if (projectTopLevelTextToWire(page.itemArena, payload, request.projectTopLevel, request.projectTopLevelCount)) {
            entry.itemLen = static_cast<uint32_t>(page.itemArena.size() - entry.itemOffset);
            entry.alreadyWire = true;
            return;
        }
    } else if (request.encodeToWire) {
        if (storedItemToWire(page.itemArena, payload)) {
            entry.itemLen = static_cast<uint32_t>(page.itemArena.size() - entry.itemOffset);
            entry.alreadyWire = true;
            return;
        }
    }
    entry.alreadyWire = false;
    entry.itemLen = static_cast<uint32_t>(payload.size());
    page.itemArena.append(payload);
}

bool TableStore::tryReadSync(const ReadRequest& request, bool compactUnmatched, ReadPage& page) {
    // Only use the synchronous scan for bounded table reads (Limit <= 256) or
    // index queries (which typically touch small partitions and bail cleanly on
    // preemption or cache miss).
    if (!request.index && (request.limit == 0 || request.limit > 256)) {
        return false;
    }
    if (request.index && request.limit > 256) {
        return false;
    }
    if (gate_.is_closed()) {
        throw seastar::gate_closed_exception();
    }
    const TableSchema& schema = *request.schema;
    const auto live = live_.find(schema.id);
    if (live == live_.end()) {
        page.noSuchTable = true;
        return true;
    }
    if (live->second.users->is_closed()) {
        throw seastar::gate_closed_exception();
    }

    const bool hasTtl = !schema.ttlAttribute.empty();
    std::vector<std::string> ttlScratch;
    const std::vector<std::string>& ttlPath = hasTtl ? ttlPathFor(schema, ttlScratch) : ttlScratch;
    const int64_t nowSeconds = hasTtl ? nowMs_() / 1000 : 0;

    const size_t reserveCount =
        request.limit > 0 ? static_cast<size_t>(std::min<uint64_t>(request.limit, 1024)) : size_t{32};
    page.entries.reserve(reserveCount);
    if (!compactUnmatched) {
        page.orderArena.reserve(reserveCount * 32);
    }
    if (request.wantItems) {
        const size_t perItem = (request.projectTopLevel && request.projectTopLevelCount > 0) ? 96 : 320;
        page.itemArena.reserve(std::min<size_t>(reserveCount * perItem, 65536));
    }

    uint64_t evaluated = 0;
    uint64_t bytes = 0;
    uint64_t textFilters = 0;
    uint64_t expiredSkipped = 0;
    uint64_t staleIndexEntries = 0;

    if (request.index) {
        std::string itemKey;
        std::string entryFromText;
        itemKey.reserve(64);
        entryFromText.reserve(64);
        bool cacheMiss = false;
        auto onIndexRow = [&](std::string_view rowKey, std::string_view) -> bool {
            if (!itemKeyOfIndexEntry(schema, *request.index, rowKey, itemKey)) {
                return true;
            }
            std::string_view rawVal;
            bool found = false;
            if (!lsm_.tryGetView(itemKey, rawVal, found)) {
                cacheMiss = true;
                return false;
            }
            if (!found) {
                ++staleIndexEntries;
                return true;
            }
            const auto view = decodeValue(rawVal);
            if (!view) {
                throw std::runtime_error("table store: malformed item envelope");
            }
            AttrValue item;
            bool parsed = false;
            auto parse = [&] {
                if (!parsed) {
                    if (!parseStoredItem(view->payload, item)) {
                        throw std::runtime_error("table store: stored item is not readable");
                    }
                    parsed = true;
                }
            };
            std::optional<bool> filterVerdict;
            if (forceParse_) {
                parse();
            } else if (request.filter) {
                filterVerdict = request.filter->matchesText(view->payload);
                if (filterVerdict) {
                    ++textFilters;
                } else {
                    parse();
                }
            }
            TextEntry verdict = TextEntry::Undecided;
            if (!parsed) {
                verdict = indexEntryFromText(schema, *request.index, view->payload, itemKey, entryFromText);
            }
            bool holds = false;
            if (verdict == TextEntry::Undecided) {
                parse();
                const auto current = indexEntryKey(schema, *request.index, item, itemKey);
                holds = current && *current == rowKey;
            } else {
                holds = verdict == TextEntry::Some && entryFromText == rowKey;
            }
            if (!holds) {
                ++staleIndexEntries;
                return true;
            }
            if (parsed) {
                if (hasTtl && expired(schema, item)) {
                    ++expiredSkipped;
                    return true;
                }
            } else if (hasTtl) {
                const auto ttl = raw::lookup(view->payload, ttlPath);
                if (ttl.kind == raw::Kind::Number) {
                    const auto seconds = raw::numberValue(ttl);
                    if (seconds && ttlExpired(*seconds, nowSeconds)) {
                        ++expiredSkipped;
                        return true;
                    }
                }
            }

            ++evaluated;
            bytes += view->payload.size();
            const bool matched = !request.filter || (filterVerdict ? *filterVerdict : request.filter->matches(item));
            const bool hitLimit = (request.limit && evaluated >= request.limit) || bytes >= request.maxBytes;

            if (compactUnmatched) {
                if (matched) {
                    ReadEntry entry;
                    entry.matched = true;
                    entry.bytes = static_cast<uint32_t>(view->payload.size());
                    if (request.wantItems) {
                        appendPageItem(page, entry, request, view->payload);
                    }
                    page.entries.push_back(entry);
                }
                if (hitLimit) {
                    page.more = true;
                    page.lastOrder.assign(rowKey.substr(kIndexOrderOffset));
                    return false;
                }
            } else {
                ReadEntry entry;
                const std::string_view order = rowKey.substr(kIndexOrderOffset);
                page.appendOrder(entry, order);
                entry.bytes = static_cast<uint32_t>(view->payload.size());
                entry.matched = matched;
                if (matched && request.wantItems) {
                    appendPageItem(page, entry, request, view->payload);
                }
                page.entries.push_back(entry);
                if (hitLimit) {
                    page.more = true;
                    page.lastOrder.assign(order);
                    return false;
                }
            }
            return true;
        };

        const bool done = request.reverse ? lsm_.tryScanRangeReverseSync(request.start, request.end, onIndexRow)
                                          : lsm_.tryScanRangeSync(request.start, request.end, onIndexRow);
        if (!done || cacheMiss) {
            page = ReadPage{};
            return false;
        }
        ++stats_.reads;
        stats_.textFilters += textFilters;
        stats_.expiredSkipped += expiredSkipped;
        stats_.staleIndexEntries += staleIndexEntries;
        page.scannedCount = evaluated;
        stats_.itemsEvaluated += evaluated;
        return true;
    }

    auto onRow = [&](std::string_view key, std::string_view value) -> bool {
        const auto view = decodeValue(value);
        if (!view) {
            throw std::runtime_error("table store: malformed item envelope");
        }
        AttrValue item;
        bool parsed = false;
        auto parse = [&] {
            if (!parsed) {
                if (!parseStoredItem(view->payload, item)) {
                    throw std::runtime_error("table store: stored item is not readable");
                }
                parsed = true;
            }
        };
        std::optional<bool> filterVerdict;
        if (forceParse_) {
            parse();
        } else if (request.filter) {
            filterVerdict = request.filter->matchesText(view->payload);
            if (filterVerdict) {
                ++textFilters;
            } else {
                parse();
            }
        }
        if (parsed) {
            if (hasTtl && expired(schema, item)) {
                ++expiredSkipped;
                return true;
            }
        } else if (hasTtl) {
            const auto ttl = raw::lookup(view->payload, ttlPath);
            if (ttl.kind == raw::Kind::Number) {
                const auto seconds = raw::numberValue(ttl);
                if (seconds && ttlExpired(*seconds, nowSeconds)) {
                    ++expiredSkipped;
                    return true;
                }
            }
        }

        ++evaluated;
        bytes += view->payload.size();
        const bool matched = !request.filter || (filterVerdict ? *filterVerdict : request.filter->matches(item));
        const bool hitLimit = (request.limit && evaluated >= request.limit) || bytes >= request.maxBytes;

        if (compactUnmatched) {
            if (matched) {
                ReadEntry entry;
                entry.matched = true;
                entry.bytes = static_cast<uint32_t>(view->payload.size());
                if (request.wantItems) {
                    appendPageItem(page, entry, request, view->payload);
                }
                page.entries.push_back(entry);
            }
            if (hitLimit) {
                page.more = true;
                page.lastOrder.assign(key.substr(kItemOrderOffset));
                return false;
            }
        } else {
            ReadEntry entry;
            const std::string_view order = key.substr(kItemOrderOffset);
            page.appendOrder(entry, order);
            entry.bytes = static_cast<uint32_t>(view->payload.size());
            entry.matched = matched;
            if (matched && request.wantItems) {
                appendPageItem(page, entry, request, view->payload);
            }
            page.entries.push_back(entry);
            if (hitLimit) {
                page.more = true;
                page.lastOrder.assign(order);
                return false;
            }
        }
        return true;
    };

    const bool done = request.reverse ? lsm_.tryScanRangeReverseSync(request.start, request.end, onRow)
                                      : lsm_.tryScanRangeSync(request.start, request.end, onRow);
    if (!done) {
        page = ReadPage{};
        return false;
    }
    ++stats_.reads;
    stats_.textFilters += textFilters;
    stats_.expiredSkipped += expiredSkipped;
    page.scannedCount = evaluated;
    stats_.itemsEvaluated += evaluated;
    return true;
}

seastar::future<ReadPage> TableStore::read(const ReadRequest& request, bool compactUnmatched) {
    try {
        ReadPage page;
        if (tryReadSync(request, compactUnmatched, page)) {
            return seastar::make_ready_future<ReadPage>(std::move(page));
        }
    } catch (...) {
        return seastar::make_exception_future<ReadPage>(std::current_exception());
    }
    return readSlow(request, compactUnmatched);
}

seastar::future<ReadPage> TableStore::readSlow(const ReadRequest& request, bool compactUnmatched) {
    const auto hold = gate_.hold();
    ReadPage page;
    const TableSchema& schema = *request.schema;
    const auto live = live_.find(schema.id);
    if (live == live_.end()) {
        page.noSuchTable = true;
        co_return page;
    }
    const auto user = live->second.users->hold();
    ++stats_.reads;

    const size_t orderOffset = request.index ? kIndexOrderOffset : kItemOrderOffset;
    const bool hasTtl = !schema.ttlAttribute.empty();
    std::vector<std::string> ttlScratch;
    const std::vector<std::string>& ttlPath = hasTtl ? ttlPathFor(schema, ttlScratch) : ttlScratch;
    const int64_t nowSeconds = nowMs_() / 1000;

    uint64_t evaluated = 0;
    uint64_t bytes = 0;

    // Fast path for non-index reads (table Query / Scan): no secondary lsm_.get()
    // is needed, so evaluate TTL and filter directly inside the scan callback
    // without intermediate Row copies or 512-row re-seeks.
    if (!request.index) {
        const size_t reserveCount =
            request.limit > 0 ? static_cast<size_t>(std::min<uint64_t>(request.limit, 1024)) : size_t{256};
        page.entries.reserve(reserveCount);
        if (!compactUnmatched) {
            page.orderArena.reserve(reserveCount * 32);
        }
        if (request.wantItems) {
            const size_t perItem = (request.projectTopLevel && request.projectTopLevelCount > 0) ? 96 : 320;
            page.itemArena.reserve(std::min<size_t>(reserveCount * perItem, 131072));
        }
        auto onRow = [&](std::string_view key, std::string_view value) -> bool {
            const auto view = decodeValue(value);
            if (!view) {
                throw std::runtime_error("table store: malformed item envelope");
            }
            AttrValue item;
            bool parsed = false;
            auto parse = [&] {
                if (!parsed) {
                    if (!parseStoredItem(view->payload, item)) {
                        throw std::runtime_error("table store: stored item is not readable");
                    }
                    parsed = true;
                }
            };
            std::optional<bool> filterVerdict;
            if (forceParse_) {
                parse();
            } else if (request.filter) {
                filterVerdict = request.filter->matchesText(view->payload);
                if (filterVerdict) {
                    ++stats_.textFilters;
                } else {
                    parse();
                }
            }
            if (parsed) {
                if (hasTtl && expired(schema, item)) {
                    ++stats_.expiredSkipped;
                    return true;
                }
            } else if (hasTtl) {
                const auto ttl = raw::lookup(view->payload, ttlPath);
                if (ttl.kind == raw::Kind::Number) {
                    const auto seconds = raw::numberValue(ttl);
                    if (seconds && ttlExpired(*seconds, nowSeconds)) {
                        ++stats_.expiredSkipped;
                        return true;
                    }
                }
            }

            ++evaluated;
            bytes += view->payload.size();
            const bool matched = !request.filter || (filterVerdict ? *filterVerdict : request.filter->matches(item));
            const bool hitLimit = (request.limit && evaluated >= request.limit) || bytes >= request.maxBytes;

            if (compactUnmatched) {
                if (matched) {
                    ReadEntry entry;
                    entry.matched = true;
                    entry.bytes = static_cast<uint32_t>(view->payload.size());
                    if (request.wantItems) {
                        appendPageItem(page, entry, request, view->payload);
                    }
                    page.entries.push_back(entry);
                }
                if (hitLimit) {
                    page.more = true;
                    page.lastOrder.assign(key.substr(orderOffset));
                    return false;
                }
            } else {
                ReadEntry entry;
                const std::string_view order = key.substr(orderOffset);
                page.appendOrder(entry, order);
                entry.bytes = static_cast<uint32_t>(view->payload.size());
                entry.matched = matched;
                if (matched && request.wantItems) {
                    appendPageItem(page, entry, request, view->payload);
                }
                page.entries.push_back(entry);
                if (hitLimit) {
                    page.more = true;
                    page.lastOrder.assign(order);
                    return false;
                }
            }
            return true;
        };

        if (request.reverse) {
            co_await lsm_.scanRangeReverse(request.start, request.end, onRow);
        } else {
            co_await lsm_.scanRange(request.start, request.end, onRow);
        }
        page.scannedCount = evaluated;
        stats_.itemsEvaluated += evaluated;
        co_return page;
    }

    // Index reads fetch each pointed-to item to verify the entry is still
    // current, so scan keys in chunks into a single flat key arena first.
    std::string entryFromText;
    std::string start = request.start;
    std::string end = request.end;
    std::string chunkKeyArena;
    std::vector<std::pair<uint32_t, uint32_t>> chunkSpans;
    chunkKeyArena.reserve(4096);
    chunkSpans.reserve(64);
    std::string lastKey;
    while (true) {
        chunkKeyArena.clear();
        chunkSpans.clear();
        size_t chunkBytes = 0;
        bool chunkFull = false;
        const size_t rowBudget =
            request.limit ? static_cast<size_t>(std::min<uint64_t>(request.limit - evaluated, kChunkRows)) : kChunkRows;
        auto collect = [&](std::string_view key, std::string_view value) {
            const uint32_t off = static_cast<uint32_t>(chunkKeyArena.size());
            chunkKeyArena.append(key);
            chunkSpans.emplace_back(off, static_cast<uint32_t>(key.size()));
            chunkBytes += key.size() + value.size();
            if (chunkSpans.size() >= rowBudget || chunkBytes >= kChunkBytes) {
                chunkFull = true;
                return false;
            }
            return true;
        };
        const bool synced = request.reverse ? lsm_.tryScanRangeReverseSync(start, end, collect)
                                            : lsm_.tryScanRangeSync(start, end, collect);
        if (!synced) {
            chunkKeyArena.clear();
            chunkSpans.clear();
            chunkBytes = 0;
            chunkFull = false;
            if (request.reverse) {
                co_await lsm_.scanRangeReverse(start, end, collect);
            } else {
                co_await lsm_.scanRange(start, end, collect);
            }
        }

        if (chunkFull) {
            const auto [off, len] = chunkSpans.back();
            lastKey.assign(chunkKeyArena.data() + off, len);
        }
        if (!compactUnmatched || !request.filter) {
            page.entries.reserve(page.entries.size() + chunkSpans.size());
        }
        std::string itemKey;
        for (const auto& [off, len] : chunkSpans) {
            const std::string_view rowKey(chunkKeyArena.data() + off, len);
            if (!itemKeyOfIndexEntry(schema, *request.index, rowKey, itemKey)) {
                continue;
            }
            std::string_view rawVal;
            bool found = false;
            std::optional<std::string> ownedStored;
            if (!lsm_.tryGetView(itemKey, rawVal, found)) {
                ownedStored = co_await lsm_.get(itemKey);
                if (ownedStored) {
                    rawVal = *ownedStored;
                    found = true;
                }
            }
            if (!found) {
                ++stats_.staleIndexEntries;
                continue;
            }
            const auto view = decodeValue(rawVal);
            if (!view) {
                throw std::runtime_error("table store: malformed item envelope");
            }
            AttrValue item;
            bool parsed = false;
            auto parse = [&] {
                if (!parsed) {
                    if (!parseStoredItem(view->payload, item)) {
                        throw std::runtime_error("table store: stored item is not readable");
                    }
                    parsed = true;
                }
            };
            std::optional<bool> filterVerdict;
            if (forceParse_) {
                parse();
            } else if (request.filter) {
                filterVerdict = request.filter->matchesText(view->payload);
                if (filterVerdict) {
                    ++stats_.textFilters;
                } else {
                    parse();
                }
            }
            // The entry is a pointer; the item decides whether it still holds.
            TextEntry verdict = TextEntry::Undecided;
            if (!parsed) {
                verdict = indexEntryFromText(schema, *request.index, view->payload, itemKey, entryFromText);
            }
            bool holds = false;
            if (verdict == TextEntry::Undecided) {
                parse();
                const auto current = indexEntryKey(schema, *request.index, item, itemKey);
                holds = current && *current == rowKey;
            } else {
                holds = verdict == TextEntry::Some && entryFromText == rowKey;
            }
            if (!holds) {
                ++stats_.staleIndexEntries;
                continue;
            }
            if (parsed) {
                if (hasTtl && expired(schema, item)) {
                    ++stats_.expiredSkipped;
                    continue;
                }
            } else if (hasTtl) {
                const auto ttl = raw::lookup(view->payload, ttlPath);
                if (ttl.kind == raw::Kind::Number) {
                    const auto seconds = raw::numberValue(ttl);
                    if (seconds && ttlExpired(*seconds, nowSeconds)) {
                        ++stats_.expiredSkipped;
                        continue;
                    }
                }
            }

            ++evaluated;
            bytes += view->payload.size();
            const bool matched = !request.filter || (filterVerdict ? *filterVerdict : request.filter->matches(item));
            const bool hitLimit = (request.limit && evaluated >= request.limit) || bytes >= request.maxBytes;

            if (compactUnmatched) {
                if (matched) {
                    ReadEntry entry;
                    entry.matched = true;
                    entry.bytes = static_cast<uint32_t>(view->payload.size());
                    if (request.wantItems) {
                        appendPageItem(page, entry, request, view->payload);
                    }
                    page.entries.push_back(entry);
                }
                if (hitLimit) {
                    page.more = true;
                    page.lastOrder.assign(rowKey.data() + orderOffset, rowKey.size() - orderOffset);
                    page.scannedCount = evaluated;
                    stats_.itemsEvaluated += evaluated;
                    co_return page;
                }
            } else {
                ReadEntry entry;
                const std::string_view order(rowKey.data() + orderOffset, rowKey.size() - orderOffset);
                page.appendOrder(entry, order);
                entry.bytes = static_cast<uint32_t>(view->payload.size());
                entry.matched = matched;
                if (matched && request.wantItems) {
                    appendPageItem(page, entry, request, view->payload);
                }
                page.entries.push_back(entry);
                if (hitLimit) {
                    page.more = true;
                    page.lastOrder.assign(order);
                    page.scannedCount = evaluated;
                    stats_.itemsEvaluated += evaluated;
                    co_return page;
                }
            }
        }
        if (!chunkFull) {
            break;  // the range is exhausted
        }
        if (request.reverse) {
            end = std::move(lastKey);
        } else {
            start = std::move(lastKey);
            start.push_back('\0');
        }
        co_await seastar::coroutine::maybe_yield();
    }
    page.scannedCount = evaluated;
    stats_.itemsEvaluated += evaluated;
    co_return page;
}

// =========================================================== transactions

seastar::future<> TableStore::txnLock(uint64_t txn, const std::vector<std::string>& partitions) {
    const auto hold = gate_.hold();
    auto [it, inserted] = txns_.emplace(txn, std::make_unique<TxnSession>());
    if (!inserted) {
        throw std::runtime_error("table store: transaction id already in use");
    }
    for (const auto& partition : partitions) {
        auto lock = co_await locks_.acquire(partition);
        // The session can have been dropped (shutdown) while this waited.
        const auto session = txns_.find(txn);
        if (session == txns_.end()) {
            throw std::runtime_error("table store: transaction ended while taking its locks");
        }
        session->second->locks.push_back(std::move(lock));
    }
}

seastar::future<PrepareResult> TableStore::txnPrepare(uint64_t txn, const std::vector<const WriteRequest*>& actions) {
    const auto hold = gate_.hold();
    PrepareResult result;
    result.outcomes.reserve(actions.size());
    ++stats_.transactions;
    for (const WriteRequest* action : actions) {
        const auto session = txns_.find(txn);
        if (session == txns_.end()) {
            throw std::runtime_error("table store: unknown transaction");
        }
        const auto live = live_.find(action->schema->id);
        if (live == live_.end()) {
            WriteOutcome out;
            out.status = WriteStatus::NoSuchTable;
            result.outcomes.push_back(std::move(out));
            continue;
        }
        session->second->tables.push_back(live->second.users->hold());
        const SchemaPtr schema = live->second.schema;

        index::IndexWriteBatch one;
        WriteOutcome out = co_await prepare(*action, *schema, one);
        if (out.status == WriteStatus::Ok && !one.empty()) {
            const auto again = txns_.find(txn);
            if (again == txns_.end()) {
                throw std::runtime_error("table store: transaction ended while being prepared");
            }
            StagedWrite staged;
            staged.vshard = action->key.vshard;
            one.serializeTo(staged.batch);
            again->second->batch.appendMove(std::move(one));
            result.staged.push_back(std::move(staged));
        }
        result.outcomes.push_back(std::move(out));
    }
    co_return result;
}

seastar::future<> TableStore::txnSyncBase() {
    if (syncAlways_) {
        return seastar::make_ready_future<>();
    }
    return lsm_.syncDurable();
}

seastar::future<> TableStore::txnApply(uint64_t txn, bool forceSync) {
    const auto hold = gate_.hold();
    const auto session = txns_.find(txn);
    if (session == txns_.end()) {
        throw std::runtime_error("table store: unknown transaction");
    }
    if (session->second->batch.empty()) {
        co_return;
    }
    // Move out of session: txnApply runs once per session and the session may
    // be released while the write is in flight.
    index::IndexWriteBatch batch = std::move(session->second->batch);
    co_await lsm_.writeBatch(std::move(batch));
    txnStep(TxnStep::ApplyBuffered);
    if (forceSync) {
        co_await lsm_.syncDurable();
    } else {
        co_await sync();
    }
    txnStep(TxnStep::Applied);
}

void TableStore::txnRelease(uint64_t txn) {
    txns_.erase(txn);
    txnStep(TxnStep::Released);
}

seastar::future<> TableStore::writeIntent(uint64_t txn, const std::string& record) {
    const auto hold = gate_.hold();
    co_await lsm_.put(intentKey(txn), record);
    txnStep(TxnStep::IntentBuffered);
    co_await lsm_.syncDurable();
    txnStep(TxnStep::IntentDurable);
}

seastar::future<> TableStore::clearIntent(uint64_t txn) {
    const auto hold = gate_.hold();
    co_await lsm_.remove(intentKey(txn));
    txnStep(TxnStep::ClearBuffered);
    co_await lsm_.syncDurable();
    txnStep(TxnStep::Cleared);
}

seastar::future<std::vector<std::pair<uint64_t, std::string>>> TableStore::pendingIntents() {
    std::vector<std::pair<uint64_t, std::string>> out;
    co_await lsm_.prefixScan(intentScanPrefix(), [&](std::string_view key, std::string_view value) {
        if (key.size() == 9) {
            uint64_t txn = 0;
            for (size_t i = 1; i < 9; ++i) {
                txn = (txn << 8) | static_cast<unsigned char>(key[i]);
            }
            out.emplace_back(txn, std::string(value));
        }
        return true;
    });
    co_return out;
}

seastar::future<> TableStore::applyStaged(const std::string& serializedBatch) {
    const auto hold = gate_.hold();
    auto batch = index::IndexWriteBatch::deserializeFrom(serializedBatch);
    co_await lsm_.writeBatch(std::move(batch));
    co_await lsm_.syncDurable();
    txnStep(TxnStep::Replayed);
}

std::string TableStore::encodeIntent(const std::vector<StagedWrite>& writes) {
    std::string out(1, 'i');  // version; also keeps the value from being a lone NUL
    auto putU32 = [&out](uint32_t v) {
        for (int shift = 24; shift >= 0; shift -= 8) {
            out.push_back(static_cast<char>((v >> shift) & 0xFF));
        }
    };
    putU32(static_cast<uint32_t>(writes.size()));
    for (const auto& write : writes) {
        out.push_back(static_cast<char>(write.vshard >> 8));
        out.push_back(static_cast<char>(write.vshard & 0xFF));
        putU32(static_cast<uint32_t>(write.batch.size()));
        out.append(write.batch);
    }
    return out;
}

std::optional<std::vector<StagedWrite>> TableStore::decodeIntent(std::string_view record) {
    if (record.empty() || record[0] != 'i') {
        return std::nullopt;
    }
    record.remove_prefix(1);
    auto takeU32 = [&record](uint32_t& v) {
        if (record.size() < 4) {
            return false;
        }
        v = 0;
        for (size_t i = 0; i < 4; ++i) {
            v = (v << 8) | static_cast<unsigned char>(record[i]);
        }
        record.remove_prefix(4);
        return true;
    };
    uint32_t count = 0;
    if (!takeU32(count)) {
        return std::nullopt;
    }
    std::vector<StagedWrite> out;
    for (uint32_t i = 0; i < count; ++i) {
        if (record.size() < 2) {
            return std::nullopt;
        }
        StagedWrite write;
        write.vshard =
            static_cast<uint16_t>((static_cast<unsigned char>(record[0]) << 8) | static_cast<unsigned char>(record[1]));
        record.remove_prefix(2);
        uint32_t len = 0;
        if (!takeU32(len) || record.size() < len) {
            return std::nullopt;
        }
        write.batch.assign(record.substr(0, len));
        record.remove_prefix(len);
        out.push_back(std::move(write));
    }
    if (!record.empty()) {
        return std::nullopt;
    }
    return out;
}

// ============================================================ maintenance

seastar::future<> TableStore::backfillIndex(const TableSchema& schemaRef, uint8_t indexId) {
    const auto hold = gate_.hold();
    // Work from this shard's own copy: the caller's lives on another shard.
    const SchemaPtr schema = find(schemaRef.ns, schemaRef.name);
    if (!schema || schema->id != schemaRef.id) {
        co_return;
    }
    const IndexDef* index = nullptr;
    for (const auto& candidate : schema->indexes) {
        if (candidate.id == indexId) {
            index = &candidate;
        }
    }
    const auto live = live_.find(schema->id);
    if (!index || live == live_.end()) {
        co_return;
    }
    const auto user = live->second.users->hold();

    std::string start = tableItemPrefix(schema->id);
    const std::string end = prefixEnd(start);
    while (true) {
        std::vector<std::string> keys;
        bool full = false;
        co_await lsm_.scanRange(start, end, [&](std::string_view key, std::string_view) {
            keys.emplace_back(key);
            full = keys.size() >= kChunkRows;
            return !full;
        });
        if (gate_.is_closed()) {
            throw seastar::gate_closed_exception();  // the build restarts at the next start
        }
        std::string entryBuf;
        for (const auto& key : keys) {
            // Under the item's lock, so a concurrent write (which maintains
            // the new index itself) and this cannot interleave.
            auto lock = co_await locks_.acquire(partitionOfItemKey(*schema, key));
            auto stored = co_await lsm_.get(key);
            if (!stored) {
                continue;
            }
            const auto view = decodeValue(*stored);
            if (!view) {
                throw std::runtime_error("table store: stored item is not readable");
            }
            const TextEntry verdict =
                forceParse_ ? TextEntry::Undecided : indexEntryFromText(*schema, *index, view->payload, key, entryBuf);
            if (verdict == TextEntry::Some) {
                co_await lsm_.put(entryBuf, indexEntryValue(key));
            } else if (verdict == TextEntry::Undecided) {
                AttrValue item;
                if (!parseStoredItem(view->payload, item)) {
                    throw std::runtime_error("table store: stored item is not readable");
                }
                if (auto entry = indexEntryKey(*schema, *index, item, key)) {
                    co_await lsm_.put(*entry, indexEntryValue(key));
                }
            }
            if (seastar::need_preempt()) {
                co_await seastar::coroutine::maybe_yield();
            }
        }
        if (!full) {
            break;
        }
        start = keys.back();
        start.push_back('\0');
    }
    co_await lsm_.syncDurable();
}

seastar::future<> TableStore::purgeIndex(uint32_t tableId, uint8_t indexId) {
    const auto hold = gate_.hold();
    const std::string prefix = indexPrefix(tableId, indexId);
    co_await deleteRange(prefix, prefixEnd(prefix));
}

seastar::future<uint64_t> TableStore::sweepExpired() {
    std::vector<std::pair<SchemaPtr, seastar::lw_shared_ptr<seastar::gate>>> tables;
    for (const auto& [id, live] : live_) {
        if (!live.schema->ttlAttribute.empty()) {
            tables.emplace_back(live.schema, live.users);
        }
    }
    uint64_t deleted = 0;
    for (auto& [schema, users] : tables) {
        if (users->is_closed()) {
            continue;
        }
        deleted += co_await sweepTable(schema, users);
    }
    if (deleted > 0) {
        co_await sync();
    }
    co_return deleted;
}

seastar::future<uint64_t> TableStore::sweepTable(SchemaPtr schema, seastar::lw_shared_ptr<seastar::gate> users) {
    const auto user = users->hold();
    std::vector<std::string> ttlScratch;
    const std::vector<std::string>& ttlPath = ttlPathFor(*schema, ttlScratch);
    uint64_t deleted = 0;
    std::string start = tableItemPrefix(schema->id);
    const std::string end = prefixEnd(start);
    while (true) {
        std::vector<std::string> candidates;
        std::string last;
        size_t seen = 0;
        const int64_t nowSeconds = nowMs_() / 1000;
        co_await lsm_.scanRange(start, end, [&](std::string_view key, std::string_view value) {
            if (const auto view = decodeValue(value)) {
                const auto ttl = raw::lookup(view->payload, ttlPath);
                if (ttl.kind == raw::Kind::Number) {
                    const auto seconds = raw::numberValue(ttl);
                    if (seconds && ttlExpired(*seconds, nowSeconds)) {
                        candidates.emplace_back(key);
                    }
                }
            }
            if (++seen >= kChunkRows * 4) {
                last.assign(key);
                return false;
            }
            return true;
        });
        for (const auto& key : candidates) {
            auto lock = co_await locks_.acquire(partitionOfItemKey(*schema, key));
            auto stored = co_await lsm_.get(key);
            if (!stored) {
                continue;
            }
            const auto view = decodeValue(*stored);
            AttrValue item;
            if (!view || !parseStoredItem(view->payload, item)) {
                continue;
            }
            if (!expired(*schema, item)) {
                continue;  // rewritten since the scan saw it
            }
            index::IndexWriteBatch batch;
            batch.remove(key);
            for (const auto& index : schema->indexes) {
                if (auto entry = indexEntryKey(*schema, index, item, key)) {
                    batch.remove(std::move(*entry));
                }
            }
            co_await lsm_.writeBatch(std::move(batch));
            ++deleted;
            ++stats_.expiredSwept;
        }
        if (last.empty() || gate_.is_closed()) {
            break;
        }
        start = std::move(last);
        start.push_back('\0');
        co_await seastar::coroutine::maybe_yield();
    }
    co_return deleted;
}

}  // namespace timestar::docstore::table
