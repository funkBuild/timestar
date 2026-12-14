#include "table_schema.hpp"

#include <cstring>

namespace timestar::docstore::table {

namespace {

void putU16(std::string& out, uint16_t v) {
    out.push_back(static_cast<char>(v >> 8));
    out.push_back(static_cast<char>(v & 0xFF));
}

void putU32(std::string& out, uint32_t v) {
    for (int shift = 24; shift >= 0; shift -= 8) {
        out.push_back(static_cast<char>((v >> shift) & 0xFF));
    }
}

void putU64(std::string& out, uint64_t v) {
    for (int shift = 56; shift >= 0; shift -= 8) {
        out.push_back(static_cast<char>((v >> shift) & 0xFF));
    }
}

void putString(std::string& out, std::string_view s) {
    putU32(out, static_cast<uint32_t>(s.size()));
    out.append(s);
}

void putKeyAttr(std::string& out, const KeyAttr& attr) {
    putString(out, attr.name);
    out.push_back(static_cast<char>(attr.type));
}

struct Reader {
    std::string_view in;
    bool ok = true;

    uint8_t u8() {
        if (in.empty()) {
            ok = false;
            return 0;
        }
        const auto v = static_cast<uint8_t>(in[0]);
        in.remove_prefix(1);
        return v;
    }
    uint64_t be(size_t bytes) {
        if (in.size() < bytes) {
            ok = false;
            in = {};
            return 0;
        }
        uint64_t v = 0;
        for (size_t i = 0; i < bytes; ++i) {
            v = (v << 8) | static_cast<unsigned char>(in[i]);
        }
        in.remove_prefix(bytes);
        return v;
    }
    std::string str() {
        const auto len = static_cast<size_t>(be(4));
        if (!ok || in.size() < len) {
            ok = false;
            in = {};
            return {};
        }
        std::string s(in.substr(0, len));
        in.remove_prefix(len);
        return s;
    }
    KeyAttr keyAttr() {
        KeyAttr attr;
        attr.name = str();
        const uint8_t type = u8();
        if (type > 2) {
            ok = false;
        }
        attr.type = static_cast<KeyType>(type);
        return attr;
    }
};

constexpr uint8_t kSchemaVersion = 1;

uint16_t readU16(std::string_view two) {
    return static_cast<uint16_t>((static_cast<unsigned char>(two[0]) << 8) | static_cast<unsigned char>(two[1]));
}

AttrType attrTypeOf(KeyType type) {
    switch (type) {
        case KeyType::Number:
            return AttrType::Number;
        case KeyType::Binary:
            return AttrType::Binary;
        case KeyType::String:
            break;
    }
    return AttrType::String;
}

// The bytes a string or binary key attribute is made of. A binary is encoded
// in a key as its own bytes, not its base64, so that it sorts as DynamoDB
// sorts it: by unsigned byte.
std::string keyBytes(const AttrValue& value) {
    return value.type == AttrType::Binary ? base64Decode(value.text).value_or(std::string()) : value.text;
}

AttrValue fromKeyBytes(const KeyAttr& attr, std::string bytes) {
    return attr.type == KeyType::Binary ? AttrValue::ofBinary(base64EncodeCanonical(bytes))
                                        : AttrValue::ofString(std::move(bytes));
}

// The string a key value is hashed as: a string as it is, a binary as its
// bytes, a number as JavaScript prints it. A partition key value therefore lands on the same
// shard in every table (and where the document store puts that partition).
std::string routingText(const AttrValue& value) {
    if (value.type != AttrType::Number) {
        return keyBytes(value);
    }
    std::string out;
    appendJsNumber(out, value.number);
    return out;
}

// Skips one encoded key attribute at the front of `key` without allocating.
bool skipKeyAttr(const KeyAttr& attr, std::string_view& key) noexcept {
    if (attr.type == KeyType::Number) {
        if (key.size() < 8) {
            return false;
        }
        key.remove_prefix(8);
        return true;
    }
    const char* p = key.data();
    const char* const end = p + key.size();
    while (p < end) {
        const void* z = std::memchr(p, '\0', static_cast<size_t>(end - p));
        if (!z) {
            return false;
        }
        p = static_cast<const char*>(z);
        if (p + 1 >= end) {
            return false;
        }
        if (p[1] == '\0') {
            key.remove_prefix(static_cast<size_t>((p + 2) - key.data()));
            return true;
        }
        if (p[1] != '\xFF') {
            return false;
        }
        p += 2;
    }
    return false;
}

// Removes one encoded key attribute from the front of `key`.
bool takeKeyAttr(const KeyAttr& attr, std::string_view& key, bool last, AttrValue& out) {
    if (attr.type == KeyType::Number) {
        if (key.size() < 8) {
            return false;
        }
        out = AttrValue::ofNumber(decodeKeyNumber(key.substr(0, 8)));
        key.remove_prefix(8);
        return true;
    }
    if (last) {
        out = fromKeyBytes(attr, std::string(key));
        key = {};
        return true;
    }
    auto decoded = takeKeyString(key);
    if (!decoded) {
        return false;
    }
    out = fromKeyBytes(attr, std::move(*decoded));
    return true;
}

}  // namespace

std::string_view keyTypeName(KeyType type) {
    return type == KeyType::String ? "S" : type == KeyType::Number ? "N" : "B";
}

void TableSchema::prepareTextPaths() {
    auto quoteOne = [](const std::string& attr) -> std::vector<std::string> {
        if (attr.empty()) {
            return {};
        }
        std::string quoted;
        appendJsonString(quoted, attr);
        return {std::move(quoted)};
    };
    quotedTtlPath = quoteOne(ttlAttribute);
    for (auto& index : indexes) {
        index.quotedHashPath = quoteOne(index.hash.name);
        index.quotedRangePath = index.hasRange ? quoteOne(index.range.name) : std::vector<std::string>{};
    }
}

const IndexDef* TableSchema::findIndex(std::string_view indexName) const {
    for (const auto& index : indexes) {
        if (index.name == indexName) {
            return &index;
        }
    }
    return nullptr;
}

std::string TableSchema::encode() const {
    std::string out;
    out.push_back(static_cast<char>(kSchemaVersion));
    putU32(out, id);
    putU64(out, static_cast<uint64_t>(createdMs));
    out.push_back(static_cast<char>(nextIndexId));
    putString(out, ns);
    putString(out, name);
    putKeyAttr(out, hash);
    out.push_back(hasRange ? 1 : 0);
    if (hasRange) {
        putKeyAttr(out, range);
    }
    putString(out, ttlAttribute);
    putU16(out, static_cast<uint16_t>(indexes.size()));
    for (const auto& index : indexes) {
        out.push_back(static_cast<char>(index.id));
        out.push_back(index.ready ? 1 : 0);
        putString(out, index.name);
        putKeyAttr(out, index.hash);
        out.push_back(index.hasRange ? 1 : 0);
        if (index.hasRange) {
            putKeyAttr(out, index.range);
        }
    }
    return out;
}

std::optional<TableSchema> TableSchema::decode(std::string_view bytes) {
    Reader r{bytes};
    if (r.u8() != kSchemaVersion) {
        return std::nullopt;
    }
    TableSchema s;
    s.id = static_cast<uint32_t>(r.be(4));
    s.createdMs = static_cast<int64_t>(r.be(8));
    s.nextIndexId = r.u8();
    s.ns = r.str();
    s.name = r.str();
    s.hash = r.keyAttr();
    s.hasRange = r.u8() != 0;
    if (s.hasRange) {
        s.range = r.keyAttr();
    }
    s.ttlAttribute = r.str();
    const auto count = static_cast<size_t>(r.be(2));
    for (size_t i = 0; i < count && r.ok; ++i) {
        IndexDef index;
        index.id = r.u8();
        index.ready = r.u8() != 0;
        index.name = r.str();
        index.hash = r.keyAttr();
        index.hasRange = r.u8() != 0;
        if (index.hasRange) {
            index.range = r.keyAttr();
        }
        s.indexes.push_back(std::move(index));
    }
    if (!r.ok || !r.in.empty()) {
        return std::nullopt;
    }
    s.prepareTextPaths();
    return s;
}

bool validTableName(std::string_view name) {
    if (name.size() < 3 || name.size() > 255) {
        return false;
    }
    for (char c : name) {
        const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' ||
                        c == '-' || c == '.';
        if (!ok) {
            return false;
        }
    }
    return true;
}

// =================================================================== keys

std::string schemaKey(std::string_view ns, std::string_view table) {
    std::string key;
    key.reserve(2 + ns.size() + table.size());
    key.push_back(kTagSchema);
    key.append(ns);
    key.push_back('\0');
    key.append(table);
    return key;
}

std::string schemaScanPrefix() {
    return std::string(1, kTagSchema);
}

std::string metaKey(std::string_view name) {
    std::string key(1, kTagMeta);
    key.append(name);
    return key;
}

std::string intentKey(uint64_t transactionId) {
    std::string key(1, kTagIntent);
    putU64(key, transactionId);
    return key;
}

std::string intentScanPrefix() {
    return std::string(1, kTagIntent);
}

std::string dropKey(uint32_t tableId) {
    std::string key(1, kTagDrop);
    putU32(key, tableId);
    return key;
}

std::string dropScanPrefix() {
    return std::string(1, kTagDrop);
}

std::string tableItemPrefix(uint32_t tableId) {
    std::string key(1, kTagItem);
    putU32(key, tableId);
    return key;
}

std::string tableIndexPrefix(uint32_t tableId) {
    std::string key(1, kTagIndex);
    putU32(key, tableId);
    return key;
}

std::string indexPrefix(uint32_t tableId, uint8_t indexId) {
    std::string key = tableIndexPrefix(tableId);
    key.push_back(static_cast<char>(indexId));
    return key;
}

namespace {
bool appendEncodedKeyAttr(std::string& out, const KeyAttr& attr, const AttrValue& value, bool terminated) {
    if (value.type != attrTypeOf(attr.type)) {
        return false;
    }
    if (attr.type == KeyType::Number) {
        appendKeyNumber(out, value.number);
    } else if (terminated) {
        appendKeyStringTerminated(out, value.type == AttrType::Binary ? keyBytes(value) : value.text);
    } else if (value.type == AttrType::Binary) {
        out.append(keyBytes(value));
    } else {
        out.append(value.text);
    }
    return true;
}

size_t estimatedKeyAttrBytes(const KeyAttr& attr, const AttrValue& value, bool terminated) {
    if (attr.type == KeyType::Number) {
        return 8;
    }
    return value.text.size() + (terminated ? 2 : 0);
}
}  // namespace

std::optional<std::string> encodeKeyAttr(const KeyAttr& attr, const AttrValue& value, bool terminated) {
    std::string out;
    if (!appendEncodedKeyAttr(out, attr, value, terminated)) {
        return std::nullopt;
    }
    return out;
}

std::expected<ItemKey, std::string> partitionKeyFor(const TableSchema& schema, const AttrValue& hashValue) {
    if (hashValue.type != attrTypeOf(schema.hash.type)) {
        return std::unexpected(
            "One or more parameter values were invalid: Condition parameter type does not match "
            "schema type");
    }
    ItemKey out;
    if (hashValue.type == AttrType::String) {
        out.vshard = vshardOf(schema.ns, hashValue.text);
    } else {
        out.vshard = vshardOf(schema.ns, routingText(hashValue));
    }
    out.partition.reserve(7 + estimatedKeyAttrBytes(schema.hash, hashValue, true));
    out.partition.push_back(kTagItem);
    putU32(out.partition, schema.id);
    putU16(out.partition, out.vshard);
    (void)appendEncodedKeyAttr(out.partition, schema.hash, hashValue, true);
    out.key = out.partition;
    return out;
}

std::expected<ItemKey, std::string> itemKeyFrom(const TableSchema& schema, const AttrValue& map, bool exact) {
    static constexpr std::string_view kKeyMismatch = "The provided key element does not match the schema";
    auto check = [&](const KeyAttr& attr, size_t maxBytes,
                     std::string_view what) -> std::expected<const AttrValue*, std::string> {
        const AttrValue* value = map.find(attr.name);
        if (!value) {
            if (exact) {
                return std::unexpected(std::string(kKeyMismatch));
            }
            return std::unexpected("One or more parameter values were invalid: Missing the key " + attr.name +
                                   " in the item");
        }
        if (value->type != attrTypeOf(attr.type)) {
            if (exact) {
                return std::unexpected(std::string(kKeyMismatch));
            }
            return std::unexpected("One or more parameter values were invalid: Type mismatch for key " + attr.name +
                                   " expected: " + std::string(keyTypeName(attr.type)) +
                                   " actual: " + std::string(typeName(value->type)));
        }
        if (attr.type != KeyType::Number) {
            const bool binary = attr.type == KeyType::Binary;
            if (value->text.empty()) {
                return std::unexpected(
                    "One or more parameter values are not valid. The AttributeValue for a key "
                    "attribute cannot contain an empty " +
                    std::string(binary ? "binary" : "string") + " value. Key: " + attr.name);
            }
            if ((binary ? base64DecodedSize(value->text) : value->text.size()) > maxBytes) {
                return std::unexpected("One or more parameter values were invalid: Size of " + std::string(what) +
                                       " has exceeded the maximum size limit of" + std::to_string(maxBytes) + " bytes");
            }
        }
        return value;
    };

    if (exact && map.map.size() != (schema.hasRange ? 2u : 1u)) {
        return std::unexpected(std::string(kKeyMismatch));
    }
    auto hashValue = check(schema.hash, kMaxHashKeyBytes, "hashkey");
    if (!hashValue) {
        return std::unexpected(hashValue.error());
    }
    const AttrValue* rangeVal = nullptr;
    if (schema.hasRange) {
        auto rangeValue = check(schema.range, kMaxRangeKeyBytes, "rangekey");
        if (!rangeValue) {
            return std::unexpected(rangeValue.error());
        }
        rangeVal = *rangeValue;
    }

    ItemKey out;
    if ((*hashValue)->type == AttrType::String) {
        out.vshard = vshardOf(schema.ns, (*hashValue)->text);
    } else {
        out.vshard = vshardOf(schema.ns, routingText(**hashValue));
    }
    const size_t partEst = 7 + estimatedKeyAttrBytes(schema.hash, **hashValue, true);
    out.partition.reserve(partEst);
    out.partition.push_back(kTagItem);
    putU32(out.partition, schema.id);
    putU16(out.partition, out.vshard);
    (void)appendEncodedKeyAttr(out.partition, schema.hash, **hashValue, true);
    if (!schema.hasRange) {
        out.key = out.partition;
        return out;
    }
    out.key.reserve(out.partition.size() + estimatedKeyAttrBytes(schema.range, *rangeVal, false));
    out.key.append(out.partition);
    (void)appendEncodedKeyAttr(out.key, schema.range, *rangeVal, false);
    return out;
}

bool tryBuildItemKeyFromMap(const TableSchema& schema, const AttrValue& map, ItemKey& out) {
    auto check = [&](const KeyAttr& attr, size_t maxBytes) -> const AttrValue* {
        const AttrValue* value = map.find(attr.name);
        if (!value || value->type != attrTypeOf(attr.type)) {
            return nullptr;
        }
        if (attr.type != KeyType::Number) {
            const bool binary = attr.type == KeyType::Binary;
            if (value->text.empty() || (binary ? base64DecodedSize(value->text) : value->text.size()) > maxBytes) {
                return nullptr;
            }
        }
        return value;
    };
    const AttrValue* hashValue = check(schema.hash, kMaxHashKeyBytes);
    if (!hashValue) {
        return false;
    }
    const AttrValue* rangeVal = nullptr;
    if (schema.hasRange) {
        rangeVal = check(schema.range, kMaxRangeKeyBytes);
        if (!rangeVal) {
            return false;
        }
    }
    if (hashValue->type == AttrType::String) {
        out.vshard = vshardOf(schema.ns, hashValue->text);
    } else {
        out.vshard = vshardOf(schema.ns, routingText(*hashValue));
    }
    out.partition.clear();
    out.partition.reserve(7 + estimatedKeyAttrBytes(schema.hash, *hashValue, true));
    out.partition.push_back(kTagItem);
    putU32(out.partition, schema.id);
    putU16(out.partition, out.vshard);
    (void)appendEncodedKeyAttr(out.partition, schema.hash, *hashValue, true);
    if (!schema.hasRange) {
        out.key.assign(out.partition);
        return true;
    }
    out.key.clear();
    out.key.reserve(out.partition.size() + estimatedKeyAttrBytes(schema.range, *rangeVal, false));
    out.key.append(out.partition);
    (void)appendEncodedKeyAttr(out.key, schema.range, *rangeVal, false);
    return true;
}

bool tryBuildItemKey(const TableSchema& schema, const RawKeyAttr* attrs, size_t count, bool needPartition,
                     ItemKey& out) {
    const size_t expected = schema.hasRange ? 2u : 1u;
    if (count != expected) {
        return false;
    }
    const RawKeyAttr* hashAttr = nullptr;
    const RawKeyAttr* rangeAttr = nullptr;
    for (size_t i = 0; i < count; ++i) {
        if (attrs[i].name == schema.hash.name) {
            if (hashAttr) {
                return false;
            }
            hashAttr = &attrs[i];
        } else if (schema.hasRange && attrs[i].name == schema.range.name) {
            if (rangeAttr) {
                return false;
            }
            rangeAttr = &attrs[i];
        } else {
            return false;
        }
    }
    if (!hashAttr || (schema.hasRange && !rangeAttr)) {
        return false;
    }
    auto checkRaw = [](const KeyAttr& decl, const RawKeyAttr& raw, size_t maxBytes) {
        if (decl.type == KeyType::String) {
            return raw.type == AttrType::String && !raw.text.empty() && raw.text.size() <= maxBytes;
        }
        if (decl.type == KeyType::Number) {
            return raw.type == AttrType::Number;
        }
        return false;  // Binary -> general route
    };
    if (!checkRaw(schema.hash, *hashAttr, kMaxHashKeyBytes)) {
        return false;
    }
    if (rangeAttr && !checkRaw(schema.range, *rangeAttr, kMaxRangeKeyBytes)) {
        return false;
    }

    if (hashAttr->type == AttrType::String) {
        out.vshard = vshardOf(schema.ns, hashAttr->text);
    } else {
        std::string numText;
        appendJsNumber(numText, hashAttr->number);
        out.vshard = vshardOf(schema.ns, numText);
    }

    const size_t hashBytes = hashAttr->type == AttrType::Number ? 8 : (hashAttr->text.size() + 2);
    const size_t rangeBytes = !rangeAttr ? 0 : (rangeAttr->type == AttrType::Number ? 8 : rangeAttr->text.size());
    out.key.clear();
    out.key.reserve(7 + hashBytes + rangeBytes);
    out.key.push_back(kTagItem);
    putU32(out.key, schema.id);
    putU16(out.key, out.vshard);
    if (hashAttr->type == AttrType::Number) {
        appendKeyNumber(out.key, hashAttr->number);
    } else {
        appendKeyStringTerminated(out.key, hashAttr->text);
    }
    const size_t partitionLen = out.key.size();
    if (rangeAttr) {
        if (rangeAttr->type == AttrType::Number) {
            appendKeyNumber(out.key, rangeAttr->number);
        } else {
            out.key.append(rangeAttr->text);
        }
    }
    if (needPartition) {
        out.partition.assign(out.key.data(), partitionLen);
    } else {
        out.partition.clear();
    }
    return true;
}

bool tryBuildPartitionKey(const TableSchema& schema, const RawKeyAttr& hashAttr, ItemKey& out) {
    if (hashAttr.name != schema.hash.name) {
        return false;
    }
    if (schema.hash.type == KeyType::String) {
        if (hashAttr.type != AttrType::String) {
            return false;
        }
        out.vshard = vshardOf(schema.ns, hashAttr.text);
        out.partition.clear();
        out.partition.reserve(7 + hashAttr.text.size() + 2);
        out.partition.push_back(kTagItem);
        putU32(out.partition, schema.id);
        putU16(out.partition, out.vshard);
        appendKeyStringTerminated(out.partition, hashAttr.text);
        out.key.clear();
        return true;
    }
    if (schema.hash.type == KeyType::Number) {
        if (hashAttr.type != AttrType::Number) {
            return false;
        }
        std::string numText;
        appendJsNumber(numText, hashAttr.number);
        out.vshard = vshardOf(schema.ns, numText);
        out.partition.clear();
        out.partition.reserve(7 + 8);
        out.partition.push_back(kTagItem);
        putU32(out.partition, schema.id);
        putU16(out.partition, out.vshard);
        appendKeyNumber(out.partition, hashAttr.number);
        out.key.clear();
        return true;
    }
    return false;
}

bool tryBuildIndexPartitionKey(const TableSchema& schema, const IndexDef& index, const RawKeyAttr& hashAttr,
                               std::string& out) {
    if (hashAttr.name != index.hash.name) {
        return false;
    }
    if (index.hash.type == KeyType::String) {
        if (hashAttr.type != AttrType::String) {
            return false;
        }
        out = indexPrefix(schema.id, index.id);
        out.reserve(out.size() + hashAttr.text.size() + 2);
        appendKeyStringTerminated(out, hashAttr.text);
        return true;
    }
    if (index.hash.type == KeyType::Number) {
        if (hashAttr.type != AttrType::Number) {
            return false;
        }
        out = indexPrefix(schema.id, index.id);
        out.reserve(out.size() + 8);
        appendKeyNumber(out, hashAttr.number);
        return true;
    }
    return false;
}

std::optional<std::string> validateIndexKeys(const TableSchema& schema, const AttrValue& item) {
    auto check = [&](const IndexDef& index, const KeyAttr& attr) -> std::optional<std::string> {
        const AttrValue* value = item.find(attr.name);
        if (!value) {
            return std::nullopt;
        }
        if (value->type != attrTypeOf(attr.type)) {
            return "One or more parameter values were invalid: Type mismatch for Index Key " + attr.name +
                   " Expected: " + std::string(keyTypeName(attr.type)) +
                   " Actual: " + std::string(typeName(value->type)) + " IndexName: " + index.name;
        }
        if (attr.type != KeyType::Number && value->text.empty()) {
            return "One or more parameter values are not valid. A value specified for a secondary index key is not "
                   "supported. The AttributeValue for a key attribute cannot contain an empty " +
                   std::string(attr.type == KeyType::Binary ? "binary" : "string") +
                   " value. IndexName: " + index.name + ", IndexKey: " + attr.name;
        }
        return std::nullopt;
    };
    for (const auto& index : schema.indexes) {
        if (auto err = check(index, index.hash)) {
            return err;
        }
        if (index.hasRange) {
            if (auto err = check(index, index.range)) {
                return err;
            }
        }
    }
    return std::nullopt;
}

void appendIndexPrefix(std::string& out, uint32_t tableId, uint8_t indexId) {
    out.push_back(kTagIndex);
    putU32(out, tableId);
    out.push_back(static_cast<char>(indexId));
}

bool indexEntryKeyInto(const TableSchema& schema, const IndexDef& index, const AttrValue& item,
                       std::string_view itemKey, std::string& out) {
    const AttrValue* hashValue = item.find(index.hash.name);
    if (!hashValue) {
        return false;
    }
    const AttrValue* rangeValue = nullptr;
    if (index.hasRange) {
        rangeValue = item.find(index.range.name);
        if (!rangeValue) {
            return false;
        }
    }
    out.clear();
    const size_t est = 6 + estimatedKeyAttrBytes(index.hash, *hashValue, true) +
                       (rangeValue ? estimatedKeyAttrBytes(index.range, *rangeValue, true) : 0) +
                       (itemKey.size() > kItemOrderOffset ? itemKey.size() - kItemOrderOffset : 0);
    out.reserve(est);
    appendIndexPrefix(out, schema.id, index.id);
    if (!appendEncodedKeyAttr(out, index.hash, *hashValue, true)) {
        out.clear();
        return false;
    }
    if (rangeValue && !appendEncodedKeyAttr(out, index.range, *rangeValue, true)) {
        out.clear();
        return false;
    }
    out.append(itemKey.substr(kItemOrderOffset));
    return true;
}

std::optional<std::string> indexEntryKey(const TableSchema& schema, const IndexDef& index, const AttrValue& item,
                                         std::string_view itemKey) {
    std::string key;
    if (!indexEntryKeyInto(schema, index, item, itemKey, key)) {
        return std::nullopt;
    }
    return key;
}

std::string indexEntryValue(std::string_view itemKey) {
    return std::string(itemKey.substr(kItemOrderOffset, 2));
}

bool itemKeyOfIndexEntry(const TableSchema& schema, const IndexDef& index, std::string_view entryKey,
                         std::string& itemKey) {
    if (entryKey.size() < kIndexOrderOffset) {
        return false;
    }
    std::string_view rest = entryKey.substr(kIndexOrderOffset);
    if (!skipKeyAttr(index.hash, rest)) {
        return false;
    }
    if (index.hasRange && !skipKeyAttr(index.range, rest)) {
        return false;
    }
    if (rest.size() < 2) {
        return false;
    }
    // Preserve itemKey's existing heap capacity instead of move-assigning a
    // 5-byte SSO temporary (which freed the buffer and forced a malloc per row).
    itemKey.clear();
    itemKey.reserve(5 + rest.size());
    itemKey.push_back(kTagItem);
    putU32(itemKey, schema.id);
    itemKey.append(rest);
    return true;
}

bool decodeItemOrderKey(const TableSchema& schema, std::string_view order, AttrValue& out) {
    if (order.size() < 2) {
        return false;
    }
    order.remove_prefix(2);  // vshard
    AttrValue value;
    if (!takeKeyAttr(schema.hash, order, false, value)) {
        return false;
    }
    out.set(schema.hash.name, std::move(value));
    if (schema.hasRange) {
        if (!takeKeyAttr(schema.range, order, true, value)) {
            return false;
        }
        out.set(schema.range.name, std::move(value));
    }
    return order.empty();
}

bool decodeIndexOrderKey(const TableSchema& schema, const IndexDef& index, std::string_view order, AttrValue& out) {
    AttrValue value;
    if (!takeKeyAttr(index.hash, order, false, value)) {
        return false;
    }
    out.set(index.hash.name, std::move(value));
    if (index.hasRange) {
        if (!takeKeyAttr(index.range, order, false, value)) {
            return false;
        }
        out.set(index.range.name, std::move(value));
    }
    return decodeItemOrderKey(schema, order, out);
}

// =============================================================== re-route

bool rerouteTableEntry(std::string_view key, std::string_view value, unsigned oldShard, unsigned newShardCount,
                       std::vector<unsigned>& targets) {
    targets.clear();
    if (key.empty()) {
        return false;
    }
    auto everyShard = [&] {
        for (unsigned s = 0; s < newShardCount; ++s) {
            targets.push_back(s);
        }
    };
    switch (key[0]) {
        case kTagItem:
            if (key.size() >= kItemOrderOffset + 2) {
                targets.push_back(ownerShardOfVShard(readU16(key.substr(kItemOrderOffset, 2)), newShardCount));
            }
            return true;
        case kTagIndex:
            if (value.size() == 2) {
                targets.push_back(ownerShardOfVShard(readU16(value), newShardCount));
            }
            return true;
        case kTagSchema:
            if (oldShard == 0) {
                everyShard();
            }
            return true;
        case kTagMeta:
            if (oldShard == 0) {
                targets.push_back(0);
            }
            return true;
        case kTagIntent:
            // Replayed by virtual shard at start-up, from wherever it is.
            targets.push_back(0);
            return true;
        case kTagDrop:
            everyShard();
            return true;
        default:
            return false;
    }
}

}  // namespace timestar::docstore::table
