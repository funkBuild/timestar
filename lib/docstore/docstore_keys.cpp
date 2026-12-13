#include "docstore_keys.hpp"

#include "placement_table.hpp"
#include "shard_count.hpp"

#include <xxhash.h>

#include <algorithm>
#include <cstring>

namespace timestar::docstore {

uint16_t vshardOf(std::string_view ns, std::string_view partition) {
    // hash(partition) seeded with hash(ns): the pair is hashed without
    // building the concatenation, and ("ab","c") cannot collide with ("a","bc")
    // by construction.
    const XXH64_hash_t nsHash = XXH3_64bits(ns.data(), ns.size());
    const XXH64_hash_t h = XXH3_64bits_withSeed(partition.data(), partition.size(), nsHash);
    return static_cast<uint16_t>(h & (kVShardCount - 1));
}

unsigned ownerShardOfVShard(uint16_t vshard, unsigned shardCount) {
    return shardCount ? vshard % shardCount : 0u;
}

unsigned ownerShard(std::string_view ns, std::string_view partition) {
    const uint16_t v = vshardOf(ns, partition);
    // The placement table is the authority once the server has installed one;
    // before that (unit tests, tools) fall back to the same round-robin rule
    // it implements.
    const auto& table = timestar::placement();
    if (table.coreCount() > 0) {
        return table.mapping(v).coreId;
    }
    return ownerShardOfVShard(v, timestar::shardCount());
}

bool validName(std::string_view name, bool allowEmpty) {
    if (name.empty()) {
        return allowEmpty;
    }
    if (name.size() > kMaxNameBytes) {
        return false;
    }
    return std::memchr(name.data(), '\0', name.size()) == nullptr;
}

bool validSortKey(std::string_view sortKey) {
    return sortKey.size() <= kMaxSortKeyBytes;
}

std::string partitionPrefix(std::string_view ns, std::string_view partition) {
    const uint16_t v = vshardOf(ns, partition);
    std::string out;
    out.reserve(2 + ns.size() + 1 + partition.size() + 1 + 48);
    out.push_back(static_cast<char>(v >> 8));
    out.push_back(static_cast<char>(v & 0xFF));
    out.append(ns);
    out.push_back('\0');
    out.append(partition);
    out.push_back('\0');
    return out;
}

std::string tablePrefix(std::string_view prefix, std::string_view table) {
    std::string out;
    out.reserve(prefix.size() + 1 + table.size() + 1 + 40);
    out.append(prefix);
    out.push_back(kKindItem);
    out.append(table);
    out.push_back('\0');
    return out;
}

std::string itemKey(std::string_view prefix, std::string_view table, std::string_view sortKey) {
    std::string out;
    out.reserve(prefix.size() + 1 + table.size() + 1 + sortKey.size());
    out.append(prefix);
    out.push_back(kKindItem);
    out.append(table);
    out.push_back('\0');
    out.append(sortKey);
    return out;
}

std::string indexPrefix(std::string_view prefix, uint8_t indexId) {
    std::string out;
    out.reserve(prefix.size() + 2 + 64);
    out.append(prefix);
    out.push_back(kKindIndex);
    out.push_back(static_cast<char>(indexId));
    return out;
}

std::string catalogueScanPrefix() {
    return std::string(2, static_cast<char>(0xFF));
}

std::string catalogueKey(std::string_view prefix) {
    std::string out;
    out.reserve(2 + prefix.size());
    out.push_back(static_cast<char>(0xFF));
    out.push_back(static_cast<char>(0xFF));
    out.append(prefix);
    return out;
}

std::string prefixEnd(std::string_view prefix) {
    std::string next(prefix);
    while (!next.empty() && static_cast<unsigned char>(next.back()) == 0xFF) {
        next.pop_back();
    }
    if (!next.empty()) {
        next.back() = static_cast<char>(static_cast<unsigned char>(next.back()) + 1);
    }
    return next;
}

static uint16_t readU16BE(std::string_view s, size_t off) {
    return static_cast<uint16_t>((static_cast<unsigned char>(s[off]) << 8) | static_cast<unsigned char>(s[off + 1]));
}

std::optional<uint16_t> vshardOfKey(std::string_view key) {
    if (key.size() < 2) {
        return std::nullopt;
    }
    uint16_t v = readU16BE(key, 0);
    if (v == kCatalogueMarker) {
        if (key.size() < 4) {
            return std::nullopt;
        }
        v = readU16BE(key, 2);
    }
    if (v >= kVShardCount) {
        return std::nullopt;
    }
    return v;
}

std::optional<DecodedItemKey> decodeItemKey(std::string_view key) {
    if (key.size() < 2) {
        return std::nullopt;
    }
    DecodedItemKey out;
    out.vshard = readU16BE(key, 0);
    if (out.vshard >= kVShardCount) {
        return std::nullopt;
    }
    size_t pos = 2;
    auto take = [&](std::string_view& field) {
        const void* nul = pos <= key.size() ? std::memchr(key.data() + pos, '\0', key.size() - pos) : nullptr;
        if (!nul) {
            return false;
        }
        const size_t end = static_cast<size_t>(static_cast<const char*>(nul) - key.data());
        field = key.substr(pos, end - pos);
        pos = end + 1;
        return true;
    };
    if (!take(out.ns) || !take(out.partition)) {
        return std::nullopt;
    }
    if (pos >= key.size() || key[pos] != kKindItem) {
        return std::nullopt;
    }
    ++pos;
    if (!take(out.table)) {
        return std::nullopt;
    }
    out.sortKey = key.substr(pos);
    return out;
}

std::string encodeValue(ValueFormat format, uint64_t rev, std::string_view payload) {
    std::string out;
    out.reserve(1 + 10 + payload.size());
    out.push_back(static_cast<char>(format));
    while (rev >= 0x80) {
        out.push_back(static_cast<char>((rev & 0x7F) | 0x80));
        rev >>= 7;
    }
    out.push_back(static_cast<char>(rev));
    out.append(payload);
    return out;
}

std::optional<ValueView> decodeValue(std::string_view stored) {
    if (stored.size() < 2) {
        return std::nullopt;
    }
    ValueView out;
    const auto fmt = static_cast<uint8_t>(stored[0]);
    if (fmt != static_cast<uint8_t>(ValueFormat::JsonDoc) && fmt != static_cast<uint8_t>(ValueFormat::Opaque)) {
        return std::nullopt;
    }
    out.format = static_cast<ValueFormat>(fmt);
    size_t pos = 1;
    uint64_t rev = 0;
    for (unsigned shift = 0;; shift += 7) {
        if (pos >= stored.size() || shift > 63) {
            return std::nullopt;
        }
        const auto byte = static_cast<unsigned char>(stored[pos++]);
        rev |= static_cast<uint64_t>(byte & 0x7F) << shift;
        if ((byte & 0x80) == 0) {
            break;
        }
    }
    out.rev = rev;
    out.payload = stored.substr(pos);
    return out;
}

}  // namespace timestar::docstore
