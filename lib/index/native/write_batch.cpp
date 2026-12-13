#include "write_batch.hpp"

#include "memtable.hpp"

#include <cstring>
#include <stdexcept>

namespace timestar::index {

void IndexWriteBatch::put(std::string key, std::string value) {
    approxSize_ += key.size() + value.size() + sizeof(Op);
    ops_.push_back({OpType::Put, std::move(key), std::move(value)});
}

void IndexWriteBatch::remove(std::string key) {
    approxSize_ += key.size() + sizeof(Op);
    ops_.push_back({OpType::Delete, std::move(key), {}});
}

void IndexWriteBatch::appendMove(IndexWriteBatch&& other) {
    if (other.ops_.empty()) {
        return;
    }
    ops_.reserve(ops_.size() + other.ops_.size());
    for (auto& op : other.ops_) {
        ops_.push_back(std::move(op));
    }
    approxSize_ += other.approxSize_;
    other.clear();
}

void IndexWriteBatch::truncate(size_t newCount) {
    if (newCount >= ops_.size()) {
        return;
    }
    for (size_t i = newCount; i < ops_.size(); ++i) {
        const size_t delta = ops_[i].key.size() + ops_[i].value.size() + sizeof(Op);
        approxSize_ = approxSize_ > delta ? approxSize_ - delta : 0;
    }
    ops_.resize(newCount);
}

void IndexWriteBatch::clear() {
    ops_.clear();
    approxSize_ = 0;
}

void IndexWriteBatch::applyTo(MemTable& memtable) const {
    for (const auto& op : ops_) {
        if (op.type == OpType::Put) {
            memtable.put(op.key, op.value);
        } else {
            memtable.remove(op.key);
        }
    }
}

void IndexWriteBatch::applyToMove(MemTable& memtable) {
    size_t applied = 0;
    try {
        for (; applied < ops_.size(); ++applied) {
            auto& op = ops_[applied];
            if (op.type == OpType::Put) {
                memtable.putMove(std::move(op.key), std::move(op.value));
            } else {
                memtable.removeMove(std::move(op.key));
            }
        }
    } catch (...) {
        if (applied > 0) {
            ops_.erase(ops_.begin(), ops_.begin() + static_cast<std::ptrdiff_t>(applied));
        }
        throw;
    }
}

static void writeFixed32(char* dst, uint32_t v) noexcept {
    dst[0] = static_cast<char>(v & 0xff);
    dst[1] = static_cast<char>((v >> 8) & 0xff);
    dst[2] = static_cast<char>((v >> 16) & 0xff);
    dst[3] = static_cast<char>((v >> 24) & 0xff);
}

static uint32_t readFixed32(const char* p) {
    return static_cast<uint32_t>(static_cast<uint8_t>(p[0])) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 8) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 16) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[3])) << 24);
}

void IndexWriteBatch::serializeTo(std::string& output) const {
    // Pre-compute exact serialized size and write via raw pointer in one pass.
    size_t totalSize = 4;  // op count
    for (const auto& op : ops_) {
        totalSize += 1 + 4 + op.key.size();  // type + key_len + key
        if (op.type == OpType::Put) {
            totalSize += 4 + op.value.size();  // value_len + value
        }
    }
    const size_t base = output.size();
    output.resize_and_overwrite(base + totalSize, [&](char* buf, size_t) {
        char* p = buf + base;
        writeFixed32(p, static_cast<uint32_t>(ops_.size()));
        p += 4;
        for (const auto& op : ops_) {
            *p++ = static_cast<char>(op.type);
            const uint32_t klen = static_cast<uint32_t>(op.key.size());
            writeFixed32(p, klen);
            p += 4;
            if (klen > 0) {
                std::memcpy(p, op.key.data(), klen);
                p += klen;
            }
            if (op.type == OpType::Put) {
                const uint32_t vlen = static_cast<uint32_t>(op.value.size());
                writeFixed32(p, vlen);
                p += 4;
                if (vlen > 0) {
                    std::memcpy(p, op.value.data(), vlen);
                    p += vlen;
                }
            }
        }
        return base + totalSize;
    });
}

IndexWriteBatch IndexWriteBatch::deserializeFrom(std::string_view data) {
    IndexWriteBatch batch;
    if (data.size() < 4) {
        throw std::runtime_error("WriteBatch: data too short for op count");
    }

    const char* p = data.data();
    const char* end = data.data() + data.size();

    uint32_t count = readFixed32(p);
    p += 4;

    for (uint32_t i = 0; i < count; ++i) {
        if (p >= end)
            throw std::runtime_error("WriteBatch: truncated at op type");

        auto type = static_cast<IndexWriteBatch::OpType>(*p);
        ++p;

        if (type != OpType::Put && type != OpType::Delete)
            throw std::runtime_error("WriteBatch: invalid op type");

        if (p + 4 > end)
            throw std::runtime_error("WriteBatch: truncated at key length");
        uint32_t keyLen = readFixed32(p);
        p += 4;

        if (p + keyLen > end)
            throw std::runtime_error("WriteBatch: truncated at key data");
        std::string key(p, keyLen);
        p += keyLen;

        if (type == OpType::Put) {
            if (p + 4 > end)
                throw std::runtime_error("WriteBatch: truncated at value length");
            uint32_t valLen = readFixed32(p);
            p += 4;
            if (p + valLen > end)
                throw std::runtime_error("WriteBatch: truncated at value data");
            batch.put(std::move(key), std::string(p, valLen));
            p += valLen;
        } else {
            batch.remove(std::move(key));
        }
    }

    return batch;
}

}  // namespace timestar::index
