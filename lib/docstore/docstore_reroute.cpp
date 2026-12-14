#include "docstore_reroute.hpp"

#include "docstore_keys.hpp"
#include "lsm_store.hpp"
#include "manifest.hpp"
#include "sstable.hpp"
#include "table_schema.hpp"
#include "timestar_config.hpp"

#include <filesystem>
#include <format>
#include <map>
#include <memory>
#include <optional>
#include <seastar/core/coroutine.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/log.hh>
#include <vector>

namespace timestar::docstore {

extern seastar::logger docstore_log;

namespace {

constexpr size_t kPageBytes = 8 * 1024 * 1024;

struct Target {
    std::string dir;
    std::unique_ptr<index::Manifest> manifest;
    std::optional<index::SSTableWriter> writer;
    uint64_t fileNumber = 0;
};

}  // namespace

seastar::future<RerouteStats> rerouteDocStore(std::function<std::string(unsigned)> oldDir,
                                              std::function<std::string(unsigned)> newDir, unsigned oldShardCount,
                                              unsigned newShardCount) {
    RerouteStats stats;
    if (newShardCount == 0) {
        co_return stats;
    }
    const auto& cfg = timestar::config().docstore;
    std::map<unsigned, Target> targets;

    for (unsigned oldShard = 0; oldShard < oldShardCount; ++oldShard) {
        const std::string source = std::filesystem::absolute(oldDir(oldShard)).string();
        const bool present = co_await seastar::async([&source] { return std::filesystem::exists(source); });
        if (!present) {
            continue;
        }
        ++stats.sourceShards;

        // Opening replays this shard's WAL into an SSTable, so the scan below
        // sees everything the old layout had acknowledged.
        index::LsmStore store(4 * 1024 * 1024);
        index::LsmOptions opts;
        opts.directory = source;
        opts.name = "docstore-reroute";
        opts.shardId = static_cast<int>(oldShard);
        opts.writeBufferSize = [] { return size_t{1} << 40; };
        opts.blockSize = [] { return static_cast<int>(timestar::config().docstore.block_size); };
        opts.bloomBitsPerKey = [] { return static_cast<int>(timestar::config().docstore.bloom_filter_bits); };
        opts.walSyncInterval = std::chrono::milliseconds(0);
        co_await store.open(std::move(opts));

        std::exception_ptr failure;
        try {
            std::string start;
            std::vector<unsigned> owners;
            while (true) {
                std::vector<std::pair<std::string, std::string>> page;
                size_t pageBytes = 0;
                co_await store.scanRange(start, std::string(), [&](std::string_view key, std::string_view value) {
                    page.emplace_back(std::string(key), std::string(value));
                    pageBytes += key.size() + value.size();
                    return pageBytes < kPageBytes;
                });
                if (page.empty()) {
                    break;
                }
                for (auto& [key, value] : page) {
                    // Table-store entries say where they go themselves (some go
                    // to every shard); everything else is routed by the virtual
                    // shard its key starts with.
                    if (!table::rerouteTableEntry(key, value, oldShard, newShardCount, owners)) {
                        const auto vshard = vshardOfKey(key);
                        if (!vshard) {
                            docstore_log.error(
                                "[REBALANCE] Skipping a document-store key with no virtual shard ({} bytes)",
                                key.size());
                            continue;
                        }
                        owners.assign(1, ownerShardOfVShard(*vshard, newShardCount));
                    }
                    for (const unsigned owner : owners) {
                        Target& target = targets[owner];
                        if (!target.manifest) {
                            target.dir = std::filesystem::absolute(newDir(owner)).string();
                            co_await seastar::async([&target] { std::filesystem::create_directories(target.dir); });
                            target.manifest =
                                std::make_unique<index::Manifest>(co_await index::Manifest::open(target.dir));
                        }
                        if (!target.writer) {
                            target.fileNumber = target.manifest->nextFileNumber();
                            target.writer.emplace(co_await index::SSTableWriter::create(
                                std::format("{}/idx_{:06}.sst", target.dir, target.fileNumber),
                                static_cast<int>(cfg.block_size), static_cast<int>(cfg.bloom_filter_bits), 3));
                        }
                        target.writer->add(key, value);
                        ++stats.entries;
                        stats.bytes += key.size() + value.size();
                        if (target.writer->flushAdvised()) {
                            co_await target.writer->flushPending();
                        }
                    }
                    if (seastar::need_preempt()) {
                        co_await seastar::coroutine::maybe_yield();
                    }
                }
                for (auto& [owner, target] : targets) {
                    if (target.writer) {
                        co_await target.writer->flushPending();
                    }
                }
                start = page.back().first;
                start.push_back('\0');
            }
            // Seal this source shard's files.
            for (auto& [owner, target] : targets) {
                if (!target.writer) {
                    continue;
                }
                auto meta = co_await target.writer->finish();
                meta.fileNumber = target.fileNumber;
                meta.level = 0;
                co_await target.manifest->addFile(meta);
                target.writer.reset();
            }
        } catch (...) {
            failure = std::current_exception();
        }
        co_await store.stopBackgroundSync();
        co_await store.closeFiles();
        if (failure) {
            for (auto& [owner, target] : targets) {
                if (target.writer) {
                    try {
                        co_await target.writer->abort();
                    } catch (...) {}
                    target.writer.reset();
                }
                if (target.manifest) {
                    try {
                        co_await target.manifest->close();
                    } catch (...) {}
                }
            }
            std::rethrow_exception(failure);
        }
    }

    for (auto& [owner, target] : targets) {
        if (target.manifest) {
            co_await target.manifest->writeSnapshot();
            co_await target.manifest->close();
        }
    }
    co_return stats;
}

}  // namespace timestar::docstore
