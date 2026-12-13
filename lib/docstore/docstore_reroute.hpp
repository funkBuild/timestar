#pragma once

// Re-routing the document store when the shard count changes.
//
// A partition's owner is `vshard % shardCount`, so a different shard count
// moves most partitions. The time-series index can be rebuilt from TSM files
// after a rebalance; documents have no other source, so every entry is copied
// to its new owner here. Every physical key carries its virtual shard (see
// docstore_keys.hpp), so this is a streaming copy: no key is rehashed and no
// value is interpreted.
//
// Runs once, on one shard, before any DocStore is started, as a step of
// ShardRebalancer::execute(): it reads the old layout's directories and
// writes SSTables into the new layout's staging directories, which the
// rebalancer's own cutover then renames into place. A crash before the
// cutover discards the staging directories and the whole rebalance starts
// again from the untouched old layout.

#include <cstdint>
#include <functional>
#include <seastar/core/future.hh>
#include <string>

namespace timestar::docstore {

struct RerouteStats {
    uint64_t entries = 0;
    uint64_t bytes = 0;
    unsigned sourceShards = 0;  // old shards that had a document store
};

// oldDir(s) / newDir(s) give the docstore directory of old shard s and of new
// shard s's staging area. Missing old directories are skipped.
seastar::future<RerouteStats> rerouteDocStore(std::function<std::string(unsigned)> oldDir,
                                              std::function<std::string(unsigned)> newDir, unsigned oldShardCount,
                                              unsigned newShardCount);

}  // namespace timestar::docstore
