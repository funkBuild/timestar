#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <seastar/core/future.hh>
#include <string>
#include <string_view>

namespace timestar::backup {

// Metadata for a single file captured during a shard snapshot.
struct CapturedFile {
    // Path relative to the snapshot directory (e.g. "shard_0/tsm/0_1.tsm" or
    // "shard_0/native_index/idx_000001.sst").
    std::string relPath;
    std::string component;  // "tsdb", "native_index", "docstore", "root"
    int shard = -1;         // -1 for root metadata files
    uint64_t size = 0;
    bool immutable = false;  // true for *.tsm and *.sst (content-addressed in S3)
};

// Async DMA file copy in 256 KiB chunks, yielding to the Seastar reactor between chunks.
// If maxBytes != npos, copies at most maxBytes from the start of srcPath.
// Returns the number of bytes copied.
seastar::future<uint64_t> copyFileDma(const std::string& srcPath, const std::string& dstPath,
                                      uint64_t maxBytes = std::numeric_limits<uint64_t>::max());

// Create a hardlink dstPath -> srcPath using seastar::link_file().
// If srcPath and dstPath reside on different filesystems (EXDEV), falls back to copyFileDma().
// Returns the file size in bytes.
seastar::future<uint64_t> hardlinkOrCopyFile(const std::string& srcPath, const std::string& dstPath);

// Identity key for caching SHA-256 hashes of immutable files across snapshots.
// Two hardlinks to the same unchanged immutable SSTable/TSM share (dev, ino, size, mtime).
struct FileStatKey {
    uint64_t dev = 0;
    uint64_t ino = 0;
    uint64_t size = 0;
    int64_t mtimeNs = 0;

    bool operator==(const FileStatKey&) const = default;
};

struct FileStatKeyHash {
    size_t operator()(const FileStatKey& k) const noexcept {
        uint64_t h = k.dev * 0x9e3779b97f4a7c15ULL;
        h ^= k.ino + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        h ^= k.size + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        h ^= static_cast<uint64_t>(k.mtimeNs) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        return static_cast<size_t>(h);
    }
};

// Async stat() returning (dev, ino, size, mtime) without blocking the reactor.
seastar::future<std::optional<FileStatKey>> statFileKey(const std::string& path);

// Compute SHA-256 of a local file asynchronously via Seastar DMA reads (256 KiB chunks).
seastar::future<std::string> sha256FileDma(const std::string& path);

// Atomically write an in-memory buffer to dstPath via <dstPath>.tmp + flush + rename + dir sync.
seastar::future<> writeFileAtomicDma(const std::string& dstPath, std::string_view content);

// Recursively remove a directory tree off the reactor thread (safe for snapshot cleanup).
seastar::future<> removeDirectoryTree(const std::string& dirPath);

}  // namespace timestar::backup
