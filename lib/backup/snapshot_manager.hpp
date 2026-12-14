#pragma once

#include "s3_client.hpp"
#include "snapshot_io.hpp"
#include "timestar_config.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/timer.hh>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

class Engine;

namespace timestar::docstore {
class DocStore;
}

namespace timestar::backup {

class SnapshotBusyException : public std::runtime_error {
public:
    explicit SnapshotBusyException(const std::string& msg) : std::runtime_error(msg) {}
};

// One file entry inside snapshot.json.
struct SnapshotFileRecord {
    std::string rel_path;
    std::string component;
    int shard = -1;
    uint64_t size = 0;
    std::string sha256;
    bool immutable = false;
    std::string s3_key;
};

// Atomic commit manifest written locally as <snapshot_dir>/<id>/snapshot.json
// and uploaded LAST to S3 as <prefix>/snapshots/<id>/snapshot.json.
struct SnapshotManifest {
    uint32_t version = 1;
    std::string timestar_version;
    std::string snapshot_id;
    std::string created_at_utc;
    uint32_t shard_count = 1;
    std::vector<std::string> components;
    uint64_t total_bytes = 0;
    std::vector<SnapshotFileRecord> files;
};

// Optional per-request S3 overrides (credentials are never logged or echoed back).
struct S3RequestOverrides {
    std::optional<std::string> bucket;
    std::optional<std::string> prefix;
    std::optional<std::string> region;
    std::optional<std::string> endpoint;
    std::optional<std::string> access_key_id;
    std::optional<std::string> secret_access_key;
    std::optional<std::string> session_token;
    std::optional<std::string> credential_provider;
    std::optional<bool> path_style;
    std::optional<bool> verify_tls;
    std::optional<uint32_t> max_concurrency;
    std::optional<uint32_t> max_retries;
    std::optional<uint64_t> multipart_threshold_bytes;
    std::optional<uint64_t> multipart_part_bytes;
};

struct CreateSnapshotRequest {
    std::optional<std::string> id;
    std::optional<std::vector<std::string>> components;  // "tsdb", "docstore", "all"
    std::optional<bool> flush;
    std::optional<bool> upload;
    std::optional<bool> wait;
    std::optional<bool> delete_local;
    std::optional<S3RequestOverrides> s3;
};

struct SnapshotJobStatus {
    std::string snapshot_id;
    std::string state;  // "snapshotting" | "hashing" | "uploading" | "completed" | "failed"
    std::string created_at_utc;
    std::string completed_at_utc;
    uint32_t shard_count = 0;
    std::vector<std::string> components;
    uint64_t file_count = 0;
    uint64_t total_bytes = 0;
    uint64_t files_uploaded = 0;
    uint64_t bytes_uploaded = 0;
    uint64_t files_deduplicated = 0;
    uint64_t bytes_deduplicated = 0;
    bool uploaded = false;
    bool local_present = false;
    std::string local_path;
    std::string s3_bucket;
    std::string s3_manifest_key;
    std::string error;
};

struct RestoreResult {
    std::string snapshot_id;
    uint32_t shard_count = 0;
    uint64_t files_restored = 0;
    uint64_t bytes_restored = 0;
    std::string target_dir;
};

// Coordinates zero-downtime online snapshots across all shards and incremental
// content-addressed uploads to S3. Owned and executed on shard 0.
class SnapshotManager {
public:
    SnapshotManager(seastar::sharded<Engine>* engine, seastar::sharded<docstore::DocStore>* docstore = nullptr);
    ~SnapshotManager();

    SnapshotManager(const SnapshotManager&) = delete;
    SnapshotManager& operator=(const SnapshotManager&) = delete;

    // Configure the low-priority scheduling group used for SHA-256 hashing and S3 uploads
    // so backup CPU/I/O does not starve foreground HTTP and write traffic on shard 0.
    void setSchedulingGroup(seastar::scheduling_group sg) noexcept { backupGroup_ = sg; }

    // Number of immutable file SHA-256 computations avoided via the inode stat cache.
    uint64_t inodeShaCacheHits() const noexcept { return inodeShaCacheHits_; }

    // Start optional periodic scheduled backups if backup.scheduled_interval_seconds > 0.
    void startScheduledBackups();

    // Stop scheduled timer and wait for any in-flight background snapshot/upload to finish.
    seastar::future<> stop();

    // Create an online snapshot and optionally upload it to S3.
    // Throws SnapshotBusyException (409) if a snapshot/upload is already in progress,
    // or std::invalid_argument (400) for invalid snapshot ID or missing S3 bucket.
    seastar::future<SnapshotJobStatus> createSnapshot(const CreateSnapshotRequest& req);

    // List tracked/local snapshots and optionally remote snapshots stored in S3.
    seastar::future<std::vector<SnapshotJobStatus>> listSnapshots(
        bool includeRemote = false, const std::optional<S3RequestOverrides>& s3Override = std::nullopt);

    // Look up a snapshot by ID (checks in-memory job table and local snapshot_dir).
    seastar::future<std::optional<SnapshotJobStatus>> getSnapshot(const std::string& snapshotId);

    // Delete a snapshot locally and optionally delete its remote S3 manifest + mutable files
    // (content-addressed shared blobs are left intact so other snapshots remain valid).
    seastar::future<bool> deleteSnapshot(const std::string& snapshotId, bool deleteRemote = false,
                                         const std::optional<S3RequestOverrides>& s3Override = std::nullopt);

    // Restore a snapshot (or "latest") from S3 into targetDataDir with per-file SHA-256 verification.
    // Refuses to overwrite an existing non-empty data directory unless force == true.
    static seastar::future<RestoreResult> restoreFromS3(const BackupS3Config& s3Cfg,
                                                        const std::string& snapshotIdOrLatest,
                                                        const std::string& targetDataDir, bool force = false);

    // Helpers
    static BackupS3Config mergeS3Config(const BackupS3Config& base, const std::optional<S3RequestOverrides>& overrides);
    static std::string resolveSnapshotDir();
    static bool isValidSnapshotId(std::string_view id) noexcept;
    static bool isSafeRelativePath(std::string_view relPath) noexcept;
    static std::string generateSnapshotId();

private:
    seastar::future<SnapshotManifest> captureLocalSnapshot(const std::string& snapshotId,
                                                           const std::string& snapshotDir, bool includeTsdb,
                                                           bool includeDocstore, bool flush, SnapshotJobStatus& job);

    seastar::future<> hashCapturedFiles(const std::string& snapshotDir, const std::vector<CapturedFile>& allCaptured,
                                        SnapshotManifest& manifest, SnapshotJobStatus& job);

    seastar::future<> uploadSnapshotToS3(std::string snapshotId, std::string snapshotDir, SnapshotManifest manifest,
                                         BackupS3Config s3Cfg, bool deleteLocal);

    seastar::future<> uploadSnapshotToS3Impl(std::string snapshotId, std::string snapshotDir, SnapshotManifest manifest,
                                             BackupS3Config s3Cfg, bool deleteLocal);

    seastar::future<> uploadOneFile(S3Client& client, SnapshotJobStatus& job, SnapshotFileRecord rec,
                                    std::string localPath, std::string cacheKey, seastar::semaphore_units<> units);

    seastar::future<> runAsyncUpload(std::string snapshotId, std::string snapshotDir, SnapshotManifest manifest,
                                     BackupS3Config s3Cfg, bool deleteLocal);

    seastar::future<> runScheduledBackupOnce();

    std::shared_ptr<AwsCredentialsProvider> resolveCredentialsProvider(const BackupS3Config& s3Cfg);

    void pruneJobsHistory() noexcept;
    seastar::future<> pruneOldLocalSnapshots(uint32_t retainCount);
    seastar::future<std::optional<SnapshotManifest>> readLocalManifest(const std::string& snapshotDir) const;

    static constexpr size_t kMaxTrackedJobs = 256;
    static constexpr size_t kMaxCacheEntries = 100'000;

    seastar::sharded<Engine>* engine_ = nullptr;
    seastar::sharded<docstore::DocStore>* docstore_ = nullptr;
    seastar::scheduling_group backupGroup_ = seastar::default_scheduling_group();

    bool activeJob_ = false;
    std::string activeSnapshotId_;
    bool stopping_ = false;
    struct CachedCredsKey {
        std::string provider;
        std::string accessKeyId;
        std::string secretAccessKey;
        std::string sessionToken;
        bool operator==(const CachedCredsKey&) const = default;
    };

    seastar::abort_source shutdownAbort_;
    std::shared_ptr<AwsCredentialsProvider> cachedCredsProvider_;
    std::optional<CachedCredsKey> cachedCredsKey_;
    std::map<std::string, SnapshotJobStatus> jobs_;
    // Cache of "<bucket>|<endpoint>|<key>" blobs already confirmed in S3 during this process.
    std::unordered_set<std::string> knownRemoteBlobs_;
    // Cache of (dev, ino, size, mtime) -> sha256 for immutable *.tsm / *.sst files.
    std::unordered_map<FileStatKey, std::string, FileStatKeyHash> inodeShaCache_;
    uint64_t inodeShaCacheHits_ = 0;

    seastar::gate bgGate_;
    seastar::timer<seastar::lowres_clock> scheduledTimer_;
};

}  // namespace timestar::backup
