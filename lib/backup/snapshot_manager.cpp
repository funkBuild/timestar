#include "snapshot_manager.hpp"

#include "doc_store.hpp"
#include "engine.hpp"
#include "logger.hpp"
#include "s3_sigv4.hpp"
#include "shard_count.hpp"
#include "timestar/version.hpp"

#include <glaze/json.hpp>

#include <algorithm>
#include <chrono>
#include <ctime>
#include <filesystem>
#include <random>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/defer.hh>

namespace timestar::backup {

namespace {

namespace fs = std::filesystem;

std::string formatUtcIso8601(std::time_t t) {
    std::tm tmUtc{};
    gmtime_r(&t, &tmUtc);
    char buf[32];
    std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tmUtc);
    return std::string(buf);
}

std::string nowUtcIso8601() {
    auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    return formatUtcIso8601(now);
}

seastar::future<std::string> readWholeFileDma(const std::string& path) {
    auto f = co_await seastar::open_file_dma(path, seastar::open_flags::ro);
    std::string out;
    std::exception_ptr ex;
    try {
        uint64_t sz = co_await f.size();
        if (sz > 0) {
            auto buf = co_await f.dma_read_bulk<char>(0, sz);
            out.assign(buf.get(), buf.size());
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await f.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    co_return out;
}

seastar::future<> downloadOneFile(S3Client& client, std::string s3Key, std::string dstPath, std::string expectedSha,
                                  seastar::semaphore_units<> units) {
    (void)units;
    (void)co_await client.getFile(s3Key, dstPath, expectedSha);
}

SnapshotJobStatus statusFromManifest(const SnapshotManifest& m, const std::string& localPath, bool localPresent) {
    SnapshotJobStatus st;
    st.snapshot_id = m.snapshot_id;
    st.state = "completed";
    st.created_at_utc = m.created_at_utc;
    st.shard_count = m.shard_count;
    st.components = m.components;
    st.file_count = m.files.size();
    st.total_bytes = m.total_bytes;
    st.local_present = localPresent;
    st.local_path = localPresent ? localPath : "";
    for (const auto& f : m.files) {
        if (!f.s3_key.empty()) {
            st.uploaded = true;
            break;
        }
    }
    return st;
}

}  // namespace

SnapshotManager::SnapshotManager(seastar::sharded<Engine>* engine, seastar::sharded<docstore::DocStore>* docstore)
    : engine_(engine), docstore_(docstore) {}

SnapshotManager::~SnapshotManager() {
    scheduledTimer_.cancel();
}

bool SnapshotManager::isValidSnapshotId(std::string_view id) noexcept {
    if (id.empty() || id.size() > 64) {
        return false;
    }
    if (id == "." || id == ".." || id.find("..") != std::string_view::npos) {
        return false;
    }
    for (char c : id) {
        bool ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
                  c == '.';
        if (!ok) {
            return false;
        }
    }
    return true;
}

bool SnapshotManager::isSafeRelativePath(std::string_view relPath) noexcept {
    if (relPath.empty() || relPath.front() == '/' || relPath.find('\\') != std::string_view::npos) {
        return false;
    }
    size_t pos = 0;
    while (pos < relPath.size()) {
        auto slash = relPath.find('/', pos);
        std::string_view seg =
            (slash == std::string_view::npos) ? relPath.substr(pos) : relPath.substr(pos, slash - pos);
        if (seg.empty() || seg == "." || seg == "..") {
            return false;
        }
        if (slash == std::string_view::npos) {
            break;
        }
        pos = slash + 1;
    }
    return true;
}

std::string SnapshotManager::generateSnapshotId() {
    auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    std::string ts = formatAmzDate(now);
    thread_local std::mt19937_64 rng{std::random_device{}()};
    uint32_t suffix = static_cast<uint32_t>(rng() & 0xFFFFFFFFULL);
    static constexpr char kHex[] = "0123456789abcdef";
    std::string hex(8, '0');
    for (int i = 7; i >= 0; --i) {
        hex[static_cast<size_t>(i)] = kHex[suffix & 0xFU];
        suffix >>= 4;
    }
    return ts + "-" + hex;
}

std::string SnapshotManager::resolveSnapshotDir() {
    const auto& configured = timestar::config().backup.snapshot_dir;
    if (!configured.empty()) {
        std::string dir = configured;
        while (dir.size() > 1 && dir.back() == '/') {
            dir.pop_back();
        }
        return dir;
    }
    std::string root = timestar::dataRootPath();
    if (root == "/") {
        return "/.snapshots";
    }
    return root + "/.snapshots";
}

BackupS3Config SnapshotManager::mergeS3Config(const BackupS3Config& base,
                                              const std::optional<S3RequestOverrides>& overrides) {
    BackupS3Config merged = base;
    if (!overrides.has_value()) {
        return merged;
    }
    const auto& ov = *overrides;
    if (ov.bucket)
        merged.bucket = *ov.bucket;
    if (ov.prefix)
        merged.prefix = *ov.prefix;
    if (ov.region)
        merged.region = *ov.region;
    if (ov.endpoint)
        merged.endpoint = *ov.endpoint;
    const bool overrodeStaticKeys = ov.access_key_id.has_value() || ov.secret_access_key.has_value();
    if (overrodeStaticKeys) {
        // Never mix a caller-supplied half-key with global credentials or a global STS token.
        merged.access_key_id = ov.access_key_id.value_or(std::string{});
        merged.secret_access_key = ov.secret_access_key.value_or(std::string{});
    }
    if (ov.session_token) {
        merged.session_token = *ov.session_token;
    } else if (overrodeStaticKeys) {
        merged.session_token.clear();
    }
    if (ov.credential_provider) {
        merged.credential_provider = *ov.credential_provider;
    } else if (overrodeStaticKeys && !merged.access_key_id.empty() && !merged.secret_access_key.empty()) {
        // If the caller supplied explicit static keys without overriding credential_provider,
        // use those keys rather than silently signing with global ECS/IMDS IAM credentials.
        merged.credential_provider = "static";
    }
    if (ov.path_style)
        merged.path_style = *ov.path_style;
    if (ov.verify_tls)
        merged.verify_tls = *ov.verify_tls;
    if (ov.max_concurrency && *ov.max_concurrency > 0)
        merged.max_concurrency = *ov.max_concurrency;
    if (ov.max_retries)
        merged.max_retries = *ov.max_retries;
    if (ov.multipart_threshold_bytes && *ov.multipart_threshold_bytes > 0)
        merged.multipart_threshold_bytes = *ov.multipart_threshold_bytes;
    if (ov.multipart_part_bytes && *ov.multipart_part_bytes >= 64ULL * 1024)
        merged.multipart_part_bytes = *ov.multipart_part_bytes;
    return merged;
}

seastar::future<> SnapshotManager::runScheduledBackupOnce() {
    try {
        CreateSnapshotRequest req;
        req.wait = true;
        auto status = co_await createSnapshot(req);
        timestar::backup_log.info("Scheduled backup '{}' completed (files={}, bytes={}, uploaded={}B, dedup={}B)",
                                  status.snapshot_id, status.file_count, status.total_bytes, status.bytes_uploaded,
                                  status.bytes_deduplicated);
        const uint32_t retain = timestar::config().backup.scheduled_retain_local;
        if (!timestar::config().backup.delete_local_after_upload && retain > 0) {
            co_await pruneOldLocalSnapshots(retain);
        }
    } catch (const std::exception& e) {
        timestar::backup_log.error("Scheduled backup failed: {}", e.what());
    }
}

void SnapshotManager::startScheduledBackups() {
    const uint32_t intervalSec = timestar::config().backup.scheduled_interval_seconds;
    if (intervalSec == 0) {
        return;
    }
    timestar::backup_log.info("Starting scheduled backups every {}s (s3 bucket: '{}')", intervalSec,
                              timestar::config().backup.s3.bucket);
    scheduledTimer_.set_callback([this] {
        if (stopping_ || activeJob_ || bgGate_.is_closed()) {
            return;
        }
        (void)seastar::with_gate(bgGate_, [this] {
            return runScheduledBackupOnce();
        }).handle_exception([](std::exception_ptr ep) {
            timestar::backup_log.error("Scheduled backup unhandled exception: {}", ep);
        });
    });
    scheduledTimer_.arm_periodic(std::chrono::seconds(intervalSec));
}

seastar::future<> SnapshotManager::stop() {
    stopping_ = true;
    scheduledTimer_.cancel();
    if (!shutdownAbort_.abort_requested()) {
        shutdownAbort_.request_abort();
    }
    if (!bgGate_.is_closed()) {
        co_await bgGate_.close();
    }
}

void SnapshotManager::pruneJobsHistory() noexcept {
    while (jobs_.size() > kMaxTrackedJobs) {
        auto oldest = jobs_.end();
        for (auto it = jobs_.begin(); it != jobs_.end(); ++it) {
            if (activeJob_ && it->first == activeSnapshotId_) {
                continue;
            }
            if (oldest == jobs_.end() || it->second.created_at_utc < oldest->second.created_at_utc) {
                oldest = it;
            }
        }
        if (oldest == jobs_.end()) {
            break;
        }
        jobs_.erase(oldest);
    }
}

seastar::future<SnapshotJobStatus> SnapshotManager::createSnapshot(const CreateSnapshotRequest& req) {
    if (stopping_) {
        throw std::runtime_error("SnapshotManager is shutting down");
    }
    if (activeJob_) {
        throw SnapshotBusyException("A snapshot or S3 upload is already in progress");
    }

    const std::string snapshotId = (req.id && !req.id->empty()) ? *req.id : generateSnapshotId();
    if (!isValidSnapshotId(snapshotId)) {
        throw std::invalid_argument("Invalid snapshot id '" + snapshotId +
                                    "' (must match [A-Za-z0-9._-]{1,64} without '..')");
    }

    bool includeTsdb = false;
    bool includeDocstore = false;
    if (!req.components || req.components->empty()) {
        includeTsdb = (engine_ != nullptr);
        includeDocstore = (docstore_ != nullptr);
    } else {
        for (const auto& c : *req.components) {
            if (c == "all") {
                includeTsdb = (engine_ != nullptr);
                includeDocstore = (docstore_ != nullptr);
            } else if (c == "tsdb") {
                if (!engine_) {
                    throw std::invalid_argument("Component 'tsdb' requested but Engine is not available");
                }
                includeTsdb = true;
            } else if (c == "docstore") {
                if (!docstore_) {
                    throw std::invalid_argument("Component 'docstore' requested but DocStore is not available");
                }
                includeDocstore = true;
            } else {
                throw std::invalid_argument("Unknown snapshot component '" + c +
                                            "' (expected 'tsdb', 'docstore', or 'all')");
            }
        }
    }
    if (!includeTsdb && !includeDocstore) {
        throw std::invalid_argument("No enabled storage components selected for snapshot");
    }

    const BackupS3Config s3Cfg = mergeS3Config(timestar::config().backup.s3, req.s3);
    const bool doUpload = req.upload.has_value() ? *req.upload : !s3Cfg.bucket.empty();
    if (doUpload && s3Cfg.bucket.empty()) {
        throw std::invalid_argument(
            "S3 upload requested but no bucket configured (set backup.s3.bucket, TIMESTAR_BACKUP_S3_BUCKET, or "
            "request s3.bucket)");
    }
    if (doUpload) {
        if (!s3Cfg.access_key_id.empty() && s3Cfg.secret_access_key.empty()) {
            throw std::invalid_argument("s3.secret_access_key must be provided with s3.access_key_id");
        }
        if (s3Cfg.access_key_id.empty() && !s3Cfg.secret_access_key.empty()) {
            throw std::invalid_argument("s3.access_key_id must be provided with s3.secret_access_key");
        }
        if (!isValidCredentialProviderName(s3Cfg.credential_provider)) {
            throw std::invalid_argument("Invalid s3.credential_provider '" + s3Cfg.credential_provider +
                                        "' (expected 'auto', 'static', 'ecs', 'imds', or 'anonymous')");
        }
        if (s3Cfg.credential_provider == "static" && (s3Cfg.access_key_id.empty() || s3Cfg.secret_access_key.empty())) {
            throw std::invalid_argument(
                "s3.credential_provider='static' requires both s3.access_key_id and s3.secret_access_key");
        }
        // Validate endpoint URL eagerly before touching disk.
        (void)resolveS3Endpoint(s3Cfg);
    }

    const bool flush = req.flush.value_or(true);
    const bool wait = req.wait.value_or(true);
    const bool deleteLocal =
        req.delete_local.value_or(doUpload ? timestar::config().backup.delete_local_after_upload : false);

    const std::string snapRoot = resolveSnapshotDir();
    const std::string snapDir = snapRoot + "/" + snapshotId;
    if (co_await seastar::file_exists(snapDir)) {
        throw std::invalid_argument("Local snapshot '" + snapshotId + "' already exists");
    }

    activeJob_ = true;
    activeSnapshotId_ = snapshotId;
    auto releaseActive = seastar::defer([this]() noexcept {
        activeJob_ = false;
        activeSnapshotId_.clear();
        pruneJobsHistory();
    });

    SnapshotJobStatus& job = jobs_[snapshotId];
    job = SnapshotJobStatus{};
    job.snapshot_id = snapshotId;
    job.state = "snapshotting";
    job.created_at_utc = nowUtcIso8601();
    job.shard_count = static_cast<uint32_t>(timestar::shardCount());
    if (includeTsdb)
        job.components.push_back("tsdb");
    if (includeDocstore)
        job.components.push_back("docstore");
    job.local_path = snapDir;
    if (doUpload) {
        job.s3_bucket = s3Cfg.bucket;
    }

    SnapshotManifest manifest;
    std::exception_ptr captureEx;
    try {
        manifest = co_await captureLocalSnapshot(snapshotId, snapDir, includeTsdb, includeDocstore, flush, job);
        job.local_present = true;
    } catch (const std::exception& e) {
        captureEx = std::current_exception();
        job.state = "failed";
        job.error = e.what();
        job.completed_at_utc = nowUtcIso8601();
    }
    if (captureEx) {
        co_await removeDirectoryTree(snapDir);
        std::rethrow_exception(captureEx);
    }

    if (!doUpload) {
        job.state = "completed";
        job.completed_at_utc = nowUtcIso8601();
        co_return job;
    }

    if (wait) {
        co_await uploadSnapshotToS3(snapshotId, snapDir, std::move(manifest), s3Cfg, deleteLocal);
        co_return jobs_[snapshotId];
    }

    // Async background S3 upload: transfer ownership of activeJob_ to the background task.
    job.state = "uploading";
    releaseActive.cancel();
    auto snapshotCopy = job;
    (void)seastar::with_gate(bgGate_, [this, snapshotId, snapDir, manifest = std::move(manifest), s3Cfg,
                                       deleteLocal]() mutable {
        return runAsyncUpload(std::move(snapshotId), std::move(snapDir), std::move(manifest), std::move(s3Cfg),
                              deleteLocal);
    }).handle_exception([snapshotId](std::exception_ptr ep) {
        timestar::backup_log.error("Async S3 upload task '{}' terminated abnormally: {}", snapshotId, ep);
    });

    co_return snapshotCopy;
}

seastar::future<> SnapshotManager::runAsyncUpload(std::string snapshotId, std::string snapshotDir,
                                                  SnapshotManifest manifest, BackupS3Config s3Cfg, bool deleteLocal) {
    auto guard = seastar::defer([this]() noexcept {
        activeJob_ = false;
        activeSnapshotId_.clear();
        pruneJobsHistory();
    });
    try {
        co_await uploadSnapshotToS3(std::move(snapshotId), std::move(snapshotDir), std::move(manifest),
                                    std::move(s3Cfg), deleteLocal);
    } catch (const std::exception& e) {
        timestar::backup_log.error("Async S3 upload failed: {}", e.what());
    }
}

seastar::future<> SnapshotManager::uploadOneFile(S3Client& client, SnapshotJobStatus& job, SnapshotFileRecord rec,
                                                 std::string localPath, std::string cacheKey,
                                                 seastar::semaphore_units<> units) {
    (void)units;
    if (rec.immutable) {
        if (knownRemoteBlobs_.contains(cacheKey)) {
            ++job.files_deduplicated;
            job.bytes_deduplicated += rec.size;
            co_return;
        }
        bool exists = co_await client.headObject(rec.s3_key);
        if (exists) {
            if (knownRemoteBlobs_.size() >= kMaxCacheEntries) {
                knownRemoteBlobs_.clear();
            }
            knownRemoteBlobs_.insert(cacheKey);
            ++job.files_deduplicated;
            job.bytes_deduplicated += rec.size;
            co_return;
        }
    }

    co_await client.putFile(rec.s3_key, localPath, rec.size, rec.sha256);
    if (rec.immutable) {
        if (knownRemoteBlobs_.size() >= kMaxCacheEntries) {
            knownRemoteBlobs_.clear();
        }
        knownRemoteBlobs_.insert(cacheKey);
    }
    ++job.files_uploaded;
    job.bytes_uploaded += rec.size;
}

seastar::future<SnapshotManifest> SnapshotManager::captureLocalSnapshot(const std::string& snapshotId,
                                                                        const std::string& snapshotDir,
                                                                        bool includeTsdb, bool includeDocstore,
                                                                        bool flush, SnapshotJobStatus& job) {
    co_await seastar::recursive_touch_directory(snapshotDir);

    const unsigned shards = timestar::shardCount();
    std::vector<std::vector<CapturedFile>> perShardFiles(shards);

    if (includeTsdb && engine_) {
        std::vector<seastar::future<std::vector<CapturedFile>>> futs;
        futs.reserve(shards);
        for (unsigned s = 0; s < shards; ++s) {
            futs.push_back(engine_->invoke_on(
                s, [snapshotDir, flush](Engine& eng) { return eng.snapshotShard(snapshotDir, flush); }));
        }
        auto shardResults = co_await seastar::when_all(futs.begin(), futs.end());
        std::exception_ptr firstErr;
        for (unsigned s = 0; s < shards; ++s) {
            if (shardResults[s].failed()) {
                auto ep = shardResults[s].get_exception();
                if (!firstErr) {
                    firstErr = ep;
                }
            } else {
                auto files = shardResults[s].get();
                for (auto& f : files) {
                    perShardFiles[s].push_back(std::move(f));
                }
            }
        }
        if (firstErr) {
            std::rethrow_exception(firstErr);
        }
    }

    if (includeDocstore && docstore_) {
        std::vector<seastar::future<std::vector<CapturedFile>>> futs;
        futs.reserve(shards);
        for (unsigned s = 0; s < shards; ++s) {
            futs.push_back(docstore_->invoke_on(
                s, [snapshotDir, flush](docstore::DocStore& ds) { return ds.snapshotShard(snapshotDir, flush); }));
        }
        auto shardResults = co_await seastar::when_all(futs.begin(), futs.end());
        std::exception_ptr firstErr;
        for (unsigned s = 0; s < shards; ++s) {
            if (shardResults[s].failed()) {
                auto ep = shardResults[s].get_exception();
                if (!firstErr) {
                    firstErr = ep;
                }
            } else {
                auto files = shardResults[s].get();
                for (auto& f : files) {
                    perShardFiles[s].push_back(std::move(f));
                }
            }
        }
        if (firstErr) {
            std::rethrow_exception(firstErr);
        }
    }

    // Copy root-level cluster/shard metadata so restoring onto a different CPU count
    // automatically triggers ShardRebalancer.
    std::vector<CapturedFile> allCaptured;
    const std::string dataRoot = timestar::dataRootPath();
    for (const char* rootFile : {"shard_count.meta", "placement.json"}) {
        std::string src = dataRoot + "/" + rootFile;
        if (co_await seastar::file_exists(src)) {
            uint64_t sz = co_await copyFileDma(src, snapshotDir + "/" + rootFile);
            allCaptured.push_back(CapturedFile{
                .relPath = rootFile,
                .component = "root",
                .shard = -1,
                .size = sz,
                .immutable = false,
            });
        }
    }

    for (auto& shardVec : perShardFiles) {
        for (auto& f : shardVec) {
            allCaptured.push_back(std::move(f));
        }
    }

    // Deterministic order for manifest readability and reproducible tests
    std::sort(allCaptured.begin(), allCaptured.end(),
              [](const CapturedFile& a, const CapturedFile& b) { return a.relPath < b.relPath; });

    job.state = "hashing";
    job.file_count = allCaptured.size();

    SnapshotManifest manifest;
    manifest.version = 1;
    manifest.timestar_version = timestar::VERSION;
    manifest.snapshot_id = snapshotId;
    manifest.created_at_utc = job.created_at_utc;
    manifest.shard_count = shards;
    manifest.components = job.components;
    manifest.files.reserve(allCaptured.size());

    co_await seastar::with_scheduling_group(backupGroup_, [this, &snapshotDir, &allCaptured, &manifest, &job] {
        return hashCapturedFiles(snapshotDir, allCaptured, manifest, job);
    });

    auto manifestJson = glz::write_json(manifest);
    if (!manifestJson.has_value()) {
        throw std::runtime_error("Failed to serialize snapshot manifest JSON");
    }
    co_await writeFileAtomicDma(snapshotDir + "/snapshot.json", manifestJson.value());

    timestar::backup_log.info("Captured local snapshot '{}' ({} files, {} bytes, {} shards)", snapshotId,
                              manifest.files.size(), manifest.total_bytes, manifest.shard_count);
    co_return manifest;
}

seastar::future<> SnapshotManager::hashCapturedFiles(const std::string& snapshotDir,
                                                     const std::vector<CapturedFile>& allCaptured,
                                                     SnapshotManifest& manifest, SnapshotJobStatus& job) {
    uint64_t totalBytes = 0;
    for (const auto& cf : allCaptured) {
        if (shutdownAbort_.abort_requested()) {
            throw seastar::abort_requested_exception();
        }
        std::string fullPath = snapshotDir + "/" + cf.relPath;
        std::string sha;

        // Immutable SSTables/TSM files are hardlinked from the live data dir; reuse
        // their cached SHA-256 when (dev, ino, size, mtime) matches to avoid re-reading
        // gigabytes of unchanged data on every incremental snapshot.
        std::optional<FileStatKey> statKey;
        if (cf.immutable) {
            statKey = co_await statFileKey(fullPath);
            if (statKey.has_value()) {
                auto it = inodeShaCache_.find(*statKey);
                if (it != inodeShaCache_.end()) {
                    sha = it->second;
                    ++inodeShaCacheHits_;
                }
            }
        }
        if (sha.empty()) {
            sha = co_await sha256FileDma(fullPath);
            if (statKey.has_value()) {
                if (inodeShaCache_.size() >= kMaxCacheEntries) {
                    inodeShaCache_.clear();
                }
                inodeShaCache_.emplace(*statKey, sha);
            }
        }

        totalBytes += cf.size;
        manifest.files.push_back(SnapshotFileRecord{
            .rel_path = cf.relPath,
            .component = cf.component,
            .shard = cf.shard,
            .size = cf.size,
            .sha256 = std::move(sha),
            .immutable = cf.immutable,
            .s3_key = {},
        });
        co_await seastar::coroutine::maybe_yield();
    }
    manifest.total_bytes = totalBytes;
    job.total_bytes = totalBytes;
}

seastar::future<> SnapshotManager::uploadSnapshotToS3(std::string snapshotId, std::string snapshotDir,
                                                      SnapshotManifest manifest, BackupS3Config s3Cfg,
                                                      bool deleteLocal) {
    return seastar::with_scheduling_group(
        backupGroup_, [this, snapshotId = std::move(snapshotId), snapshotDir = std::move(snapshotDir),
                       manifest = std::move(manifest), s3Cfg = std::move(s3Cfg), deleteLocal]() mutable {
            return uploadSnapshotToS3Impl(std::move(snapshotId), std::move(snapshotDir), std::move(manifest),
                                          std::move(s3Cfg), deleteLocal);
        });
}

std::shared_ptr<AwsCredentialsProvider> SnapshotManager::resolveCredentialsProvider(const BackupS3Config& s3Cfg) {
    // Reuse a cached provider across scheduled/manual snapshots whenever the credential
    // configuration matches exactly (so ECS/IMDS temporary credentials stay warm across snapshots).
    CachedCredsKey key{
        .provider = s3Cfg.credential_provider,
        .accessKeyId = s3Cfg.access_key_id,
        .secretAccessKey = s3Cfg.secret_access_key,
        .sessionToken = s3Cfg.session_token,
    };
    if (cachedCredsProvider_ && cachedCredsKey_.has_value() && *cachedCredsKey_ == key) {
        return cachedCredsProvider_;
    }

    AwsCredentialsOptions opts;
    opts.provider = s3Cfg.credential_provider;
    opts.staticAccessKeyId = s3Cfg.access_key_id;
    opts.staticSecretAccessKey = s3Cfg.secret_access_key;
    opts.staticSessionToken = s3Cfg.session_token;
    // Always verify TLS on HTTPS credential endpoints even if the S3 endpoint uses self-signed certs.
    opts.verifyTls = true;
    auto provider = std::make_shared<AwsCredentialsProvider>(std::move(opts), &shutdownAbort_);

    // Only cache when matching the global default config so one-off per-request overrides
    // don't evict the scheduled backup credential cache.
    const auto& globalS3 = timestar::config().backup.s3;
    if (s3Cfg.credential_provider == globalS3.credential_provider && s3Cfg.access_key_id == globalS3.access_key_id &&
        s3Cfg.secret_access_key == globalS3.secret_access_key && s3Cfg.session_token == globalS3.session_token) {
        cachedCredsProvider_ = provider;
        cachedCredsKey_ = std::move(key);
    }
    return provider;
}

seastar::future<> SnapshotManager::uploadSnapshotToS3Impl(std::string snapshotId, std::string snapshotDir,
                                                          SnapshotManifest manifest, BackupS3Config s3Cfg,
                                                          bool deleteLocal) {
    SnapshotJobStatus& job = jobs_[snapshotId];
    job.state = "uploading";
    job.s3_bucket = s3Cfg.bucket;

    auto credsProvider = resolveCredentialsProvider(s3Cfg);
    S3Client client(s3Cfg, &shutdownAbort_, S3Client::kDefaultRequestTimeoutSec, S3Client::kDefaultStreamTimeoutSec,
                    std::move(credsProvider));
    bool clientInited = false;
    std::exception_ptr uploadEx;

    try {
        co_await client.init();
        clientInited = true;

        // Assign deterministic S3 keys:
        // - Immutable files (*.tsm, *.sst) -> <prefix>/blobs/<sha256> (content-addressed, deduped!)
        // - Mutable files (MANIFEST, *.wal, *.tombstone, root metadata) -> <prefix>/snapshots/<id>/<rel_path>
        for (auto& f : manifest.files) {
            if (f.immutable) {
                f.s3_key = client.prefixedKey("blobs/" + f.sha256);
            } else {
                f.s3_key = client.prefixedKey("snapshots/" + snapshotId + "/" + f.rel_path);
            }
        }

        // Deduplicate immutable blobs within this single snapshot so two identical files
        // don't race to PUT the exact same blob key simultaneously.
        std::unordered_set<std::string> scheduledBlobs;
        std::vector<size_t> uploadIndices;
        uploadIndices.reserve(manifest.files.size());
        for (size_t i = 0; i < manifest.files.size(); ++i) {
            const auto& f = manifest.files[i];
            if (f.immutable) {
                if (!scheduledBlobs.insert(f.s3_key).second) {
                    ++job.files_deduplicated;
                    job.bytes_deduplicated += f.size;
                    continue;
                }
            }
            uploadIndices.push_back(i);
        }

        // Upload concurrently bounded by s3Cfg.max_concurrency.
        seastar::semaphore concurrencySem(std::max<size_t>(1, s3Cfg.max_concurrency));
        std::vector<seastar::future<>> tasks;
        tasks.reserve(uploadIndices.size());

        const std::string cacheNamespace = s3Cfg.bucket + "|" + s3Cfg.endpoint + "|";

        for (size_t idx : uploadIndices) {
            auto units = co_await seastar::get_units(concurrencySem, 1);
            const SnapshotFileRecord rec = manifest.files[idx];
            const std::string localPath = snapshotDir + "/" + rec.rel_path;
            const std::string cacheKey = cacheNamespace + rec.s3_key;

            tasks.push_back(uploadOneFile(client, job, rec, localPath, cacheKey, std::move(units)));
        }

        auto results = co_await seastar::when_all(tasks.begin(), tasks.end());
        std::exception_ptr firstErr;
        for (auto& fut : results) {
            if (fut.failed()) {
                auto ep = fut.get_exception();
                if (!firstErr) {
                    firstErr = ep;
                }
            }
        }
        if (firstErr) {
            std::rethrow_exception(firstErr);
        }

        // Update local snapshot.json with populated s3_key fields, then upload
        // snapshot.json LAST as the atomic S3 commit marker.
        auto manifestJson = glz::write_json(manifest);
        if (!manifestJson.has_value()) {
            throw std::runtime_error("Failed to serialize final snapshot manifest JSON");
        }
        co_await writeFileAtomicDma(snapshotDir + "/snapshot.json", manifestJson.value());

        const std::string manifestS3Key = client.prefixedKey("snapshots/" + snapshotId + "/snapshot.json");
        co_await client.putBytes(manifestS3Key, manifestJson.value(), "application/json");

        job.uploaded = true;
        job.s3_manifest_key = manifestS3Key;
        job.state = "completed";
        job.completed_at_utc = nowUtcIso8601();

        timestar::backup_log.info(
            "Uploaded snapshot '{}' to s3://{}/{} (uploaded {} files / {}B, deduplicated {} files / {}B)", snapshotId,
            s3Cfg.bucket, manifestS3Key, job.files_uploaded, job.bytes_uploaded, job.files_deduplicated,
            job.bytes_deduplicated);
    } catch (const std::exception& e) {
        uploadEx = std::current_exception();
        job.state = "failed";
        job.error = e.what();
        job.completed_at_utc = nowUtcIso8601();
    } catch (...) {
        uploadEx = std::current_exception();
        job.state = "failed";
        job.error = "Unknown error during S3 upload";
        job.completed_at_utc = nowUtcIso8601();
    }

    if (clientInited) {
        co_await client.close();
    }

    // When deleteLocal is true, clean up the local hardlink directory even on upload
    // failure so repeated failed scheduled backups cannot pin compacted files and fill disk.
    if (deleteLocal) {
        co_await removeDirectoryTree(snapshotDir);
        job.local_present = false;
        job.local_path.clear();
    }

    if (uploadEx) {
        std::rethrow_exception(uploadEx);
    }
}

seastar::future<std::optional<SnapshotManifest>> SnapshotManager::readLocalManifest(
    const std::string& snapshotDir) const {
    const std::string manifestPath = snapshotDir + "/snapshot.json";
    if (!co_await seastar::file_exists(manifestPath)) {
        co_return std::nullopt;
    }
    std::string content = co_await readWholeFileDma(manifestPath);
    SnapshotManifest m;
    auto ec = glz::read_json(m, content);
    if (ec) {
        timestar::backup_log.warn("Failed to parse local snapshot manifest '{}': {}", manifestPath,
                                  glz::format_error(ec, content));
        co_return std::nullopt;
    }
    co_return m;
}

seastar::future<std::vector<SnapshotJobStatus>> SnapshotManager::listSnapshots(
    bool includeRemote, const std::optional<S3RequestOverrides>& s3Override) {
    std::map<std::string, SnapshotJobStatus> merged;
    for (const auto& [id, st] : jobs_) {
        merged[id] = st;
    }

    // Discover any local snapshots on disk (e.g., from before a restart).
    const std::string snapRoot = resolveSnapshotDir();
    std::vector<std::string> localDirs = co_await seastar::async([snapRoot] {
        std::vector<std::string> dirs;
        std::error_code ec;
        if (fs::exists(snapRoot, ec) && fs::is_directory(snapRoot, ec)) {
            for (const auto& entry : fs::directory_iterator(snapRoot, ec)) {
                if (entry.is_directory(ec)) {
                    dirs.push_back(entry.path().filename().string());
                }
            }
        }
        return dirs;
    });

    for (const auto& dirName : localDirs) {
        if (!isValidSnapshotId(dirName)) {
            continue;
        }
        const std::string fullDir = snapRoot + "/" + dirName;
        auto it = merged.find(dirName);
        if (it != merged.end()) {
            it->second.local_present = true;
            it->second.local_path = fullDir;
            continue;
        }
        auto m = co_await readLocalManifest(fullDir);
        if (m.has_value()) {
            merged[dirName] = statusFromManifest(*m, fullDir, true);
        }
    }

    if (includeRemote) {
        BackupS3Config s3Cfg = mergeS3Config(timestar::config().backup.s3, s3Override);
        if (s3Cfg.bucket.empty()) {
            throw std::invalid_argument("Remote snapshot listing requested but no S3 bucket configured");
        }
        S3Client client(s3Cfg, &shutdownAbort_, S3Client::kDefaultRequestTimeoutSec, S3Client::kDefaultStreamTimeoutSec,
                        resolveCredentialsProvider(s3Cfg));
        co_await client.init();
        std::exception_ptr ex;
        try {
            const std::string snapshotsPrefix = client.prefixedKey("snapshots") + "/";
            auto keys = co_await client.listKeys(snapshotsPrefix);
            const std::string suffix = "/snapshot.json";
            for (const auto& key : keys) {
                if (!key.starts_with(snapshotsPrefix) || !key.ends_with(suffix)) {
                    continue;
                }
                std::string snapId =
                    key.substr(snapshotsPrefix.size(), key.size() - snapshotsPrefix.size() - suffix.size());
                if (snapId.find('/') != std::string::npos || !isValidSnapshotId(snapId)) {
                    continue;
                }
                auto it = merged.find(snapId);
                if (it != merged.end()) {
                    it->second.uploaded = true;
                    it->second.s3_bucket = s3Cfg.bucket;
                    it->second.s3_manifest_key = key;
                } else {
                    SnapshotJobStatus remote;
                    remote.snapshot_id = snapId;
                    remote.state = "completed";
                    remote.uploaded = true;
                    remote.local_present = false;
                    remote.s3_bucket = s3Cfg.bucket;
                    remote.s3_manifest_key = key;
                    try {
                        std::string body = co_await client.getBytes(key);
                        SnapshotManifest m;
                        if (!glz::read_json(m, body)) {
                            remote.created_at_utc = m.created_at_utc;
                            remote.shard_count = m.shard_count;
                            remote.components = m.components;
                            remote.file_count = m.files.size();
                            remote.total_bytes = m.total_bytes;
                        }
                    } catch (const std::exception& e) {
                        timestar::backup_log.warn("Could not fetch remote manifest '{}': {}", key, e.what());
                    }
                    merged[snapId] = std::move(remote);
                }
            }
        } catch (...) {
            ex = std::current_exception();
        }
        co_await client.close();
        if (ex) {
            std::rethrow_exception(ex);
        }
    }

    std::vector<SnapshotJobStatus> result;
    result.reserve(merged.size());
    for (auto& [id, st] : merged) {
        result.push_back(std::move(st));
    }
    co_return result;
}

seastar::future<std::optional<SnapshotJobStatus>> SnapshotManager::getSnapshot(const std::string& snapshotId) {
    if (!isValidSnapshotId(snapshotId)) {
        co_return std::nullopt;
    }
    auto it = jobs_.find(snapshotId);
    if (it != jobs_.end()) {
        co_return it->second;
    }
    const std::string snapDir = resolveSnapshotDir() + "/" + snapshotId;
    auto m = co_await readLocalManifest(snapDir);
    if (!m.has_value()) {
        co_return std::nullopt;
    }
    co_return statusFromManifest(*m, snapDir, true);
}

seastar::future<bool> SnapshotManager::deleteSnapshot(const std::string& snapshotId, bool deleteRemote,
                                                      const std::optional<S3RequestOverrides>& s3Override) {
    if (!isValidSnapshotId(snapshotId)) {
        throw std::invalid_argument("Invalid snapshot id: " + snapshotId);
    }
    if (activeJob_ && snapshotId == activeSnapshotId_) {
        throw SnapshotBusyException("Cannot delete snapshot '" + snapshotId +
                                    "' while it is actively being created or uploaded");
    }

    bool deletedAnything = false;
    const std::string snapDir = resolveSnapshotDir() + "/" + snapshotId;
    if (co_await seastar::file_exists(snapDir)) {
        co_await removeDirectoryTree(snapDir);
        deletedAnything = true;
    }

    if (deleteRemote) {
        BackupS3Config s3Cfg = mergeS3Config(timestar::config().backup.s3, s3Override);
        if (s3Cfg.bucket.empty()) {
            throw std::invalid_argument("Remote snapshot delete requested but no S3 bucket configured");
        }
        S3Client client(s3Cfg, &shutdownAbort_, S3Client::kDefaultRequestTimeoutSec, S3Client::kDefaultStreamTimeoutSec,
                        resolveCredentialsProvider(s3Cfg));
        co_await client.init();
        std::exception_ptr ex;
        try {
            const std::string snapPrefix = client.prefixedKey("snapshots/" + snapshotId) + "/";
            auto keys = co_await client.listKeys(snapPrefix);
            for (const auto& k : keys) {
                co_await client.deleteObject(k);
                deletedAnything = true;
            }
        } catch (...) {
            ex = std::current_exception();
        }
        co_await client.close();
        if (ex) {
            std::rethrow_exception(ex);
        }
    }

    auto it = jobs_.find(snapshotId);
    if (it != jobs_.end()) {
        if (deleteRemote) {
            jobs_.erase(it);
        } else {
            it->second.local_present = false;
            it->second.local_path.clear();
            if (!it->second.uploaded) {
                jobs_.erase(it);
            }
        }
    }

    co_return deletedAnything;
}

seastar::future<> SnapshotManager::pruneOldLocalSnapshots(uint32_t retainCount) {
    const std::string snapRoot = resolveSnapshotDir();
    std::vector<std::string> dirs = co_await seastar::async([snapRoot] {
        std::vector<std::string> out;
        std::error_code ec;
        if (fs::exists(snapRoot, ec) && fs::is_directory(snapRoot, ec)) {
            for (const auto& entry : fs::directory_iterator(snapRoot, ec)) {
                if (entry.is_directory(ec)) {
                    out.push_back(entry.path().filename().string());
                }
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    });

    while (dirs.size() > retainCount) {
        std::string oldest = dirs.front();
        dirs.erase(dirs.begin());
        if (activeJob_ && oldest == activeSnapshotId_) {
            continue;
        }
        if (isValidSnapshotId(oldest)) {
            timestar::backup_log.info("Pruning old local snapshot '{}'", oldest);
            co_await removeDirectoryTree(snapRoot + "/" + oldest);
            if (auto it = jobs_.find(oldest); it != jobs_.end()) {
                it->second.local_present = false;
                it->second.local_path.clear();
            }
        }
    }
}

seastar::future<RestoreResult> SnapshotManager::restoreFromS3(const BackupS3Config& s3Cfg,
                                                              const std::string& snapshotIdOrLatest,
                                                              const std::string& targetDataDir, bool force) {
    if (s3Cfg.bucket.empty()) {
        throw std::invalid_argument("S3 bucket must be configured to restore from S3");
    }
    if (targetDataDir.empty()) {
        throw std::invalid_argument("Target data directory must not be empty");
    }

    // Refuse overwriting an existing non-empty data directory unless force == true.
    bool hasExistingData = co_await seastar::async([targetDataDir] {
        std::error_code ec;
        if (!fs::exists(targetDataDir, ec)) {
            return false;
        }
        for (const auto& entry : fs::directory_iterator(targetDataDir, ec)) {
            auto name = entry.path().filename().string();
            if (name.starts_with("shard_") || name == "shard_count.meta" || name == "placement.json") {
                return true;
            }
        }
        return false;
    });
    if (hasExistingData && !force) {
        throw std::runtime_error("Target data directory '" + targetDataDir +
                                 "' already contains TimeStar data; pass --force to overwrite");
    }

    S3Client client(s3Cfg);
    co_await client.init();

    RestoreResult result;
    result.target_dir = targetDataDir;
    std::string stagingDir;
    std::exception_ptr ex;

    try {
        std::string snapshotId = snapshotIdOrLatest;
        if (snapshotId.empty() || snapshotId == "latest") {
            const std::string snapshotsPrefix = client.prefixedKey("snapshots") + "/";
            auto keys = co_await client.listKeys(snapshotsPrefix);
            const std::string suffix = "/snapshot.json";
            std::vector<std::string> ids;
            for (const auto& k : keys) {
                if (k.starts_with(snapshotsPrefix) && k.ends_with(suffix)) {
                    std::string id =
                        k.substr(snapshotsPrefix.size(), k.size() - snapshotsPrefix.size() - suffix.size());
                    if (id.find('/') == std::string::npos && isValidSnapshotId(id)) {
                        ids.push_back(std::move(id));
                    }
                }
            }
            if (ids.empty()) {
                throw std::runtime_error("No snapshots found in s3://" + s3Cfg.bucket + "/" + snapshotsPrefix);
            }
            std::sort(ids.begin(), ids.end());
            snapshotId = ids.back();
            timestar::backup_log.info("Resolved latest S3 snapshot to '{}'", snapshotId);
        }

        if (!isValidSnapshotId(snapshotId)) {
            throw std::invalid_argument("Invalid snapshot id: " + snapshotId);
        }

        const std::string manifestKey = client.prefixedKey("snapshots/" + snapshotId + "/snapshot.json");
        std::string manifestText = co_await client.getBytes(manifestKey);

        SnapshotManifest manifest;
        auto ec = glz::read_json(manifest, manifestText);
        if (ec) {
            throw std::runtime_error("Failed to parse S3 snapshot manifest '" + manifestKey +
                                     "': " + glz::format_error(ec, manifestText));
        }
        if (manifest.version != 1) {
            throw std::runtime_error("Unsupported snapshot manifest version: " + std::to_string(manifest.version));
        }

        for (const auto& f : manifest.files) {
            if (!isSafeRelativePath(f.rel_path)) {
                throw std::runtime_error("Unsafe relative path in snapshot manifest: " + f.rel_path);
            }
            if (f.s3_key.empty()) {
                throw std::runtime_error("Missing s3_key in snapshot manifest for file: " + f.rel_path);
            }
        }

        co_await seastar::recursive_touch_directory(targetDataDir);
        stagingDir = targetDataDir + "/.restore_staging_" + snapshotId;
        if (co_await seastar::file_exists(stagingDir)) {
            co_await removeDirectoryTree(stagingDir);
        }
        co_await seastar::recursive_touch_directory(stagingDir);

        // Download every file concurrently with on-the-fly SHA-256 verification.
        seastar::semaphore concurrencySem(std::max<size_t>(1, s3Cfg.max_concurrency));
        std::vector<seastar::future<>> tasks;
        tasks.reserve(manifest.files.size());

        uint64_t totalRestoredBytes = 0;
        for (const auto& rec : manifest.files) {
            auto units = co_await seastar::get_units(concurrencySem, 1);
            std::string dstPath = stagingDir + "/" + rec.rel_path;
            totalRestoredBytes += rec.size;
            tasks.push_back(downloadOneFile(client, rec.s3_key, std::move(dstPath), rec.sha256, std::move(units)));
        }

        auto futures = co_await seastar::when_all(tasks.begin(), tasks.end());
        std::exception_ptr firstErr;
        for (auto& fut : futures) {
            if (fut.failed()) {
                auto ep = fut.get_exception();
                if (!firstErr) {
                    firstErr = ep;
                }
            }
        }
        if (firstErr) {
            std::rethrow_exception(firstErr);
        }

        // All files downloaded & verified! Now atomically promote staging into targetDataDir.
        co_await seastar::async([targetDataDir, stagingDir, force] {
            if (force) {
                std::error_code remEc;
                for (const auto& entry : fs::directory_iterator(targetDataDir, remEc)) {
                    auto name = entry.path().filename().string();
                    if (name.starts_with("shard_") || name == "shard_count.meta" || name == "placement.json") {
                        fs::remove_all(entry.path(), remEc);
                    }
                }
            }
            for (const auto& entry : fs::directory_iterator(stagingDir)) {
                auto dst = fs::path(targetDataDir) / entry.path().filename();
                if (fs::exists(dst)) {
                    fs::remove_all(dst);
                }
                fs::rename(entry.path(), dst);
            }
            fs::remove_all(stagingDir);
        });
        stagingDir.clear();

        result.snapshot_id = snapshotId;
        result.shard_count = manifest.shard_count;
        result.files_restored = manifest.files.size();
        result.bytes_restored = totalRestoredBytes;

        timestar::backup_log.info("Restored snapshot '{}' ({} files, {} bytes, {} shards) into '{}'", snapshotId,
                                  result.files_restored, result.bytes_restored, result.shard_count, targetDataDir);
    } catch (...) {
        ex = std::current_exception();
    }

    co_await client.close();
    if (!stagingDir.empty()) {
        co_await removeDirectoryTree(stagingDir);
    }
    if (ex) {
        std::rethrow_exception(ex);
    }
    co_return result;
}

}  // namespace timestar::backup
