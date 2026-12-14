#pragma once

#include "snapshot_manager.hpp"

#include <memory>
#include <seastar/core/future.hh>
#include <seastar/http/httpd.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>
#include <string_view>

namespace timestar::http {

// Admin HTTP endpoints for online snapshots and direct S3 backups:
//   POST   /admin/snapshots        - Trigger an online snapshot (and optional S3 upload)
//   GET    /admin/snapshots        - List local/tracked snapshots (?remote=true includes S3)
//   GET    /admin/snapshots/:id    - Inspect snapshot status / upload progress
//   DELETE /admin/snapshots/:id    - Delete local snapshot (?remote=true also deletes from S3)
//
// All SnapshotManager operations are dispatched to shard 0 via smp::submit_to(0, ...).
class HttpBackupHandler {
public:
    // snapshotManagerPtr points to the shard-0-owned SnapshotManager pointer.
    explicit HttpBackupHandler(std::unique_ptr<backup::SnapshotManager>* snapshotManagerPtr)
        : snapshotManagerPtr_(snapshotManagerPtr) {}

    void registerRoutes(seastar::httpd::routes& r, std::string_view authToken = "");

    seastar::future<std::unique_ptr<seastar::http::reply>> handleCreate(std::unique_ptr<seastar::http::request> req);
    seastar::future<std::unique_ptr<seastar::http::reply>> handleList(std::unique_ptr<seastar::http::request> req);
    seastar::future<std::unique_ptr<seastar::http::reply>> handleGet(std::unique_ptr<seastar::http::request> req);
    seastar::future<std::unique_ptr<seastar::http::reply>> handleDelete(std::unique_ptr<seastar::http::request> req);

private:
    static std::string extractSnapshotId(const seastar::http::request& req);
    static bool parseBoolQueryParam(const seastar::http::request& req, std::string_view name);

    std::unique_ptr<backup::SnapshotManager>* snapshotManagerPtr_ = nullptr;
};

}  // namespace timestar::http
