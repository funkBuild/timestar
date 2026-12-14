#include "http_backup_handler.hpp"

#include "http_auth.hpp"
#include "http_error.hpp"
#include "http_routes.hpp"
#include "logger.hpp"
#include "request_body.hpp"

#include <glaze/json.hpp>

#include <algorithm>
#include <seastar/core/coroutine.hh>
#include <seastar/core/smp.hh>

namespace timestar::http {

namespace {

constexpr size_t kMaxBackupRequestBodyBytes = 256 * 1024;

struct SnapshotListResponse {
    std::string status = "success";
    std::vector<backup::SnapshotJobStatus> snapshots;
};

struct SnapshotDeleteResponse {
    std::string status = "success";
    std::string snapshot_id;
    bool deleted = true;
};

std::string trimLeadingSlashes(std::string_view s) {
    while (!s.empty() && s.front() == '/') {
        s.remove_prefix(1);
    }
    while (!s.empty() && s.back() == '/') {
        s.remove_suffix(1);
    }
    return std::string(s);
}

}  // namespace

std::string HttpBackupHandler::extractSnapshotId(const seastar::http::request& req) {
    auto id = req.get_path_param("id");
    if (!id.empty()) {
        return trimLeadingSlashes(id);
    }
    return {};
}

bool HttpBackupHandler::parseBoolQueryParam(const seastar::http::request& req, std::string_view name) {
    if (!req.has_query_param(name)) {
        return false;
    }
    std::string val = std::string(req.get_query_param(name));
    std::transform(val.begin(), val.end(), val.begin(), ::tolower);
    return val == "true" || val == "1" || val == "yes";
}

seastar::future<std::unique_ptr<seastar::http::reply>> HttpBackupHandler::handleCreate(
    std::unique_ptr<seastar::http::request> req) {
    auto reply = std::make_unique<seastar::http::reply>();
    reply->set_content_type("application/json");

    if (!snapshotManagerPtr_) {
        reply->set_status(seastar::http::reply::status_type::service_unavailable);
        reply->_content = jsonError("Backup subsystem not initialized");
        co_return reply;
    }

    seastar::sstring body;
    auto bodyStatus = co_await readRequestBody(*req, kMaxBackupRequestBodyBytes, body);
    if (bodyStatus == BodyStatus::Incomplete) {
        replyIncompleteBody(*reply, WireFormat::Json);
        co_return reply;
    }
    if (bodyStatus == BodyStatus::TooLarge) {
        reply->set_status(seastar::http::reply::status_type::payload_too_large);
        reply->_content = jsonError("Request body too large");
        co_return reply;
    }

    backup::CreateSnapshotRequest snapReq;
    if (!body.empty()) {
        std::string_view trimmed(body.data(), body.size());
        while (!trimmed.empty() && (trimmed.front() == ' ' || trimmed.front() == '\t' || trimmed.front() == '\r' ||
                                    trimmed.front() == '\n')) {
            trimmed.remove_prefix(1);
        }
        if (!trimmed.empty()) {
            std::string bodyCopy(trimmed);
            auto ec = glz::read_json(snapReq, bodyCopy);
            if (ec) {
                reply->set_status(seastar::http::reply::status_type::bad_request);
                reply->_content = jsonError("Invalid JSON request body: " + glz::format_error(ec, bodyCopy));
                co_return reply;
            }
        }
    }

    try {
        auto status = co_await seastar::smp::submit_to(
            0,
            [mgrPtr = snapshotManagerPtr_,
             snapReq = std::move(snapReq)]() -> seastar::future<backup::SnapshotJobStatus> {
                if (!mgrPtr || !*mgrPtr) {
                    throw std::runtime_error("SnapshotManager not initialized");
                }
                return (*mgrPtr)->createSnapshot(snapReq);
            });

        if (status.state == "uploading" || status.state == "snapshotting" || status.state == "hashing") {
            reply->set_status(seastar::http::reply::status_type::accepted);
        } else {
            reply->set_status(seastar::http::reply::status_type::ok);
        }
        reply->_content = glz::write_json(status).value_or("{}");
    } catch (const backup::SnapshotBusyException& e) {
        reply->set_status(seastar::http::reply::status_type::conflict);
        reply->_content = jsonError(e.what());
    } catch (const std::invalid_argument& e) {
        reply->set_status(seastar::http::reply::status_type::bad_request);
        reply->_content = jsonError(e.what());
    } catch (const std::exception& e) {
        timestar::backup_log.error("POST /admin/snapshots failed: {}", e.what());
        reply->set_status(seastar::http::reply::status_type::internal_server_error);
        reply->_content = jsonError(e.what());
    }

    co_return reply;
}

seastar::future<std::unique_ptr<seastar::http::reply>> HttpBackupHandler::handleList(
    std::unique_ptr<seastar::http::request> req) {
    auto reply = std::make_unique<seastar::http::reply>();
    reply->set_content_type("application/json");

    if (!snapshotManagerPtr_) {
        reply->set_status(seastar::http::reply::status_type::service_unavailable);
        reply->_content = jsonError("Backup subsystem not initialized");
        co_return reply;
    }

    const bool includeRemote = parseBoolQueryParam(*req, "remote");
    try {
        auto snapshots = co_await seastar::smp::submit_to(
            0,
            [mgrPtr = snapshotManagerPtr_, includeRemote]() -> seastar::future<std::vector<backup::SnapshotJobStatus>> {
                if (!mgrPtr || !*mgrPtr) {
                    throw std::runtime_error("SnapshotManager not initialized");
                }
                return (*mgrPtr)->listSnapshots(includeRemote);
            });

        SnapshotListResponse resp;
        resp.snapshots = std::move(snapshots);
        reply->set_status(seastar::http::reply::status_type::ok);
        reply->_content = glz::write_json(resp).value_or(R"({"status":"success","snapshots":[]})");
    } catch (const std::invalid_argument& e) {
        reply->set_status(seastar::http::reply::status_type::bad_request);
        reply->_content = jsonError(e.what());
    } catch (const std::exception& e) {
        timestar::backup_log.error("GET /admin/snapshots failed: {}", e.what());
        reply->set_status(seastar::http::reply::status_type::internal_server_error);
        reply->_content = jsonError(e.what());
    }

    co_return reply;
}

seastar::future<std::unique_ptr<seastar::http::reply>> HttpBackupHandler::handleGet(
    std::unique_ptr<seastar::http::request> req) {
    auto reply = std::make_unique<seastar::http::reply>();
    reply->set_content_type("application/json");

    if (!snapshotManagerPtr_) {
        reply->set_status(seastar::http::reply::status_type::service_unavailable);
        reply->_content = jsonError("Backup subsystem not initialized");
        co_return reply;
    }

    const std::string snapshotId = extractSnapshotId(*req);
    if (snapshotId.empty()) {
        co_return co_await handleList(std::move(req));
    }
    if (!backup::SnapshotManager::isValidSnapshotId(snapshotId)) {
        reply->set_status(seastar::http::reply::status_type::bad_request);
        reply->_content = jsonError("Invalid snapshot id");
        co_return reply;
    }

    try {
        auto status = co_await seastar::smp::submit_to(
            0,
            [mgrPtr = snapshotManagerPtr_, snapshotId]() -> seastar::future<std::optional<backup::SnapshotJobStatus>> {
                if (!mgrPtr || !*mgrPtr) {
                    throw std::runtime_error("SnapshotManager not initialized");
                }
                return (*mgrPtr)->getSnapshot(snapshotId);
            });

        if (!status.has_value()) {
            reply->set_status(seastar::http::reply::status_type::not_found);
            reply->_content = jsonError("Snapshot not found: " + snapshotId);
        } else {
            reply->set_status(seastar::http::reply::status_type::ok);
            reply->_content = glz::write_json(*status).value_or("{}");
        }
    } catch (const std::exception& e) {
        timestar::backup_log.error("GET /admin/snapshots/{} failed: {}", snapshotId, e.what());
        reply->set_status(seastar::http::reply::status_type::internal_server_error);
        reply->_content = jsonError(e.what());
    }

    co_return reply;
}

seastar::future<std::unique_ptr<seastar::http::reply>> HttpBackupHandler::handleDelete(
    std::unique_ptr<seastar::http::request> req) {
    auto reply = std::make_unique<seastar::http::reply>();
    reply->set_content_type("application/json");

    if (!snapshotManagerPtr_) {
        reply->set_status(seastar::http::reply::status_type::service_unavailable);
        reply->_content = jsonError("Backup subsystem not initialized");
        co_return reply;
    }

    const std::string snapshotId = extractSnapshotId(*req);
    if (!backup::SnapshotManager::isValidSnapshotId(snapshotId)) {
        reply->set_status(seastar::http::reply::status_type::bad_request);
        reply->_content = jsonError("Invalid snapshot id");
        co_return reply;
    }

    const bool deleteRemote = parseBoolQueryParam(*req, "remote");
    try {
        bool deleted = co_await seastar::smp::submit_to(
            0, [mgrPtr = snapshotManagerPtr_, snapshotId, deleteRemote]() -> seastar::future<bool> {
                if (!mgrPtr || !*mgrPtr) {
                    throw std::runtime_error("SnapshotManager not initialized");
                }
                return (*mgrPtr)->deleteSnapshot(snapshotId, deleteRemote);
            });

        if (!deleted) {
            reply->set_status(seastar::http::reply::status_type::not_found);
            reply->_content = jsonError("Snapshot not found: " + snapshotId);
        } else {
            SnapshotDeleteResponse resp;
            resp.snapshot_id = snapshotId;
            resp.deleted = true;
            reply->set_status(seastar::http::reply::status_type::ok);
            reply->_content = glz::write_json(resp).value_or(R"({"status":"success","deleted":true})");
        }
    } catch (const backup::SnapshotBusyException& e) {
        reply->set_status(seastar::http::reply::status_type::conflict);
        reply->_content = jsonError(e.what());
    } catch (const std::invalid_argument& e) {
        reply->set_status(seastar::http::reply::status_type::bad_request);
        reply->_content = jsonError(e.what());
    } catch (const std::exception& e) {
        timestar::backup_log.error("DELETE /admin/snapshots/{} failed: {}", snapshotId, e.what());
        reply->set_status(seastar::http::reply::status_type::internal_server_error);
        reply->_content = jsonError(e.what());
    }

    co_return reply;
}

void HttpBackupHandler::registerRoutes(seastar::httpd::routes& r, std::string_view authToken) {
    using op = seastar::httpd::operation_type;

    addJsonRoute(
        r, op::POST, "/admin/snapshots", authToken,
        [this](std::unique_ptr<seastar::http::request> req, std::unique_ptr<seastar::http::reply>)
            -> seastar::future<std::unique_ptr<seastar::http::reply>> { return handleCreate(std::move(req)); });

    addJsonRoute(r, op::GET, "/admin/snapshots", authToken,
                 [this](std::unique_ptr<seastar::http::request> req, std::unique_ptr<seastar::http::reply>)
                     -> seastar::future<std::unique_ptr<seastar::http::reply>> { return handleList(std::move(req)); });

    r.add(op::GET, seastar::httpd::url("/admin/snapshots").remainder("id"),
          new JsonDefaultHandler(wrapWithAuth(
              authToken,
              [this](std::unique_ptr<seastar::http::request> req, std::unique_ptr<seastar::http::reply>)
                  -> seastar::future<std::unique_ptr<seastar::http::reply>> { return handleGet(std::move(req)); })));

    r.add(op::DELETE, seastar::httpd::url("/admin/snapshots").remainder("id"),
          new JsonDefaultHandler(wrapWithAuth(
              authToken,
              [this](std::unique_ptr<seastar::http::request> req, std::unique_ptr<seastar::http::reply>)
                  -> seastar::future<std::unique_ptr<seastar::http::reply>> { return handleDelete(std::move(req)); })));

    timestar::http_log.info("Registered backup endpoints at /admin/snapshots (POST/GET/DELETE){}",
                            authToken.empty() ? "" : " (auth required)");
}

}  // namespace timestar::http
