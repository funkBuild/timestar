#include "backup/snapshot_manager.hpp"
#include "config/timestar_config.hpp"
#include "core/engine.hpp"
#include "core/placement_table.hpp"
#include "docstore/doc_store.hpp"
#include "docstore/table_ops.hpp"
#include "http/content_negotiation.hpp"
#include "http/http_auth.hpp"
#include "http/http_backup_handler.hpp"
#include "http/http_delete_handler.hpp"
#include "http/http_derived_query_handler.hpp"
#include "http/http_docdb_handler.hpp"
#include "http/http_dynamodb_handler.hpp"
#include "http/http_kv_handler.hpp"
#include "http/http_metadata_handler.hpp"
#include "http/http_query_handler.hpp"
#include "http/http_retention_handler.hpp"
#include "http/http_stream_handler.hpp"
#include "http/http_write_handler.hpp"
#include "http/proto_converters.hpp"
#include "shard_count.hpp"
#include "storage/shard_rebalancer.hpp"
#include "timestar/version.hpp"
#include "utils/data_dir_lock.hpp"
#include "utils/json_escape.hpp"
#include "utils/logger.hpp"
#include "utils/stop_signal.hpp"

#include <atomic>
#include <cstring>
#include <filesystem>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/prometheus.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/http/function_handlers.hh>
#include <seastar/http/handlers.hh>
#include <seastar/http/httpd.hh>
#include <seastar/net/api.hh>
#include <seastar/util/backtrace.hh>
#include <seastar/util/defer.hh>
#include <sstream>
#include <vector>

using namespace seastar;
using namespace httpd;

// HttpServer class removed - using direct implementation in main()

// Global sharded engine - declared here so set_routes() can reference it.
// (Defined before set_routes, initialized in main.)
seastar::sharded<Engine> g_engine;

// Consecutive compaction failures on any one tier before /health reports
// "degraded". One failure can be transient; a run of them means the tier is
// wedged and its file count is growing without bound.
static constexpr uint64_t HEALTH_COMPACTION_FAILURE_THRESHOLD = 5;

// Per-shard stream handler pointer, used to call stop() during shutdown.
static thread_local timestar::http::HttpStreamHandler* g_streamHandler = nullptr;

// The document store (keyed tables + document collections). A separate
// sharded service with its own LSM per shard; started only when
// [docstore] enabled = true.
seastar::sharded<timestar::docstore::DocStore> g_docstore;
static std::atomic<bool> g_docstoreStarted{false};
// Per-shard document handler pointer, used to drain change-feed connections
// during shutdown.
static thread_local timestar::http::HttpDocDbHandler* g_docDbHandler = nullptr;

// Online snapshot & S3 backup manager — owned and accessed strictly on shard 0.
static std::unique_ptr<timestar::backup::SnapshotManager> g_snapshotManager;

// Readiness flag — set true after all engines are initialized.
// Used by /health for Kubernetes readiness probes.
static std::atomic<bool> g_ready{false};

// Auth token — set once before server start, read by all shards via set_routes().
// Empty string means auth is disabled (all requests pass through).
// Atomic pointer publication: the storage string is fully constructed before
// the pointer is stored with release ordering, and authToken() loads with
// acquire ordering — so other shards observing a non-null pointer also
// observe the completed storage initialization.
static std::string g_authTokenStorage;
static std::atomic<const std::string*> g_authToken{nullptr};

static const std::string& authToken() {
    static const std::string empty;
    auto* p = g_authToken.load(std::memory_order_acquire);
    return p ? *p : empty;
}

void set_routes(routes& r) {
    // Per-shard handler instances. Each handler's registerRoutes() captures
    // `this` in route lambdas, so the handler must outlive set_routes().
    // We store them in a thread_local vector so they are freed on process exit
    // (avoids ASAN leak reports while keeping shard-local memory ownership).
    static thread_local std::vector<std::unique_ptr<void, void (*)(void*)>> handlers;

    auto emplaceHandler = [&]<typename T>(T* ptr) {
        handlers.emplace_back(ptr, [](void* p) { delete static_cast<T*>(p); });
        return ptr;
    };

    // Simple test endpoints — passed directly to r.add() which takes exclusive
    // ownership.  Must NOT also go through emplaceHandler() (double-free).
    r.add(operation_type::GET, url("/test"),
          new function_handler([](const_req /*req*/) { return "Hello from TimeStar HTTP Server!"; }));

    r.add(operation_type::GET, url("/health"),
          new function_handler(
              [](std::unique_ptr<seastar::http::request> req,
                 std::unique_ptr<seastar::http::reply> rep) -> seastar::future<std::unique_ptr<seastar::http::reply>> {
                  auto resFmt = timestar::http::responseFormat(*req);
                  if (g_ready.load(std::memory_order_acquire)) {
                      // A tier that cannot merge is invisible until the server starts
                      // refusing writes: the production incident this guards against ran
                      // 15 minutes with /health saying "healthy" while compaction failed
                      // ~6x/second and the tier grew without bound. Report "degraded"
                      // once a tier has failed repeatedly, while still serving traffic
                      // (200) -- the data is readable, the store just isn't compacting.
                      const uint64_t worstFailures = g_engine.local().getMaxConsecutiveCompactionFailures();
                      const bool compactionStuck = worstFailures >= HEALTH_COMPACTION_FAILURE_THRESHOLD;

                      rep->set_status(seastar::http::reply::status_type::ok);
                      if (timestar::http::isProtobuf(resFmt)) {
                          rep->_content =
                              timestar::proto::formatHealthResponse(compactionStuck ? "degraded" : "healthy");
                      } else if (compactionStuck) {
                          rep->_content =
                              "{\"status\":\"degraded\",\"reason\":\"compaction_failing\",\"consecutive_failures\":" +
                              std::to_string(worstFailures) + "}";
                      } else {
                          rep->_content = "{\"status\":\"healthy\"}";
                      }
                  } else {
                      rep->set_status(seastar::http::reply::status_type::service_unavailable);
                      if (timestar::http::isProtobuf(resFmt)) {
                          rep->_content = timestar::proto::formatHealthResponse("starting");
                      } else {
                          rep->_content = "{\"status\":\"starting\"}";
                      }
                  }
                  timestar::http::setContentType(*rep, resFmt);
                  return seastar::make_ready_future<std::unique_ptr<seastar::http::reply>>(std::move(rep));
              },
              "json"));

    r.add(operation_type::GET, url("/version"),
          new function_handler(
              [](std::unique_ptr<seastar::http::request> req,
                 std::unique_ptr<seastar::http::reply> rep) -> seastar::future<std::unique_ptr<seastar::http::reply>> {
                  auto resFmt = timestar::http::responseFormat(*req);
                  rep->set_status(seastar::http::reply::status_type::ok);
                  if (timestar::http::isProtobuf(resFmt)) {
                      auto versionStr = fmt::format("{} ({}) built {} with {}", timestar::VERSION, timestar::GIT_COMMIT,
                                                    timestar::BUILD_TIME, timestar::COMPILER);
                      rep->_content = timestar::proto::formatStatusResponse("ok", versionStr);
                  } else {
                      rep->_content = sstring(fmt::format(
                          R"({{"version":"{}","git_commit":"{}","build_time":"{}","compiler":"{}"}})",
                          timestar::jsonEscape(timestar::VERSION), timestar::jsonEscape(timestar::GIT_COMMIT),
                          timestar::jsonEscape(timestar::BUILD_TIME), timestar::jsonEscape(timestar::COMPILER)));
                  }
                  timestar::http::setContentType(*rep, resFmt);
                  return seastar::make_ready_future<std::unique_ptr<seastar::http::reply>>(std::move(rep));
              },
              "json"));

    // Protected endpoints — when g_authToken is non-empty, each handler wraps
    // its routes with Bearer token authentication via wrapWithAuth().
    auto* writeHandler = emplaceHandler(new timestar::http::HttpWriteHandler(&g_engine));
    writeHandler->registerRoutes(r, authToken());

    auto* queryHandler = emplaceHandler(new timestar::http::HttpQueryHandler(&g_engine));
    queryHandler->registerRoutes(r, authToken());

    auto* deleteHandler = emplaceHandler(new timestar::http::HttpDeleteHandler(&g_engine));
    deleteHandler->registerRoutes(r, authToken());

    auto* metadataHandler = emplaceHandler(new timestar::http::HttpMetadataHandler(&g_engine));
    metadataHandler->registerRoutes(r, authToken());

    auto retentionHandlerPtr = std::make_shared<timestar::http::HttpRetentionHandler>(&g_engine);
    retentionHandlerPtr->registerRoutes(r, authToken());
    handlers.emplace_back(new std::shared_ptr<timestar::http::HttpRetentionHandler>(retentionHandlerPtr), [](void* p) {
        delete static_cast<std::shared_ptr<timestar::http::HttpRetentionHandler>*>(p);
    });

    auto* streamHandler = emplaceHandler(new timestar::http::HttpStreamHandler(&g_engine));
    streamHandler->registerRoutes(r, authToken());
    g_streamHandler = streamHandler;

    auto* derivedQueryHandler = emplaceHandler(new timestar::http::HttpDerivedQueryHandler(&g_engine));
    derivedQueryHandler->registerRoutes(r, authToken());

    auto* backupHandler = emplaceHandler(new timestar::http::HttpBackupHandler(&g_snapshotManager));
    backupHandler->registerRoutes(r, authToken());

    if (g_docstoreStarted.load(std::memory_order_acquire)) {
        auto* kvHandler = emplaceHandler(new timestar::http::HttpKvHandler(&g_docstore));
        kvHandler->registerRoutes(r, authToken());

        auto* docDbHandler = emplaceHandler(new timestar::http::HttpDocDbHandler(&g_docstore));
        docDbHandler->registerRoutes(r, authToken());
        g_docDbHandler = docDbHandler;

        auto* dynamoDbHandler = emplaceHandler(new timestar::http::HttpDynamoDbHandler(&g_docstore));
        dynamoDbHandler->registerRoutes(r, authToken());
    }

    r.add(operation_type::GET, url("/"), new function_handler([](const_req /*req*/) {
              return "{\"message\":\"TimeStar HTTP "
                     "Server\",\"endpoints\":[\"/test\",\"/health\",\"/write\",\"/query\",\"/delete\",\"/"
                     "measurements\",\"/"
                     "tags\",\"/fields\",\"/retention\",\"/subscribe\",\"/subscriptions\",\"/admin/snapshots\"]}";
          }));
}

int main(int argc, char** argv) {
    // Pre-scan argv for --version, --dump-config, --config before Seastar touches args.
    // This avoids Seastar complaining about unknown options.
    std::string configPath;
    bool dumpConfig = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--version") == 0) {
            std::cout << "TimeStar " << timestar::VERSION << " (" << timestar::GIT_COMMIT << ")"
                      << "\nBuilt: " << timestar::BUILD_TIME << "\nCompiler: " << timestar::COMPILER << std::endl;
            return 0;
        } else if (std::strcmp(argv[i], "--dump-config") == 0) {
            dumpConfig = true;
        } else if (std::strcmp(argv[i], "--config") == 0 && i + 1 < argc) {
            configPath = argv[i + 1];
        }
    }

    if (dumpConfig) {
        std::cout << timestar::dumpDefaultConfig();
        return 0;
    }

    // Support TIMESTAR_CONFIG_FILE env var as alternative to --config
    if (configPath.empty()) {
        if (auto envCfg = std::getenv("TIMESTAR_CONFIG_FILE")) {
            configPath = envCfg;
        }
    }

    // Load config file if specified, otherwise use defaults.
    timestar::TimestarConfig timestarConfig{};
    if (!configPath.empty()) {
        try {
            timestarConfig = timestar::loadConfigFile(configPath);
        } catch (const std::exception& e) {
            std::cerr << "Error: " << e.what() << std::endl;
            return 1;
        }
    }

    // Apply TIMESTAR_* environment variable overrides (env vars > config file > defaults)
    timestar::applyEnvironmentOverrides(timestarConfig);

    // Re-validate after env overrides (env vars may set invalid values)
    auto envErrors = timestarConfig.validate();
    if (!envErrors.empty()) {
        std::cerr << "Config validation errors after environment overrides:" << std::endl;
        for (const auto& e : envErrors) {
            std::cerr << "  - " << e << std::endl;
        }
        return 1;
    }

    timestar::setGlobalConfig(timestarConfig);

    seastar::app_template app;

    namespace bpo = boost::program_options;
    app.add_options()("port", bpo::value<uint16_t>()->default_value(timestarConfig.server.port), "HTTP server port")(
        "log-level", bpo::value<seastar::log_level>()->default_value(seastar::log_level::info),
        "Log level (error, warn, info, debug, trace)")("config", bpo::value<std::string>(), "Path to TOML config file")(
        "dump-config", "Print default config to stdout and exit")(
        "restore-from-s3", bpo::value<std::string>(),
        "Restore snapshot ID (or 'latest') from S3 into server.data_dir and exit")(
        "force", bpo::bool_switch()->default_value(false),
        "Allow --restore-from-s3 to overwrite an existing non-empty data directory");

    // Inject Seastar settings from TOML [seastar] section.
    // CLI args are already stored first, so bpo::store won't overwrite them.
    app.set_configuration_reader([&timestarConfig, &app](bpo::variables_map& vm) {
        const auto& ss = timestarConfig.seastar;
        if (ss.settings.empty())
            return;

        // Map TOML underscore keys to Seastar's hyphenated CLI option names.
        static const std::map<std::string, std::string> keyMap = {
            {"smp", "smp"},
            {"memory", "memory"},
            {"reserve_memory", "reserve-memory"},
            {"poll_mode", "poll-mode"},
            {"task_quota_ms", "task-quota-ms"},
            {"overprovisioned", "overprovisioned"},
            {"thread_affinity", "thread-affinity"},
            {"reactor_backend", "reactor-backend"},
            {"blocked_reactor_notify_ms", "blocked-reactor-notify-ms"},
            {"max_networking_io_control_blocks", "max-networking-io-control-blocks"},
            {"unsafe_bypass_fsync", "unsafe-bypass-fsync"},
            {"kernel_page_cache", "kernel-page-cache"},
            {"max_task_backlog", "max-task-backlog"},
            {"io_properties_file", "io-properties-file"},
        };

        std::ostringstream ini;
        for (const auto& [tomlKey, value] : ss.settings) {
            auto it = keyMap.find(tomlKey);
            if (it != keyMap.end()) {
                ini << it->second << "=" << value << "\n";
            }
        }

        std::string iniStr = ini.str();
        if (!iniStr.empty()) {
            std::istringstream iss(iniStr);
            bpo::store(bpo::parse_config_file(iss, app.get_conf_file_options_description()), vm);
        }
    });

    return app.run(argc, argv, [&] {
        return seastar::async([&] {
            auto& config = app.configuration();
            uint16_t port = config["port"].as<uint16_t>();
            auto log_level = config["log-level"].as<seastar::log_level>();

            // Initialize logging
            timestar::init_logging(log_level);
            timestar::http_log.info("Starting TimeStar {} ({}) built {} with {}", timestar::VERSION,
                                    timestar::GIT_COMMIT, timestar::BUILD_TIME, timestar::COMPILER);

            // Resolve the data root from [server] data_dir (default "." = CWD).
            // All shard directories (shard_N), placement.json and
            // shard_count.meta live under this directory.
            const std::string dataRoot = timestar::dataRootPath();
            std::filesystem::create_directories(dataRoot);
            timestar::http_log.info("Data directory: {}", std::filesystem::absolute(dataRoot).string());

            // Take an exclusive lock on the data directory before ANYTHING
            // touches it. The shard rebalancer below rewrites shard layout on a
            // CPU-count change, so a second instance starting here would
            // corrupt the first one's data rather than merely race it.
            //
            // Held for the lifetime of the process; the kernel releases it on
            // exit by any means, kill -9 included.
            static timestar::DataDirLock dataDirLock;
            try {
                dataDirLock.acquire(dataRoot);
            } catch (const std::exception& e) {
                timestar::http_log.error("{}", e.what());
                return 1;
            }

            // One-shot CLI restore mode: download and verify snapshot from S3, then exit.
            if (config.count("restore-from-s3")) {
                const std::string snapId = config["restore-from-s3"].as<std::string>();
                const bool force = config["force"].as<bool>();
                try {
                    timestar::backup_log.info("Restoring snapshot '{}' from S3 bucket '{}' into '{}'...", snapId,
                                              timestar::config().backup.s3.bucket, dataRoot);
                    auto res = timestar::backup::SnapshotManager::restoreFromS3(timestar::config().backup.s3, snapId,
                                                                                dataRoot, force)
                                   .get();
                    timestar::backup_log.info(
                        "Restore complete: snapshot='{}', shards={}, files={}, bytes={}, target='{}'", res.snapshot_id,
                        res.shard_count, res.files_restored, res.bytes_restored, res.target_dir);
                    return 0;
                } catch (const std::exception& e) {
                    timestar::backup_log.error("S3 restore failed: {}", e.what());
                    return 1;
                }
            }

            // Initialize virtual shard placement table (Phase 5)
            // Must be done BEFORE the rebalancer, which uses routeToCore().
            auto pt = timestar::PlacementTable::buildLocal(timestar::shardCount());
            timestar::setGlobalPlacement(std::move(pt));
            timestar::savePlacement(dataRoot + "/placement.json");

            // STEP 0: Check for shard rebalancing (CPU count change)
            {
                timestar::ShardRebalancer rebalancer(dataRoot);
                // Recover from any previously interrupted rebalance first
                rebalancer.recoverIfNeeded(timestar::shardCount()).get();

                if (rebalancer.isRebalanceNeeded(timestar::shardCount())) {
                    timestar::http_log.info("Shard count changed from {} to {}, starting rebalance...",
                                            rebalancer.previousShardCount(), timestar::shardCount());
                    rebalancer.execute(timestar::shardCount()).get();
                    timestar::http_log.info("Shard rebalance complete");
                } else {
                    // Persist current shard count for next startup
                    timestar::ShardRebalancer::writeShardCountMeta(dataRoot, timestar::shardCount());
                }
            }

            // STEP 1: Initialize the Engine on all shards
            timestar::http_log.info("Initializing Engine on all shards...");
            g_engine.start().get();

            // Scope guard: Seastar's sharded<> asserts in its destructor if
            // stop() was not called after a successful start().  If any step
            // below throws, we must stop the engine before the exception
            // propagates.  The guard is disarmed once startup succeeds.
            auto engineGuard = seastar::defer([&] noexcept {
                g_engine.invoke_on_all([](Engine& engine) { return engine.stop(); }).get();
                g_engine.stop().get();
            });

            try {
                g_engine.invoke_on_all([](Engine& engine) { return engine.init(); }).get();

                // Create I/O scheduling groups (global operation, called once from shard 0).
                // Query I/O gets highest priority; compaction gets lowest to protect
                // query tail latency during compaction storms.
                const auto& ioCfg = timestar::config().engine.io_priority;
                auto queryGrp = seastar::create_scheduling_group("ts_query", ioCfg.query_shares).get();
                auto writeGrp = seastar::create_scheduling_group("ts_write", ioCfg.write_shares).get();
                auto compactGrp = seastar::create_scheduling_group("ts_compact", ioCfg.compaction_shares).get();
                auto flushGrp = seastar::create_scheduling_group("ts_flush", ioCfg.flush_shares).get();

                g_engine
                    .invoke_on_all([queryGrp, writeGrp, compactGrp, flushGrp](Engine& engine) {
                        engine.setIOSchedulingGroups(queryGrp, writeGrp, compactGrp, flushGrp);
                        return seastar::make_ready_future<>();
                    })
                    .get();

                // Compaction placement depends on the groups above, so the loop
                // starts only once they have been distributed to every shard.
                g_engine.invoke_on_all([](Engine& engine) { return engine.startBackgroundCompaction(); }).get();

                // Set back-reference so Engine can do cross-shard operations.
                g_engine
                    .invoke_on_all([](Engine& engine) {
                        engine.setShardedRef(&g_engine);
                        return seastar::make_ready_future<>();
                    })
                    .get();

                // Load retention policies from NativeIndex and broadcast to all shards
                g_engine.invoke_on(0, [](Engine& engine) { return engine.loadAndBroadcastRetentionPolicies(); }).get();

                // Start the retention sweep timer on shard 0 (15-minute interval)
                g_engine
                    .invoke_on(0,
                               [](Engine& engine) {
                                   engine.startRetentionSweepTimer();
                                   return seastar::make_ready_future<>();
                               })
                    .get();

                // Persist shard count after successful init
                timestar::ShardRebalancer::writeShardCountMeta(dataRoot, timestar::shardCount());
                timestar::http_log.info("Engine init completed on all shards");
            } catch (const std::bad_alloc& e) {
                timestar::http_log.error("bad_alloc during Engine init: {}", e.what());
                // Print backtrace for debugging according to Seastar docs
                timestar::http_log.error("Backtrace:\n{}", current_backtrace());
                throw;
            } catch (const std::exception& e) {
                timestar::http_log.error("Exception during Engine init: {}", e.what());
                // Print backtrace for debugging
                timestar::http_log.error("Backtrace:\n{}", current_backtrace());
                throw;
            }

            // Engine init succeeded -- disarm the scope guard so normal shutdown
            // handles cleanup (the doShutdown lambda below).
            engineGuard.cancel();

            // Start background tasks on all shards for WAL->TSM conversion
            timestar::http_log.info("Starting background tasks on all shards...");
            g_engine.invoke_on_all([](Engine& engine) { return engine.startBackgroundTasks(); }).get();

            timestar::http_log.info("Engine initialized successfully with background tasks");

            // Document store: its own sharded service and LSM, beside the engine.
            if (timestar::config().docstore.enabled) {
                timestar::http_log.info("Starting document store on all shards...");
                g_docstore.start().get();
                try {
                    auto docBgGroup = seastar::create_scheduling_group(
                                          "docstore_bg", timestar::config().engine.io_priority.compaction_shares)
                                          .get();
                    g_docstore
                        .invoke_on_all([docBgGroup](timestar::docstore::DocStore& store) {
                            store.setBackgroundSchedulingGroup(docBgGroup);
                            return store.start();
                        })
                        .get();
                    // Table store: one catalogue on every shard, and any
                    // transaction that was decided but not fully applied.
                    timestar::docstore::table::TableOps(g_docstore).recover().get();
                } catch (...) {
                    timestar::http_log.error("Document store failed to start: {}", std::current_exception());
                    g_docstore.invoke_on_all([](timestar::docstore::DocStore& store) { return store.stop(); }).get();
                    g_docstore.stop().get();
                    g_engine.invoke_on_all([](Engine& engine) { return engine.stop(); }).get();
                    g_engine.stop().get();
                    throw;
                }
                g_docstoreStarted.store(true, std::memory_order_release);
            }

            // Initialize online snapshot & S3 backup manager on shard 0.
            auto backupGrp = seastar::create_scheduling_group("ts_backup", 100.0f).get();
            g_snapshotManager = std::make_unique<timestar::backup::SnapshotManager>(
                &g_engine, g_docstoreStarted.load(std::memory_order_acquire) ? &g_docstore : nullptr);
            g_snapshotManager->setSchedulingGroup(backupGrp);
            g_snapshotManager->startScheduledBackups();

            g_ready.store(true, std::memory_order_release);

            // STEP 2: Create stop signal handler
            // Note: HTTP handlers are created per-shard inside set_routes() to avoid
            // cross-shard memory access. Each shard gets its own handler instance
            // allocated on its own heap.
            seastar_apps_lib::stop_signal stop_signal;

            // Initialize auth token if auth is enabled
            if (timestar::config().server.auth_enabled) {
                g_authTokenStorage = timestar::config().server.auth_token;
                if (g_authTokenStorage.empty()) {
                    g_authTokenStorage = timestar::http::generateToken(32);
                    timestar::http_log.debug("Auth enabled — generated token: {}",
                                             timestar::http::maskToken(g_authTokenStorage));
                } else {
                    timestar::http_log.debug("Auth enabled — using configured token: {}",
                                             timestar::http::maskToken(g_authTokenStorage));
                }
                // Release-store pointer after storage is fully constructed; any
                // shard that subsequently acquire-loads this pointer in authToken()
                // will see the completed string.
                g_authToken.store(&g_authTokenStorage, std::memory_order_release);
            } else {
                timestar::http_log.info("Auth disabled — all endpoints are unauthenticated");
            }

            auto server = std::make_unique<http_server_control>();

            // Start the HTTP server
            try {
                server->start().get();

                // Limit request body size to prevent memory exhaustion from oversized payloads.
                // Uses the larger of write/query body size limits from config.
                // Seastar enforces this at the connection layer before buffering the full body.
                auto maxContentLen =
                    std::max(timestar::config().http.max_write_body_size, timestar::config().http.max_query_body_size);
                //
                // Content streaming: handlers read the body themselves
                // (lib/http/request_body.hpp), so each endpoint's own limit is
                // enforced before anything is buffered and the body is held
                // once rather than twice while it is assembled.
                server->server()
                    .invoke_on_all([maxContentLen](httpd::http_server& s) {
                        s.set_content_length_limit(maxContentLen);
                        s.set_content_streaming(true);
                    })
                    .get();

                server->set_routes(set_routes).get();

                // Register Prometheus metrics endpoint at /metrics.
                // Exposes all per-shard TimeStar counters/gauges plus Seastar
                // built-in metrics (reactor, I/O, scheduler, memory).
                seastar::prometheus::config promConfig;
                promConfig.prefix = "timestar";
                seastar::prometheus::add_prometheus_routes(server->server(), promConfig).get();

                // Least-connections accept balancing, NOT the kernel-hash
                // default. SO_REUSEPORT hashes the peer 4-tuple, and with a
                // handful of client connections (especially over loopback) all
                // of them routinely land on ONE shard. Measured in a 6GB soak:
                // shard 0 took all 8 connections, its reactor saturated on
                // request parsing (main at 1000 shares), its compaction fiber
                // (ts_compact, 10 shares) got ~1% CPU and fell 116 tier-0
                // files behind, and the accumulated sparse indexes exhausted
                // the shard's memory pool into a bad_alloc storm -- while
                // shard 1 sat healthy. connection_distribution sends each new
                // connection to the least-loaded shard instead.
                seastar::listen_options httpLo;
                httpLo.lba = seastar::server_socket::load_balancing_algorithm::connection_distribution;
                httpLo.reuse_address = true;
                server->listen(seastar::socket_address(seastar::net::inet_address("0.0.0.0"), port), httpLo).get();
            } catch (const std::exception& e) {
                timestar::http_log.error("Failed to start HTTP server: {}", e.what());
                // Clean up the stores before exiting
                if (g_docstoreStarted.load(std::memory_order_acquire)) {
                    g_docstore.invoke_on_all([](timestar::docstore::DocStore& store) { return store.stop(); }).get();
                    g_docstore.stop().get();
                }
                g_engine.invoke_on_all([](Engine& engine) { return engine.stop(); }).get();
                g_engine.stop().get();
                throw;
            }

            timestar::http_log.info("TimeStar HTTP Server listening on port {} ...", port);
            timestar::http_log.info("Available endpoints:");
            timestar::http_log.info("  GET  /         - Root endpoint");
            timestar::http_log.info("  GET  /test     - Test message");
            timestar::http_log.info("  GET  /health   - Health check");
            timestar::http_log.info("  POST /write    - Write time series data");
            timestar::http_log.info("  POST /query    - Query time series data");
            timestar::http_log.info("  POST /delete   - Delete time series data");
            timestar::http_log.info("  POST /subscribe - Subscribe to streaming data (SSE)");
            timestar::http_log.info("  *    /admin/snapshots - Online snapshots & S3 backups");
            if (g_docstoreStarted.load(std::memory_order_acquire)) {
                timestar::http_log.info("  *    /kv/...    - Keyed tables (document store)");
                timestar::http_log.info("  *    /docdb/... - Document collections (document store)");
            }
            timestar::http_log.info("  GET  /metrics  - Prometheus metrics");
            timestar::http_log.info("  GET  /version  - Build version info");

            // Wait for stop signal
            stop_signal.wait().get();

            // Graceful shutdown with configurable timeout.
            // If any gate drain, WAL flush, or index close hangs beyond the
            // deadline, we log an error and exit — the OS reclaims resources
            // and WAL recovery handles unflushed data on restart.
            const auto timeoutSec = timestar::config().server.shutdown_timeout_seconds;
            timestar::http_log.info("Shutting down (timeout: {}s)...", timeoutSec);

            auto doShutdown = [&]() -> seastar::future<> {
                if (g_docstoreStarted.load(std::memory_order_acquire)) {
                    // Reject new subscriptions and wake every idle change-feed
                    // stream BEFORE server->stop() waits for active HTTP
                    // connections to finish.
                    co_await seastar::smp::invoke_on_all([] {
                        if (g_docDbHandler)
                            g_docDbHandler->beginShutdown();
                    });
                    co_await g_docstore.invoke_on_all(
                        [](timestar::docstore::DocStore& store) { store.closeSubscribers(); });
                }
                co_await server->stop();
                if (g_snapshotManager) {
                    co_await g_snapshotManager->stop();
                    g_snapshotManager.reset();
                }
                co_await seastar::smp::invoke_on_all([] {
                    if (g_streamHandler)
                        return g_streamHandler->stop();
                    return seastar::make_ready_future<>();
                });
                if (g_docstoreStarted.load(std::memory_order_acquire)) {
                    co_await seastar::smp::invoke_on_all([] {
                        if (g_docDbHandler)
                            return g_docDbHandler->stop();
                        return seastar::make_ready_future<>();
                    });
                    co_await g_docstore.invoke_on_all([](timestar::docstore::DocStore& store) { return store.stop(); });
                    co_await g_docstore.stop();
                }
                co_await g_engine.invoke_on_all([](Engine& engine) { return engine.stop(); });
                co_await g_engine.stop();
            };

            try {
                if (timeoutSec > 0) {
                    auto deadline = seastar::lowres_clock::now() + std::chrono::seconds(timeoutSec);
                    seastar::with_timeout(deadline, doShutdown()).get();
                } else {
                    doShutdown().get();
                }
                timestar::http_log.info("Shutdown complete");
            } catch (const seastar::timed_out_error&) {
                // with_timeout does NOT cancel the doShutdown() coroutine — it
                // continues running in the background holding references to
                // stack locals (server, g_engine). Returning normally would
                // destroy those objects while the coroutine is still live,
                // causing use-after-free. Use _exit() to terminate immediately;
                // the OS reclaims all resources and WAL recovery handles
                // unflushed data on restart.
                timestar::http_log.error("Shutdown timed out after {}s — forcing exit", timeoutSec);
                std::_Exit(1);
            }

            return 0;
        });
    });
}