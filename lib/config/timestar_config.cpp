#include "timestar_config.hpp"

#include <glaze/toml.hpp>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cmath>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string_view>

namespace timestar {

// Global config pointer — set once in main() before app.run(), read from any shard.
// Use atomic with release/acquire to guarantee visibility across threads (ARM requires this).
static std::atomic<const TimestarConfig*> g_config{nullptr};
static TimestarConfig g_defaultConfig;

void setGlobalConfig(const TimestarConfig& cfg) {
    static TimestarConfig stored;
    stored = cfg;
    g_config.store(&stored, std::memory_order_release);
}

const TimestarConfig& config() {
    auto* ptr = g_config.load(std::memory_order_acquire);
    return ptr ? *ptr : g_defaultConfig;
}

std::string dataRootPath() {
    std::string dir = config().server.data_dir;
    // Strip trailing slashes, but keep a bare "/" (filesystem root) intact.
    while (dir.size() > 1 && dir.back() == '/') {
        dir.pop_back();
    }
    if (dir.empty()) {
        dir = ".";
    }
    return dir;
}

std::string shardDataPath(unsigned shardId) {
    std::string root = dataRootPath();
    std::string shardDir = "shard_" + std::to_string(shardId);
    if (root == ".") {
        // Legacy behavior: paths relative to the working directory,
        // without a "./" prefix (matches on-disk strings used before
        // data_dir was wired through).
        return shardDir;
    }
    if (root.back() == '/') {  // root == "/"
        return root + shardDir;
    }
    return root + "/" + shardDir;
}

std::vector<std::string> TimestarConfig::validate() const {
    std::vector<std::string> errors;

    if (server.port == 0) {
        errors.emplace_back("server.port must be > 0");
    }

    if (storage.wal_size_threshold == 0) {
        errors.emplace_back("storage.wal_size_threshold must be > 0");
    }
    if (storage.max_points_per_block == 0) {
        errors.emplace_back("storage.max_points_per_block must be > 0");
    }
    if (storage.tsm_cache_entries == 0) {
        errors.emplace_back("storage.tsm_cache_entries must be > 0");
    }
    if (storage.conversion_concurrency == 0) {
        errors.emplace_back("storage.conversion_concurrency must be > 0");
    }
    if (storage.wal_sync_mode != "always" && storage.wal_sync_mode != "interval" &&
        storage.wal_sync_mode != "rollover") {
        errors.emplace_back("storage.wal_sync_mode must be one of: always, interval, rollover");
    }
    if (storage.wal_sync_interval_ms == 0) {
        errors.emplace_back("storage.wal_sync_interval_ms must be > 0");
    }
    if (storage.compaction.files_per_merge < 2) {
        // 1 would make every "merge" a same-tier rewrite of a single file --
        // an infinite compaction loop that never consolidates anything.
        errors.emplace_back("storage.compaction.files_per_merge must be >= 2");
    }
    if (storage.wal_max_concurrent_encoders == 0) {
        errors.emplace_back("storage.wal_max_concurrent_encoders must be > 0");
    }
    if (std::isnan(storage.tsm_bloom_fpr) || std::isinf(storage.tsm_bloom_fpr) || storage.tsm_bloom_fpr <= 0.0 ||
        storage.tsm_bloom_fpr >= 1.0) {
        errors.emplace_back("storage.tsm_bloom_fpr must be in (0, 1)");
    }

    if (storage.compaction.max_concurrent == 0) {
        errors.emplace_back("storage.compaction.max_concurrent must be > 0");
    }
    if (storage.compaction.batch_size == 0) {
        errors.emplace_back("storage.compaction.batch_size must be > 0");
    }

    if (http.max_series_count == 0) {
        errors.emplace_back("http.max_series_count must be > 0");
    }
    if (http.max_total_points == 0) {
        errors.emplace_back("http.max_total_points must be > 0");
    }
    if (http.max_write_body_size == 0) {
        errors.emplace_back("http.max_write_body_size must be > 0");
    }
    if (http.max_query_body_size == 0) {
        errors.emplace_back("http.max_query_body_size must be > 0");
    }
    if (http.query_timeout_seconds == 0) {
        errors.emplace_back("http.query_timeout_seconds must be > 0");
    }

    if (index.bloom_filter_bits == 0 || index.bloom_filter_bits > 30) {
        errors.emplace_back("index.bloom_filter_bits must be in [1, 30]");
    }
    if (index.max_open_files == 0) {
        errors.emplace_back("index.max_open_files must be > 0");
    }
    if (index.max_file_size == 0) {
        errors.emplace_back("index.max_file_size must be > 0");
    }
    if (index.series_cache_size == 0) {
        errors.emplace_back("index.series_cache_size must be > 0");
    }
    if (index.block_size == 0) {
        errors.emplace_back("index.block_size must be > 0");
    }
    if (index.write_buffer_size == 0) {
        errors.emplace_back("index.write_buffer_size must be > 0");
    }

    if (std::isnan(engine.tombstone_dead_fraction_threshold) || std::isinf(engine.tombstone_dead_fraction_threshold) ||
        engine.tombstone_dead_fraction_threshold <= 0.0 || engine.tombstone_dead_fraction_threshold >= 1.0) {
        errors.emplace_back("engine.tombstone_dead_fraction_threshold must be in (0, 1)");
    }
    if (engine.retention_sweep_interval_minutes == 0) {
        errors.emplace_back("engine.retention_sweep_interval_minutes must be > 0");
    }
    // A factor below 1.0 would admit a "fold" that ADDS points; 1.0 exactly
    // admits a no-op rewrite of an already-folded file on every sweep forever.
    if (std::isnan(engine.downsample_rewrite_min_reduction_factor) ||
        std::isinf(engine.downsample_rewrite_min_reduction_factor) ||
        engine.downsample_rewrite_min_reduction_factor <= 1.0) {
        errors.emplace_back("engine.downsample_rewrite_min_reduction_factor must be > 1 and finite");
    }
    // Validate I/O priority shares
    auto validateShares = [&](float val, const char* name) {
        if (std::isnan(val) || std::isinf(val) || val <= 0.0f) {
            errors.emplace_back(std::string("engine.io_priority.") + name + " must be > 0 and finite");
        }
    };
    validateShares(engine.io_priority.query_shares, "query_shares");
    validateShares(engine.io_priority.write_shares, "write_shares");
    validateShares(engine.io_priority.compaction_shares, "compaction_shares");
    validateShares(engine.io_priority.flush_shares, "flush_shares");

    if (streaming.output_queue_size == 0) {
        errors.emplace_back("streaming.output_queue_size must be > 0");
    }
    if (streaming.heartbeat_interval_seconds == 0) {
        errors.emplace_back("streaming.heartbeat_interval_seconds must be > 0");
    }

    if (docstore.write_buffer_size == 0) {
        errors.emplace_back("docstore.write_buffer_size must be > 0");
    }
    if (docstore.max_item_bytes == 0) {
        errors.emplace_back("docstore.max_item_bytes must be > 0");
    }
    if (docstore.max_body_bytes < docstore.max_item_bytes) {
        errors.emplace_back("docstore.max_body_bytes must be >= docstore.max_item_bytes");
    }
    if (docstore.page_bytes == 0) {
        errors.emplace_back("docstore.page_bytes must be > 0");
    }
    if (docstore.block_size < 1024) {
        errors.emplace_back("docstore.block_size must be >= 1024");
    }
    if (docstore.wal_sync_mode != "always" && docstore.wal_sync_mode != "interval") {
        errors.emplace_back("docstore.wal_sync_mode must be \"always\" or \"interval\"");
    }
    if (docstore.index_mode != "off" && docstore.index_mode != "advise" && docstore.index_mode != "auto") {
        errors.emplace_back("docstore.index_mode must be \"off\", \"advise\" or \"auto\"");
    }
    if (docstore.index_max_per_collection > 16) {
        errors.emplace_back("docstore.index_max_per_collection must be <= 16");
    }
    if (!(docstore.index_max_selectivity > 0.0 && docstore.index_max_selectivity <= 1.0)) {
        errors.emplace_back("docstore.index_max_selectivity must be in (0, 1]");
    }
    if (!(docstore.index_max_candidate_fraction > 0.0 && docstore.index_max_candidate_fraction <= 1.0)) {
        errors.emplace_back("docstore.index_max_candidate_fraction must be in (0, 1]");
    }
    if (docstore.feed_queue_size == 0) {
        errors.emplace_back("docstore.feed_queue_size must be > 0");
    }

    if (backup.s3.max_concurrency == 0) {
        errors.emplace_back("backup.s3.max_concurrency must be > 0");
    }
    if (backup.s3.multipart_part_bytes < 64ULL * 1024) {
        errors.emplace_back("backup.s3.multipart_part_bytes must be >= 65536");
    }
    if (backup.s3.multipart_threshold_bytes < backup.s3.multipart_part_bytes) {
        errors.emplace_back("backup.s3.multipart_threshold_bytes must be >= backup.s3.multipart_part_bytes");
    }
    if (!backup.s3.credential_provider.empty() && backup.s3.credential_provider != "auto" &&
        backup.s3.credential_provider != "static" && backup.s3.credential_provider != "ecs" &&
        backup.s3.credential_provider != "imds" && backup.s3.credential_provider != "anonymous") {
        errors.emplace_back(
            "backup.s3.credential_provider must be \"auto\", \"static\", \"ecs\", \"imds\", or \"anonymous\"");
    }
    if (!backup.s3.access_key_id.empty() && backup.s3.secret_access_key.empty()) {
        errors.emplace_back("backup.s3.secret_access_key must be set when backup.s3.access_key_id is set");
    }
    if (backup.s3.access_key_id.empty() && !backup.s3.secret_access_key.empty()) {
        errors.emplace_back("backup.s3.access_key_id must be set when backup.s3.secret_access_key is set");
    }

    // Validate Seastar-specific settings
    if (seastar.has("task_quota_ms")) {
        const std::string& raw = seastar.get("task_quota_ms");
        try {
            std::size_t pos = 0;
            double val = std::stod(raw, &pos);
            // Reject trailing garbage (e.g. "1.0abc")
            if (pos != raw.size()) {
                errors.emplace_back("seastar.task_quota_ms must be a number, got: \"" + raw + "\"");
            } else if (val <= 0.0) {
                errors.emplace_back("seastar.task_quota_ms must be > 0");
            }
        } catch (const std::exception&) {
            errors.emplace_back("seastar.task_quota_ms must be a number, got: \"" + raw + "\"");
        }
    }
    if (seastar.has("reactor_backend")) {
        const auto& rb = seastar.get("reactor_backend");
        if (rb != "linux-aio" && rb != "epoll" && rb != "io_uring") {
            errors.emplace_back("seastar.reactor_backend must be one of: linux-aio, epoll, io_uring");
        }
    }

    return errors;
}

// Parse the [seastar] section from raw TOML text.
// Glaze TOML doesn't support std::optional, so we parse this section manually.
//
// Limitations of this hand-rolled TOML parser:
//   - Only handles flat key=value pairs (no nested tables, arrays, or inline tables)
//   - No multi-line strings or literal strings (single-quoted)
//   - Inline '#' comments inside unquoted values containing '#' will be mis-stripped
//   - No type coercion — all values are stored as strings
//   - No escape sequence processing inside quoted strings
// This is acceptable because the [seastar] section only needs simple string key-value
// pairs passed through to Seastar's command-line option parser. If richer TOML support
// is needed, replace this with a proper TOML library (e.g., toml++).
static SeastarConfig parseSeastarSection(const std::string& tomlContent) {
    SeastarConfig cfg;

    // Find [seastar] section
    auto pos = tomlContent.find("[seastar]");
    if (pos == std::string::npos) {
        return cfg;
    }

    // Parse key = value lines until next section or EOF
    std::istringstream stream(tomlContent.substr(pos + 9));  // skip "[seastar]"
    std::string line;
    while (std::getline(stream, line)) {
        // Trim leading whitespace
        auto start = line.find_first_not_of(" \t");
        if (start == std::string::npos)
            continue;
        line = line.substr(start);

        // Skip comments and empty lines
        if (line.empty() || line[0] == '#')
            continue;

        // Stop at next section header
        if (line[0] == '[')
            break;

        // Parse key = value
        auto eq = line.find('=');
        if (eq == std::string::npos)
            continue;

        std::string key = line.substr(0, eq);
        std::string value = line.substr(eq + 1);

        // Trim whitespace from key and value
        auto trimWs = [](std::string& s) {
            auto b = s.find_first_not_of(" \t");
            auto e = s.find_last_not_of(" \t\r\n");
            if (b == std::string::npos || e == std::string::npos || e < b) {
                s.clear();
                return;
            }
            s = s.substr(b, e - b + 1);
        };
        trimWs(key);
        trimWs(value);

        // Strip inline comments BEFORE removing quotes (comments can't appear inside quotes).
        // Limitation: if an unquoted value contains a literal '#' (e.g. color = #FF0000),
        // it will be incorrectly truncated. Wrap such values in double quotes to avoid this.
        auto commentPos = value.find('#');
        if (commentPos != std::string::npos) {
            // Only strip if the # is not inside quotes
            size_t quoteStart = value.find('"');
            size_t quoteEnd = value.rfind('"');
            if (quoteStart == std::string::npos || commentPos > quoteEnd || commentPos < quoteStart) {
                value = value.substr(0, commentPos);
                trimWs(value);
            }
        }

        // Then remove quotes
        if (value.size() >= 2 && value.front() == '"' && value.back() == '"') {
            value = value.substr(1, value.size() - 2);
        }

        if (!key.empty() && !value.empty()) {
            cfg.settings[key] = value;
        }
    }

    return cfg;
}

TimestarConfig loadConfigFile(const std::string& path) {
    // Read the entire file
    std::ifstream file(path);
    if (!file.is_open()) {
        throw std::runtime_error("Cannot open config file: " + path);
    }
    std::string content((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());

    // Parse TimeStar sections via Glaze (skip unknown keys like [seastar])
    TimestarConfigParseable parsed{};
    static constexpr glz::toml::toml_opts tomlOpts{.error_on_unknown_keys = false};
    glz::context ctx{};
    auto ec = glz::read<tomlOpts>(parsed, content, ctx);
    if (ec) {
        throw std::runtime_error("Failed to parse config file '" + path + "': " + glz::format_error(ec, content));
    }

    // Build the full config
    TimestarConfig cfg;
    cfg.server = parsed.server;
    cfg.storage = parsed.storage;
    cfg.http = parsed.http;
    cfg.index = parsed.index;
    cfg.engine = parsed.engine;
    cfg.streaming = parsed.streaming;
    cfg.docstore = parsed.docstore;
    cfg.backup = parsed.backup;

    // Parse [seastar] section manually
    cfg.seastar = parseSeastarSection(content);

    auto errors = cfg.validate();
    if (!errors.empty()) {
        std::string msg = "Config validation errors in '" + path + "':";
        for (const auto& e : errors) {
            msg += "\n  - " + e;
        }
        throw std::runtime_error(msg);
    }

    return cfg;
}

std::string dumpDefaultConfig() {
    TimestarConfigParseable defaults{};
    auto result = glz::write_toml(defaults);
    std::string out;
    if (result.has_value()) {
        out = result.value();
    } else {
        out = "# Error generating default config\n";
    }

    // Append the [seastar] section as commented-out defaults
    out += "\n[seastar]\n";
    out += "# All optional — omit to use Seastar defaults\n";
    out += "# smp = 4\n";
    out += "# memory = \"8G\"\n";
    out += "# reserve_memory = \"512M\"\n";
    out += "# poll_mode = false\n";
    out += "# task_quota_ms = 0.5\n";
    out += "# overprovisioned = false\n";
    out += "# thread_affinity = true\n";
    out += "# reactor_backend: io_uring | linux-aio | epoll. Seastar picks io_uring when the\n";
    out += "# kernel permits it (Docker's default seccomp profile does not) and falls back to\n";
    out += "# linux-aio. io_uring sleeps while disk I/O is in flight; linux-aio busy-polls, so\n";
    out += "# an I/O-bound server shows every shard at 100% CPU under it.\n";
    out += "# reactor_backend = \"io_uring\"\n";
    out += "# blocked_reactor_notify_ms = 25\n";
    out += "# max_networking_io_control_blocks = 10000\n";
    out += "# unsafe_bypass_fsync = false\n";
    out += "# kernel_page_cache = false\n";
    out += "# max_task_backlog = 1000\n";
    out += "# io_properties_file = \"\"\n";

    return out;
}

void applyEnvironmentOverrides(TimestarConfig& cfg) {
    // Helper lambdas for type-safe env var reading
    auto envStr = [](const char* name) -> const char* { return std::getenv(name); };

    auto envU16 = [&](const char* name, uint16_t& field) {
        if (auto v = envStr(name)) {
            try {
                std::string_view sv(v);
                if (!sv.empty() && sv[0] == '-')
                    throw std::out_of_range("negative value not allowed for unsigned field");
                auto val = std::stoul(v);
                if (val > std::numeric_limits<uint16_t>::max())
                    throw std::out_of_range("exceeds uint16 range");
                field = static_cast<uint16_t>(val);
            } catch (const std::exception&) {
                throw std::runtime_error(std::string("Invalid value for ") + name + ": \"" + v + "\"");
            }
        }
    };
    auto envU32 = [&](const char* name, uint32_t& field) {
        if (auto v = envStr(name)) {
            try {
                std::string_view sv(v);
                if (!sv.empty() && sv[0] == '-')
                    throw std::out_of_range("negative value not allowed for unsigned field");
                auto val = std::stoul(v);
                if (val > std::numeric_limits<uint32_t>::max())
                    throw std::out_of_range("exceeds uint32 range");
                field = static_cast<uint32_t>(val);
            } catch (const std::exception&) {
                throw std::runtime_error(std::string("Invalid value for ") + name + ": \"" + v + "\"");
            }
        }
    };
    auto envU64 = [&](const char* name, uint64_t& field) {
        if (auto v = envStr(name)) {
            try {
                std::string_view sv(v);
                if (!sv.empty() && sv[0] == '-')
                    throw std::out_of_range("negative value not allowed for unsigned field");
                field = std::stoull(v);
            } catch (const std::exception&) {
                throw std::runtime_error(std::string("Invalid value for ") + name + ": \"" + v + "\"");
            }
        }
    };
    auto envDbl = [&](const char* name, double& field) {
        if (auto v = envStr(name)) {
            try {
                field = std::stod(v);
            } catch (const std::exception&) {
                throw std::runtime_error(std::string("Invalid value for ") + name + ": \"" + v + "\"");
            }
        }
    };
    auto envString = [&](const char* name, std::string& field) {
        if (auto v = envStr(name))
            field = v;
    };
    auto envBool = [&](const char* name, bool& field) {
        if (auto v = envStr(name)) {
            std::string s(v);
            std::transform(s.begin(), s.end(), s.begin(), ::tolower);
            if (s == "true" || s == "1" || s == "yes") {
                field = true;
            } else if (s == "false" || s == "0" || s == "no") {
                field = false;
            } else {
                throw std::runtime_error(std::string("Invalid boolean for ") + name + ": \"" + v +
                                         "\" (expected true/false/1/0/yes/no)");
            }
        }
    };
    auto envFlt = [&](const char* name, float& field) {
        if (auto v = envStr(name)) {
            try {
                field = std::stof(v);
            } catch (const std::exception&) {
                throw std::runtime_error(std::string("Invalid value for ") + name + ": \"" + v + "\"");
            }
        }
    };

    // Server
    envU16("TIMESTAR_PORT", cfg.server.port);
    envString("TIMESTAR_LOG_LEVEL", cfg.server.log_level);
    envString("TIMESTAR_DATA_DIR", cfg.server.data_dir);
    envU32("TIMESTAR_SHUTDOWN_TIMEOUT_SECONDS", cfg.server.shutdown_timeout_seconds);
    envBool("TIMESTAR_AUTH_ENABLED", cfg.server.auth_enabled);
    envString("TIMESTAR_AUTH_TOKEN", cfg.server.auth_token);

    // Storage
    envU64("TIMESTAR_WAL_SIZE_THRESHOLD", cfg.storage.wal_size_threshold);
    envU32("TIMESTAR_MAX_POINTS_PER_BLOCK", cfg.storage.max_points_per_block);
    envDbl("TIMESTAR_TSM_BLOOM_FPR", cfg.storage.tsm_bloom_fpr);
    envU32("TIMESTAR_TSM_CACHE_ENTRIES", cfg.storage.tsm_cache_entries);
    envString("TIMESTAR_WAL_SYNC_MODE", cfg.storage.wal_sync_mode);
    envU32("TIMESTAR_WAL_SYNC_INTERVAL_MS", cfg.storage.wal_sync_interval_ms);

    // Compaction
    envU32("TIMESTAR_CONVERSION_CONCURRENCY", cfg.storage.conversion_concurrency);
    envU32("TIMESTAR_COMPACTION_MAX_CONCURRENT", cfg.storage.compaction.max_concurrent);
    envU32("TIMESTAR_COMPACTION_FILES_PER_MERGE", cfg.storage.compaction.files_per_merge);
    envU64("TIMESTAR_COMPACTION_MAX_MEMORY", cfg.storage.compaction.max_memory);
    envU32("TIMESTAR_COMPACTION_BATCH_SIZE", cfg.storage.compaction.batch_size);

    // HTTP
    envU64("TIMESTAR_HTTP_MAX_WRITE_BODY_SIZE", cfg.http.max_write_body_size);
    envU64("TIMESTAR_HTTP_MAX_QUERY_BODY_SIZE", cfg.http.max_query_body_size);
    envU32("TIMESTAR_HTTP_MAX_SERIES_COUNT", cfg.http.max_series_count);
    envU64("TIMESTAR_HTTP_MAX_TOTAL_POINTS", cfg.http.max_total_points);
    envU32("TIMESTAR_HTTP_QUERY_TIMEOUT_SECONDS", cfg.http.query_timeout_seconds);
    envU32("TIMESTAR_HTTP_SLOW_QUERY_THRESHOLD_MS", cfg.http.slow_query_threshold_ms);
    envU64("TIMESTAR_HTTP_STREAM_RESPONSE_MIN_POINTS", cfg.http.stream_response_min_points);

    // Index
    envU32("TIMESTAR_INDEX_BLOOM_FILTER_BITS", cfg.index.bloom_filter_bits);
    envU32("TIMESTAR_INDEX_BLOCK_SIZE", cfg.index.block_size);
    envU64("TIMESTAR_INDEX_WRITE_BUFFER_SIZE", cfg.index.write_buffer_size);
    envU32("TIMESTAR_INDEX_MAX_OPEN_FILES", cfg.index.max_open_files);
    envU64("TIMESTAR_INDEX_MAX_FILE_SIZE", cfg.index.max_file_size);
    envU64("TIMESTAR_INDEX_SERIES_CACHE_SIZE", cfg.index.series_cache_size);
    envU64("TIMESTAR_INDEX_METADATA_CACHE_BYTES", cfg.index.metadata_cache_bytes);
    envU64("TIMESTAR_INDEX_DISCOVERY_CACHE_BYTES", cfg.index.discovery_cache_bytes);
    envU64("TIMESTAR_INDEX_BLOCK_CACHE_BYTES", cfg.index.block_cache_bytes);
    envU32("TIMESTAR_INDEX_COMPACTION_RATE_LIMIT_MBPS", cfg.index.compaction_rate_limit_mbps);

    // Engine
    envU32("TIMESTAR_RETENTION_SWEEP_INTERVAL_MINUTES", cfg.engine.retention_sweep_interval_minutes);
    envU32("TIMESTAR_MAX_METADATA_RETRY_OPS", cfg.engine.max_metadata_retry_ops);
    envDbl("TIMESTAR_TOMBSTONE_DEAD_FRACTION_THRESHOLD", cfg.engine.tombstone_dead_fraction_threshold);
    envU32("TIMESTAR_MAX_TOMBSTONE_REWRITES_PER_SWEEP", cfg.engine.max_tombstone_rewrites_per_sweep);
    envU32("TIMESTAR_MAX_DOWNSAMPLE_REWRITES_PER_SWEEP", cfg.engine.max_downsample_rewrites_per_sweep);
    envDbl("TIMESTAR_DOWNSAMPLE_REWRITE_MIN_REDUCTION_FACTOR", cfg.engine.downsample_rewrite_min_reduction_factor);
    envU32("TIMESTAR_METADATA_RETRY_INTERVAL_SECONDS", cfg.engine.metadata_retry_interval_seconds);
    envFlt("TIMESTAR_IO_QUERY_SHARES", cfg.engine.io_priority.query_shares);
    envFlt("TIMESTAR_IO_WRITE_SHARES", cfg.engine.io_priority.write_shares);
    envFlt("TIMESTAR_IO_COMPACTION_SHARES", cfg.engine.io_priority.compaction_shares);
    envFlt("TIMESTAR_IO_FLUSH_SHARES", cfg.engine.io_priority.flush_shares);

    // Streaming
    envU32("TIMESTAR_STREAMING_MAX_SUBSCRIPTIONS", cfg.streaming.max_subscriptions_per_shard);
    envU32("TIMESTAR_STREAMING_OUTPUT_QUEUE_SIZE", cfg.streaming.output_queue_size);
    envU32("TIMESTAR_STREAMING_HEARTBEAT_INTERVAL_SECONDS", cfg.streaming.heartbeat_interval_seconds);

    // Document store
    envBool("TIMESTAR_DOCSTORE_ENABLED", cfg.docstore.enabled);
    envU64("TIMESTAR_DOCSTORE_WRITE_BUFFER_SIZE", cfg.docstore.write_buffer_size);
    envU64("TIMESTAR_DOCSTORE_MAX_WAL_BYTES", cfg.docstore.max_wal_bytes);
    envU64("TIMESTAR_DOCSTORE_BLOCK_CACHE_BYTES", cfg.docstore.block_cache_bytes);
    envU64("TIMESTAR_DOCSTORE_MAX_ITEM_BYTES", cfg.docstore.max_item_bytes);
    envU64("TIMESTAR_DOCSTORE_MAX_BODY_BYTES", cfg.docstore.max_body_bytes);
    envString("TIMESTAR_DOCSTORE_WAL_SYNC_MODE", cfg.docstore.wal_sync_mode);
    envString("TIMESTAR_DOCSTORE_INDEX_MODE", cfg.docstore.index_mode);

    // Backup & S3
    envString("TIMESTAR_BACKUP_SNAPSHOT_DIR", cfg.backup.snapshot_dir);
    envBool("TIMESTAR_BACKUP_DELETE_LOCAL_AFTER_UPLOAD", cfg.backup.delete_local_after_upload);
    envU32("TIMESTAR_BACKUP_SCHEDULED_INTERVAL_SECONDS", cfg.backup.scheduled_interval_seconds);
    envU32("TIMESTAR_BACKUP_SCHEDULED_RETAIN_LOCAL", cfg.backup.scheduled_retain_local);

    envString("TIMESTAR_BACKUP_S3_BUCKET", cfg.backup.s3.bucket);
    envString("TIMESTAR_BACKUP_S3_PREFIX", cfg.backup.s3.prefix);
    envString("TIMESTAR_BACKUP_S3_REGION", cfg.backup.s3.region);
    envString("TIMESTAR_BACKUP_S3_ENDPOINT", cfg.backup.s3.endpoint);
    envString("TIMESTAR_BACKUP_S3_ACCESS_KEY_ID", cfg.backup.s3.access_key_id);
    envString("TIMESTAR_BACKUP_S3_SECRET_ACCESS_KEY", cfg.backup.s3.secret_access_key);
    envString("TIMESTAR_BACKUP_S3_SESSION_TOKEN", cfg.backup.s3.session_token);
    envString("TIMESTAR_BACKUP_S3_CREDENTIAL_PROVIDER", cfg.backup.s3.credential_provider);
    envBool("TIMESTAR_BACKUP_S3_PATH_STYLE", cfg.backup.s3.path_style);
    envBool("TIMESTAR_BACKUP_S3_VERIFY_TLS", cfg.backup.s3.verify_tls);
    envU32("TIMESTAR_BACKUP_S3_MAX_CONCURRENCY", cfg.backup.s3.max_concurrency);
    envU32("TIMESTAR_BACKUP_S3_MAX_RETRIES", cfg.backup.s3.max_retries);
    envU64("TIMESTAR_BACKUP_S3_MULTIPART_THRESHOLD_BYTES", cfg.backup.s3.multipart_threshold_bytes);
    envU64("TIMESTAR_BACKUP_S3_MULTIPART_PART_BYTES", cfg.backup.s3.multipart_part_bytes);

    // Standard AWS SDK environment fallbacks when explicit TIMESTAR_BACKUP_S3_* / TOML values are unset.
    // Treat empty AWS_* env vars as unset, and inherit AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY /
    // AWS_SESSION_TOKEN as an atomic bundle only when neither static key nor secret was already set.
    auto nonEmptyEnvStr = [&](const char* name) -> std::optional<std::string> {
        if (const char* v = envStr(name); v && v[0] != '\0') {
            return std::string(v);
        }
        return std::nullopt;
    };
    if (cfg.backup.s3.access_key_id.empty() && cfg.backup.s3.secret_access_key.empty()) {
        auto ak = nonEmptyEnvStr("AWS_ACCESS_KEY_ID");
        auto sk = nonEmptyEnvStr("AWS_SECRET_ACCESS_KEY");
        if (ak || sk) {
            if (ak) {
                cfg.backup.s3.access_key_id = *ak;
            }
            if (sk) {
                cfg.backup.s3.secret_access_key = *sk;
            }
            if (cfg.backup.s3.session_token.empty()) {
                if (auto st = nonEmptyEnvStr("AWS_SESSION_TOKEN")) {
                    cfg.backup.s3.session_token = *st;
                }
            }
        }
    }
    if (!nonEmptyEnvStr("TIMESTAR_BACKUP_S3_REGION") && cfg.backup.s3.region == "us-east-1") {
        if (auto v = nonEmptyEnvStr("AWS_REGION")) {
            cfg.backup.s3.region = *v;
        } else if (auto v2 = nonEmptyEnvStr("AWS_DEFAULT_REGION")) {
            cfg.backup.s3.region = *v2;
        }
    }
    if (cfg.backup.s3.endpoint.empty()) {
        if (auto v = nonEmptyEnvStr("AWS_ENDPOINT_URL_S3")) {
            cfg.backup.s3.endpoint = *v;
        } else if (auto v2 = nonEmptyEnvStr("AWS_ENDPOINT_URL")) {
            cfg.backup.s3.endpoint = *v2;
        }
    }

    // Seastar — these go into the string map
    auto envSeastar = [&](const char* envName, const char* key) {
        if (auto v = envStr(envName))
            cfg.seastar.settings[key] = v;
    };
    envSeastar("TIMESTAR_SMP", "smp");
    envSeastar("TIMESTAR_MEMORY", "memory");
    envSeastar("TIMESTAR_RESERVE_MEMORY", "reserve_memory");
    envSeastar("TIMESTAR_OVERPROVISIONED", "overprovisioned");
    envSeastar("TIMESTAR_THREAD_AFFINITY", "thread_affinity");
    envSeastar("TIMESTAR_REACTOR_BACKEND", "reactor_backend");
    envSeastar("TIMESTAR_POLL_MODE", "poll_mode");
    envSeastar("TIMESTAR_TASK_QUOTA_MS", "task_quota_ms");
    envSeastar("TIMESTAR_IO_PROPERTIES_FILE", "io_properties_file");
}

}  // namespace timestar
