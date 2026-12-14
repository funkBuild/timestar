// Table store benchmark, through the DynamoDB protocol front-end.
//
// Every operation goes through HttpDynamoDbHandler::execute with the JSON a
// client would send, so the numbers include request parsing, routing to the
// owning shard, the store, and writing the response — everything but the
// socket. The item shapes follow iot-core's busiest tables: a device shadow of
// ~5 KB (60 sensors), small keyed rows, a partition of timestamped events, and
// file-sized binaries.
//
//   ./table_benchmark -c 1 [--devices N] [--sync always|interval] [--keep]
//                          [--only SUBSTR] [--concurrency N] [--profile FILE]
//                          [--serve PORT [--serve-seconds N]]
//
// Each operation is measured twice. One request at a time gives the latency
// (median), the CPU time and the number of allocations a request costs. Then
// `--concurrency` requests are kept in flight, which is what a busy server
// looks like, and requests per second is taken from the wall clock: that
// figure includes the background work the requests cause (WAL, memtable
// flushes, compaction) and lets writes share fsync rounds.
//
// With -c 1 every number is per core. With more shards the requests still come
// from one connection shard: the numbers then show the cost of the cross-shard
// hop, not parallel throughput.
//
// --profile FILE samples the reactor thread's stack (sampling_profiler.hpp);
// read the dump with test/benchmark/symbolize_profile.py.
//
// --serve PORT runs no measurements: it serves the endpoint over HTTP for
// --serve-seconds, exactly as the server registers it, so that
// dynamodb_http_load can drive it through real sockets while --profile
// samples shard 0 — the HTTP server's share of a request included.

#include "../../lib/config/timestar_config.hpp"
#include "../../lib/docstore/table_ops.hpp"
#include "../../lib/http/http_dynamodb_handler.hpp"
#include "../../lib/utils/shard_count.hpp"
#include "sampling_profiler.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <format>
#include <random>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/http/httpd.hh>
#include <string>
#include <vector>

using namespace timestar::docstore;
using timestar::http::HttpDynamoDbHandler;
namespace table = timestar::docstore::table;
using Clock = std::chrono::steady_clock;

namespace {

struct Options {
    int devices = 2000;
    std::string sync = "interval";
    bool keep = false;
    std::string only;
    int concurrency = 64;
    std::string profile;
    int servePort = 0;
    int serveSeconds = 20;
};

timestar::bench::SamplingProfiler g_profiler;

double threadCpuSeconds() {
    timespec ts{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return static_cast<double>(ts.tv_sec) + static_cast<double>(ts.tv_nsec) * 1e-9;
}

double secondsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

void report(const std::string& name, uint64_t ops, double seconds, const std::string& extra = {}) {
    const double perOp = ops ? seconds * 1e6 / static_cast<double>(ops) : 0;
    fmt::print("  {:<52} {:>8} ops {:>8.3f} s {:>10.0f} ops/s {:>9.1f} us/op  {}\n", name, ops, seconds,
               seconds > 0 ? static_cast<double>(ops) / seconds : 0.0, perOp, extra);
}

// A device shadow as dynamoose would send it: ~5 KB, 60 sensors.
std::string shadowItem(int device, int version) {
    std::string item =
        std::format(R"({{"deviceId":{{"S":"device-{:05}"}},"shadowName":{{"S":"default"}},"version":{{"N":"{}"}},)"
                    R"("projectId":{{"S":"proj-{}"}},"updatedAt":{{"N":"{}"}},"reportedState":{{"M":{{)",
                    device, version, device % 50, 1765432100000LL + version);
    for (int s = 0; s < 60; ++s) {
        item += std::format(R"({}"sensor{:02}":{{"N":"{}"}})", s ? "," : "", s, 20.5 + (device + s + version) % 40);
    }
    item += R"(}},"metadata":{"M":{)";
    for (int s = 0; s < 60; ++s) {
        item += std::format(R"({}"sensor{:02}":{{"M":{{"timestamp":{{"N":"{}"}}}}}})", s ? "," : "", s,
                            1765432100 + (version + s) % 1000);
    }
    item += "}}}";
    return item;
}

struct Bench {
    seastar::sharded<DocStore> stores;
    std::unique_ptr<HttpDynamoDbHandler> handler;

    seastar::future<std::string> call(std::string operation, std::string body) {
        auto response = co_await handler->execute("default", std::move(operation), std::move(body));
        if (response.status != 200) {
            throw std::runtime_error("benchmark request failed: " + response.body);
        }
        co_return std::move(response.body);
    }
    seastar::future<uint64_t> sstableBytes() {
        co_await stores.invoke_on_all([](DocStore& s) { return s.flush(); });
        co_return co_await stores.map_reduce0([](DocStore& s) { return s.lsm().sstableBytes(); }, uint64_t{0},
                                              std::plus<uint64_t>());
    }
};

std::string createTable(std::string_view name, std::string_view hash, std::string_view range, char rangeType,
                        std::string_view indexAttr = "") {
    std::string body = std::format(R"({{"TableName":"{}","BillingMode":"PAY_PER_REQUEST","KeySchema":[)"
                                   R"({{"AttributeName":"{}","KeyType":"HASH"}})",
                                   name, hash);
    std::string definitions = std::format(R"({{"AttributeName":"{}","AttributeType":"S"}})", hash);
    if (!range.empty()) {
        body += std::format(R"(,{{"AttributeName":"{}","KeyType":"RANGE"}})", range);
        definitions += std::format(R"(,{{"AttributeName":"{}","AttributeType":"{}"}})", range, rangeType);
    }
    if (!indexAttr.empty()) {
        definitions += std::format(R"(,{{"AttributeName":"{}","AttributeType":"S"}})", indexAttr);
    }
    body += "],\"AttributeDefinitions\":[" + definitions + "]";
    if (!indexAttr.empty()) {
        body += std::format(R"(,"GlobalSecondaryIndexes":[{{"IndexName":"by-{0}","KeySchema":[)"
                            R"({{"AttributeName":"{0}","KeyType":"HASH"}}],"Projection":{{"ProjectionType":"ALL"}}}}])",
                            indexAttr);
    }
    return body + "}";
}

void codecStages() {
    fmt::print("\nCodec stages, one 5 KB shadow (no store)\n");
    const std::string wire = shadowItem(7, 3);
    const int n = 20000;
    Json dom;
    table::AttrValue item;
    std::string stored;

    auto t0 = Clock::now();
    for (int i = 0; i < n; ++i) {
        (void)parseJson(wire, dom);
    }
    report("parse the request JSON", n, secondsSince(t0), std::format("{} bytes", wire.size()));

    t0 = Clock::now();
    for (int i = 0; i < n; ++i) {
        (void)table::wireToAttrMap(dom, item);
    }
    report("typed JSON -> attribute values", n, secondsSince(t0));

    t0 = Clock::now();
    for (int i = 0; i < n; ++i) {
        stored.clear();
        table::appendStoredItem(stored, item);
    }
    report("attribute values -> stored JSON", n, secondsSince(t0), std::format("{} bytes stored", stored.size()));

    std::string out;
    t0 = Clock::now();
    for (int i = 0; i < n; ++i) {
        out.clear();
        (void)table::storedItemToWire(out, stored);
    }
    report("stored JSON -> typed JSON (direct, the read path)", n, secondsSince(t0));

    t0 = Clock::now();
    for (int i = 0; i < n; ++i) {
        out.clear();
        table::AttrValue parsed;
        (void)table::parseStoredItem(stored, parsed);
        table::appendWireMap(out, parsed);
    }
    report("stored JSON -> typed JSON (through attribute values)", n, secondsSince(t0));

    // Binary: what storing base64 costs, and what storing raw bytes would.
    std::mt19937_64 rng(1);
    std::string bytes(1024 * 1024, '\0');
    for (auto& c : bytes) {
        c = static_cast<char>(rng());
    }
    const std::string base64 = table::base64EncodeCanonical(bytes);
    const int rounds = 200;
    t0 = Clock::now();
    bool ok = true;
    for (int i = 0; i < rounds; ++i) {
        ok = ok && table::isCanonicalBase64(base64);
    }
    double s = secondsSince(t0);
    report("binary 1 MB: check base64 (stored as sent)", rounds, s, std::format("{:.0f} MB/s of payload", rounds / s));
    t0 = Clock::now();
    for (int i = 0; i < rounds; ++i) {
        const auto decoded = table::base64Decode(base64);
        ok = ok && decoded.has_value();
    }
    s = secondsSince(t0);
    report("binary 1 MB: decode (a raw section, on write)", rounds, s,
           std::format("{:.0f} MB/s of payload", rounds / s));
    t0 = Clock::now();
    for (int i = 0; i < rounds; ++i) {
        ok = ok && table::base64EncodeCanonical(bytes).size() == base64.size();
    }
    s = secondsSince(t0);
    report("binary 1 MB: encode (a raw section, on read)", rounds, s,
           std::format("{:.0f} MB/s of payload", rounds / s));
    if (!ok) {
        fmt::print("  !! base64 round trip failed\n");
    }
}

// Measures one operation: `n` requests one at a time, then `concurrentN` with
// opt.concurrency in flight. The request bodies are built outside the measured
// regions. For one-at-a-time the MEDIAN is the latency: a memtable flush runs
// inside whichever write crosses the threshold and would otherwise be charged
// to the request that happened to be running. Requests per second comes from
// the concurrent phase, where that work is part of the cost.
struct Measure {
    Bench& b;
    const Options& opt;
    bool headerPrinted = false;

    bool wanted(std::string_view name) const {
        return opt.only.empty() || name.find(opt.only) != std::string_view::npos;
    }

    void header() {
        if (!headerPrinted) {
            fmt::print("  {:<50} {:>9} {:>9} {:>9} {:>10} {:>9} {:>11}  {}\n", "", "median us", "cpu us/op", "allocs/op",
                       "B reply", "cpu us/op", "requests/s", "");
            fmt::print("  {:<50} {:>9} {:>9} {:>9} {:>10} {:>9} {:>11}  {}\n", "", "(1 at a", "time)", "", "",
                       std::format("({} in", opt.concurrency), "flight)", "");
            headerPrinted = true;
        }
    }

    template <class Make>
    seastar::future<> operator()(std::string name, std::string operation, int n, int concurrentN, Make make,
                                 std::string extra = {}, bool setup = false) {
        if (!setup && !wanted(name)) {
            co_return;
        }
        header();
        if (g_profiler.running()) {
            g_profiler.section(name);
        }
        std::vector<double> samples;
        samples.reserve(static_cast<size_t>(n));
        std::vector<std::string> bodies;
        size_t responseBytes = 0;
        double cpu = 0;
        uint64_t mallocs = 0;
        for (int done = 0; done < n;) {
            const int batch = std::min(256, n - done);
            g_profiler.pause();
            bodies.clear();
            for (int i = 0; i < batch; ++i) {
                bodies.push_back(make(done + i));
                if (seastar::need_preempt()) {
                    co_await seastar::coroutine::maybe_yield();
                }
            }
            g_profiler.resume();
            const double cpu0 = threadCpuSeconds();
            const uint64_t mallocs0 = seastar::memory::stats().mallocs();
            for (auto& body : bodies) {
                const auto t0 = Clock::now();
                const std::string response = co_await b.call(operation, std::move(body));
                samples.push_back(secondsSince(t0) * 1e6);
                responseBytes += response.size();
            }
            cpu += threadCpuSeconds() - cpu0;
            mallocs += seastar::memory::stats().mallocs() - mallocs0;
            done += batch;
        }
        std::sort(samples.begin(), samples.end());
        const double median = samples[samples.size() / 2];

        double concurrentCpu = 0;
        double concurrentWall = 0;
        if (concurrentN > 0) {
            if (g_profiler.running()) {
                g_profiler.section(name + " [concurrent]");
            }
            for (int done = 0; done < concurrentN;) {
                const int batch = std::min(2048, concurrentN - done);
                g_profiler.pause();
                bodies.clear();
                size_t batchBytes = 0;
                for (int i = 0; i < batch; ++i) {
                    bodies.push_back(make(n + done + i));
                    batchBytes += bodies.back().size();
                    if (seastar::need_preempt()) {
                        co_await seastar::coroutine::maybe_yield();
                    }
                    if (batchBytes >= 16 * 1024 * 1024 && bodies.size() >= static_cast<size_t>(opt.concurrency)) {
                        break;
                    }
                }
                const int generated = static_cast<int>(bodies.size());
                g_profiler.resume();
                size_t next = 0;
                const double cpu0 = threadCpuSeconds();
                const auto t0 = Clock::now();
                const std::vector<int> workers(static_cast<size_t>(opt.concurrency));
                co_await seastar::parallel_for_each(workers, [&](int) -> seastar::future<> {
                    while (next < bodies.size()) {
                        std::string body = std::move(bodies[next++]);
                        (void)co_await b.call(operation, std::move(body));
                    }
                });
                concurrentWall += secondsSince(t0);
                concurrentCpu += threadCpuSeconds() - cpu0;
                done += generated;
            }
        }
        const auto perOp = [](double total, int ops) { return ops ? total * 1e6 / static_cast<double>(ops) : 0.0; };
        fmt::print("  {:<50} {:>9.1f} {:>9.1f} {:>9.1f} {:>10} {:>9} {:>11}  {}\n", name, median, perOp(cpu, n),
                   static_cast<double>(mallocs) / static_cast<double>(n), responseBytes / static_cast<size_t>(n),
                   concurrentN ? std::format("{:.1f}", perOp(concurrentCpu, concurrentN)) : std::string("-"),
                   concurrentN ? std::format("{:.0f}", static_cast<double>(concurrentN) / concurrentWall)
                               : std::string("-"),
                   extra);
    }
};

seastar::future<> run(Options opt) {
    const std::string dataDir = "table_bench_data";
    std::filesystem::remove_all(dataDir);
    auto cfg = timestar::config();
    cfg.server.data_dir = dataDir;
    cfg.docstore.enabled = true;
    cfg.docstore.wal_sync_mode = opt.sync;
    timestar::setGlobalConfig(cfg);

    Bench b;
    co_await b.stores.start();
    co_await b.stores.invoke_on_all([](DocStore& s) { return s.start(); });
    co_await table::TableOps(b.stores).recover();
    b.handler = std::make_unique<HttpDynamoDbHandler>(&b.stores);
    fmt::print("\nTable store benchmark, DynamoDB protocol ({} shard(s), wal_sync_mode = {})\n", timestar::shardCount(),
               opt.sync);
    if (!opt.profile.empty()) {
        g_profiler.start(200);
    }
    if (opt.servePort != 0) {
        // One handler per shard, as the server does it.
        static thread_local std::unique_ptr<HttpDynamoDbHandler> shardHandler;
        auto server = std::make_unique<seastar::httpd::http_server_control>();
        co_await server->start();
        co_await server->server().invoke_on_all([](seastar::httpd::http_server& s) {
            s.set_content_length_limit(64 * 1024 * 1024);
            s.set_content_streaming(true);
        });
        co_await server->set_routes([&b](seastar::httpd::routes& r) {
            shardHandler = std::make_unique<HttpDynamoDbHandler>(&b.stores);
            shardHandler->registerRoutes(r);
        });
        seastar::listen_options listen;
        listen.lba = seastar::server_socket::load_balancing_algorithm::connection_distribution;
        listen.reuse_address = true;
        co_await server->listen(seastar::socket_address(seastar::net::inet_address("0.0.0.0"),
                                                         static_cast<uint16_t>(opt.servePort)),
                                listen);
        fmt::print("Serving the DynamoDB endpoint on port {} for {} s\n", opt.servePort, opt.serveSeconds);
        if (g_profiler.running()) {
            g_profiler.section("serve");
        }
        co_await seastar::sleep(std::chrono::seconds(opt.serveSeconds));
        co_await server->stop();
        co_await seastar::smp::invoke_on_all([] { shardHandler.reset(); });
        if (g_profiler.running()) {
            g_profiler.stop();
            g_profiler.write(opt.profile);
            fmt::print("Profile written to {}\n", opt.profile);
        }
        co_await b.stores.invoke_on_all([](DocStore& s) { return s.stop(); });
        co_await b.stores.stop();
        if (!opt.keep) {
            std::filesystem::remove_all(dataDir);
        }
        co_return;
    }
    Measure measure{b, opt};

    (void)co_await b.call("CreateTable", createTable("DeviceShadow", "deviceId", "shadowName", 'S', "projectId"));
    (void)co_await b.call("CreateTable", createTable("Events", "deviceId", "at", 'N'));
    (void)co_await b.call("CreateTable", createTable("Files", "fileId", "", 'S'));
    std::mt19937_64 rng(42);
    const int devices = opt.devices;
    auto anyDevice = [&rng, devices] { return static_cast<int>(rng() % static_cast<uint64_t>(devices)); };
    auto shadowKey = [](int device) {
        return std::format(
            R"("TableName":"DeviceShadow","Key":{{"deviceId":{{"S":"device-{:05}"}},"shadowName":{{"S":"default"}}}})",
            device);
    };

    // ------------------------------------------------------------ shadows
    fmt::print("\nDevice shadows (5 KB, 60 sensors, one index)\n");
    co_await measure(
        "PutItem (new)", "PutItem", devices, 0,
        [](int i) { return R"({"TableName":"DeviceShadow","Item":)" + shadowItem(i, 1) + "}"; }, "", true);
    const int n = 20000;
    co_await measure("GetItem", "GetItem", n, 2 * n, [&](int) { return "{" + shadowKey(anyDevice()) + "}"; });
    co_await measure("GetItem, two attributes projected", "GetItem", n, 2 * n, [&](int) {
        return "{" + shadowKey(anyDevice()) + R"(,"ProjectionExpression":"version, updatedAt"})";
    });
    co_await measure("PutItem (overwrite)", "PutItem", n, 2 * n, [&](int i) {
        return R"({"TableName":"DeviceShadow","Item":)" + shadowItem(anyDevice(), 2 + i) + "}";
    });
    co_await measure("PutItem, conditional on version", "PutItem", n, 2 * n, [&](int i) {
        return R"({"TableName":"DeviceShadow","Item":)" + shadowItem(anyDevice(), 100000 + i) +
               R"(,"ConditionExpression":"attribute_not_exists(deviceId) OR version < :v",)"
               R"("ExpressionAttributeValues":{":v":{"N":")" +
               std::to_string(100000 + i) + "\"}}}";
    });
    co_await measure("UpdateItem, one sensor + a counter", "UpdateItem", n, 2 * n, [&](int) {
        return "{" + shadowKey(anyDevice()) +
               R"(,"UpdateExpression":"SET reportedState.sensor07 = :t ADD updates :one",)"
               R"("ExpressionAttributeValues":{":t":{"N":"21.5"},":one":{"N":"1"}}})";
    });
    co_await measure("UpdateItem, SET n = if_not_exists(n, 0) + 1", "UpdateItem", n, 2 * n, [&](int) {
        return "{" + shadowKey(anyDevice()) +
               R"j(,"UpdateExpression":"SET seen = if_not_exists(seen, :zero) + :one, updatedAt = updatedAt + :one",)j"
               R"("ExpressionAttributeValues":{":zero":{"N":"0"},":one":{"N":"1"}}})";
    });
    co_await measure("BatchWriteItem, 25 shadows", "BatchWriteItem", 400, 1200, [&](int i) {
        std::string body = R"({"RequestItems":{"DeviceShadow":[)";
        const int first = anyDevice();
        for (int k = 0; k < 25; ++k) {
            body += (k ? "," : "") + (R"({"PutRequest":{"Item":)" + shadowItem((first + k) % devices, 900000 + i) + "}}");
        }
        return body + "]}}";
    });
    co_await measure("BatchGetItem, 25 shadows", "BatchGetItem", 400, 1200, [&](int) {
        std::string body = R"({"RequestItems":{"DeviceShadow":{"Keys":[)";
        const int first = anyDevice();
        for (int k = 0; k < 25; ++k) {
            body += std::format(R"({}{{"deviceId":{{"S":"device-{:05}"}},"shadowName":{{"S":"default"}}}})",
                                k ? "," : "", (first + k) % devices);
        }
        return body + "]}}}";
    });
    co_await measure(
        "Query an index (a project's shadows)", "Query", 400, 1200,
        [](int i) {
            return std::format(
                R"({{"TableName":"DeviceShadow","IndexName":"by-projectId","KeyConditionExpression":"projectId = :p",)"
                R"("ExpressionAttributeValues":{{":p":{{"S":"proj-{}"}}}}}})",
                i % 50);
        },
        std::format("{} shadows per project", devices / 50));
    co_await measure("Scan, 100 items, two attributes projected", "Scan", 200, 600, [](int) {
        return std::string(R"({"TableName":"DeviceShadow","Limit":100,"ProjectionExpression":"deviceId, version"})");
    });

    // ------------------------------------------------------------- events
    fmt::print("\nEvents (one partition of 2,000 rows of 300 B, numeric range key)\n");
    co_await measure(
        "PutItem", "PutItem", 2000, 0,
        [](int i) {
            return std::format(R"({{"TableName":"Events","Item":{{"deviceId":{{"S":"device-00001"}},)"
                               R"("at":{{"N":"{}"}},"kind":{{"S":"{}"}},"message":{{"S":"{}"}}}}}})",
                               1765432100000LL + i * 1000, i % 3 ? "info" : "alert", std::string(200, 'm'));
        },
        "", true);
    co_await b.stores.invoke_on_all([](DocStore& s) { return s.flush(); });
    co_await measure("PutItem (small rows, many partitions)", "PutItem", n, 2 * n, [&](int i) {
        return std::format(R"({{"TableName":"Events","Item":{{"deviceId":{{"S":"device-{:05}"}},)"
                           R"("at":{{"N":"{}"}},"kind":{{"S":"info"}},"message":{{"S":"{}"}}}}}})",
                           2 + anyDevice(), 1765432100000LL + i, std::string(200, 'm'));
    });
    co_await measure("GetItem (small row)", "GetItem", n, 2 * n, [](int i) {
        return std::format(
            R"({{"TableName":"Events","Key":{{"deviceId":{{"S":"device-00001"}},"at":{{"N":"{}"}}}}}})",
            1765432100000LL + (i % 2000) * 1000);
    });
    const std::string events =
        R"({"TableName":"Events","KeyConditionExpression":"deviceId = :d","ExpressionAttributeValues":{":d":{"S":"device-00001"}})";
    co_await measure("Query: the latest row (descending, Limit 1)", "Query", n, 2 * n,
                     [&](int) { return events + R"(,"ScanIndexForward":false,"Limit":1})"; });
    co_await measure("Query: the first row (ascending, Limit 1)", "Query", n, 2 * n,
                     [&](int) { return events + R"(,"Limit":1})"; });
    co_await measure("Query: the latest 20", "Query", 4000, 8000,
                     [&](int) { return events + R"(,"ScanIndexForward":false,"Limit":20})"; });
    co_await measure("Query: the whole partition", "Query", 300, 600, [&](int) { return events + "}"; });
    co_await measure("Query: the whole partition, filtered to a third", "Query", 300, 600, [](int) {
        return std::string(
            R"({"TableName":"Events","KeyConditionExpression":"deviceId = :d","FilterExpression":"kind = :k",)"
            R"("ExpressionAttributeValues":{":d":{"S":"device-00001"},":k":{"S":"alert"}}})");
    });

    // ------------------------------------------------------- transactions
    fmt::print("\nTransactions\n");
    co_await measure(
        "TransactWriteItems, two shadows", "TransactWriteItems", 5000, 10000,
        [&](int) {
            const int a = anyDevice();
            const int c = (a + 1 + static_cast<int>(rng() % 50)) % devices;
            return R"({"TransactItems":[{"Update":{)" + shadowKey(a) +
                   R"j(,"UpdateExpression":"ADD transfers :one","ConditionExpression":"attribute_exists(deviceId)",)j"
                   R"("ExpressionAttributeValues":{":one":{"N":"1"}}}},{"Update":{)" +
                   shadowKey(c) +
                   R"(,"UpdateExpression":"ADD transfers :one","ExpressionAttributeValues":{":one":{"N":"1"}}}}]})";
        },
        timestar::shardCount() > 1 ? "about half span two shards: an intent and three fsyncs"
                                   : "one shard: one atomic batch");

    co_await measure("TransactWriteItems, two puts of a shadow", "TransactWriteItems", 5000, 10000, [&](int i) {
        const int a = anyDevice();
        const int c = (a + 1 + static_cast<int>(rng() % 50)) % devices;
        return R"({"TransactItems":[{"Put":{"TableName":"DeviceShadow","Item":)" + shadowItem(a, 700000 + i) +
               R"(}},{"Put":{"TableName":"DeviceShadow","Item":)" + shadowItem(c, 700000 + i) + "}}]}";
    });

    // ---------------------------------------------------------------- mix
    // What a shadow service does all day: mostly reads, a steady stream of
    // partial updates, the occasional full report.
    fmt::print("\nMixed workload on the shadows (70% GetItem, 20% UpdateItem, 10% PutItem)\n");
    {
        std::vector<std::string> operations;
        const auto pick = [&](int i) {
            const uint64_t roll = rng() % 10;
            if (roll < 7) {
                operations.emplace_back("GetItem");
                return "{" + shadowKey(anyDevice()) + "}";
            }
            if (roll < 9) {
                operations.emplace_back("UpdateItem");
                return "{" + shadowKey(anyDevice()) +
                       R"(,"UpdateExpression":"SET reportedState.sensor07 = :t ADD updates :one",)"
                       R"("ExpressionAttributeValues":{":t":{"N":"21.5"},":one":{"N":"1"}}})";
            }
            operations.emplace_back("PutItem");
            return R"({"TableName":"DeviceShadow","Item":)" + shadowItem(anyDevice(), 500000 + i) + "}";
        };
        if (measure.wanted("Mixed")) {
            if (g_profiler.running()) {
                g_profiler.section("Mixed");
            }
            const int total = 60000;
            double wall = 0;
            double cpu = 0;
            uint64_t mallocs = 0;
            std::vector<std::string> bodies;
            for (int done = 0; done < total;) {
                const int batch = std::min(4096, total - done);
                g_profiler.pause();
                bodies.clear();
                operations.clear();
                for (int i = 0; i < batch; ++i) {
                    bodies.push_back(pick(done + i));
                }
                g_profiler.resume();
                size_t next = 0;
                const std::vector<int> workers(static_cast<size_t>(opt.concurrency));
                const double cpu0 = threadCpuSeconds();
                const uint64_t mallocs0 = seastar::memory::stats().mallocs();
                const auto t0 = Clock::now();
                co_await seastar::parallel_for_each(workers, [&](int) -> seastar::future<> {
                    while (next < bodies.size()) {
                        const size_t mine = next++;
                        (void)co_await b.call(operations[mine], std::move(bodies[mine]));
                    }
                });
                wall += secondsSince(t0);
                cpu += threadCpuSeconds() - cpu0;
                mallocs += seastar::memory::stats().mallocs() - mallocs0;
                done += batch;
            }
            fmt::print("  {:<50} {:>9} {:>9} {:>9.1f} {:>10} {:>9.1f} {:>11.0f}\n",
                       std::format("{} requests, {} in flight", total, opt.concurrency), "-", "-",
                       static_cast<double>(mallocs) / total, "-", cpu * 1e6 / total, total / wall);
        }
    }

    // ------------------------------------------------------------- binary
    if (measure.wanted("Files")) {
        fmt::print("\nFiles (one 256 KB binary attribute each, stored as base64 inside the JSON item)\n");
        const uint64_t before = co_await b.sstableBytes();
        const int files = 100;
        const size_t fileBytes = 256 * 1024;
        std::string raw(fileBytes, '\0');
        // Half incompressible, half text-like: roughly what a mix of archives and
        // source files averages to.
        for (size_t i = 0; i < raw.size(); ++i) {
            raw[i] = i < raw.size() / 2 ? static_cast<char>(rng()) : static_cast<char>('a' + (i * 7) % 23);
        }
        const std::string base64 = table::base64EncodeCanonical(raw);
        co_await measure("Files: PutItem", "PutItem", files, 0, [&](int i) {
            return std::format(R"({{"TableName":"Files","Item":{{"fileId":{{"S":"file-{}"}},"content":{{"B":")", i) +
                   base64 + "\"}}}";
        });
        const uint64_t after = co_await b.sstableBytes();
        co_await measure("Files: GetItem", "GetItem", files * 5, files * 5, [&](int i) {
            return std::format(R"({{"TableName":"Files","Key":{{"fileId":{{"S":"file-{}"}}}}}})", i % files);
        });
        fmt::print("  on disk: {:.1f} MB for {:.1f} MB of binary ({:.0f}% of the raw bytes; the base64 text is 133%)\n",
                   static_cast<double>(after - before) / 1048576.0, static_cast<double>(files * fileBytes) / 1048576.0,
                   100.0 * static_cast<double>(after - before) / static_cast<double>(files * fileBytes));
    }

    const auto memory = seastar::memory::stats();
    fmt::print("\nShard memory in use at the end: {:.1f} MB ({} live objects)\n",
               static_cast<double>(memory.allocated_memory()) / 1048576.0, memory.live_objects());

    if (g_profiler.running()) {
        g_profiler.stop();
        g_profiler.write(opt.profile);
        fmt::print("Profile written to {}\n", opt.profile);
    }
    co_await b.stores.invoke_on_all([](DocStore& s) { return s.stop(); });
    co_await b.stores.stop();
    if (!opt.keep) {
        std::filesystem::remove_all(dataDir);
    }

    // Last: these are tight loops on the reactor thread, and the stall
    // detector says so.
    if (measure.wanted("Codec")) {
        codecStages();
    }
}

}  // namespace

int main(int argc, char** argv) {
    namespace po = boost::program_options;
    seastar::app_template app;
    app.add_options()("devices", po::value<int>()->default_value(2000), "device shadows")(
        "sync", po::value<std::string>()->default_value("interval"), "docstore.wal_sync_mode: always | interval")(
        "only", po::value<std::string>()->default_value(""), "measure only operations whose name contains this")(
        "concurrency", po::value<int>()->default_value(64), "requests in flight for the requests-per-second figure")(
        "profile", po::value<std::string>()->default_value(""), "sample the reactor thread's stack into this file")(
        "serve", po::value<int>()->default_value(0), "serve the endpoint over HTTP on this port instead of measuring")(
        "serve-seconds", po::value<int>()->default_value(20), "how long --serve runs")(
        "keep", "leave the data directory behind");
    return app.run(argc, argv, [&app]() -> seastar::future<int> {
        Options opt;
        const auto& args = app.configuration();
        opt.devices = args["devices"].as<int>();
        opt.sync = args["sync"].as<std::string>();
        opt.keep = args.count("keep") > 0;
        opt.only = args["only"].as<std::string>();
        opt.concurrency = std::max(1, args["concurrency"].as<int>());
        opt.profile = args["profile"].as<std::string>();
        opt.servePort = args["serve"].as<int>();
        opt.serveSeconds = args["serve-seconds"].as<int>();
        co_await run(opt);
        co_return 0;
    });
}
