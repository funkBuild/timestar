// Document store benchmark.
//
// Loads a dataset shaped like the production iot-core tables (measured
// December 2026: ~10,000 collections of which all but a couple of dozen hold
// ~17 small documents, one audit collection of ~50,000 documents, and ~1,600
// device shadows of a few kilobytes rewritten continuously) and times the
// operations those tables actually see.
//
//   ./docstore_benchmark [--small-collections N] [--large-docs N] [--shadows N]
//                        [--sync always|interval] [--keep]
//
// Runs on one shard: every number is per core.

#include "../../lib/config/timestar_config.hpp"
#include "../../lib/docstore/doc_store.hpp"
#include "sampling_profiler.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <format>
#include <random>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/thread.hh>
#include <string>
#include <vector>

using namespace timestar::docstore;
using Clock = std::chrono::steady_clock;

namespace {

struct Options {
    int smallCollections = 2000;
    int docsPerSmall = 17;
    int largeDocs = 50000;
    int shadows = 1600;
    std::string sync = "interval";
    bool keep = false;
    std::string profile;
};

timestar::bench::SamplingProfiler g_profiler;

double secondsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

void report(const std::string& name, uint64_t ops, double seconds, const std::string& extra = {}) {
    const double perOp = ops ? seconds * 1e6 / static_cast<double>(ops) : 0;
    fmt::print("  {:<46} {:>9} ops {:>9.3f} s {:>11.0f} ops/s {:>9.1f} us/op  {}\n", name, ops, seconds,
               seconds > 0 ? static_cast<double>(ops) / seconds : 0.0, perOp, extra);
}

// A notification-style document: ~650 bytes, 13 scalar fields.
std::string smallDoc(int collection, int i) {
    return std::format(
        R"({{"id":"n-{:04}-{:03}","userId":"user-{}","type":"{}","title":"Valve {} changed state","body":"{}",)"
        R"("read":{},"createdAt":"2026-12-{:02}T10:{:02}:00.000Z","objectId":"valve-{}","severity":{},)"
        R"("channel":"push","projectId":"proj-{}","seq":{},"meta":{{"source":"rule","attempt":{}}}}})",
        collection, i, collection, i % 3 ? "info" : "alert", i, std::string(360, 'b'), i % 2 ? "true" : "false",
        1 + i % 28, i % 60, i % 5, i % 4, collection % 50, i, i % 3);
}

// An audit-style document: ~830 bytes, 21 fields, several low-cardinality.
std::string auditDoc(int i) {
    static const char* kEvents[] = {"start", "stop", "fault", "pressure", "ack", "timeout", "retry"};
    return std::format(
        R"({{"id":"evt-{:07}","key":"k-{:07}","eventId":"e-{:07}","requestId":"req-{:04}","incidentId":"inc-{}",)"
        R"("message":"{}","eventType":"{}","pressureSampleAgeSec":{},"source":"src-{}","runDurationSec":{},)"
        R"("pressureSampledAt":"2026-12-11T{:02}:{:02}:{:02}.000Z","pressureContext":"{}","durationQuality":"measured",)"
        R"("pressureKpa":{},"state":"s{}","timestamp":{},"faultWord":{},"expectedState":"running","cannon":"c{}",)"
        R"("detectedAt":"d{}","severity":{},"mode":"m{}"}})",
        i, i, i, i % 570, i % 7, std::string(330, 'm'), kEvents[i % 7], i % 105, i % 15, i * 3 % 9973, i % 24, i % 60,
        i % 60, i % 2 ? "run" : "idle", 100 + i % 2681, i % 7, 1765000000000LL + i * 1000LL, i % 3, i % 6, i % 7,
        i % 3, i % 3);
}

// A device shadow: `bytes` of JSON, of which a write changes two small fields.
std::string shadowDoc(int device, int version, size_t bytes) {
    std::string doc = std::format(R"({{"version":{},"projectId":"proj-{}","desiredState":{{"interval":60}},)"
                                  R"("reportedState":{{"temp":{},"battery":{},"blob":")",
                                  version, device % 50, 20 + version % 10, 90 - version % 40);
    if (doc.size() + 4 < bytes) {
        doc.append(bytes - doc.size() - 4, 'r');
    }
    doc.append("\"}}");
    return doc;
}

seastar::future<> run(Options opt) {
    const std::string dataDir = "docstore_bench_data";
    std::filesystem::remove_all(dataDir);
    auto cfg = timestar::config();
    cfg.server.data_dir = dataDir;
    cfg.docstore.enabled = true;
    cfg.docstore.wal_sync_mode = opt.sync;
    cfg.docstore.index_mode = "advise";
    timestar::setGlobalConfig(cfg);

    DocStore store;
    co_await store.start();
    if (!opt.profile.empty()) {
        g_profiler.start(250);
    }
    fmt::print("\nDocument store benchmark (1 shard, wal_sync_mode = {})\n", opt.sync);

    // ---------------------------------------------------------------- load
    fmt::print("\nLoad\n");
    auto t0 = Clock::now();
    uint64_t loaded = 0;
    for (int c = 0; c < opt.smallCollections; ++c) {
        std::string body = R"({"documents":[)";
        for (int i = 0; i < opt.docsPerSmall; ++i) {
            body += (i ? "," : "") + smallDoc(c, i);
        }
        body += "]}";
        (void)co_await store.insertDocuments("proj", std::format("notifications_new_{}", c), body);
        loaded += static_cast<uint64_t>(opt.docsPerSmall);
    }
    report(std::format("insertMany, {} docs x {} collections", opt.docsPerSmall, opt.smallCollections), loaded,
           secondsSince(t0));

    t0 = Clock::now();
    static constexpr int kBatch = 500;
    for (int i = 0; i < opt.largeDocs; i += kBatch) {
        std::string body = R"({"documents":[)";
        for (int j = i; j < std::min(i + kBatch, opt.largeDocs); ++j) {
            body += (j > i ? "," : "") + auditDoc(j);
        }
        body += "]}";
        (void)co_await store.insertDocuments("proj", "cannon_audit", body);
    }
    report(std::format("insertMany, {} docs into one collection", opt.largeDocs),
           static_cast<uint64_t>(opt.largeDocs), secondsSince(t0));

    t0 = Clock::now();
    for (int d = 0; d < opt.shadows; ++d) {
        const std::string device = std::format("device-{}", d);
        const std::string shadow = shadowDoc(d, 1, d % 4 == 0 ? 7000 : 2000);
        (void)co_await store.put(ItemAddr{"prod", device, "DeviceShadow", "default"}, ValueFormat::JsonDoc, shadow);
    }
    report("put, device shadows (2-7 KB JSON)", static_cast<uint64_t>(opt.shadows), secondsSince(t0));
    co_await store.flush();
    co_await store.compact();
    fmt::print("  on disk after compaction: {:.1f} MB in {} SSTable(s)\n",
               static_cast<double>(store.lsm().sstableBytes()) / 1e6, store.lsm().sstableCount());

    std::mt19937 rng(7);
    auto compile = [](const std::string& q) {
        Json j;
        (void)parseJson(q, j);
        return std::move(*Matcher::compile(j));
    };
    QueryOptions unbounded;
    unbounded.pageBytes = 256 << 20;
    unbounded.scanBytes = 256 << 20;

    // -------------------------------------------------- small collections
    fmt::print("\nSmall collections ({} docs each)\n", opt.docsPerSmall);
    {
        g_profiler.section("small: query {}");
        const Matcher all = compile("{}");
        const int n = 20000;
        uint64_t docs = 0;
        const auto m0 = seastar::memory::stats().mallocs();
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            auto page = co_await store.queryDocuments(
                "proj", std::format("notifications_new_{}", rng() % static_cast<unsigned>(opt.smallCollections)), all,
                unbounded);
            docs += page.count;
        }
        const double s = secondsSince(t0);
        const auto allocs = (seastar::memory::stats().mallocs() - m0) / static_cast<uint64_t>(n);
        report("query {} (whole collection)", static_cast<uint64_t>(n), s,
               std::format("{:.0f} docs/s, {} allocs/op", static_cast<double>(docs) / s, allocs));
    }
    {
        g_profiler.section("small: query {objectId}");
        const Matcher byField = compile(R"({"objectId":"valve-3"})");
        const int n = 20000;
        const auto m0 = seastar::memory::stats().mallocs();
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            (void)co_await store.queryDocuments(
                "proj", std::format("notifications_new_{}", rng() % static_cast<unsigned>(opt.smallCollections)),
                byField, unbounded);
        }
        const auto allocs = (seastar::memory::stats().mallocs() - m0) / static_cast<uint64_t>(n);
        report("query {objectId: x} (scan + byte prefilter)", static_cast<uint64_t>(n), secondsSince(t0),
               std::format("{} allocs/op", allocs));
    }
    {
        g_profiler.section("small: query {id}");
        const int n = 50000;
        const auto m0 = seastar::memory::stats().mallocs();
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const int c = static_cast<int>(rng() % static_cast<unsigned>(opt.smallCollections));
            const Matcher byId = compile(std::format(R"({{"id":"n-{:04}-{:03}"}})", c, i % opt.docsPerSmall));
            (void)co_await store.queryDocuments("proj", std::format("notifications_new_{}", c), byId, unbounded);
        }
        const auto allocs = (seastar::memory::stats().mallocs() - m0) / static_cast<uint64_t>(n);
        report("query {id: x} (point read, incl. query compile)", static_cast<uint64_t>(n), secondsSince(t0),
               std::format("{} allocs/op", allocs));
    }
    {
        g_profiler.section("small: update {id}");
        const Updater markRead = std::move(*Updater::compile([] {
            Json j;
            (void)parseJson(R"({"$set":{"read":true},"$inc":{"seq":1}})", j);
            return j;
        }()));
        const int n = 20000;
        const auto m0 = seastar::memory::stats().mallocs();
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const int c = static_cast<int>(rng() % static_cast<unsigned>(opt.smallCollections));
            const Matcher byId = compile(std::format(R"({{"id":"n-{:04}-{:03}"}})", c, i % opt.docsPerSmall));
            (void)co_await store.updateDocuments("proj", std::format("notifications_new_{}", c), byId, markRead);
        }
        const auto allocs = (seastar::memory::stats().mallocs() - m0) / static_cast<uint64_t>(n);
        report("update {id: x} $set + $inc", static_cast<uint64_t>(n), secondsSince(t0),
               std::format("{} allocs/op", allocs));
    }
    {
        g_profiler.section("small: insert one");
        const int n = 20000;
        const auto m0 = seastar::memory::stats().mallocs();
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const int c = static_cast<int>(rng() % static_cast<unsigned>(opt.smallCollections));
            const std::string body = R"({"document":)" + smallDoc(c, 100 + i % 50) + "}";
            (void)co_await store.insertDocuments("proj", std::format("notifications_new_{}", c), body);
        }
        const auto allocs = (seastar::memory::stats().mallocs() - m0) / static_cast<uint64_t>(n);
        report("insert one document", static_cast<uint64_t>(n), secondsSince(t0),
               std::format("{} allocs/op", allocs));
    }

    // ---------------------------------------------------- large collection
    fmt::print("\nLarge collection ({} docs)\n", opt.largeDocs);
    auto timeQuery = [&](const std::string& label, const std::string& query, int repeats,
                         bool allowIndex) -> seastar::future<> {
        g_profiler.section(label);
        const Matcher m = compile(query);
        QueryOptions o = unbounded;
        o.allowIndex = allowIndex;
        uint64_t examined = 0, bytes = 0, returned = 0;
        std::string route;
        const auto start = Clock::now();
        for (int i = 0; i < repeats; ++i) {
            auto page = co_await store.queryDocuments("proj", "cannon_audit", m, o);
            examined += page.explain.examined;
            bytes += page.explain.examinedBytes;
            returned += page.count;
            route = page.explain.route;
        }
        const double s = secondsSince(start);
        report(label, static_cast<uint64_t>(repeats), s,
               std::format("{} | {} examined, {} returned per query | {:.0f} MB/s", route,
                           examined / static_cast<uint64_t>(repeats), returned / static_cast<uint64_t>(repeats),
                           static_cast<double>(bytes) / 1e6 / s));
    };
    co_await timeQuery("scan: {} (return everything)", "{}", 3, false);
    co_await timeQuery("scan: {requestId: x}  (equality, prefilter)", R"({"requestId":"req-0042"})", 10, false);
    co_await timeQuery("scan: {eventType: x}  (1 in 7 match)", R"({"eventType":"fault"})", 5, false);
    co_await timeQuery("scan: {pressureKpa: {$gt}}  (range, parse all)", R"({"pressureKpa":{"$gt":2700}})", 5, false);
    co_await timeQuery("scan: {requestId, severity}  (two conditions)", R"({"requestId":"req-0042","severity":1})", 10,
                       false);

    t0 = Clock::now();
    (void)co_await store.createIndex("proj", "cannon_audit", "requestId");
    (void)co_await store.createIndex("proj", "cannon_audit", "pressureKpa");
    co_await store.waitForIndexTasks();
    report("build 2 indexes (backfill)", static_cast<uint64_t>(opt.largeDocs) * 2, secondsSince(t0));

    co_await timeQuery("index: {requestId: x}", R"({"requestId":"req-0042"})", 200, true);
    co_await timeQuery("index: {pressureKpa: {$gt}}", R"({"pressureKpa":{"$gt":2700}})", 50, true);
    co_await timeQuery("index: {requestId, severity}", R"({"requestId":"req-0042","severity":1})", 200, true);
    {
        const int n = 5000;
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const std::string body = R"({"document":)" + auditDoc(opt.largeDocs + i) + "}";
            (void)co_await store.insertDocuments("proj", "cannon_audit", body);
        }
        report("insert one document (2 indexes maintained)", static_cast<uint64_t>(n), secondsSince(t0));
    }

    // ------------------------------------------------------- keyed tables
    fmt::print("\nKeyed tables ({} device shadows)\n", opt.shadows);
    {
        const int n = 30000;
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const int d = static_cast<int>(rng() % static_cast<unsigned>(opt.shadows));
            (void)co_await store.get(ItemAddr{"prod", std::format("device-{}", d), "DeviceShadow", "default"});
        }
        report("get shadow", static_cast<uint64_t>(n), secondsSince(t0));
    }
    {
        const int n = 20000;
        uint64_t bytes = 0;
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const int d = static_cast<int>(rng() % static_cast<unsigned>(opt.shadows));
            const std::string shadow = shadowDoc(d, 2 + i, d % 4 == 0 ? 7000 : 2000);
            bytes += shadow.size();
            (void)co_await store.put(ItemAddr{"prod", std::format("device-{}", d), "DeviceShadow", "default"},
                                     ValueFormat::JsonDoc, shadow);
        }
        const double s = secondsSince(t0);
        report("put shadow (overwrite, 2-7 KB)", static_cast<uint64_t>(n), s,
               std::format("{:.1f} MB/s, {} flushes, WAL now {:.1f} MB", static_cast<double>(bytes) / 1e6 / s,
                           store.lsm().flushCount(), static_cast<double>(store.lsm().walBytesSinceRotate()) / 1e6));
    }
    {
        // Compare-and-set as ShadowSyncState does it: read, then write if unchanged.
        const int n = 20000;
        uint64_t failures = 0;
        const std::string state(2000, 's');
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const int d = static_cast<int>(rng() % static_cast<unsigned>(opt.shadows));
            const std::string device = std::format("device-{}", d);
            const ItemAddr addr{"prod", device, "ShadowSyncState", ""};
            auto current = co_await store.get(addr);
            Condition cond;
            if (current) {
                cond.kind = Condition::Kind::IfRev;
                cond.rev = current->rev;
            } else {
                cond.kind = Condition::Kind::IfAbsent;
            }
            auto w = co_await store.put(addr, ValueFormat::Opaque, state, cond);
            failures += w.status == Status::Ok ? 0 : 1;
        }
        report("get + conditional put (2 KB state)", static_cast<uint64_t>(n), secondsSince(t0),
               std::format("{} condition failures", failures));
    }
    {
        g_profiler.section("kv: list shadows");
        const int n = 10000;
        uint64_t items = 0;
        t0 = Clock::now();
        for (int i = 0; i < n; ++i) {
            const int d = static_cast<int>(rng() % static_cast<unsigned>(opt.shadows));
            auto page = co_await store.range("prod", std::format("device-{}", d), "DeviceShadow", "", std::nullopt,
                                             100, 1 << 20);
            items += page.items.size();
        }
        report("list a device's shadows", static_cast<uint64_t>(n), secondsSince(t0),
               std::format("{:.1f} items each", static_cast<double>(items) / n));
    }
    g_profiler.pause();

    // ------------------------------------------------- write encoding, A/B
    // The same writes sent in canonical form (what JSON.stringify produces:
    // verified in one pass and stored as sent) and with one space added (parsed
    // into a DOM and written back out). Everything after the encoding step is
    // identical, so the difference is the cost of the encoding itself.
    fmt::print("\nWrite encoding: already-canonical text vs. text that has to be parsed and rewritten (median call)\n");
    {
        auto sensors = [](int device, int version, bool canonical) {
            std::string doc = canonical ? "{" : "{ ";
            doc += std::format(R"("version":{},"projectId":"proj-{}","reportedState":{{)", version, device % 50);
            for (int f = 0; f < 60; ++f) {
                doc += std::format("{}\"sensor{}\":{{\"value\":{},\"unit\":\"kPa\",\"ok\":true}}", f ? "," : "", f,
                                   20.5 + (f + version) % 40);
            }
            doc += R"(},"metadata":{"reported":{)";
            for (int f = 0; f < 60; ++f) {
                doc += std::format("{}\"sensor{}\":{{\"timestamp\":{}}}", f ? "," : "", f, 1765447200 + f + version);
            }
            doc += "}}}";
            return doc;
        };
        // The two variants alternate and only the store call is timed. Each
        // row is the MEDIAN call: a memtable flush runs inside whichever write
        // crosses the threshold, and with strict alternation that is always
        // the same variant, so totals would charge every flush to one side.
        using Seconds = std::chrono::duration<double>;
        auto reportMedian = [](const std::string& name, std::vector<double>& samples, uint64_t opsPerSample,
                               const std::string& extra = {}) {
            std::nth_element(samples.begin(), samples.begin() + static_cast<std::ptrdiff_t>(samples.size() / 2),
                             samples.end());
            const double median = samples[samples.size() / 2];
            report(name, samples.size() * opsPerSample, median * static_cast<double>(samples.size()), extra);
        };
        {
            std::vector<double> spent[2];
            uint64_t bytes = 0;
            const int n = 20000;
            for (int i = 0; i < n; ++i) {
                for (const bool canonical : {true, false}) {
                    const int d = i % 200;
                    const std::string shadow = sensors(d, i, canonical);
                    bytes += shadow.size();
                    const ItemAddr addr{"prod", std::format("device-{}", d),
                                        canonical ? "SensorShadowA" : "SensorShadowB", "default"};
                    const auto start = Clock::now();
                    (void)co_await store.put(addr, ValueFormat::JsonDoc, shadow);
                    spent[canonical ? 0 : 1].push_back(Seconds(Clock::now() - start).count());
                }
            }
            reportMedian("put shadow, 60 sensors (canonical)", spent[0], 1,
                         std::format("{} bytes each", bytes / (2 * static_cast<uint64_t>(n))));
            reportMedian("put shadow, 60 sensors (rewritten)", spent[1], 1);
        }
        {
            std::vector<double> spent[2];
            const int batches = 100;
            for (int b = 0; b < batches; ++b) {
                for (const bool canonical : {true, false}) {
                    std::string body = canonical ? R"({"documents":[)" : R"({ "documents":[)";
                    for (int j = 0; j < kBatch; ++j) {
                        body += (j ? "," : "") + auditDoc(b * kBatch + j);
                    }
                    body += "]}";
                    const auto start = Clock::now();
                    (void)co_await store.insertDocuments("proj", canonical ? "encode_a" : "encode_b", body);
                    spent[canonical ? 0 : 1].push_back(Seconds(Clock::now() - start).count());
                }
            }
            reportMedian("insertMany, 500 docs per request (canonical)", spent[0], kBatch);
            reportMedian("insertMany, 500 docs per request (rewritten)", spent[1], kBatch);
        }
        {
            std::vector<double> spent[2];
            const int n = 20000;
            for (int i = 0; i < n; ++i) {
                for (const bool canonical : {true, false}) {
                    const std::string body =
                        (canonical ? R"({"document":)" : R"({ "document":)") + smallDoc(i % 200, 1000 + i) + "}";
                    const std::string collection =
                        std::format("{}_{}", canonical ? "encode_one_a" : "encode_one_b", i % 200);
                    const auto start = Clock::now();
                    (void)co_await store.insertDocuments("proj", collection, body);
                    spent[canonical ? 0 : 1].push_back(Seconds(Clock::now() - start).count());
                }
            }
            reportMedian("insert one document (canonical)", spent[0], 1);
            reportMedian("insert one document (rewritten)", spent[1], 1);
        }
    }

    const auto& st = store.stats();
    fmt::print("\nTotals: {} docs examined, {} returned, {} skipped unparsed by the byte prefilter\n", st.docsExamined,
               st.docsReturned, st.docsSkippedByNeedle);
    if (g_profiler.running()) {
        g_profiler.stop();
        g_profiler.write(opt.profile);
    }
    co_await store.stop();
    if (!opt.keep) {
        std::filesystem::remove_all(dataDir);
    }
}

}  // namespace

int main(int argc, char** argv) {
    namespace po = boost::program_options;
    seastar::app_template app;
    app.add_options()("small-collections", po::value<int>()->default_value(2000), "number of small collections")(
        "large-docs", po::value<int>()->default_value(50000), "documents in the one large collection")(
        "shadows", po::value<int>()->default_value(1600), "device shadows")(
        "sync", po::value<std::string>()->default_value("interval"), "docstore.wal_sync_mode: always | interval")(
        "keep", "leave the data directory behind")("profile", po::value<std::string>()->default_value(""),
                                                   "write a sampling profile to FILE");
    return app.run(argc, argv, [&app]() -> seastar::future<int> {
        Options opt;
        const auto& args = app.configuration();
        opt.smallCollections = args["small-collections"].as<int>();
        opt.largeDocs = args["large-docs"].as<int>();
        opt.shadows = args["shadows"].as<int>();
        opt.sync = args["sync"].as<std::string>();
        opt.keep = args.count("keep") > 0;
        opt.profile = args["profile"].as<std::string>();
        co_await run(opt);
        co_return 0;
    });
}
