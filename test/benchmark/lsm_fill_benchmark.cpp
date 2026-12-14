// Fills one LSM store far past its memtable and reports what compaction did:
//
//   ./lsm_fill_benchmark -c 1 [--mb 2048] [--value 4096] [--dir PATH]
//
// Keys are random over a key space four fifths the size of the writes, values
// incompressible, so the store ends at roughly --mb and every level is used.
// The figures to watch are the largest job (it must not grow with the store:
// one compaction that rewrites everything holds back every flush behind it)
// and the write amplification.

#include "../../lib/index/native/lsm_store.hpp"

#include <chrono>
#include <cstring>
#include <filesystem>
#include <format>
#include <random>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <string>

using namespace timestar::index;
using Clock = std::chrono::steady_clock;

namespace {

seastar::future<> run(uint64_t megabytes, size_t valueBytes, std::string dir) {
    std::filesystem::remove_all(dir);
    LsmStore store(32 * 1024 * 1024);
    LsmOptions opts;
    opts.directory = std::filesystem::absolute(dir).string();
    opts.name = "fill";
    opts.writeBufferSize = [] { return size_t{16} << 20; };
    opts.blockSize = [] { return 16384; };
    opts.bloomBitsPerKey = [] { return 15; };
    opts.maxWalBytes = 64 << 20;
    co_await store.open(std::move(opts));

    std::mt19937_64 rng(1);
    const auto noise = [&rng, valueBytes] {
        std::string value(valueBytes, '\0');
        for (size_t i = 0; i + 8 <= valueBytes; i += 8) {
            const uint64_t word = rng();
            std::memcpy(value.data() + i, &word, 8);
        }
        return value;
    };
    const uint64_t writes = megabytes * 1024 * 1024 / valueBytes;
    const uint64_t keys = writes * 4 / 5;
    const auto t0 = Clock::now();
    double slowest = 0;
    std::vector<int> fibers(16);
    uint64_t done = 0;
    co_await seastar::parallel_for_each(fibers, [&](int&) -> seastar::future<> {
        while (done < writes) {
            ++done;
            const std::string key = std::format("{:016x}", (rng() % keys) * 0x9E3779B97F4A7C15ULL);
            const std::string value = noise();
            const auto t = Clock::now();
            co_await store.put(key, value);
            slowest = std::max(slowest, std::chrono::duration<double, std::milli>(Clock::now() - t).count());
        }
    });
    co_await store.flushMemTable();
    const double seconds = std::chrono::duration<double>(Clock::now() - t0).count();

    std::array<std::pair<size_t, uint64_t>, 4> levels{};
    for (const auto& file : store.files()) {
        auto& [count, bytes] = levels[static_cast<size_t>(file.level)];
        ++count;
        bytes += file.fileSize;
    }
    const auto mb = [](uint64_t b) { return static_cast<double>(b) / 1048576.0; };
    const auto& stats = store.compactionStats();
    fmt::print("wrote {} MB in {:.1f} s ({:.0f} MB/s), slowest put {:.0f} ms\n", megabytes, seconds,
               static_cast<double>(megabytes) / seconds, slowest);
    for (size_t l = 0; l < levels.size(); ++l) {
        fmt::print("  L{}: {:>4} files {:>8.0f} MB\n", l, levels[l].first, mb(levels[l].second));
    }
    fmt::print("compaction: {} jobs read {:.0f} MB ({:.1f}x the data), largest {:.0f} MB = {:.0f}% of the store\n",
               stats.jobs, mb(stats.inputBytes), mb(stats.inputBytes) / static_cast<double>(megabytes),
               mb(stats.largestJobBytes), 100.0 * mb(stats.largestJobBytes) / mb(store.sstableBytes()));

    const int reads = 20000;
    const auto t1 = Clock::now();
    int found = 0;
    for (int i = 0; i < reads; ++i) {
        found += (co_await store.get(std::format("{:016x}", (rng() % keys) * 0x9E3779B97F4A7C15ULL))).has_value();
    }
    fmt::print("random get: {:.1f} us ({} of {} found)\n",
               std::chrono::duration<double, std::micro>(Clock::now() - t1).count() / reads, found, reads);
    const auto t2 = Clock::now();
    uint64_t rows = 0;
    co_await store.scanRange("", "", [&](std::string_view, std::string_view) {
        ++rows;
        return true;
    });
    const double scan = std::chrono::duration<double>(Clock::now() - t2).count();
    fmt::print("full scan: {} rows in {:.1f} s ({:.0f} MB/s)\n", rows, scan, mb(rows * valueBytes) / scan);

    co_await store.stopBackgroundSync();
    co_await store.closeFiles();
    std::filesystem::remove_all(dir);
}

}  // namespace

int main(int argc, char** argv) {
    namespace po = boost::program_options;
    seastar::app_template app;
    app.add_options()("mb", po::value<uint64_t>()->default_value(2048), "megabytes of values to write")(
        "value", po::value<size_t>()->default_value(4096), "bytes per value")(
        "dir", po::value<std::string>()->default_value("lsm_fill_data"), "where (removed before and after)");
    return app.run(argc, argv, [&app]() -> seastar::future<int> {
        const auto& args = app.configuration();
        co_await run(args["mb"].as<uint64_t>(), args["value"].as<size_t>(), args["dir"].as<std::string>());
        co_return 0;
    });
}
