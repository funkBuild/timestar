// The table store in a process of its own, to be killed at any moment.
//
//   table_crash_worker <mode> <dir> <always|interval> <step> <nth> [seastar options]
//
//   seed     creates the tables and the accounts, and stops cleanly
//   run      transfers money between accounts in transactions until killed:
//            by itself at the <nth> occurrence of <step>, or by its parent
//            (step "none")
//   reindex  drops and re-creates the accounts' index a few times, then kills
//            itself <nth> ninths of the way through doing it once more
//   recover  only starts up; <step>/<nth> may kill it in the middle of that,
//            a "move-..." step in the middle of moving to another shard count
//   verify   starts up and checks the books; exits 0 when they balance
//
// Started with another shard count than the data was written with, it moves
// the data first, exactly as the server does (ShardRebalancer).
//
// What "the books balance" means: a transfer is one transaction of three
// writes — subtract here, add there, enter it in the ledger — on partitions
// that usually live on different shards. Balances recomputed from the ledger
// must equal the balances in the accounts, whatever was going on when the
// process died. That catches a transaction applied in part, applied twice, or
// overwritten by the replay of an older one. A transfer whose reply was
// received is also noted in a file outside the store; in "always" mode each of
// those must be in the ledger.
//
// SIGKILL loses what is in the process's memory, the log's write buffer
// included, and keeps what it handed to the kernel: "buffered" steps are
// therefore real data loss, a torn disk write is not simulated.

#include "docstore/docstore_keys.hpp"
#include "docstore/table_ops.hpp"
#include "http/http_dynamodb_handler.hpp"
#include "placement_table.hpp"
#include "shard_count.hpp"
#include "storage/shard_rebalancer.hpp"
#include "timestar_config.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <format>
#include <fstream>
#include <map>
#include <random>
#include <seastar/core/app-template.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/thread.hh>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace timestar::docstore;
using timestar::http::HttpDynamoDbHandler;
namespace table = timestar::docstore::table;

namespace {

constexpr int kAccounts = 24;
constexpr int kOpening = 1000;

const std::map<std::string, table::TxnStep> kSteps = {
    {"locked", table::TxnStep::Locked},
    {"prepared", table::TxnStep::Prepared},
    {"intent-buffered", table::TxnStep::IntentBuffered},
    {"intent-durable", table::TxnStep::IntentDurable},
    {"apply-buffered", table::TxnStep::ApplyBuffered},
    {"applied", table::TxnStep::Applied},
    {"clear-buffered", table::TxnStep::ClearBuffered},
    {"cleared", table::TxnStep::Cleared},
    {"released", table::TxnStep::Released},
    {"replayed", table::TxnStep::Replayed},
};
const std::map<std::string, timestar::RebalanceStep> kMoveSteps = {
    {"move-started", timestar::RebalanceStep::Started},
    {"move-staged", timestar::RebalanceStep::Staged},
    {"move-renames-started", timestar::RebalanceStep::RenamesStarted},
    {"move-old-renamed", timestar::RebalanceStep::OldRenamed},
    {"move-complete", timestar::RebalanceStep::Complete},
    {"move-cleaned-up", timestar::RebalanceStep::CleanedUp},
};
std::atomic<int> killMoveStep{-1};
std::atomic<int> killStep{-1};
std::atomic<int> killCountdown{0};

void onStep(table::TxnStep step) {
    if (static_cast<int>(step) == killStep.load() && killCountdown.fetch_sub(1) == 1) {
        ::kill(::getpid(), SIGKILL);
        std::abort();
    }
}

void onMoveStep(timestar::RebalanceStep step) {
    if (static_cast<int>(step) == killMoveStep.load()) {
        ::kill(::getpid(), SIGKILL);
        std::abort();
    }
}

struct Failure {
    int count = 0;
    template <class... A>
    void operator()(std::format_string<A...> text, A&&... args) {
        if (++count <= 12) {
            std::fprintf(stderr, "VERIFY: %s\n", std::format(text, std::forward<A>(args)...).c_str());
        }
    }
};

class Worker {
public:
    explicit Worker(std::string dir) : dir_(std::move(dir)) {}

    void start() {
        std::filesystem::create_directories(dir_);
        timestar::ShardRebalancer rebalancer(dir_);
        rebalancer.recoverIfNeeded(timestar::shardCount()).get();
        if (rebalancer.isRebalanceNeeded(timestar::shardCount())) {
            rebalancer.execute(timestar::shardCount()).get();
        }
        timestar::ShardRebalancer::writeShardCountMeta(dir_, timestar::shardCount());
        stores_.start().get();
        stores_.invoke_on_all([](DocStore& s) { return s.start(); }).get();
        table::TableOps(stores_).recover().get();
        handler_ = std::make_unique<HttpDynamoDbHandler>(&stores_);
    }
    void stop() {
        stores_.invoke_on_all([](DocStore& s) { return s.stop(); }).get();
        stores_.stop().get();
    }

    HttpDynamoDbHandler::Response call(std::string operation, std::string body) {
        return handler_->execute("default", std::move(operation), std::move(body)).get();
    }
    void must(std::string operation, std::string body) {
        const auto r = call(operation, std::move(body));
        if (r.status != 200) {
            throw std::runtime_error(operation + " failed: " + r.body);
        }
    }

    void seed() {
        must("CreateTable",
             R"({"TableName":"Accounts","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[)"
             R"({"AttributeName":"id","AttributeType":"S"},{"AttributeName":"branch","AttributeType":"S"},)"
             R"({"AttributeName":"balance","AttributeType":"N"}],"GlobalSecondaryIndexes":[{"IndexName":"by-branch",)"
             R"("KeySchema":[{"AttributeName":"branch","KeyType":"HASH"},{"AttributeName":"balance","KeyType":"RANGE"}],)"
             R"("Projection":{"ProjectionType":"ALL"}}]})");
        must("CreateTable",
             R"({"TableName":"Ledger","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[)"
             R"({"AttributeName":"id","AttributeType":"S"}]})");
        for (int a = 0; a < kAccounts; ++a) {
            must("PutItem",
                 std::format(R"({{"TableName":"Accounts","Item":{{"id":{{"S":"acct-{}"}},"branch":{{"S":"b{}"}},)"
                             R"("balance":{{"N":"{}"}},"version":{{"N":"0"}}}}}})",
                             a, a % 3, kOpening));
        }
    }

    static constexpr const char* kCreateIndex =
        R"({"TableName":"Accounts","AttributeDefinitions":[{"AttributeName":"branch","AttributeType":"S"},)"
        R"({"AttributeName":"balance","AttributeType":"N"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":)"
        R"("by-branch","KeySchema":[{"AttributeName":"branch","KeyType":"HASH"},{"AttributeName":"balance",)"
        R"("KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}}]})";
    bool hasIndex() {
        return call("DescribeTable", R"({"TableName":"Accounts"})").body.find("by-branch") != std::string::npos;
    }
    void reindex() {
        if (hasIndex()) {
            must("UpdateTable",
                 R"({"TableName":"Accounts","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"by-branch"}}]})");
        }
        must("UpdateTable", kCreateIndex);
    }
    // Never returns. The moment of death is a share of how long a round takes
    // here, not a time: a table has 254 index ids in its life, and a fast
    // machine uses them all up in a fraction of a second.
    void reindexUntilKilled(int ninths) {
        constexpr int kRounds = 3;
        const auto start = std::chrono::steady_clock::now();
        for (int i = 0; i < kRounds; ++i) {
            reindex();
        }
        const auto fatal = (std::chrono::steady_clock::now() - start) / kRounds * ninths / 9;
        std::thread([fatal] {
            std::this_thread::sleep_for(fatal);
            ::kill(::getpid(), SIGKILL);
        }).detach();
        while (true) {
            reindex();
        }
    }

    // Never returns.
    void transferForever(unsigned seedValue) {
        const int acks = ::open((dir_ + ".acks").c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
        const std::string run = std::format("{}-{}", ::getpid(), seedValue);
        std::vector<int> fibers(8);
        for (int f = 0; f < 8; ++f) {
            fibers[static_cast<size_t>(f)] = f;
        }
        seastar::parallel_for_each(fibers, [&](int f) {
            return seastar::async([&, f] {
                std::mt19937 rng(seedValue * 31 + static_cast<unsigned>(f));
                for (int n = 0;; ++n) {
                    const int from = static_cast<int>(rng() % kAccounts);
                    int to = static_cast<int>((static_cast<unsigned>(from) + 1 + rng() % (kAccounts - 1)) % kAccounts);
                    const int amount = 1 + static_cast<int>(rng() % 50);
                    std::string id = std::format("{}-{}-{}", run, f, n);
                    if (n % 2 == 1) {
                        // Every other transfer stays on one shard. It has no
                        // intent, and in "interval" mode is not on disk when
                        // the next transfer builds on it.
                        const unsigned home = shardOf(std::format("acct-{}", from));
                        for (int i = 0; i < kAccounts && (to == from || shardOf(std::format("acct-{}", to)) != home); ++i) {
                            to = (to + 1) % kAccounts;
                        }
                        for (int i = 0; shardOf(id) != home; ++i) {
                            id = std::format("{}-{}-{}-{}", run, f, n, i);
                        }
                    }
                    if (to == from) {
                        continue;
                    }
                    const auto update = [](int account, int delta, std::string_view condition) {
                        return std::format(
                            R"({{"Update":{{"TableName":"Accounts","Key":{{"id":{{"S":"acct-{}"}}}},)"
                            R"("UpdateExpression":"ADD balance :d, version :one","ConditionExpression":"{}",)"
                            R"("ExpressionAttributeValues":{{":d":{{"N":"{}"}},":one":{{"N":"1"}}{}}}}}}})",
                            account, condition, delta,
                            delta < 0 ? std::format(R"(,":need":{{"N":"{}"}})", -delta) : std::string());
                    };
                    const auto r = call(
                        "TransactWriteItems",
                        std::format(R"({{"TransactItems":[{},{},{{"Put":{{"TableName":"Ledger","Item":{{)"
                                    R"("id":{{"S":"{}"}},"from":{{"N":"{}"}},"to":{{"N":"{}"}},"amount":{{"N":"{}"}}}},)"
                                    R"j("ConditionExpression":"attribute_not_exists(id)"}}}}]}})j",
                                    update(from, -amount, "balance >= :need"), update(to, amount, "attribute_exists(id)"),
                                    id, from, to, amount));
                    if (r.status == 200) {
                        const std::string line = id + "\n";
                        (void)!::write(acks, line.data(), line.size());
                    } else if (r.body.find("ConditionalCheckFailed") == std::string::npos) {
                        std::fprintf(stderr, "transfer failed: %s\n", r.body.c_str());
                        ::_exit(3);
                    }
                }
            });
        }).get();
    }

    static unsigned shardOf(std::string_view partition) {
        return ownerShardOfVShard(vshardOf("default", partition), timestar::shardCount());
    }

    // Every item of a Scan or Query, as JSON objects of typed values.
    std::vector<Json> all(const std::string& operation, const std::string& bodyStart) {
        std::vector<Json> out;
        std::string startKey;
        while (true) {
            const auto r = call(operation, bodyStart + (startKey.empty() ? "" : ",\"ExclusiveStartKey\":" + startKey) + "}");
            Json page;
            if (r.status != 200 || parseJson(r.body, page)) {
                throw std::runtime_error(operation + " failed: " + r.body);
            }
            for (const auto& item : *member(page, "Items").get_if<JsonArray>()) {
                out.push_back(item);
            }
            const Json& last = member(page, "LastEvaluatedKey");
            if (!last.get_if<JsonObject>()) {
                return out;
            }
            startKey = writeJson(last);
        }
    }
    static const Json& member(const Json& value, std::string_view name) {
        static const Json kMissing;
        const auto* object = value.get_if<JsonObject>();
        if (!object) {
            return kMissing;
        }
        const auto it = object->find(name);
        return it == object->end() ? kMissing : it->second;
    }
    static std::string text(const Json& item, std::string_view name) {
        const Json& typed = member(item, name);
        for (const char* tag : {"S", "N"}) {
            if (const auto* s = member(typed, tag).get_if<std::string>()) {
                return *s;
            }
        }
        return "(missing)";
    }
    static int number(const Json& item, std::string_view name) { return std::atoi(text(item, name).c_str()); }

    int verify(bool ackedMustBeThere) {
        Failure fail;
        std::map<int, int> balance;
        std::map<int, int> version;
        std::set<std::string> ledger;
        for (int a = 0; a < kAccounts; ++a) {
            balance[a] = kOpening;
        }
        for (const Json& entry : all("Scan", R"({"TableName":"Ledger")")) {
            const int amount = number(entry, "amount");
            balance[number(entry, "from")] -= amount;
            balance[number(entry, "to")] += amount;
            ++version[number(entry, "from")];
            ++version[number(entry, "to")];
            if (!ledger.insert(text(entry, "id")).second) {
                fail("ledger entry {} is there twice", text(entry, "id"));
            }
        }
        const auto accounts = all("Scan", R"({"TableName":"Accounts")");
        if (accounts.size() != kAccounts) {
            fail("{} accounts instead of {}", accounts.size(), kAccounts);
        }
        for (const Json& account : accounts) {
            const int a = std::atoi(text(account, "id").c_str() + 5);
            if (number(account, "balance") != balance[a] || number(account, "version") != version[a]) {
                fail("account {}: balance {} after {} transfers, the ledger says {} after {}", a,
                     number(account, "balance"), number(account, "version"), balance[a], version[a]);
            }
        }
        // The index, read both as the index and against the table. One that
        // was dropped when the process died is created now.
        if (!hasIndex()) {
            must("UpdateTable", kCreateIndex);
        }
        size_t viaIndex = 0;
        for (int b = 0; b < 3; ++b) {
            int previous = INT_MIN;
            for (const Json& account :
                 all("Query", std::format(R"({{"TableName":"Accounts","IndexName":"by-branch","KeyConditionExpression":)"
                                          R"("branch = :b","ExpressionAttributeValues":{{":b":{{"S":"b{}"}}}})",
                                          b))) {
                const int a = std::atoi(text(account, "id").c_str() + 5);
                ++viaIndex;
                if (a % 3 != b || number(account, "balance") != balance[a] || number(account, "balance") < previous) {
                    fail("index by-branch is wrong about account {}", a);
                }
                previous = number(account, "balance");
            }
        }
        if (viaIndex != kAccounts) {
            fail("the index holds {} accounts instead of {}", viaIndex, kAccounts);
        }
        if (ackedMustBeThere) {
            std::ifstream acks(dir_ + ".acks");
            std::string id;
            size_t acked = 0;
            while (std::getline(acks, id)) {
                ++acked;
                if (!ledger.contains(id)) {
                    fail("transfer {} was acknowledged and is not in the ledger", id);
                }
            }
            std::fprintf(stderr, "verified %zu transfers, %zu acknowledged\n", ledger.size(), acked);
        } else {
            std::fprintf(stderr, "verified %zu transfers\n", ledger.size());
        }
        const size_t pending = stores_
                                   .map_reduce0(
                                       [](DocStore& s) {
                                           return s.tables().pendingIntents().then([](auto v) { return v.size(); });
                                       },
                                       size_t{0}, std::plus<size_t>())
                                   .get();
        if (pending != 0) {
            fail("{} transaction intents are still pending after recovery", pending);
        }
        return fail.count == 0 ? 0 : 1;
    }

private:
    std::string dir_;
    seastar::sharded<DocStore> stores_;
    std::unique_ptr<HttpDynamoDbHandler> handler_;
};

}  // namespace

int main(int argc, char** argv) {
    if (argc < 6) {
        return 2;
    }
    const std::string mode = argv[1];
    const std::string dir = argv[2];
    const std::string sync = argv[3];
    const std::string step = argv[4];
    const int nth = std::atoi(argv[5]);
    timestar::TimestarConfig cfg;
    cfg.server.data_dir = dir;
    cfg.docstore.enabled = true;
    cfg.docstore.wal_sync_mode = sync;
    // Small enough that flushes and compactions are part of what gets killed.
    cfg.docstore.write_buffer_size = 256 * 1024;
    cfg.docstore.max_wal_bytes = 512 * 1024;
    timestar::setGlobalConfig(cfg);
    if (const auto it = kSteps.find(step); it != kSteps.end()) {
        killStep = static_cast<int>(it->second);
        killCountdown = nth;
        table::setTxnStepHook(onStep);
    } else if (const auto move = kMoveSteps.find(step); move != kMoveSteps.end()) {
        killMoveStep = static_cast<int>(move->second);
        timestar::setRebalanceStepHook(onMoveStep);
    } else if (step != "none") {
        return 2;
    }
    std::vector<char*> args{argv[0]};
    for (int i = 6; i < argc; ++i) {
        args.push_back(argv[i]);
    }
    seastar::app_template app;
    return app.run(static_cast<int>(args.size()), args.data(), [&] {
        return seastar::async([&]() -> int {
            timestar::setGlobalPlacement(timestar::PlacementTable::buildLocal(timestar::shardCount()));
            Worker worker(dir);
            int result = 0;
            try {
                worker.start();
                if (mode == "seed") {
                    worker.seed();
                } else if (mode == "run") {
                    worker.transferForever(static_cast<unsigned>(nth));
                } else if (mode == "reindex") {
                    worker.reindexUntilKilled(nth);
                } else if (mode == "verify") {
                    result = worker.verify(sync == "always");
                } else if (mode != "recover") {
                    result = 2;
                }
            } catch (const std::exception& e) {
                // Unwinding past the running stores would abort in ~sharded()
                // and take the reason with it. Say what went wrong and leave.
                std::fprintf(stderr, "%s worker failed: %s\n", mode.c_str(), e.what());
                ::_exit(4);
            }
            worker.stop();
            return result;
        });
    });
}
