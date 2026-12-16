// Transactions, with the process killed at every step of them.
//
// test/crash/table_crash_worker.cpp moves money between accounts in three-way
// transactions across shards until it is killed, and then checks that every
// transfer happened completely or not at all. This file decides when it dies,
// and with how many shards it comes back.

#include "../../seastar_gtest.hpp"

#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>

#include <cerrno>
#include <chrono>
#include <filesystem>
#include <format>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <string>
#include <system_error>
#include <vector>

extern char** environ;

class TableCrashTest : public ::testing::Test {
public:
    const std::string path = std::filesystem::absolute("table_crash_test").string();
    void clean() {
        std::filesystem::remove_all(path);
        std::filesystem::remove(path + ".acks");
    }
    void SetUp() override { clean(); }
    void TearDown() override {
        if (!HasFailure()) {
            clean();  // a failure's data is worth a look
        }
    }

    // The worker's wait status. Killed from outside after `killAfter`, if given.
    seastar::future<int> run(std::string mode, std::string sync, unsigned shards, std::string step = "none", int nth = 1,
                             std::chrono::milliseconds killAfter = {}) {
        std::vector<std::string> args{TABLE_CRASH_WORKER_PATH,
                                      mode,
                                      path,
                                      sync,
                                      step,
                                      std::to_string(nth),
                                      "-c",
                                      std::to_string(shards),
                                      "--memory",
                                      "768M",
                                      "--overprovisioned",
                                      "--max-networking-io-control-blocks",
                                      "100",
                                      "--default-log-level",
                                      "error"};
        std::vector<char*> argv;
        for (auto& arg : args) {
            argv.push_back(arg.data());
        }
        argv.push_back(nullptr);
        pid_t child = 0;
        const int err = ::posix_spawn(&child, argv.front(), nullptr, nullptr, argv.data(), environ);
        if (err != 0) {
            throw std::system_error(err, std::generic_category(), "spawn table crash worker");
        }
        const auto start = std::chrono::steady_clock::now();
        bool timedOut = false;
        int status = 0;
        while (true) {
            const auto waited = ::waitpid(child, &status, WNOHANG);
            if (waited == child) {
                break;
            }
            if (waited < 0 && errno != EINTR) {
                throw std::system_error(errno, std::generic_category(), "wait for table crash worker");
            }
            const auto elapsed = std::chrono::steady_clock::now() - start;
            if (killAfter.count() > 0 && elapsed > killAfter) {
                ::kill(child, SIGKILL);
            } else if (elapsed > std::chrono::seconds(60)) {
                ::kill(child, SIGKILL);
                timedOut = true;
            }
            co_await seastar::sleep(std::chrono::milliseconds(5));
        }
        EXPECT_FALSE(timedOut) << mode << " " << step << " did not get there";
        co_return timedOut ? -1 : status;
    }

    static bool killed(int status) { return WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL; }

    seastar::future<> everyStep(std::string sync) {
        EXPECT_EQ(co_await run("seed", sync, 2), 0);
        for (const char* step : {"locked", "prepared", "intent-buffered", "intent-durable", "apply-buffered", "applied",
                                 "clear-buffered", "cleared", "released"}) {
            for (const int nth : {1, 23}) {
                const std::string where = sync + ", " + step + " #" + std::to_string(nth);
                EXPECT_TRUE(killed(co_await run("run", sync, 2, step, nth))) << where;
                EXPECT_EQ(co_await run("verify", sync, 2), 0) << where;
                if (HasFailure()) {
                    co_return;  // the data stays behind as it was
                }
            }
        }
    }
};

SEASTAR_TEST_F(TableCrashTest, ATransactionKilledAtAnyStepIsAllOrNothing) {
    co_await self->everyStep("always");
}

// Here a transaction on one shard is acknowledged before it is on disk, and
// may be lost; but only whole, and not if a later one built on it survives.
SEASTAR_TEST_F(TableCrashTest, TheSameWithoutWaitingForTheDisk) {
    co_await self->everyStep("interval");
}

// A transaction on one shard, acknowledged and not yet on disk, is built upon
// by one that spans two. The second one's intent must not reach the disk
// before the first one has: replaying it would bring back the first one's
// effect on the item they share and nothing else of it.
SEASTAR_TEST_F(TableCrashTest, ADurableIntentDoesNotOutliveWhatItWasBuiltOn) {
    EXPECT_EQ(co_await self->run("seed", "interval", 2), 0);
    for (int nth = 2; nth <= 40; nth += 2) {
        EXPECT_TRUE(self->killed(co_await self->run("run", "interval", 2, "intent-durable", nth)));
        EXPECT_EQ(co_await self->run("verify", "interval", 2), 0) << "intent #" << nth;
        if (self->HasFailure()) {
            co_return;
        }
    }
}

// Killed at moments nobody chose: in flushes, compactions, log rotations.
SEASTAR_TEST_F(TableCrashTest, KilledAtRandomMoments) {
    for (const char* sync : {"always", "interval"}) {
        self->clean();
        EXPECT_EQ(co_await self->run("seed", sync, 2), 0);
        for (int round = 0; round < 8; ++round) {
            const auto after = std::chrono::milliseconds(400 + (round * 7919) % 1500);
            EXPECT_TRUE(self->killed(co_await self->run("run", sync, 2, "none", round + 1, after)));
            EXPECT_EQ(co_await self->run("verify", sync, 2), 0) << sync << ", round " << round;
            if (self->HasFailure()) {
                co_return;
            }
        }
    }
}

// Recovery is itself killed, half-way through replaying an intent and again
// before the intent is removed. Replaying twice must change nothing.
SEASTAR_TEST_F(TableCrashTest, RecoveryCanBeKilledToo) {
    EXPECT_EQ(co_await self->run("seed", "always", 2), 0);
    for (int round = 0; round < 3; ++round) {
        EXPECT_TRUE(self->killed(co_await self->run("run", "always", 2, "intent-durable", 5 + round)));
        EXPECT_TRUE(self->killed(co_await self->run("recover", "always", 2, "replayed", 1))) << "there was an intent";
        EXPECT_TRUE(self->killed(co_await self->run("recover", "always", 2, "replayed", 2)));
        EXPECT_TRUE(self->killed(co_await self->run("recover", "always", 2, "clear-buffered", 1)));
        EXPECT_EQ(co_await self->run("verify", "always", 2), 0) << "round " << round;
        if (self->HasFailure()) {
            co_return;
        }
    }
}

// The machine comes back with another number of cores, and a transaction
// still pending. Tables, items, index entries and the intent all move to
// their new shards before recovery finishes the transaction there.
SEASTAR_TEST_F(TableCrashTest, TheShardCountChangesWithATransactionPending) {
    EXPECT_EQ(co_await self->run("seed", "always", 2), 0);
    unsigned shards = 2;
    int round = 0;
    for (const unsigned next : {3u, 1u, 4u, 2u, 3u}) {
        // On one shard a transaction has no intent; it dies in its one batch.
        const char* step = shards == 1 ? "apply-buffered" : round % 2 ? "applied" : "intent-durable";
        EXPECT_TRUE(self->killed(co_await self->run("run", "always", shards, step, 7 + round))) << shards << " shards";
        EXPECT_EQ(co_await self->run("verify", "always", next), 0) << shards << " shards, then " << next;
        if (self->HasFailure()) {
            co_return;
        }
        shards = next;
        ++round;
    }
}

// The move itself is killed, at every point that leaves the directory in a
// different state, and simply started again.
SEASTAR_TEST_F(TableCrashTest, TheMoveToAnotherShardCountCanBeKilled) {
    EXPECT_EQ(co_await self->run("seed", "always", 2), 0);
    unsigned shards = 2;
    for (const char* step : {"move-started", "move-staged", "move-renames-started", "move-old-renamed", "move-complete",
                             "move-cleaned-up"}) {
        for (const unsigned next : {3u, 2u, 1u, 2u}) {
            // On one shard a transaction has no intent; it dies in its one batch.
            const char* pending = shards == 1 ? "apply-buffered" : "intent-durable";
            const std::string where = std::format("{} to {} shards, {}", shards, next, step);
            EXPECT_TRUE(self->killed(co_await self->run("run", "always", shards, pending, 3))) << where;
            EXPECT_TRUE(self->killed(co_await self->run("recover", "always", next, step))) << where;
            EXPECT_EQ(co_await self->run("verify", "always", next), 0) << where;
            if (self->HasFailure()) {
                co_return;
            }
            shards = next;
        }
    }
}

// An index that was being built when the process died is finished at start-up,
// or was never declared; a half-built one is never read.
SEASTAR_TEST_F(TableCrashTest, AnIndexBuildCanBeKilled) {
    EXPECT_EQ(co_await self->run("seed", "always", 2), 0);
    EXPECT_TRUE(self->killed(co_await self->run("run", "always", 2, "applied", 200)));
    for (int ninths = 1; ninths <= 8; ++ninths) {
        EXPECT_TRUE(self->killed(co_await self->run("reindex", "always", 2, "none", ninths)));
        EXPECT_EQ(co_await self->run("verify", "always", 2), 0) << "killed after " << ninths << "/9 of a rebuild";
        if (self->HasFailure()) {
            co_return;
        }
    }
}
