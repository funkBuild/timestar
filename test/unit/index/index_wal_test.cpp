#include "../../../lib/index/native/index_wal.hpp"
#include "../../../lib/index/native/memtable.hpp"
#include "../../../lib/index/native/write_batch.hpp"

#include "../../seastar_gtest.hpp"

#include <gtest/gtest.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/sleep.hh>

#include <algorithm>
#include <filesystem>
#include <string>
#include <vector>

using namespace timestar::index;

class IndexWALTest : public ::testing::Test {
public:
    void SetUp() override {
        dir_ = std::filesystem::temp_directory_path() / "timestar_wal_test";
        std::filesystem::create_directories(dir_);
    }
    void TearDown() override { std::filesystem::remove_all(dir_); }
    std::string dir_;
};

SEASTAR_TEST_F(IndexWALTest, OpenAndClose) {
    auto wal = co_await IndexWAL::open(self->dir_);
    EXPECT_EQ(wal.sequenceNumber(), 0u);
    co_await wal.close();
}

SEASTAR_TEST_F(IndexWALTest, AppendAndReplay) {
    {
        auto wal = co_await IndexWAL::open(self->dir_);

        IndexWriteBatch batch1;
        batch1.put("key1", "val1");
        batch1.put("key2", "val2");
        co_await wal.append(batch1);

        IndexWriteBatch batch2;
        batch2.put("key3", "val3");
        batch2.remove("key1");
        co_await wal.append(batch2);

        EXPECT_EQ(wal.sequenceNumber(), 2u);
        co_await wal.close();
    }

    // Reopen and replay
    {
        auto wal = co_await IndexWAL::open(self->dir_);
        MemTable mt;
        auto count = co_await wal.replay(mt);

        EXPECT_EQ(count, 2u);
        EXPECT_TRUE(mt.isTombstone("key1"));
        EXPECT_EQ(*mt.get("key2"), "val2");
        EXPECT_EQ(*mt.get("key3"), "val3");
        co_await wal.close();
    }
}

SEASTAR_TEST_F(IndexWALTest, Rotate) {
    auto wal = co_await IndexWAL::open(self->dir_);

    IndexWriteBatch batch;
    batch.put("key1", "val1");
    co_await wal.append(batch);

    auto oldPath = co_await wal.rotate();
    EXPECT_TRUE(std::filesystem::exists(oldPath));

    // New WAL should be writable
    IndexWriteBatch batch2;
    batch2.put("key2", "val2");
    co_await wal.append(batch2);

    // Replay new WAL
    MemTable mt;
    auto count = co_await wal.replay(mt);
    EXPECT_EQ(count, 1u);  // Only key2 in new WAL
    EXPECT_EQ(*mt.get("key2"), "val2");

    co_await wal.close();

    // Clean up old WAL
    co_await IndexWAL::deleteFile(oldPath);
    EXPECT_FALSE(std::filesystem::exists(oldPath));
}

SEASTAR_TEST_F(IndexWALTest, EmptyReplay) {
    auto wal = co_await IndexWAL::open(self->dir_);
    MemTable mt;
    auto count = co_await wal.replay(mt);
    EXPECT_EQ(count, 0u);
    EXPECT_TRUE(mt.empty());
    co_await wal.close();
}

SEASTAR_TEST_F(IndexWALTest, SyncMakesAppendsDurableWithoutClose) {
    auto wal = co_await IndexWAL::open(self->dir_);

    IndexWriteBatch b;
    b.put("crashkey", "crashval");
    co_await wal.append(b);  // sits in the 1MB user-space buffer
    co_await wal.sync();

    // Read back with an independent instance while the writer is still open —
    // equivalent to a crash right after sync (no close, no destructor net).
    {
        auto reader = co_await IndexWAL::open(self->dir_);
        MemTable mt;
        auto count = co_await reader.replay(mt);
        EXPECT_EQ(count, 1u);
        EXPECT_EQ(mt.get("crashkey").value_or(""), "crashval");
        co_await reader.close();
    }

    // The writer must be able to continue appending after a sync: the synced
    // partial tail block is rewritten in place by the next flush.
    IndexWriteBatch b2;
    b2.put("second", "2");
    co_await wal.append(b2);
    co_await wal.close();

    auto reader2 = co_await IndexWAL::open(self->dir_);
    MemTable mt2;
    auto count2 = co_await reader2.replay(mt2);
    EXPECT_EQ(count2, 2u);
    EXPECT_EQ(*mt2.get("crashkey"), "crashval");
    EXPECT_EQ(*mt2.get("second"), "2");
    co_await reader2.close();
}

// A record several times the size of the write buffer, read back as after a
// crash. The document store accepts items of 4 MB.
SEASTAR_TEST_F(IndexWALTest, ARecordLargerThanTheBufferIsReplayed) {
    const std::string value(4 * 1024 * 1024, 'v');
    auto wal = co_await IndexWAL::open(self->dir_);
    IndexWriteBatch before, large, after;
    before.put("before", "1");
    large.put("large", value);
    after.put("after", "2");
    co_await wal.append(before);
    co_await wal.append(large);
    co_await wal.append(after);
    co_await wal.sync();
    {
        auto reader = co_await IndexWAL::open(self->dir_);
        MemTable mt;
        EXPECT_EQ(co_await reader.replay(mt), 3u);
        EXPECT_TRUE(mt.get("large").value_or("") == value);
        EXPECT_EQ(mt.get("after").value_or(""), "2");
        co_await reader.close();
    }
    co_await wal.close();
}

// Writers that keep appending while a sync is in flight must share the next
// round, not run one each. With a plain "needs sync" flag every waiter found
// the flag set again by somebody else's later append and paid for its own
// fsync: 16 writers cost 16 fsyncs per write generation.
SEASTAR_TEST_F(IndexWALTest, SyncSharesRoundsUnderContinuousAppends) {
    auto wal = co_await IndexWAL::open(self->dir_);
    const int writers = 16;
    const int writesEach = 12;
    const std::vector<int> ids = [] {
        std::vector<int> v(16);
        for (int i = 0; i < 16; ++i) {
            v[static_cast<size_t>(i)] = i;
        }
        return v;
    }();
    co_await seastar::parallel_for_each(ids, [&](int id) -> seastar::future<> {
        for (int k = 0; k < writesEach; ++k) {
            IndexWriteBatch b;
            b.put("w" + std::to_string(id) + "-" + std::to_string(k), std::string(300, 'v'));
            co_await wal.append(b);
            co_await wal.sync();
        }
    });
    const uint64_t appends = static_cast<uint64_t>(writers) * writesEach;
    // A round covers everything appended before it started, so at most two
    // rounds pass between a writer's append and its sync returning; in
    // practice each round carries most of the writers.
    EXPECT_GT(wal.syncRounds(), 0u);
    EXPECT_LE(wal.syncRounds(), appends / 3) << "rounds were not shared";

    // Everything acknowledged is on disk without a close.
    {
        auto reader = co_await IndexWAL::open(self->dir_);
        MemTable mt;
        EXPECT_EQ(co_await reader.replay(mt), appends);
        EXPECT_TRUE(mt.get("w15-11").has_value());
        co_await reader.close();
    }
    co_await wal.close();
}

// Writers that each wait for one write before making the next must all share
// one round, not split into two groups that take turns. Without the gathering
// the second group's round starts the moment the first one's ends.
SEASTAR_TEST_F(IndexWALTest, ReleasedWritersJoinTheNextRound) {
    const int writers = 16;
    const int writesEach = 40;
    uint64_t rounds[2] = {0, 0};
    for (const bool gather : {false, true}) {
        const std::string dir = self->dir_ + (gather ? "/on" : "/off");
        std::filesystem::create_directories(dir);
        auto wal = co_await IndexWAL::open(dir);
        wal.setGatherEnabled(gather);
        std::vector<int> ids(writers);
        co_await seastar::parallel_for_each(ids, [&](int&) -> seastar::future<> {
            for (int k = 0; k < writesEach; ++k) {
                // What a client's round trip looks like from here: the writer
                // is away for a little while between its writes.
                co_await seastar::sleep(std::chrono::microseconds(20));
                IndexWriteBatch b;
                b.put("key", std::string(300, 'v'));
                co_await wal.append(b);
                co_await wal.sync();
            }
        });
        rounds[gather] = wal.syncRounds();
        auto reader = co_await IndexWAL::open(dir);
        MemTable mt;
        EXPECT_EQ(co_await reader.replay(mt), static_cast<uint64_t>(writers * writesEach));
        co_await reader.close();
        co_await wal.close();
    }
    // Split into two groups, the writers need about two rounds per write. On a
    // slow build they fall into step by themselves and there is nothing left to
    // save, so a count already near one round per write passes as well.
    const uint64_t nearOnePerWrite = static_cast<uint64_t>(writesEach) * 3 / 2;
    EXPECT_LT(rounds[1], std::max(rounds[0], nearOnePerWrite + 1)) << "gathering did not save any rounds";
    EXPECT_GE(rounds[1], static_cast<uint64_t>(writesEach));
}

// A lone writer never waits for company, and writers that do not come back
// cost a bounded wait, less and less often.
SEASTAR_TEST_F(IndexWALTest, GatheringDoesNotHoldUpALoneWriter) {
    auto wal = co_await IndexWAL::open(self->dir_);
    std::vector<int> ids(8);
    co_await seastar::parallel_for_each(ids, [&](int&) -> seastar::future<> {
        IndexWriteBatch b;
        b.put("together", "1");
        co_await wal.append(b);
        co_await wal.sync();
    });
    // Seven of the eight are gone; the eighth carries on alone.
    for (int k = 0; k < 50; ++k) {
        IndexWriteBatch b;
        b.put("alone", std::to_string(k));
        co_await wal.append(b);
        const uint64_t before = wal.syncRounds();
        co_await wal.sync();
        EXPECT_EQ(wal.syncRounds(), before + 1);
    }
    co_await wal.close();
}

// A sync that finds its records already covered by a later-started round
// returns without touching the disk; one that does not must still run.
SEASTAR_TEST_F(IndexWALTest, SyncAfterACoveringRoundDoesNoIo) {
    auto wal = co_await IndexWAL::open(self->dir_);
    IndexWriteBatch b;
    b.put("a", "1");
    co_await wal.append(b);
    co_await wal.sync();
    const uint64_t rounds = wal.syncRounds();
    co_await wal.sync();  // nothing new
    EXPECT_EQ(wal.syncRounds(), rounds);

    IndexWriteBatch b2;
    b2.put("b", "2");
    co_await wal.append(b2);
    co_await wal.sync();
    EXPECT_EQ(wal.syncRounds(), rounds + 1);

    auto reader = co_await IndexWAL::open(self->dir_);
    MemTable mt;
    EXPECT_EQ(co_await reader.replay(mt), 2u);
    co_await reader.close();
    co_await wal.close();
}

// A full buffer is written out (flushIfDue, as the store calls it after each
// append) without an fsync of its own; rotate() and close() must still leave
// everything durable, including when the data ends exactly on a block boundary
// and there is no tail to write.
SEASTAR_TEST_F(IndexWALTest, BufferFullFlushesAreMadeDurableByRotateAndClose) {
    auto wal = co_await IndexWAL::open(self->dir_);
    const int records = 600;  // ~2.4 MB: the buffer fills twice
    for (int i = 0; i < records; ++i) {
        IndexWriteBatch b;
        b.put("k" + std::to_string(i), std::string(4000, static_cast<char>('a' + i % 26)));
        co_await wal.append(b);
        co_await wal.flushIfDue();
    }
    EXPECT_EQ(wal.syncRounds(), 0u);
    // The full buffers went to the file as they filled, not at the end.
    EXPECT_GT(std::filesystem::file_size(wal.currentPath()), 2u * 1024 * 1024 - 8192);
    const std::string old = co_await wal.rotate();
    for (int i = records; i < records + 5; ++i) {
        IndexWriteBatch b;
        b.put("k" + std::to_string(i), "tail");
        co_await wal.append(b);
    }
    co_await wal.close();

    auto reader = co_await IndexWAL::open(self->dir_);
    MemTable mt;
    EXPECT_EQ(co_await reader.replay(mt), static_cast<uint64_t>(records + 5));
    EXPECT_EQ(mt.get("k0").value_or("").size(), 4000u);
    EXPECT_EQ(mt.get("k599").value_or("").size(), 4000u);
    EXPECT_EQ(mt.get("k604").value_or(""), "tail");
    co_await reader.close();
}

// An owner that never calls flushIfDue() must not be able to grow the buffer
// without bound: far enough behind, append() itself writes it out.
SEASTAR_TEST_F(IndexWALTest, AnAppendWaitsForTheDiskOnceTheBufferIsFarBehind) {
    auto wal = co_await IndexWAL::open(self->dir_);
    const int records = 2300;  // ~9.2 MB
    for (int i = 0; i < records; ++i) {
        IndexWriteBatch b;
        b.put("k" + std::to_string(i), std::string(4000, static_cast<char>('a' + i % 26)));
        co_await wal.append(b);
    }
    EXPECT_GT(std::filesystem::file_size(wal.currentPath()), 7u * 1024 * 1024);
    co_await wal.close();

    auto reader = co_await IndexWAL::open(self->dir_);
    MemTable mt;
    EXPECT_EQ(co_await reader.replay(mt), static_cast<uint64_t>(records));
    EXPECT_EQ(mt.get("k2299").value_or("").size(), 4000u);
    co_await reader.close();
}

// Records appended while a flush is on its way to the disk go to the other
// buffer and are written by the next one, in order.
SEASTAR_TEST_F(IndexWALTest, AppendsDuringAFlushAreKeptInOrder) {
    auto wal = co_await IndexWAL::open(self->dir_);
    const std::vector<int> ids = {0, 1, 2, 3, 4, 5, 6, 7};
    co_await seastar::parallel_for_each(ids, [&](int id) -> seastar::future<> {
        for (int k = 0; k < 150; ++k) {  // 8 writers x 150 x ~3 KB = ~3.6 MB
            IndexWriteBatch b;
            b.put("w" + std::to_string(id) + "-" + std::to_string(k), std::string(3000, static_cast<char>('a' + id)));
            // The same key again and again: replay must end on the last write.
            b.put("last-of-" + std::to_string(id), std::to_string(k));
            co_await wal.append(b);
            co_await wal.flushIfDue();
        }
    });
    co_await wal.sync();
    {
        auto reader = co_await IndexWAL::open(self->dir_);
        MemTable mt;
        EXPECT_EQ(co_await reader.replay(mt), 8u * 150u);
        for (int id = 0; id < 8; ++id) {
            EXPECT_EQ(mt.get("last-of-" + std::to_string(id)).value_or(""), "149");
            EXPECT_EQ(mt.get("w" + std::to_string(id) + "-77").value_or("").size(), 3000u);
        }
        co_await reader.close();
    }
    co_await wal.close();
}

// A sync leaves the last block zero-padded rather than truncating the file to
// its logical size (the truncate made every fsync a journal commit). Replay
// reads through to the padding and stops there without complaint; close()
// trims the file.
SEASTAR_TEST_F(IndexWALTest, SyncPadsTheLastBlockAndCloseTrimsIt) {
    auto wal = co_await IndexWAL::open(self->dir_);
    IndexWriteBatch b;
    b.put("first", "1");
    co_await wal.append(b);
    co_await wal.sync();
    const auto afterFirst = std::filesystem::file_size(wal.currentPath());
    EXPECT_GT(afterFirst, 0u);
    EXPECT_EQ(afterFirst % 4096, 0u);

    IndexWriteBatch b2;
    b2.put("second", "2");
    co_await wal.append(b2);
    co_await wal.sync();
    // The same block, rewritten in place: the file did not change size.
    EXPECT_EQ(std::filesystem::file_size(wal.currentPath()), afterFirst);
    {
        auto reader = co_await IndexWAL::open(self->dir_);
        MemTable mt;
        EXPECT_EQ(co_await reader.replay(mt), 2u);
        EXPECT_EQ(mt.get("second").value_or(""), "2");
        co_await reader.close();
    }

    const std::string path = wal.currentPath();
    co_await wal.close();
    EXPECT_LT(std::filesystem::file_size(path), 4096u);
    auto reader = co_await IndexWAL::open(self->dir_);
    MemTable mt;
    EXPECT_EQ(co_await reader.replay(mt), 2u);
    co_await reader.close();
}

// A sync that reaches the end of the file zero-fills a stretch ahead of the
// log, so that the rounds after it overwrite blocks the file already has
// instead of growing it (a growing file makes each fdatasync a journal
// commit). Records larger than a block used to grow the file on every round.
SEASTAR_TEST_F(IndexWALTest, SyncZeroFillsAheadSoLaterRoundsDoNotGrowTheFile) {
    auto wal = co_await IndexWAL::open(self->dir_);
    const int rounds = 30;
    uint64_t sizeAfterFirst = 0;
    uint64_t logical = 0;
    for (int i = 0; i < rounds; ++i) {
        IndexWriteBatch b;
        b.put("k" + std::to_string(i), std::string(5000, static_cast<char>('a' + i % 26)));  // more than a block
        co_await wal.append(b);
        co_await wal.sync();
        const auto size = std::filesystem::file_size(wal.currentPath());
        if (i == 0) {
            sizeAfterFirst = size;
            EXPECT_GE(size, 1024u * 1024u);
        } else {
            EXPECT_EQ(size, sizeAfterFirst) << "round " << i << " grew the file";
        }
        logical += 16 + 4 + 1 + 4 + ("k" + std::to_string(i)).size() + 4 + 5000;
    }
    {
        // What a crash would leave: every record, then zeros.
        auto reader = co_await IndexWAL::open(self->dir_);
        MemTable mt;
        EXPECT_EQ(co_await reader.replay(mt), static_cast<uint64_t>(rounds));
        EXPECT_EQ(mt.get("k29").value_or("").size(), 5000u);
        co_await reader.close();
    }
    // The log keeps going past the zero-filled stretch...
    for (int i = rounds; i < rounds + 260; ++i) {
        IndexWriteBatch b;
        b.put("k" + std::to_string(i), std::string(5000, 'z'));
        co_await wal.append(b);
        co_await wal.sync();
        logical += 16 + 4 + 1 + 4 + ("k" + std::to_string(i)).size() + 4 + 5000;
    }
    EXPECT_GT(std::filesystem::file_size(wal.currentPath()), sizeAfterFirst);
    // ...and closing it leaves exactly the records.
    const std::string path = wal.currentPath();
    co_await wal.close();
    EXPECT_EQ(std::filesystem::file_size(path), logical);
    auto reader = co_await IndexWAL::open(self->dir_);
    MemTable mt;
    EXPECT_EQ(co_await reader.replay(mt), static_cast<uint64_t>(rounds + 260));
    co_await reader.close();
}

SEASTAR_TEST_F(IndexWALTest, ReplayKeepsOldGenerationsUntilPurge) {
    std::string old1, old2;
    {
        auto wal = co_await IndexWAL::open(self->dir_);
        IndexWriteBatch b1;
        b1.put("k1", "v1");
        co_await wal.append(b1);
        old1 = co_await wal.rotate();

        IndexWriteBatch b2;
        b2.put("k2", "v2");
        co_await wal.append(b2);
        old2 = co_await wal.rotate();

        IndexWriteBatch b3;
        b3.put("k3", "v3");
        co_await wal.append(b3);
        co_await wal.close();
    }

    auto wal2 = co_await IndexWAL::open(self->dir_);
    MemTable mt;
    auto count = co_await wal2.replay(mt);
    EXPECT_EQ(count, 3u);

    // Replay must NOT delete the consumed generations — the replayed data is
    // volatile until the caller flushes it to an SSTable.
    EXPECT_TRUE(std::filesystem::exists(old1));
    EXPECT_TRUE(std::filesystem::exists(old2));

    co_await wal2.purgeReplayedFiles();
    EXPECT_FALSE(std::filesystem::exists(old1));
    EXPECT_FALSE(std::filesystem::exists(old2));

    co_await wal2.close();
}
