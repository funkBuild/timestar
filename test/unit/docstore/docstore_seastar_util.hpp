#pragma once

// Helpers for document-store tests that run on the reactor.

#include "../../../lib/config/timestar_config.hpp"
#include "../../../lib/docstore/doc_store.hpp"
#include "../../seastar_gtest.hpp"
#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

#include <filesystem>
#include <seastar/core/coroutine.hh>

// gtest's ASSERT_* expand to `return`, which a coroutine cannot use.
#define CO_ASSERT(cond)                                  \
    do {                                                 \
        if (!(cond)) {                                   \
            ADD_FAILURE() << "CO_ASSERT failed: " #cond; \
            co_return;                                   \
        }                                                \
    } while (0)

namespace docstore_test {

using timestar::docstore::DocStore;
using timestar::docstore::Matcher;
using timestar::docstore::Status;
using timestar::docstore::Updater;

inline void removeStoreDirs() {
    for (int s = 0; s < 16; ++s) {
        std::filesystem::remove_all("shard_" + std::to_string(s) + "/docstore");
    }
}

// Base fixture: a clean docstore directory and the config restored afterwards.
class DocStoreFixture : public ::testing::Test {
protected:
    void SetUp() override {
        removeStoreDirs();
        savedConfig_ = timestar::config();
        auto cfg = savedConfig_;
        cfg.docstore.enabled = true;
        // Acknowledge once buffered: these tests are about behaviour, and an
        // fsync per write turns a 2,500-write test into half a minute. Tests
        // that are about durability say so and stop/restart the store.
        cfg.docstore.wal_sync_mode = "interval";
        configure(cfg);
        timestar::setGlobalConfig(cfg);
    }
    void TearDown() override {
        timestar::setGlobalConfig(savedConfig_);
        removeStoreDirs();
    }
    virtual void configure(timestar::TimestarConfig&) {}

    timestar::TimestarConfig savedConfig_;
};

// Runs `body` against an open store on this shard and always stops the store,
// whether the body finished, bailed out through CO_ASSERT, or threw.
template <class Body>
seastar::future<> withStore(Body body) {
    DocStore store;
    co_await store.start();
    std::exception_ptr failure;
    try {
        co_await body(store);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await store.stop();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

inline Matcher matcher(std::string_view query) {
    auto m = Matcher::compile(parse(query));
    EXPECT_TRUE(m.has_value()) << "query did not compile: " << query;
    return std::move(*m);
}

inline Updater updater(std::string_view update) {
    auto u = Updater::compile(parse(update));
    EXPECT_TRUE(u.has_value()) << "update did not compile: " << update;
    return std::move(*u);
}

// {"documents":[ ... ]} for a comma-separated list of documents.
inline std::string docsBody(const std::string& commaSeparated) {
    return "{\"documents\":[" + commaSeparated + "]}";
}

// Every matching document, across as many pages as it takes: "[doc,doc,...]".
inline seastar::future<std::string> queryAll(DocStore& store, std::string ns, std::string collection,
                                             std::string query, bool allowIndex = true, uint64_t pageBytes = 1 << 20) {
    const Matcher m = matcher(query);
    std::string out = "[";
    timestar::docstore::QueryOptions opts;
    opts.pageBytes = pageBytes;
    opts.scanBytes = pageBytes * 4;
    opts.allowIndex = allowIndex;
    bool first = true;
    while (true) {
        auto page = co_await store.queryDocuments(ns, collection, m, opts);
        EXPECT_EQ(page.status, Status::Ok) << page.error;
        if (page.count > 0) {
            if (!first) {
                out.push_back(',');
            }
            out.append(page.documents);
            first = false;
        }
        if (!page.more) {
            break;
        }
        opts.after = page.nextAfter;
    }
    out.push_back(']');
    co_return out;
}

inline size_t countDocs(const std::string& jsonArray) {
    return parse(jsonArray).get_if<JsonArray>()->size();
}

}  // namespace docstore_test
