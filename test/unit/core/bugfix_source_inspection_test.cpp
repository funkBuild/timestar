#include <gtest/gtest.h>

#include <fstream>
#include <string>

// =============================================================================
// Source-inspection regression tests for 11 high-severity bugfixes.
// Each test reads the fixed source file and verifies the fix is in place,
// preventing regressions without requiring Seastar runtime.
// =============================================================================

static std::string readFile(const std::string& path) {
    std::ifstream ifs(path);
    return {std::istreambuf_iterator<char>(ifs), std::istreambuf_iterator<char>()};
}

class BugfixSourceInspectionTest : public ::testing::Test {};

// ---------------------------------------------------------------------------
// Bug 2: lastCompactStats member removed, compact() returns stats directly
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug2_CompactReturnsStats) {
    std::string hppSrc = readFile(TSM_COMPACTOR_HPP_SOURCE_PATH);
    ASSERT_FALSE(hppSrc.empty()) << "Could not read tsm_compactor.hpp";

    // The shared member should be removed
    EXPECT_EQ(hppSrc.find("CompactionStats lastCompactStats"), std::string::npos)
        << "lastCompactStats member must be removed to prevent data races";

    // compact() should return CompactionResult
    EXPECT_NE(hppSrc.find("CompactionResult"), std::string::npos)
        << "compact() should return CompactionResult (path + stats)";

    std::string cppSrc = readFile(TSM_COMPACTOR_SOURCE_PATH);
    ASSERT_FALSE(cppSrc.empty()) << "Could not read tsm_compactor.cpp";

    // No assignment to lastCompactStats
    EXPECT_EQ(cppSrc.find("lastCompactStats = stats"), std::string::npos)
        << "compact() must not assign to shared lastCompactStats member";
}

// ---------------------------------------------------------------------------
// Bug 3: String encoder must copy thread-local buffer, not move it
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug3_StringEncoderNoCopyThreadLocal) {
    std::string src = readFile(STRING_ENCODER_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read string_encoder.cpp";

    // Find the compressStrings function region
    auto fnStart = src.find("compressStrings");
    ASSERT_NE(fnStart, std::string::npos);

    // Check that no std::move(compressed) or std::move(tlCompBuf) exists
    // in the return statement of compressStrings
    auto fnEnd = src.find("\nAlignedBuffer", fnStart);  // Next function after compressStrings
    std::string fnBody = src.substr(fnStart, fnEnd != std::string::npos ? fnEnd - fnStart : std::string::npos);

    EXPECT_EQ(fnBody.find("std::move(compressed)"), std::string::npos)
        << "compressStrings must not std::move the thread-local compressed buffer";
    EXPECT_EQ(fnBody.find("std::move(tlCompBuf)"), std::string::npos)
        << "compressStrings must not std::move the thread-local tlCompBuf";
}

// ---------------------------------------------------------------------------
// Bug 4: Compaction must use atomicReplaceFiles for single-fsync manifest update
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug4_AtomicManifestUpdate) {
    std::string compSrc = readFile(COMPACTION_CPP_SOURCE_PATH);
    ASSERT_FALSE(compSrc.empty()) << "Could not read compaction.cpp";

    EXPECT_NE(compSrc.find("atomicReplaceFiles"), std::string::npos)
        << "NativeIndex compaction must use atomicReplaceFiles for crash safety";

    std::string hppSrc = readFile(MANIFEST_HPP_SOURCE_PATH);
    ASSERT_FALSE(hppSrc.empty()) << "Could not read manifest.hpp";

    EXPECT_NE(hppSrc.find("atomicReplaceFiles"), std::string::npos)
        << "Manifest must declare atomicReplaceFiles method";
}

// ---------------------------------------------------------------------------
// Bug 5: insertBatch must increment metrics counters
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug5_InsertBatchMetrics) {
    std::string src = readFile(ENGINE_CPP_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read engine.cpp";

    // Find the insertBatch function
    auto fnStart = src.find("Engine::insertBatch");
    ASSERT_NE(fnStart, std::string::npos);

    // Extract the function body up to the next definition. Definitions here are
    // written as "<return type> Engine::name(...)", so the previous delimiter
    // "\nEngine::" never matched and this silently fell back to a fixed 500-char
    // window — which made the assertion depend on how much comment text happened
    // to sit near the top of the function. Delimit on the next template header
    // instead, with a generous fallback.
    auto fnEnd = src.find("\ntemplate <class T>", fnStart + 20);
    std::string fnBody = src.substr(fnStart, fnEnd != std::string::npos ? fnEnd - fnStart : 4000);
    ASSERT_GT(fnBody.size(), 500u) << "Failed to extract a plausible insertBatch body";

    EXPECT_NE(fnBody.find("_metrics.inserts_total"), std::string::npos)
        << "insertBatch must increment _metrics.inserts_total";
    EXPECT_NE(fnBody.find("insert_points_total"), std::string::npos)
        << "insertBatch must increment _metrics.insert_points_total";
}

// ---------------------------------------------------------------------------
// Bug 6: query() 4-arg overload must use seriesId parameter (not ignore it)
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug6_QueryUsesSeriesId) {
    std::string src = readFile(ENGINE_CPP_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read engine.cpp";

    // The parameter must NOT be commented out
    EXPECT_EQ(src.find("const SeriesId128& /* seriesId */"), std::string::npos)
        << "query() 4-arg overload must not comment out seriesId parameter";

    // The runner.runQuery call should pass seriesId
    auto queryFn = src.find("Engine::query(std::string series, const SeriesId128& seriesId,");
    ASSERT_NE(queryFn, std::string::npos) << "4-arg query overload must exist with named seriesId";
}

// ---------------------------------------------------------------------------
// Bug 7: WAL init() must not double-remove WAL files
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug7_NoDoubleWALRemoval) {
    std::string src = readFile(WAL_FILE_MANAGER_CPP_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read wal_file_manager.cpp";

    // The fix should guard the removal with file_exists
    auto initFn = src.find("WALFileManager::init(");
    ASSERT_NE(initFn, std::string::npos) << "WALFileManager::init not found in source";

    auto initEnd = src.find("\nWALFileManager::", initFn + 25);
    std::string initBody = src.substr(initFn, initEnd != std::string::npos ? initEnd - initFn : std::string::npos);

    // Should have file_exists guard before remove_file
    EXPECT_NE(initBody.find("file_exists"), std::string::npos)
        << "WAL init() must guard remove_file with file_exists to prevent double removal";
}

// ---------------------------------------------------------------------------
// Bug 8: Compactor must use when_all_succeed instead of when_all
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug8_WhenAllSucceedUsed) {
    std::string src = readFile(TSM_COMPACTOR_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read tsm_compactor.cpp";

    // Find all "when_all(" occurrences that are NOT "when_all_succeed("
    size_t pos = 0;
    while ((pos = src.find("when_all(", pos)) != std::string::npos) {
        // Check if it's actually when_all_succeed
        if (pos >= 9 && src.substr(pos - 9, 18) == "when_all_succeed(r") {
            pos += 9;
            continue;
        }
        // Check the surrounding context (allow when_all_succeed but not bare when_all)
        size_t lineStart = src.rfind('\n', pos);
        std::string line = src.substr(lineStart != std::string::npos ? lineStart : 0,
                                      pos + 30 - (lineStart != std::string::npos ? lineStart : 0));
        if (line.find("when_all_succeed") == std::string::npos) {
            FAIL() << "Found bare 'when_all(' (without _succeed) in tsm_compactor.cpp near: " << line;
        }
        pos += 9;
    }
}

// ---------------------------------------------------------------------------
// Bug 9: Compactor must have defer/cleanup guard for temp file
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug9_TempFileCleanupGuard) {
    std::string src = readFile(TSM_COMPACTOR_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read tsm_compactor.cpp";

    // compact() must clean up its temp file when the compaction fails, so a
    // failed merge never leaves a partially-written .tsm behind.
    //
    // The cleanup used to be a blocking std::filesystem::remove() inside the
    // catch block (GCC forbids co_await there). It is now done after the
    // handler, via the async seastar::remove_file, preceded by closing the
    // writer's streaming fd. Accept either spelling: the invariant under test
    // is that the temp file is removed, not which API removes it.
    const bool removesTempFile = src.find("seastar::remove_file(tempPath") != std::string::npos ||
                                 src.find("std::filesystem::remove(tempPath") != std::string::npos;
    EXPECT_TRUE(removesTempFile) << "compact() must clean up its temp file when compaction fails";

    // The fd must be released before the unlink, otherwise the failure path
    // leaks the open handle for the discarded output.
    EXPECT_NE(src.find("abortStream()"), std::string::npos)
        << "compact() must close the writer's streaming file handle on the failure path";
}

// ---------------------------------------------------------------------------
// Bug 10: writeMemstore must use .tmp intermediate file
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug10_WriteMemstoreUseTmpFile) {
    std::string src = readFile(TSM_FILE_MANAGER_CPP_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read tsm_file_manager.cpp";

    // Find writeMemstore function
    auto fnStart = src.find("TSMFileManager::writeMemstore");
    ASSERT_NE(fnStart, std::string::npos);

    auto fnEnd = src.find("\nTSMFileManager::", fnStart + 30);
    std::string fnBody = src.substr(fnStart, fnEnd != std::string::npos ? fnEnd - fnStart : std::string::npos);

    EXPECT_NE(fnBody.find(".tmp"), std::string::npos) << "writeMemstore must write to a .tmp file first";
    EXPECT_NE(fnBody.find("rename_file"), std::string::npos)
        << "writeMemstore must rename .tmp to final after successful write";
}

// ---------------------------------------------------------------------------
// Bug 11: line_parser tags must use std::string, not std::string_view
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug11_LineParserOwnsTags) {
    std::string src = readFile(LINE_PARSER_HPP_SOURCE_PATH);
    ASSERT_FALSE(src.empty()) << "Could not read line_parser.hpp";

    // Must NOT have string_view tags
    EXPECT_EQ(src.find("map<std::string_view, std::string_view> tags"), std::string::npos)
        << "tags must not use string_view (dangling references)";

    // Must have owning std::string tags
    EXPECT_NE(src.find("map<std::string, std::string> tags"), std::string::npos)
        << "tags must use std::string to own tag data";
}

// ---------------------------------------------------------------------------
// Bug 12: updateTagHLL must not take a raw bitmap pointer across its
// suspension. It suspends on kvGet before seeding; a roaring::Roaring*
// into bitmapCache_ (a robin_map) dangles across that suspension (rehash /
// trim). The seed source is passed as the cache KEY and re-looked-up after
// the co_await. Seeding must also run on the deserialize branch, so a stale
// sketch persisted below the threshold by an older version is back-filled.
// The re-lookup goes through withPostingsBitmap(): the cached bitmap is only
// ever seen inside its synchronous visitor, so no pointer can outlive a
// suspension even inside this function.
// The function is in two halves: updateTagHLL itself, which handles a cached
// sketch and never suspends, and updateTagHLLCold, the coroutine that loads one.
// ---------------------------------------------------------------------------
TEST_F(BugfixSourceInspectionTest, Bug12_UpdateTagHllSeedsByKeyNotPointer) {
    std::string hppSrc = readFile(NATIVE_INDEX_HPP_SOURCE_PATH);
    ASSERT_FALSE(hppSrc.empty()) << "Could not read native_index.hpp";

    // The declaration must not carry a raw bitmap pointer parameter.
    EXPECT_EQ(hppSrc.find("const roaring::Roaring* seedFrom"), std::string::npos)
        << "updateTagHLL must not take a raw pointer into bitmapCache_ (dangles across kvGet)";
    EXPECT_NE(hppSrc.find("const std::string& seedBitmapKey"), std::string::npos)
        << "updateTagHLL must take the bitmap cache key and re-look it up after suspending";

    std::string cppSrc = readFile(NATIVE_INDEX_SOURCE_PATH);
    ASSERT_FALSE(cppSrc.empty()) << "Could not read native_index.cpp";

    auto hotStart = cppSrc.find("NativeIndex::updateTagHLL(");
    ASSERT_NE(hotStart, std::string::npos);
    auto hotEnd = cppSrc.find("\n}\n", hotStart);
    ASSERT_NE(hotEnd, std::string::npos);
    EXPECT_EQ(cppSrc.substr(hotStart, hotEnd - hotStart).find("co_await"), std::string::npos)
        << "updateTagHLL must not suspend; whatever does belongs in updateTagHLLCold";

    auto fnStart = cppSrc.find("NativeIndex::updateTagHLLCold(");
    ASSERT_NE(fnStart, std::string::npos);
    // Bounded by the function's closing brace so the negative checks below
    // cannot match a later function.
    auto fnEnd = cppSrc.find("\n}\n", fnStart);
    ASSERT_NE(fnEnd, std::string::npos);
    std::string fnBody = cppSrc.substr(fnStart, fnEnd - fnStart);

    // The bitmap must be re-found by key after the suspension, not captured before it.
    auto kvGetPos = fnBody.find("co_await kvGet(");
    ASSERT_NE(kvGetPos, std::string::npos);
    auto seedPos = fnBody.find("withPostingsBitmap(seedBitmapKey");
    ASSERT_NE(seedPos, std::string::npos)
        << "updateTagHLL must re-look up the seed bitmap by key through the synchronous visitor";
    EXPECT_GT(seedPos, kvGetPos) << "updateTagHLL must re-look up the seed bitmap after its kvGet suspension";

    // No pointer into bitmapCache_ may escape the visitor.
    EXPECT_EQ(fnBody.find("bitmapCache_.find("), std::string::npos)
        << "updateTagHLL must not hold a bitmapCache_ iterator; read the bitmap inside withPostingsBitmap";
    EXPECT_EQ(fnBody.find("getPostingsBitmapByKey"), std::string::npos)
        << "updateTagHLL must not use a pointer-returning bitmap loader";
}
