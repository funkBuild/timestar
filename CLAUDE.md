## Project Overview

This is a Time Series Database (TimeStar) implementation built with C++23 and the Seastar framework. The database uses TSM (Time-Structured Merge) files for storage and WAL (Write-Ahead Log) for durability.

This project must be developed inline with the below requirements -
- SIMD is used whenever possible using Google Highway
- All data structures and code emphasizes efficiency and compute/memory optimal solutions
- The database must be able to store more data than system memory allows, focusing on efficient cache usage over holding raw data in memory

## Build Commands

```bash
# Configure the build (from project root)
mkdir -p build && cd build
cmake ..

# Build the project
make -j$(nproc)

# Run tests (from build directory)
./test/timestar_unit_test

# Run a specific test
./test/timestar_unit_test --gtest_filter=TestName*

# Run string tests safely (avoids seastar segfaults)
../test/run_string_tests.sh
```

## Running Tests

### C++ Unit Tests

The project includes comprehensive C++ unit tests using Google Test:

```bash
# From the build directory, run all tests
./test/timestar_unit_test

# Run specific test suites
./test/timestar_unit_test --gtest_filter=MemoryStoreTest*
./test/timestar_unit_test --gtest_filter=TSMTest*
./test/timestar_unit_test --gtest_filter=QueryParserTest*

# List all available tests
./test/timestar_unit_test --gtest_list_tests

# Run with verbose output
./test/timestar_unit_test --gtest_print_time=1
```

Test coverage includes:
- Storage components (TSM, WAL, MemoryStore)
- Encoding algorithms (Float, Boolean, String, Integer)
- Query system (Parser, Planner, Aggregator, Runner)
- HTTP handlers (Write, Query, Metadata)
- Index system (distributed NativeIndex, per-shard metadata)
- End-to-end integration tests

### API Integration Tests

The `test_api/` directory contains JavaScript-based API integration tests:

```bash
# Start the TimeStar server first (from build directory)
./build/bin/timestar_http_server --port 8086

# In another terminal, navigate to test_api directory
cd test_api/

# Install dependencies (first time only)
npm install

# Run Jest test suite (198 tests across 14 suites)
npm test

# Run standalone integration tests (8 tests)
npm run test:standalone

# Run all tests
npm run test:all

# Run tests with coverage
npm run test:coverage

# Watch mode for development
npm run test:watch
```

Both the Jest suites and the standalone tests honour `TIMESTAR_HOST` / `TIMESTAR_PORT`
(default `localhost:8086`), so they can be pointed at a server on another port:
`TIMESTAR_PORT=18290 npm run test:all`.

Test files include:
- `http_api_tests/comprehensive_query.test.js` - Query functionality tests
- `http_api_tests/metadata_api.test.js` - Metadata API tests
- `http_api_tests/delete_and_reinsert.test.js` - Delete operation tests
- Standalone tests for specific features (strings, booleans, parsing, etc.)

### Expected Test Results

When all tests pass, you should see:
- **C++ unit tests** (`timestar_unit_test`): 4311+ tests across 388+ test suites, all passing
  (the document store suites included).
  CI runs it as `CI=true ./test/timestar_unit_test -c 2`: with `CI` set, a multi-shard test that
  would be skipped for lack of a second shard FAILS instead. With `-c 1` those tests (10) skip.
- **Other C++ suites**: `timestar_perf_test` 46, `timestar_integration_test` 44,
  `timestar_e2e_test` 45, `timestar_http_test` 38 (`timestar_test` is unit + integration + e2e +
  perf in one binary: 4142+)
- **Jest Tests**: 198 tests from 14 test suites, all passing. The document-store suites are
  skipped unless asked for: `TIMESTAR_DOCSTORE=1` adds `docstore_api` (18) and the transport half of
  `dynamodb_api` (5); with `DYNAMODB_LOCAL_URL` as well, all 19 of `dynamodb_api` run — 235 tests in
  16 suites.
- **Standalone Tests**: 8 tests, all passing
- A plain `make` builds every target, including `test/benchmark/*`; `ctest -L benchmark` runs
  those six (the compaction benchmark takes ~4 minutes)

Error-level log lines in a passing run are expected: negative tests feed the server corrupt
blocks, bad manifests and oversized batches on purpose. "Reactor stalled" notices come from test
bodies doing CPU-bound work on the reactor thread, not from the code under test.

## Key Executables

- `build/bin/timestar_http_server` - HTTP API server with JSON write endpoint
- `build/bin/timestar_benchmark` - General benchmark tool
- `build/bin/timestar_insert_bench` - Insert throughput benchmark
- `build/bin/timestar_query_bench` - Query throughput benchmark
- `build/bin/expression_benchmark` - Expression evaluation benchmark
- `build/bin/forecast_benchmark` - Forecasting benchmark
- `build/test/timestar_unit_test` - Unit tests using Google Test
- `build/test/timestar_test` - Full test suite (unit + integration)
- `build/test/timestar_docstore_test` - Document store and LSM store suites only
- `build/test/benchmark/docstore_benchmark` - Document store benchmark
- `build/test/benchmark/docstore_codec_benchmark` - Document JSON codec stages in isolation
- `build/test/benchmark/table_benchmark` - Table store through the DynamoDB protocol front-end
- `build/test/benchmark/lsm_fill_benchmark` - Fills one LSM store and reports compaction sizes and write stalls (writes tens of gigabytes)
- `build/test/benchmark/dynamodb_http_load` - Socket load generator for the DynamoDB endpoint (needs a running server)

## Architecture

### Core Components

The codebase is organized around these key abstractions:

1. **Engine** (`lib/core/engine.hpp/cpp`) - Main orchestrator that coordinates TSM files and WAL operations across shards
   - Manages TSMFileManager and WALFileManager
   - Handles inserts, queries, and memory store rollovers
   - Implements sharding with per-shard data directories

2. **TSM Files** (`lib/storage/tsm.hpp/cpp`) - Time-Structured Merge tree storage format
   - Immutable files containing compressed time series data
   - Indexed by series ID with min/max time bounds
   - Supports Float, Boolean, and String value types
   - Files ranked by tier number and sequence number for compaction
   - String values compressed using zstd compression with variable-length prefixes

3. **WAL** (`lib/storage/wal.hpp/cpp`) - Write-Ahead Log for durability
   - Ensures data persistence before acknowledgment via group commit
     (`[storage] wal_sync_mode = "always"`, the default: acks wait for a
     shared flush+fdatasync round; `"interval"` bounds the loss window in
     time instead; `"rollover"` is the legacy volatile-until-rotation mode)
   - Used to recover in-memory stores on restart
   - Supports write, delete, and delete-range operations

4. **Memory Store** (`lib/storage/memory_store.hpp/cpp`) - In-memory buffer for recent writes
   - Holds data before flushing to TSM files
   - Provides fast reads for recent data
   - Rolled over periodically to create new TSM files
   - In-order batches are adopted rather than copied; see "Memory Store Internals"

5. **Encoders** - Compression algorithms for efficient storage:
   - `integer_encoder` - Integer compression using Simple8b
   - `float_encoder` - Float compression using ALP (Adaptive Lossless floating-Point)
   - `bool_encoder` - Boolean value compression
   - `string_encoder` - String compression using zstd with variable-length prefixes
   - Timestamps share the integer FFOR path (Simple8b family)

6. **Query Runner** (`lib/query/query_runner.hpp/cpp`) - Executes queries across TSM files and memory stores
   - Merges results from multiple sources
   - Handles time range filtering

### Data Flow

1. Writes go to WAL first for durability
2. Data is kept in MemoryStore for fast access
3. MemoryStore periodically rolled over to TSM files
4. TSM files are compacted in background to optimize storage

### Seastar Integration

The project uses Seastar for async I/O and coroutines:
- All I/O operations return `seastar::future<>`
- Uses `co_await` for async operations
- Sharding leverages Seastar's shard-per-core model

## Compiler Requirements

The build system automatically selects the appropriate compiler:
- Requires GCC 15+ (libstdc++ 15): the vendored Seastar tracks upstream master, which uses C++23
  library features (`std::vector::assign_range`) that GCC 14's library lacks. The build prefers
  `g++-15` when present and rejects older GCC at configure time with an explicit message
- Everything, Seastar included, is built as C++23
- Clang < 19 is explicitly blocked; newer Clang must be paired with libstdc++ 15
- Docker and CI build on Ubuntu 26.04, whose default toolchain is GCC 15

## Dependencies

- Seastar (included as submodule in `external/seastar`, tracking upstream master)
- Google Test (fetched automatically for tests)
- Glaze (fetched automatically for JSON parsing)
- Google Highway (fetched automatically; all SIMD kernels)
- CRoaring (fetched automatically for roaring bitmap postings)
- Zstd (fetched automatically for compression)
- Threads library

Fetched dependencies are pinned by tag in the top-level `CMakeLists.txt` and consumed as SYSTEM
includes, so their headers do not count against first-party code under `-Werror`.

## HTTP Request and Response Bodies

The HTTP server runs in Seastar's content-streaming mode, and the request's `content` member is
deprecated upstream — handlers never touch it:

- **Reading a body** goes through `timestar::http::readRequestBody(req, maxBytes, body)`
  (`lib/http/request_body.hpp`). It enforces the endpoint's limit before buffering, and reports
  `TooLarge` / `Incomplete` rather than handing a handler a partial body. Tests that call a
  handler directly attach the body with `timestar::http::injectedBody(req) = ...`.
- **Large JSON query results are streamed** with chunked transfer encoding
  (`ResponseFormatter::streamBody`, threshold `http.stream_response_min_points`); its bytes must
  stay identical to `ResponseFormatter::formatBody` (`response_formatter_stream_test.cpp`).
- **Plain `{"writes":[...]}` batches skip the JSON DOM** (`lib/http/plain_write_batch.hpp`). The
  DOM path remains the definition of what a write body means: the scanner must only ever accept
  bodies for which it produces exactly the DOM path's result, and must answer "not plain" for
  everything else. `plain_write_batch_test.cpp` is the differential test that holds it to that —
  extend the test's spoiler list whenever the write format gains a feature.

## Aggregation Internals (performance structures with a correctness contract)

Several hot paths have two implementations of one result — a fast route and the general one. The fast
route is only ever a performance choice; each is held to the general one by a test that compares bits,
and must stay that way:

- **Bucket states live in `BucketStateMap`** (`lib/query/bucket_map.hpp`), not `std::unordered_map`:
  insertion-ordered blocks, stable references, no hashing for in-order inserts or sequential lookups,
  `sortedByKey()` when filled in time order. Use it for any bucket -> `AggregationState` map on the query
  path. It iterates in insertion order — sort (or check `sortedByKey()`) before emitting.
- **Fold order per bucket is fixed**: the earlier series' / earlier partial's state absorbs later ones in
  order, and a bucket new to a group starts from a default state that then absorbs the incoming one
  (merge-into-empty is NOT bit-identical to moving the state — it collapses the Kahan pair). The routes
  that find the target differently (`foldSeriesBucketsIntoGroup`'s in-place loop vs ordered union; the
  coordinator's in-place fold vs sorted index in `mergePartialAggregationsGrouped`) must all perform
  exactly those per-bucket operations. Pinned by `FoldingSeriesIntoAGroupMatchesThePlainLoop` and
  `BucketedPartialsMatchLeftFoldOracleOnEveryRoute`.
- **The N-way merge loop is a plain function with pinned inlining** (`heapMergeChunk` in
  `aggregator.cpp`). Its state must not move back into the coroutine frame, and the `always_inline` /
  `noinline` attributes on the heap operations and callbacks are deliberate: left to the compiler, the
  loop's speed changed by 25% whenever unrelated code in the file changed. New per-element loops inside
  coroutines should follow the same shape (plain chunk kernel, thin coroutine that yields between chunks).
- **A timestamp with one raw contributor is finalized from closed forms** (`Aggregator::loneValueResult`),
  which must equal a fresh `AggregationState` after one `addValue` — `LoneValueMatchesAStateOfOne`. Any
  change to `addValue`/`getValue` has to keep that test passing or widen what falls back to the state.
- **Short decimals are written by `writeShortDecimal`** (`lib/http/short_decimal.hpp`); its bytes must equal
  `glz::to_chars` for every value it accepts — `ShortDecimalWriterMatchesTheGeneralWriter`.
- Float aggregates can differ in their last bits from run to run because shard results are merged in
  arrival order. Compare aggregated results numerically (or to ~10 significant digits), never by digest.

## Memory Store Internals (a representation with a correctness contract)

A memory-store series (`InMemorySeries`, `lib/storage/memory_store.hpp`) is logically one sorted,
duplicate-free sequence, and that is how every reader sees it. Physically it is a consolidated prefix plus
**pending runs**: sizeable batches that arrived strictly in order and were adopted instead of being copied into
one growing vector (which cost a copy per batch plus a relocation of everything before it each time the vector
doubled). The rules that must not drift:

- **`timestamps()` / `values()` are the only way to read a series**, and they consolidate. The storage is
  private so that a reader cannot miss the pending runs; use `size()`, `empty()`, `firstTimestamp()`,
  `lastTimestamp()` and `stats` when the points themselves are not needed (they do not consolidate — a query
  answered from running stats leaves the runs alone). References they return are invalidated by the next
  insert, and must not be held across a suspension point.
- **Only a plain in-order append is adopted** (at least `kMinAdoptedRunPoints` points, strictly increasing,
  first timestamp after everything held, stats valid). Everything else — small batches, out-of-order or
  duplicate timestamps, corrections — consolidates first and takes the general path, which owns last-write-wins.
- **A run holds only this shard's memory.** Write batches are parsed on the connection's shard and *moved* to
  the shard that owns the series; Seastar's per-shard pools are fixed and never rebalanced, so keeping such a
  buffer would make one shard pay for another's memory store (with one ingest connection, for all of them).
  `timestar::isShardLocalMemory()` (`lib/utils/shard_memory.hpp`) decides: a local batch is adopted as it
  stands, a foreign one is copied once into exact-size local storage, and `MemoryStore` makes one local copy
  of a write's shared timestamps for all of its fields on the shard. Apply the same rule to any new
  long-lived structure that takes ownership of request buffers.
- **Flush writes the runs where they are** (`TSMWriter::writeSeriesRuns`), with the same block boundaries as
  `writeSeries` over the concatenation, so the file does not depend on how the series was split.
- All of it is held to the copying path by `memory_store_runs_test.cpp`, which replays the same writes with
  adoption on, with every batch treated as foreign, and with adoption off (the `RunAdoption` seam), and
  requires identical series, bit-identical running stats and byte-identical TSM files.

## Document Store (a second store in the same process)

`lib/docstore/` serves keyed tables (`/kv`) and document collections (`/docdb`) — iot-core's
`DeviceShadow` / `ShadowSyncState` and `DocumentDb` — and, in the same store, DynamoDB-style tables
(next section). It is **off by default**
(`[docstore] enabled = true`). API in `docs/api-kv.md` and `docs/api-docdb.md`; the design record,
including where the build departed from the plan, is `docs/docstore-implementation-plan.md`.

It shares nothing with the time-series engine: a separate `seastar::sharded<DocStore>` with its own
LSM per shard at `shard_N/docstore/`. Both it and `NativeIndex` are clients of **`LsmStore`**
(`lib/index/native/lsm_store.hpp`) — memtable + WAL + SSTables + manifest + compaction — which was
extracted from `NativeIndex` so a second instance could exist. Two instances on a shard share no
state; `SSTableReader` takes its block-read limiter per reader for exactly that reason (it used to be
a thread-local that a second store would have overwritten).

The rules that must not drift:

- **A partition lives on one shard.** An item is addressed `(ns, partition, table, sortKey)`; a
  document collection is a partition whose table is `""` and whose sort key is the document id.
  `docstore::ownerShard(ns, partition)` is the single definition of routing
  (`XXH3_64(partition, seed = XXH3_64(ns)) & 4095`, then the placement table). The table name is
  deliberately not hashed. Every `DocStore` method must run on the owner; handlers get there with
  `invoke_on` and keep their arguments alive across the call.
- **Key layout, hash and value envelope are on-disk format** (`docstore_keys.hpp`), pinned by
  `docstore_keys_test.cpp`. Every key starts with its virtual shard, which is what lets a
  shard-count change re-route by range (`docstore_reroute.cpp`, a step of `ShardRebalancer`).
  Documents have no other source: unlike the index they cannot be rebuilt after a rebalance.
- **Writes to a partition are serialised** by a per-partition lock held across the whole
  read-modify-write (that is what makes `update` and conditional puts atomic). The lock is released
  *before* waiting for the fsync, so one partition's writes share fsync rounds. Nothing is kept for
  an idle partition — production has ten thousand collections per shard.
- **One canonical JSON form** (`writeJson`, `doc_json.cpp`): numbers as ECMAScript writes them,
  object keys in insertion order. "Unchanged means nothing written" compares those bytes, and the
  matcher's byte-needle prefilter is only sound because documents and needles come from one writer.
- **The matcher and updater are ports of iot-core's JavaScript**, held to it by golden vectors
  generated from the JS itself (`test/fixtures/docdb/generate_vectors.mjs`). The deliberate
  differences are tagged in the vectors and listed in `docs/api-docdb.md`; anything else that
  differs is a bug. Regenerate the vectors when iot-core's dialect changes — a diff means its
  behaviour moved.
- **A write that is already canonical is stored as sent.** `isCanonicalJson` (`doc_canonical.cpp`)
  answers true ONLY when the text is byte-for-byte what `writeJson(parseJson(text))` would produce;
  insert and put then skip the DOM entirely. Whitespace, another spelling of a number, an escape the
  writer would not emit, a repeated key, invalid UTF-8 — anything it is not sure of — is "no", and
  the parse-and-rewrite route decides. That route remains the definition of what a write stores:
  `CanonicalVerdictAgreesWithParseAndRewrite` (mutated documents),
  `NumbersAreJudgedAsConversionWouldJudgeThem` (the digit-only number shortcut) and
  `FastInsertRouteStoresWhatTheGeneralRouteWould` hold it there. Any change to `writeJson` or
  `appendJsNumber` has to keep those passing or narrow what the verifier accepts.
- **Document text is walked without a DOM by one walker** (`doc_raw.cpp`): the raw matcher, index
  entry values (`encodeIndexValueAt` — `RawIndexValueAgreesWithTheDom`) and the insert route's id
  lookup. It may answer "unsupported" (a path through an array) but never differently from the DOM.
- **The SIMD kernels work on 64-byte bitmask blocks** (`doc_scan_simd.cpp`) and are held to their
  byte-at-a-time definitions on arbitrary bytes, not just valid JSON
  (`ContainerSkipMatchesTheByteAtATimeWalk`, `AttentionBitmapMatchesTheByteAtATimeScan`). Do not
  replace them with "find the next special byte" loops restarted per hit: that design measured at
  half the scalar speed on dense structure.
- **Three ways to decide a match, one answer**: an empty query, the raw route
  (`Matcher::matchesRaw`, conditions read straight from canonical text), and the DOM matcher. The
  raw route may answer "undecided" but never differently — `MatchesRawAgreesWithTheDomMatcher`. The
  same contract as "Aggregation Internals" above.
- **An index is only a faster route to the same answer.** Candidates from an index are always
  re-checked by the full matcher, so a stale entry costs a read, never a wrong result; the one
  invariant is that a READY index has an entry for every document whose value at the path is a
  scalar. Results come back in id order on every route. `IndexesNeverChangeAnAnswer` runs a
  randomised workload with indexes off, building, ready and dropping against an in-memory model.
- **Adaptive indexing is gated by size.** No statistics exist for a collection until a scan of it
  has read `index_min_collection_bytes`. `index_mode` defaults to `"advise"` (track and report,
  build nothing).
- **Overwrite-heavy tables need the WAL bound.** A memtable only grows with new keys, so the
  docstore also flushes at `docstore.max_wal_bytes`; without it a few megabytes of shadows rewritten
  all day would never flush and the WAL would grow without limit. (`NativeIndex` leaves it off.)
- **The LSM's WAL is a group commit, and its I/O stays off the write path** (`index_wal.cpp`,
  shared with `NativeIndex`). Things that each cost a multiple in write throughput, or a stall for
  every writer, when they were otherwise, and must stay as they are:
  - `IndexWAL::sync()` covers every record appended before the round started and a caller whose
    records a round has covered returns without another (`durableCount_` against the caller's
    `appendCount_`). With a plain "needs sync" flag every waiter ran its own fsync as soon as
    appends kept arriving: 32 writers got 212 writes a second
    (`SyncSharesRoundsUnderContinuousAppends`).
  - One fsync per round, and **the file's size does not change between rounds**. A write past the
    end of the file, or a truncate, makes the next `fdatasync` commit the filesystem journal: 9 ms a
    round against 3.6 ms on ext4 (reserving space with `fallocate` does not help; the blocks must
    have been written). So `sync()` never truncates — the tail block stays zero-padded until the
    next flush rewrites it — and when a round reaches the end of the file it zero-fills 1–4 MB
    ahead of the log, which the following rounds overwrite. Replay stops at zeros without
    complaint; `close()` trims the file (`SyncPadsTheLastBlockAndCloseTrimsIt`,
    `SyncZeroFillsAheadSoLaterRoundsDoNotGrowTheFile`). `rotate()` does not: every writer waits for
    it, and the file is deleted as soon as its memtable is an SSTable.
  - **A round waits briefly for the writers the last one released** (`gatherWriters()`). Clients
    that wait for one write before sending the next otherwise settle into two groups that take
    turns, and every write costs two rounds. The wait follows the arrivals, ends as soon as they
    dry up, never applies to a lone writer, and backs off when nobody comes
    (`ReleasedWritersJoinTheNextRound`, `GatheringDoesNotHoldUpALoneWriter`).
  - A full buffer is written by `flushIfDue()`, which `LsmStore::writeBatch` calls **after**
    releasing the flush mutex, with no fsync: the writer that filled it waits for the disk, the
    writers behind it do not. `append()` itself only waits at `BACKPRESSURE_BYTES`.
  - `maybeFlushMemTable` syncs the WAL **before** taking the flush mutex, so the fsync that ends
    the generation (under the mutex) has almost nothing left to do.
  - **Nobody waits for a chain of compactions.** They run in a fiber of their own beside the flushes
    (`compactionLoop`); one after another, a writer once waited 41 s behind a dozen. While a flush is
    running the memtable overshoots; writers wait only when the log holds twice `max_wal_bytes`, or
    both memtables together two write buffers, which is what the start-up memory check budgets
    (`flushOverdue()`), or 24 L0 files are waiting. `flushMemTable()` leaves the store settled and is
    where a compaction failure is reported. `WritesDuringFlushesAreKeptAndBounded`,
    `ReadsAndWritesDuringCompactionsAgreeWithAModel`.
  - A flush or compaction yields by input **bytes** (`SSTableWriter::flushAdvised()`), not entries:
    a thousand entries can be 250 MB to compress.
- **Which of two SSTables is newer is decided by level, then by file number** (`newerFile()`), never
  by the number alone: a compaction's output is numbered when it is written and holds data as old as
  its inputs. Everything that resolves versions — reads, scans, compaction — uses it, and files must
  leave a level oldest first. This is what lets a flush finish during a compaction.
- **No compaction grows with the store.** The last level (L3) is a run of files that do not overlap,
  cut at `maxFileBytes`; a job into it rewrites only what lies beneath the L2 files it takes, within
  `maxJobBytes`, and may take an L2 file only together with every older L2 file it overlaps. The next
  job is the level furthest past its threshold — always taking L0 first let L1 pile up into one 7 GB
  job. A commit lists its outputs before its removals and removes inputs oldest first, so that any
  prefix of the write a crash leaves is correct (`ATornCompactionCommitChangesNoAnswer`,
  `TheLastLevelIsCompactedInPieces`). `./test/benchmark/lsm_fill_benchmark -c 1 --mb 7168` shows it
  at full size (it writes tens of gigabytes).
- **Scans step without a coroutine inside a block** (`tryNext()` on iterators, sources and
  `MergeIterator`; a ready future in the descending scan's `prev()`): a frame per row per source was
  half the cost of a scan. `tryNext()` returning
  false means "nothing lost, call `next()`"; it must never half-skip a tombstone, which would bring
  an older value back. Loops that use it check `seastar::need_preempt()` themselves, because it is
  `co_await` that yields. Descending scans decode a block one restart region at a time. Both are
  held to a model by `ScansAgreeWithAModelAcrossGenerations`.
- **A merged scan owns a memtable value it has selected** (`IteratorSource::valueMayChange`): the
  caller reads it after other fibers may have run, and a write to that key replaces the memtable's
  string (`AMemtableValueSurvivesAConcurrentOverwrite`).
- **Read a request body before replying.** A reply sent with the body unread makes Seastar close
  the connection, which fails a keep-alive client's *next* request. The `/kv` and `/docdb` handlers
  read first, then validate.
- **The empty sort key is `…/item`, not `…/items/`**: the router drops a trailing slash.

Tests: `./test/timestar_docstore_test -c 2` is a small binary with just these suites (also part of
`timestar_unit_test`); `TIMESTAR_DOCSTORE=1 npm test -- docstore_api` runs the HTTP suite against a
server started with `TIMESTAR_DOCSTORE_ENABLED=true` (without the variable it reports as skipped);
`./test/benchmark/docstore_benchmark -c 1` is the benchmark, and
`./test/benchmark/docstore_codec_benchmark` times the JSON stages alone (parse, write, verify,
match, skip) with no reactor or storage.

## Table Store (DynamoDB-style tables, inside the document store)

`lib/docstore/table_*` adds declared tables with a partition key and an optional range key, global
secondary indexes, conditional writes, transactions and TTL, and `lib/http/http_dynamodb_handler.*`
serves them in **DynamoDB's wire protocol** (`POST /dynamodb[/{ns}]`, `X-Amz-Target`), so the AWS
SDK and dynamoose work unchanged. API in `docs/api-dynamodb.md`; the plan, the decisions taken and
what is still to do in `docs/table-api-plan.md` ("As built"). It lives in the document store's LSM
(same WAL, same partition locks) under its own key tags, beside `/kv` and `/docdb`, which it does
not touch.

Layers: `table_value` (attribute values and their three spellings) -> `table_expr` (DynamoDB's
expression languages) -> `table_schema` (declarations, key layout) -> `table_store` (one shard) ->
`table_ops` (routing, fan-out, catalogue, transactions) -> the protocol handler.

The rules that must not drift:

- **DynamoDB is the specification, and DynamoDB Local is how it is checked.**
  `test_api/http_api_tests/dynamodb_api.test.js` sends every request to both and compares the
  answers (scripted scenarios plus a seeded random workload). A behaviour change is made there
  first. The deliberate differences are listed in `docs/api-dynamodb.md` and tagged in that test;
  anything else that differs is a bug. The same contract as the matcher's golden vectors.
- **Never approximate.** A number a double cannot hold exactly is refused, not rounded
  (`parseWireNumber`); arithmetic is decimal (`decimalAdd`: `0.1 + 0.2` is `0.3`); a feature this
  server lacks (streams, LSIs, parallel scan, legacy parameters) is a `ValidationException`
  naming it.
- **Three spellings of a value, one meaning** (`table_value.hpp`): DynamoDB's typed JSON on the
  wire, canonical plain JSON in storage (the same form `writeJson` produces, so every front-end
  reads the same bytes), `AttrValue` in memory. A type JSON lacks is an object with one member named
  for it — `{"$b":"<base64>"}`, `{"$ss":[…]}`, `{"$ns":[…]}`, `{"$bs":[…]}` (`isTypeMarker`) — and a
  nested map that would look like one gains a `$`. A set's members are kept in order
  (`normalizeSet`), so equal sets are equal bytes; DynamoDB leaves their order undefined. `storedItemToWire` (the read path: no values
  built) must write exactly what `appendWireMap(parseStoredItem(...))` writes —
  `EveryRouteBetweenTheSpellingsAgrees`.
- **Key layout is on-disk format**, pinned by `table_schema_test.cpp`: `0x20 | tableId | vshard |
  hashKey | rangeKey` for an item, `0x21 | tableId | indexId | indexKeys | vshard | hashKey |
  rangeKey` for an index entry (its value is the vshard), `0xF0`-`0xF3` for declarations, metadata,
  transaction intents and pending drops. The table **id**, not its name, is in the key: a dropped
  table is purged in the background while its name is reused. Key attribute encodings are
  order-preserving, so numeric range keys sort numerically.
- **Routing is the document store's**: an item's shard is `ownerShard(ns, partition key value)`,
  the table not hashed. Every `TableStore` method is shard-local; `TableOps` is the only place that
  crosses shards. Requests carry pointers to coordinator-shard objects (schema, expressions, item)
  that the owner only reads.
- **A write uses the OWNING shard's declaration, not the coordinator's.** Once an index is
  installed on a shard every write there maintains it; that is what makes adding an index to a live
  table sound (install everywhere, then backfill under the partition locks, then publish as ready).
- **An index entry is a pointer, checked on every read** against the item's own attributes — from
  the item's text where the walker can answer, by parsing where it cannot
  (`IndexReadsAgreeWhetherOrNotTheItemIsParsed`). A stale entry costs a read; a missing one would be
  a wrong answer, so the model test also counts entries: exactly one per item per index.
- **Fan-out reads have one global order** — the physical key with the table prefix removed — which
  does not depend on the shard count. Each shard returns a page; nothing past the nearest "last key
  of a shard that stopped early" is returned. A short page with a cursor is always a legal answer;
  a page that skips a key is not.
- **Transactions**: locks in one global order (shard, then partition key), evaluate everything,
  then for more than one shard write an intent to the coordinator's WAL and fsync it before
  applying. The locks are held until the intent is durably deleted — otherwise a replay after a
  crash could overwrite a later write. `TableOps::recover()` replays intents at start-up, routed by
  virtual shard so a re-shard in between does not matter. It must run after every shard's store has
  started and before serving (the server and the test harnesses call it). **What an intent was built
  on must be durable before the intent is** (`txnSyncBase`): in `interval` mode an earlier
  single-shard transaction may still be in memory, and replaying a later intent without it brought
  back half of it. `table_crash_test.cpp` kills a separate process (`test/crash/table_crash_worker.cpp`)
  at every step, at random moments, during recovery, during index builds and while the data moves to
  another shard count, and then checks that a ledger balances. A new step in the protocol needs a
  `TxnStep` and a line there.
- **Shard 0 is the authority for which tables exist.** A catalogue change is made durable there
  first, under its catalogue mutex, then copied; `recover()` makes every other shard match.
- **An expired item does not exist** for reads, conditions or updates, from the second its TTL
  passes; it stays physically present (with its index entries) until overwritten or swept, and
  whatever replaces or sweeps it removes those entries. TTL values more than five years old are not
  deadlines (DynamoDB's rule).
- **`LsmStore::scanRangeReverse` is the forward scan reversed**
  (`ReverseScanIsTheForwardScanReversed`); descending queries depend on it.
- **The hot operations never build the item; each such route is held to the one that does.** An
  item of a hundred attributes costs an allocation per value to build, and that was three quarters
  of a put, an update and a filtered read. Stored text is canonical, so these work on text and
  answer "not sure" for anything outside a narrow shape — including every case in which the value
  route reports an error — and the value route then runs and remains the definition:
  - `liftItems` / `wireItemToStored` (`table_direct.cpp`): the `Item` of every put — in `PutItem`,
    `BatchWriteItem` and `TransactWriteItems` — from request text straight to stored text, in one
    walk over the body; the rest is parsed with each lifted item replaced by its number (a body
    whose `Item` is anything but an object is not lifted, so a number there is always ours), and
    only the key and index-key attributes become values (`WriteRequest::storedItem`; the owning shard parses the
    text itself if its declaration names an attribute the coordinator's does not).
    `DirectPutRouteStoresWhatTheGeneralRouteWould`, `MutatedItemsNeverStoreAnythingElse`.
  - `Update::applyToText`, `Condition::matchesText`, `projectTextToWire` (`table_expr_text.cpp`):
    SET (constants, attributes, `if_not_exists`, `+`/`-`) / ADD-a-number / REMOVE on attributes of
    maps that exist; one attribute against scalars (comparisons, BETWEEN, IN, `begins_with`,
    `contains`), `attribute_exists`, AND/OR/NOT; projections of top-level attributes.
    `TextUpdatesStoreWhatTheParsedRouteWould`, `TextConditionsAgreeWithTheParsedRoute`,
    `ProjectedTextAgreesWithTheParsedRoute`.
  - At the protocol, `EveryRequestAnswersTheSameOnTheTextAndValueRoutes` runs one seeded workload
    with the routes on and off and compares every response and both tables. The seams are
    `HttpDynamoDbHandler::setDirectRoutes(false)` and `TableStore::setForceParse(true)`; the
    counters `directPuts` / `textUpdates` / `textFilters` let a test prove a route was taken.
  - Two properties of stored text every text route has to respect: a nested map with **one** member
    named like a type marker is stored with an extra `$` (so a `$`-name is never looked up or
    written, and a nested object with `$`-keys is never edited), and names are compared as bytes
    (so a name the writer would escape is never handled).
- **Numbers have shortcuts with a definition behind them**: `appendJsNumber` writes whole numbers
  and short decimals from integer digits and must equal `appendJsNumberGeneral`
  (`ShortNumbersAreWrittenAsTheGeneralWriterWritesThem`); the stored reader takes `m / 10^k` for
  plain decimals of at most 15 digits and must equal `from_chars`
  (`StoredNumbersAreReadAsTheGeneralReaderReadsThem`); `decimalAdd` adds whole numbers as doubles
  (`WholeNumbersAddAsDecimalsDo`).
- **Short tokens are read sixteen bytes at a time, inline** (`doc_short_simd.hpp`): names, numbers
  and most strings are shorter than a dispatched SIMD call is worth. Callers check that sixteen
  bytes are there.
- **`TextOut` (`text_out.hpp`) leaves its string unspecified between `sync()`/`resume()` pairs.**
  Code that appends to the string itself must be bracketed by them; a missing `resume()` silently
  drops what was appended (the differential tests are what caught that).
- **Raw string literals in tests**: an expression such as `attribute_exists(pk)"` ends an `R"(...)"`
  literal early. Use `R"j(...)j"` for JSON that contains `)"`.

Tests: `./test/timestar_docstore_test -c 2 --gtest_filter='Table*'`; the comparison suite needs a
reference (`docker run -p 8011:8000 amazon/dynamodb-local -jar DynamoDBLocal.jar -inMemory
-sharedDb`, then `TIMESTAR_DOCSTORE=1 DYNAMODB_LOCAL_URL=http://localhost:8011 npm test --
dynamodb_api`; without the URL only the transport tests run).

Measuring: `./test/benchmark/table_benchmark -c 1` reports, per operation, the latency, CPU time
and allocations of one request at a time and requests per second with 64 in flight (which includes
the WAL, flush and compaction work the requests cause); `--sync always|interval` picks the
durability mode. `--profile FILE` samples the reactor thread's stack — `perf` and valgrind are
often unavailable where this runs — and `test/benchmark/symbolize_profile.py <binary> FILE` prints
self and inclusive time per section (`--lines FUNC`, `--callers FUNC`). `--serve PORT` serves the
endpoint over HTTP instead, for `./test/benchmark/dynamodb_http_load` (plain sockets and threads:
`--workload get|put|update|mix|query`), which is also how a real server's requests per second is
measured.

## Data Storage

The database creates shard directories (`shard_0`, `shard_1`, etc.) under the directory configured by the `[server] data_dir` key in `timestar.toml` (or the `TIMESTAR_DATA_DIR` environment variable). The path may be absolute or relative to the server's working directory and is created on startup if missing; the default is `"."`, i.e. the working directory (the build directory when started from there). Each shard directory contains:
- `wal/` - Write-ahead log files
- `tsm/` - TSM data files
- `native_index/` - NativeIndex files (SSTable + WAL) for metadata and series lookup
- `docstore/` - Document store files (SSTable + WAL), only when `[docstore] enabled = true`

## String Type Implementation

The TimeStar includes full support for string time series data with the following implementation:

### String Encoder (`lib/encoding/string_encoder.hpp/cpp`)

- **Compression**: Uses zstd compression for efficient string storage
- **Encoding Format**: Variable-length prefixes followed by compressed string data
- **API**: 
  - `encode(values, buffer)` - Encodes vector of strings into compressed buffer
  - `decode(slice, count, values)` - Decodes compressed data back to string vector

### TSM String Support

- **Type System**: String values use `TSMValueType::String` enum
- **Template Support**: TSM read/write operations fully templated for `std::string`
- **Query Integration**: String queries supported through `TSMResult<std::string>`
- **Memory Store**: In-memory string data before TSM flush
- **File Format**: String blocks stored with zstd compression in TSM files

### Testing Framework

Due to Seastar's architecture limitation (single `app_template` per process), string tests are structured as:

- **StringEncoder Tests**: Unit tests for encode/decode operations (10 tests)
- **TSM String Tests**: Integration tests with actual file I/O (7 tests)  
- **Test Runner**: `test/run_string_tests.sh` script runs tests safely to avoid segfaults

### Features Verified

- ✅ String encoding/decoding with zstd compression
- ✅ TSM file read/write operations  
- ✅ Memory store integration
- ✅ Mixed data type support (float, bool, string)
- ✅ Time-range queries
- ✅ Large dataset handling (25K+ entries)
- ✅ Special character support (UTF-8, JSON, paths)
- ✅ Multi-block data spanning

## Distributed Index System

The TimeStar uses a Seastar-native NativeIndex (LSM-tree based) for metadata, with each shard maintaining its own index co-located with its data. Schema metadata (measurements, fields, tags) is broadcast to all shards via `invoke_on_all` for local cache reads.

### Index Architecture (`lib/index/native/native_index.hpp/cpp`)

- **Per-Shard Storage**: Each shard maintains its own NativeIndex in `shard_N/native_index/`
- **Co-located Metadata**: Series metadata lives on the same shard as the series data
- **Schema Broadcast**: Field/tag/type metadata is broadcast to all shards for local reads
- **No Shard-0 Bottleneck**: All index operations are local — no cross-shard RPCs for metadata
- **Key Encoding**: Different index types use prefixed keys for separation:
  - `0x01`: Series mapping (`measurement+tags+field → series_id`)
  - `0x02`: Measurement fields (`measurement → [field1, field2, ...]`)
  - `0x03`: Measurement tags (`measurement → [tag_key1, tag_key2, ...]`)
  - `0x04`: Tag values (`measurement+tag_key → [value1, value2, ...]`)
  - `0x05`: Series metadata (`series_id → metadata`)
  - `0x06`: Tag index (`measurement+tag_key+tag_value → series_ids`)
  - `0x07`: Group-by index (`measurement+tag_key+tag_value → series_ids`)
  - `0x08`: Field stats (`series_id+field → stats`)
  - `0x09`: Field type (`measurement+field → field type`)
  - `0x0A`: Measurement series (`measurement+\0+series_id → empty, for fast lookup`)
  - `0x0B`: Retention policy (`measurement → JSON retention policy`)
  - `0x0D`: Time-series day bitmap (`measurement+\0+day(4B BE, big-endian for lexicographic ordering) → roaring bitmap of active local IDs`)

### Features

- **Series ID Generation**: Automatic numeric series ID assignment for efficient storage
- **Metadata Indexing**: Fast lookup of measurements, fields, and tag key/values
- **Batch Operations**: Efficient bulk indexing during data ingestion
- **Zstd Compression**: Built-in zstd compression for space efficiency
- **Bloom Filters**: Optimized point lookups with configurable bloom filter

### Engine Integration

- **Local Indexing**: Each shard indexes its own metadata via `Engine::insert()` — no cross-shard forwarding
- **Schema Broadcast**: `indexMetadataSync()` dispatches metadata to owning shards, then broadcasts schema changes to all shards via `broadcastSchemaUpdate()`
- **Scatter-Gather Queries**: Query handler discovers series on each shard locally, then merges results
- **Local Metadata API**: `/measurements`, `/tags`, `/fields` endpoints read from local schema caches — no shard-0 bottleneck
- **Query Support**: `queryBySeries()` and structured queries work with local index
- **Backwards Compatibility**: Existing string-based series keys still supported

### API Examples

```cpp
// Get/create series ID for a measurement
uint64_t seriesId = co_await index.getOrCreateSeriesId("weather", 
    {{"location", "us-west"}, {"host", "server01"}}, "temperature");

// Query metadata
auto fields = co_await engine.getMeasurementFields("weather");
auto tags = co_await engine.getMeasurementTags("weather"); 
auto locations = co_await engine.getTagValues("weather", "location");

// Structured queries
auto result = co_await engine.queryBySeries("weather",
    {{"location", "us-west"}}, "temperature", startTime, endTime);
```

## HTTP Write API

The TimeStar includes an HTTP server with a JSON-based write API for data ingestion:

### Server (`bin/timestar_http_server.cpp`)

- **Port**: Default 8086 (InfluxDB-compatible)
- **Sharding**: Automatic distribution based on full series key hash (measurement + tags + field)
  - Each unique series (measurement,tags,field combination) is independently sharded
  - Provides better load balancing across all CPU cores
  - Different fields from the same measurement can be on different shards
- **Concurrency**: Full Seastar async/await with coroutines

### Write Endpoint (`lib/http/http_write_handler.hpp/cpp`)

**Endpoint**: `POST /write`

**Single Point Format**:
```json
{
  "measurement": "temperature",
  "tags": {
    "location": "us-midwest",
    "host": "server-01"
  },
  "fields": {
    "value": 82.5,
    "humidity": 65.0
  },
  "timestamp": 1465839830100400200
}
```

**Batch Write Format**:
```json
{
  "writes": [
    {
      "measurement": "temperature",
      "tags": {"location": "us-west"},
      "fields": {"value": 75.0},
      "timestamp": 1465839830100400200
    }
  ]
}
```

### Features

- **Type Detection**: Automatic detection of field types (float, bool, string, int) from the JSON token shape (`10` → int, `10.0` → float). An optional per-point `"field_types": {"<field>": "float"|"int"|"bool"|"string"}` object overrides detection — important for JS clients, whose serializers emit `10.0` as `10`. See docs/api-write.md "Explicit field types"
- **Index Integration**: Automatic series ID generation and metadata indexing
- **Error Handling**: Detailed JSON error responses with HTTP status codes
- **Batch Support**: Efficient batch writes with partial failure handling
- **Default Timestamps**: Auto-generates nanosecond timestamps if not provided
- **Duplicate points overwrite (last-write-wins)**: rewriting an identical measurement+tags+field+timestamp REPLACES the earlier point (InfluxDB-compatible). Queries only ever see the newest write — raw reads return one point and aggregations count it once, regardless of placement (same batch, memory store, across flush, across TSM files, after compaction)

### Additional Endpoints

- `GET /health` - Health check endpoint
- `POST /query` - Query endpoint for time series data retrieval
- `GET /measurements` - List measurements
- `GET /tags` - Get tag keys and values
- `GET /fields` - Get field names and types
- `GET /cardinality` - Estimate series cardinality for a measurement (HyperLogLog estimate; optional `tag_key`/`tag_value` pair)
- `POST /delete` - Delete data by series, pattern, or time range
- `POST /subscribe` - SSE streaming subscriptions
- `GET /subscriptions` - List active subscriptions
- `PUT/GET/DELETE /retention` - Retention and downsampling policies
- `POST /derived` - Derived queries, anomaly detection, forecasting
- `/kv/...` and `/docdb/...` - Document store (only when enabled; see "Document Store")
- `POST /dynamodb[/{ns}]` and `POST /` - DynamoDB protocol endpoint (only when the document store is enabled; see "Table Store")

### Testing

#### C++ Tests
The `test/` directory contains all C++ unit and integration tests:
```bash
# Run all tests
ctest
# Or run the test binary directly
./test/timestar_unit_test

# Run a specific test
./test/timestar_unit_test --gtest_filter=TestName*
```

#### API Tests
The `test_api/` directory contains the JavaScript API tests (see "API Integration Tests" above):
```bash
cd test_api && npm run test:all                      # standalone + Jest, server on :8086
TIMESTAR_PORT=18290 npm run test:all                 # against a server on another port
```
`test_api/equivalence_test.py` is not a suite: it compares TimeStar against a running
InfluxDB 2.7 and needs both.

### Starting the Server

```bash
# Start with default port (8086)
./build/bin/timestar_http_server

# Start with custom port
./build/bin/timestar_http_server --port 9000
```

## HTTP Query API

The TimeStar provides a query endpoint with a simplified string-based query format inspired by time series databases.

### Query Endpoint (`POST /query`)

**Request Format**:
```json
{
  "query": "aggregationMethod:measurement(fields){scopes} by {aggregationTagKeys}",
  "startTime": 1704067200000000000,  // Nanoseconds since epoch (Jan 1, 2024)
  "endTime": 1706745599000000000,    // Nanoseconds since epoch (Jan 31, 2024)
  "aggregationInterval": 300000000000, // Optional: Time bucket interval in nanoseconds (5 minutes)
  "bucketAlignment": "epoch",        // Optional: "epoch" (default) or "start" — see below
  "booleansAsNumeric": false         // Optional: aggregate booleans as 1.0/0.0 — see below
}
```

**Migration-compat options** (both default OFF; also available on the protobuf
`QueryRequest` as `bucket_alignment` / `booleans_as_numeric`; designed for
rollup.js-style readers):
- `"bucketAlignment": "start"` anchors the bucket grid at `startTime` instead
  of the epoch: `bucket = startTime + floor((ts - startTime)/interval)*interval`.
  Labels are still bucket starts and empty buckets are still omitted.  Any
  value other than `"epoch"`/`"start"` is an `INVALID_QUERY` error.  Anchored
  queries bypass the pushdown/batch/streaming fast paths (whose bucket math is
  epoch-only) and take the fallback aggregation path on every placement, so
  the answer cannot depend on the query plan.
- `"booleansAsNumeric": true` converts boolean fields to `1.0`/`0.0` shard-side
  BEFORE aggregation, so they participate arithmetically in every method
  (`avg` of `[t,t,f,t,f]` = `0.6`) and are returned as numbers — including on
  raw no-interval reads.  Strings remain non-numeric regardless.  A boolean
  series that fails to read under this flag drops to `QUERY_INCOMPLETE` rather
  than silently substituting the LATEST-per-bucket recovery answer.

### Query String Format

The query string follows this pattern:
```
aggregationMethod:measurement(fields){scopes} by {aggregationTagKeys}
```

#### Components:

1. **Aggregation Methods** (required):
   - `avg` - Average of values (default)
   - `min` - Minimum value
   - `max` - Maximum value
   - `sum` - Sum of values
   - `count` - Count of values
   - `latest` - Most recent value
   - `first` - First value
   - `median` - Median value
   - `stddev` - Standard deviation
   - `stdvar` - Standard variance
   - `spread` - Difference between max and min

2. **Measurement** (required):
   - The measurement name to query
   - Must match existing measurement in database
   - Case-sensitive

3. **Fields** (optional):
   - Comma-separated list within parentheses
   - Empty parentheses `()` returns all fields
   - Example: `(value,humidity)` or `()`

4. **Scopes** (optional):
   - Filter conditions in `key:value` format within braces
   - Multiple scopes separated by commas (AND condition)
   - Supports exact match, wildcards (`*`, `?`), and regex (`~pattern` or `/pattern/`)
   - Empty braces `{}` for no filtering
   - Example: `{location:us-west,sensor:temp-01}` or `{host:server-*}` or `{host:~server-[0-9]+}`

5. **Group By** (optional):
   - Tag keys for grouping results after `by` keyword
   - Multiple keys separated by commas
   - Omit entire `by {}` clause if not grouping
   - Example: `by {location,sensor}`

6. **Aggregation Interval** (optional):
   - Time interval for bucketing data points
   - Can be specified as:
     - Numeric value in nanoseconds: `"aggregationInterval": 300000000000`
     - String with unit suffix: `"aggregationInterval": "5m"`
   - Supported units:
     - `ns` - nanoseconds
     - `us`, `µs` - microseconds
     - `ms` - milliseconds  
     - `s` - seconds
     - `m` - minutes
     - `h` - hours
     - `d` - days
   - Decimal values supported: `"1.5s"`, `"0.5m"`
   - Bare numeric strings (no unit suffix) are interpreted as nanoseconds —
     `"300000000000"` == `300000000000` == `"300000000000ns"`. This applies to
     every transport (JSON numeric, JSON string, and the protobuf QueryRequest
     `aggregation_interval` string field), so all forms agree.
   - When specified, results are grouped into time buckets
   - Aggregation method applies within each bucket

### Non-Numeric Fields in Queries (canonical semantics)

**String and boolean** fields are non-numeric: they never aggregate
numerically and are always returned in the type they were written in (booleans
as JSON `true`/`false`, never `1`/`0`). The aggregation method named in the
query is **ignored** for them; they are always included, never silently
dropped:

- **No aggregationInterval**: non-numeric fields pass through raw — every
  stored (timestamp, value) pair in the requested range is returned unchanged.
  This holds for every aggregation method and for group-by queries
  (non-numeric series are returned per-series with their full tag set; they are
  not merged into groups).
- **With aggregationInterval**: non-numeric fields are reduced to
  **LATEST-per-bucket** — one value per epoch-aligned bucket
  (`bucketStart = ts / interval * interval`, same bucket layout as numeric
  aggregation), where the value is the one with the greatest timestamp inside
  the bucket. Returned timestamps are bucket starts, matching numeric fields.
- These rules are independent of data placement (memory store vs TSM) and of
  the internal query plan (pushdown / streaming / fallback). Both pushdown
  paths refuse non-numeric series so placement cannot change the answer.

Booleans were previously coerced to `1.0`/`0.0` and aggregated arithmetically,
which also dropped their series tags (only numeric fields route through the
aggregator, which keeps group-by tags only). They now follow the string rule
exactly — see `test/unit/http/dynamo_equivalence_test.cpp`.  The per-request
opt-in `"booleansAsNumeric": true` (migration compat, see the request format)
restores arithmetic aggregation for booleans on that query only, by converting
them to doubles before the split — the canonical default is unchanged.

`timestar::isNonNumericValueType()` (lib/storage/tsm.hpp) is the single
definition of this rule at the `TSMValueType` level: every gate that keeps
these types off a numeric path calls it rather than spelling out
`String || Boolean`. Two related spellings are NOT yet unified and remain
drift risks: the variant-level checks in `http_query_handler.cpp` (a
`FieldValues` alternative, not a `TSMValueType`), and the `String`-only checks
inside `TSM::aggregateSeries*` (`tsm.cpp`), which still accept Boolean and
would fold it as `1.0`/`0.0` — safe today only because every caller gates
first (`query_runner.cpp`, `engine.cpp`). A new caller that forgets the gate
reintroduces bool-as-1/0.

The rule holds on **every** path that returns stored values, not just
`POST /query`:

- **SSE `/subscribe` with an aggregationInterval** (`streaming_aggregator.cpp`):
  non-numeric buckets reduce to LATEST-per-bucket in the written type, so a live
  stream and a backfill of the same window agree. Booleans used to fold as
  `1.0`/`0.0` (a 5m `avg` streamed `0.6` where `/query` said `true`) and strings
  were dropped from the stream entirely unless the method was COUNT.
- **Formula arithmetic** (`/derived`, streaming derived, SSE formulas) is
  numeric-only, so a non-numeric operand is rejected rather than coerced:
  `DerivedQueryExecutor` throws for booleans exactly as it always did for
  strings, and the streaming formula paths map non-numeric to NaN (= missing,
  see docs/nan_policy.md) via the single `timestar::streamingValueAsNumeric()`
  helper. Coercing booleans to `1.0`/`0.0` let a formula compute over a type the
  query path refuses to aggregate — and with an interval it silently ran on
  LATEST-per-bucket values rather than the every-point series the author meant.

Response shape is also type-independent: non-numeric results are appended
BEFORE `consolidateSeriesFields()`, so "one series per measurement+tags" holds
for every field type. (Under a `by {tags}` clause a non-numeric field is still
returned per-series with its full tag set, so it does not merge into the grouped
numeric series — grouping does not apply to it.)

### Time Format

**Timestamp Format**:
- Timestamps are numeric values representing time since Unix epoch (January 1, 1970)
- The API accepts any numeric precision:
  - Seconds: `1704067200`
  - Milliseconds: `1704067200000`
  - Microseconds: `1704067200000000`
  - Nanoseconds: `1704067200000000000` (recommended for precision)
- Internally, all timestamps are converted to nanoseconds
- To convert: multiply seconds by 10^9, milliseconds by 10^6, microseconds by 10^3

### Query Examples

#### Simple Query
```json
{
  "query": "avg:temperature()",
  "startTime": 1704067200000000000,  // Jan 1, 2024 00:00:00 in nanoseconds
  "endTime": 1704585600000000000     // Jan 7, 2024 00:00:00 in nanoseconds
}
```

#### Filtered Query with Specific Fields
```json
{
  "query": "max:cpu(usage_percent){host:server-01,datacenter:dc1}",
  "startTime": 1707998400000000000,  // Feb 15, 2024 12:00:00 in nanoseconds
  "endTime": 1708020000000000000     // Feb 15, 2024 18:00:00 in nanoseconds
}
```

#### Grouped Aggregation
```json
{
  "query": "avg:temperature(value,humidity){location:us-west} by {sensor}",
  "startTime": 1709251200000000000,  // Mar 1, 2024 00:00:00 in nanoseconds
  "endTime": 1709254800000000000     // Mar 1, 2024 01:00:00 in nanoseconds
}
```

#### Latest Values Query
```json
{
  "query": "latest:system.metrics(cpu,memory){server:prod-01}",
  "startTime": 1709251200000000000,  // Mar 1, 2024 00:00:00 in nanoseconds
  "endTime": 1709254800000000000     // Mar 1, 2024 01:00:00 in nanoseconds
}
```

#### Time-Bucketed Aggregation (5-minute intervals)
```json
{
  "query": "avg:temperature(value){location:us-west}",
  "startTime": 1709251200000000000,  // Mar 1, 2024 00:00:00 in nanoseconds
  "endTime": 1709337600000000000,    // Mar 2, 2024 00:00:00 in nanoseconds
  "aggregationInterval": "5m"         // Average values in 5-minute buckets
}
```

#### Hourly Maximum Values
```json
{
  "query": "max:cpu(usage_percent){datacenter:dc1}",
  "startTime": 1709251200000000000,  // Mar 1, 2024 00:00:00 in nanoseconds
  "endTime": 1709337600000000000,    // Mar 2, 2024 00:00:00 in nanoseconds
  "aggregationInterval": 3600000000000 // 1 hour in nanoseconds
}
```

### Response Format

**Successful Response**:
```json
{
  "status": "success",
  "series": [
    {
      "measurement": "temperature",
      "tags": {
        "location": "us-west",
        "sensor": "temp-01"
      },
      "fields": {
        "value": {
          "timestamps": [1638202821000000000, 1638202822000000000],
          "values": [23.5, 23.6]
        }
      }
    }
  ],
  "statistics": {
    "series_count": 1,
    "point_count": 2,
    "execution_time_ms": 12.5
  }
}
```

**Response with Time Buckets** (when using aggregationInterval):
```json
{
  "status": "success",
  "series": [
    {
      "measurement": "temperature",
      "tags": {
        "location": "us-west"
      },
      "fields": {
        "value": {
          "timestamps": [
            1709251200000000000,  // Mar 1, 2024 00:00:00 (bucket start)
            1709251500000000000,  // Mar 1, 2024 00:05:00 (bucket start)
            1709251800000000000   // Mar 1, 2024 00:10:00 (bucket start)
          ],
          "values": [23.5, 24.2, 23.8]  // Aggregated values per bucket
        }
      }
    }
  ],
  "statistics": {
    "series_count": 1,
    "point_count": 3,  // Number of buckets
    "execution_time_ms": 15.3
  }
}
```

**Error Response**:
```json
{
  "status": "error",
  "error_code": "INVALID_QUERY",
  "message": "Query parse error: Query needs to specify an aggregation method",
  "error": "Query parse error: Query needs to specify an aggregation method"
}
```

`error` is a plain **string**, not an object — this is the canonical body
`timestar::http::jsonError` emits for **every** HTTP handler, so `/query`,
`/derived`, `/tags` and `/subscribe` all fail in exactly this shape. `error` is
the field to assert on; `message` mirrors it for backwards compatibility;
`error_code` is present only when a machine-readable code was supplied. (This
example previously showed `"error": {"code", "message"}`, which no endpoint has
ever returned.)

### Aggregation Result Shape (canonical semantics)

The shape of a query result is a pure function of the query — it must never
depend on where the data happens to live (memory store vs TSM), on cache
warm-up, or on startTime alignment.

The governing rule: **aggregate ACROSS SERIES at equal timestamps; never
aggregate over time unless the caller asks.** Grouping and temporal bucketing
are orthogonal — a `by {tags}` clause must never change the time axis. Only an
`aggregationInterval` (or `latest`/`first`, which name a single point by
definition) reduces the time axis.

**With `aggregationInterval` (> 0):**
- Buckets are **epoch-aligned** by default: each point lands in bucket
  `floor(timestamp / interval) * interval`. Bucket boundaries do NOT shift
  with the query's startTime.  The opt-in `"bucketAlignment": "start"`
  (migration compat, see the request format above) anchors the grid at
  startTime instead; every other rule in this section applies unchanged in
  that mode.
- `endTime` is inclusive; a range that ends exactly on a bucket boundary
  includes that boundary's bucket.
- Empty buckets are omitted (no gap filling).
- A misaligned range shorter than one interval can still return two buckets
  when it crosses an epoch boundary.

**Without `aggregationInterval` (interval == 0):** **per-timestamp aggregation
across matching series** — N points, one per distinct timestamp, aggregated
across the series that share that timestamp (raw passthrough for a single
series). This holds **with or without `by {tags}`**: grouping only decides
*which* series fold together, never how many timestamps survive. Internal
consumers (`/derived` formulas, anomaly detection, forecasting) rely on this
N-point shape for their no-interval sub-queries.

**There are NO exceptions — `latest`/`first` included.** They are cross-series
tie-breaks *at each timestamp*, not reductions over time: for a single series
they are raw passthrough. `latest:m(v){}` returns every timestamp, and one
point per bucket only when an `aggregationInterval` asks for it. They used to
collapse the range, which forced callers to send a throwaway tiny interval
purely to keep their time axis. This mirrors the engine TimeStar replaces,
whose query layer has no temporal concept at all (a single series is copied
through verbatim); a `latest` that collapses would flatten every state-history
and image series to one point. Pinned by
`DynamoEquivalenceTest.LatestAndFirstKeepEveryTimestampWithoutAnInterval`.

`timestar::isLatestOrFirstMethod()` (aggregator.hpp) names the two methods that
*select* a point rather than compute one — that is what lets a bucketed
`latest` resolve from sparse-index stats without decoding blocks. It does NOT
mean they collapse a range.

A `by {tags}` clause used to silently switch the interval == 0 default to
"collapse the whole range to one point per group" (InfluxQL-style "GROUP BY
tag"), so two queries differing only by a grouping clause disagreed on the time
axis. That is fixed — pinned by
`DynamoEquivalenceTest.GroupByDoesNotCollapseTheTimeAxis`.

**Grouping never changes the VALUES either**, only which series fold together.
A method whose fold-of-one is not the identity — `spread`/`stddev`/`stdvar` are
0 over a single value, not the value — must be folded through an
`AggregationState`, never short-circuited from raw values. `timestar::
methodCanFoldRaw()` (aggregator.hpp) is the single definition of that rule;
every site that emits raw values into a response must consult it. Skipping it
made `spread:m(v){}` and `spread:m(v){} by {p}` disagree, and made the answer
depend on shard fan-out (single-shard finalize vs multi-shard merge).

Implementation note: the interval == 0 collapse-vs-raw choice is carried by
the `foldNoInterval` parameter of `Engine::queryAggregated()` /
`QueryRunner::queryTsmAggregated()`. It **defaults to `false`** — the shape
rules forbid collapsing a range the caller did not ask to collapse, so no
production caller passes `true` (only `non_bucketed_pushdown_test.cpp`, which
pins the capability itself). No method collapses a range at
interval == 0 any more, `latest`/`first` included.

`HttpQueryHandler::executeQuery()` takes its `QueryRequest` **by value**: it is
a coroutine, and the SSE backfill loop passes a loop-body local through
`seastar::with_timeout`, which does NOT cancel the inner future — aliasing the
caller's request is a use-after-free once a backfill times out.

**Unknown `by {tag}` keys:** a grouping key that no discovered series carries
returns `[]`, matching the scope path (an unknown scope key finds no postings
bitmap, hence no series). Silently ignoring it answered `by {devicId}` with a
plausible-but-wrong fleet-wide aggregate. Validated against the discovered
series rather than the tag index, so a schema broadcast still in flight cannot
turn a valid grouping into an empty result.

### Special Float Values (canonical semantics)

Aggregation results are placement-independent: memory store, TSM block-stats
pushdown, SIMD folds, and scalar folds all agree. Full policy in
`docs/nan_policy.md`.

- **NaN = missing data.** Skipped by EVERY aggregation method on EVERY path:
  `count` counts only non-NaN values, `avg = sum-of-non-NaN / count-of-non-NaN`.
  Raw (non-aggregated) reads return NaN verbatim (serialized as JSON `null`;
  protobuf carries it natively). TSM float block stats (including
  `blockCount`) are NaN-skipped at write time; blocks containing NaN carry no
  extended stats (see `docs/tsm_format.md`).
- **±Infinity is valid data.** Raw reads return it exactly. Aggregations let
  it participate arithmetically: SUM/AVG propagate (`+Inf + -Inf = NaN` is
  the correct IEEE aggregate), MIN/MAX order it, COUNT counts it. Min/max
  identities are ±infinity, and Kahan sums reset their compensation term when
  the sum is non-finite (otherwise Inf silently degrades to NaN).
- **-0.0 round-trips raw reads bit-exactly** (ALP stores NaN/±Inf/-0.0 as
  raw-bit exceptions). Aggregated results may normalize -0.0 to +0.0 (IEEE
  addition/comparison semantics) — documented behaviour, not a bug.

### Incomplete Results Are Failures, Never Short Answers (canonical semantics)

A response that is missing data must never report success. This applies at two
levels, and the second changed behaviour in the decode-count-contract work.

**Series level.** A series the query could not read fails the whole query with
`QUERY_INCOMPLETE` (HTTP 500) naming the count and first reason, rather than
being omitted from an otherwise-successful response. An empty result must mean
"this range genuinely holds no data" and nothing else.

**Block level (behaviour change).** A TSM block whose decoded value count does
not match its timestamp count now raises `BlockDecodeError`, which routes into
the same `QUERY_INCOMPLETE` path. Previously such a block was dropped and the
query returned **HTTP 200 with fewer points** -- a silent partial answer.

The contract enforced at `TSM::decodeBlockFlat` / `readSingleBlock` /
`decodeBlock`:

- `produced > expected` -- benign. A decoder working in fixed-size groups can
  overshoot the tail; the excess is truncated.
- `produced < expected` -- the block is corrupt or a decoder regressed. Raised.
  There is no safe repair: pairing `values[i]` with `timestamps[i]` past the
  shortfall MISPAIRS real data, presenting a wrong point as a valid one. That is
  why the old consumer-side clamp was removed rather than kept as defence in
  depth -- with 3001 timestamps and 1 surviving value it emitted `timestamps[0]`
  against a value belonging to point 3000.
- The decoder must have APPENDED. Both vectors accumulate across every block of
  a series, so a decoder that clears the output destroys earlier blocks' values
  while their timestamps remain. Trusting a decoder's own produced-count does
  NOT catch this -- the clobbering block reports `produced == expected` for its
  own points and looks healthy. Only the buffer's real growth reveals it.
- Timestamps must not exceed the count the block declares. Both FFOR paths clamp
  internally; this is the check at the consumer, and it is the only thing between
  a future timestamp over-read and values being fabricated to match it.

Value decoders (`ALPDecoder`, `BoolEncoderRLE`, both `StringEncoder` skip/limit
overloads) return the number of values ACTUALLY decoded. They report; the
block-level caller decides. They previously disagreed about how a shortfall even
manifests -- ALP trimmed, bool threw, string and integer silently under-produced
-- and that divergence is what let a desynced pair reach the query.

**Client impact.** A caller that treats an error as "no data" now silently takes
the wrong branch on corruption, where before it received a plausible-looking
short answer. Both are wrong; the error is at least visible. `QUERY_INCOMPLETE`
means *"this range may hold data that could not be read"* and must be
distinguished from an empty success. Retrying will not help for a corrupt block
-- the failure is deterministic until the file is repaired or compacted away.

Pinned by `test/unit/storage/corrupt_block_fails_query_test.cpp` (end to end,
via real file corruption) and `test/unit/encoding/decoder_produced_count_test.cpp`
(the per-decoder report).

### Query Features

- **Multi-shard coordination**: Queries automatically fan out to all relevant shards
- **Parallel execution**: Each shard processes queries independently
- **Result aggregation**: Results merged and aggregated from all shards
- **Time filtering**: Efficient time-based data retrieval using TSM indexes
- **Tag filtering**: Fast lookups using NativeIndex for series discovery

### Performance Considerations

- Queries with specific tag filters (scopes) are faster as they limit series scanning
- Time ranges should be as narrow as possible for optimal performance
- Aggregations reduce data transfer and memory usage
- Group-by operations may increase result size significantly

### Future Query Enhancements

- Join operations between multiple measurements
- Continuous queries and materialized views
- InfluxQL compatibility layer

## Derived Query Fan-Out (canonical semantics)

`POST /derived` runs `forecast()` and `anomalies()` **once per series** the
sub-query resolves to, returning **one group per series**. This is not opt-in —
the response schema's `group_tags`/`series_count` always described it. Full
specification in `docs/api-derived.md` ("Per-series fan-out"); the rules that
must not drift:

**A group's key is `(tag set, field)`.** Both axes split: `by {dev}` over two
devices gives two groups, and a leg naming three fields gives three. A *scope*
filter narrows which series match but does not label them — only a `by {tag}`
key survives into a series' tags.

**Ordering is a total order and a pure function of the input:** tag set
ascending, then field rank (query-string order for an explicit field list,
ascending name for `()`), then field name, then input index. Rules 3 and 4 exist
because two series each rank their own first field 0, so without them the
sequence flipped when the shards answered in a different order.

**`group_tags` = tags flattened to `"k=v"` ascending, then `"_field=<name>"`
LAST — and only when the result spans more than one distinct field.** A
single-field result carries no field label, which is what keeps every
pre-fan-out response byte-identical. The underscore follows InfluxDB's
reserved-column convention (`_field`/`_measurement`); the unprefixed `field=`
this started as collided with a real tag key named `field`, and `by {field}` is
in real callers' vocabulary. A measurement carrying a tag literally named
`_field` still emits two `"_field="` entries — **position is the only
discriminator**, so the synthetic entry being last is a contract.

**Fan-out never un-merges what the query layer merged.** `avg:m(f){}` over two
devices is ONE series to `POST /query` and therefore ONE group here — a fleet
average with an `aggregationInterval`, an interleaved raw union without one
(canonical per-timestamp cross-series aggregation, see "Aggregation Result
Shape"). Ask for `by {dev}` if you want per-device answers.

**`aggregationInterval` reaches `forecast()`/`anomalies()` legs.** It previously
did not — the same body bucketed `a * 1` to 120 daily points while
`forecast(a,…)` fitted 2,880 raw hourly ones and reported success. It accepts a
JSON number (ns), a unit string (`"5m"`), or a bare numeric string, all
agreeing, exactly as `POST /query` does.

**Plain arithmetic fans out only behind `"multiSeries": true`,** because
`DerivedQueryResponse`'s flat `timestamps`/`values` pair would read a multi-group
answer as *empty* — a silent wrong answer. Under the flag `series` is the whole
answer at every group count and the flat columns stay empty.

**Three bounds guard a leg,** all HTTP 400 with the numbers that tripped them:
`maxSeriesPerLeg` 200 (tag-set × field entries), `maxFanOutPoints` 250,000
(cells = groups × axis; a **single-group** leg is exempt, so a query that worked
before fan-out cannot start failing), and `maxForecastOutputPoints` 500,000
(forecast only, single-group legs included, since forecast slots are fabricated
rather than stored). The last is deliberately **2×** the cell bound and must not
be "harmonised" with it: for a leg spanning its window `horizon ≈ N`, so equal
constants would make the output bound strictly tighter on every forecast and
silently supersede the cell bound.

**A declined group is a success, not an incomplete read.** `series_count` counts
groups EMITTED, `declined_series_count` counts groups declined for insufficient
data, and they sum to the resolved group count. Nothing is wrong with the stored
data — this is deliberately not the `QUERY_INCOMPLETE` case. `anomalies()` has
no emitted counter, so the invariant has no anomaly analogue.

Only **`declined_series_count`** is additive/optional: it is omitted from the
JSON and off the proto3 wire at zero, so absent means none. `series_count` is
emitted **unconditionally**, including as `0` on an empty or wholly-declined
leg — that is exactly what keeps a pre-fan-out response byte-identical, so do
not "make it consistent" with the other counter.

**`/derived` carries a vestigial success-side `error`, and is left that way.**
ERROR bodies are identical on `/query` and `/derived` — the canonical
`timestar::http::jsonError` shape,
`{"status":"error","error_code":…,"message":…,"error":"<string>"}`, with `error`
a plain STRING — so one accessor serves both. The inconsistency is only on the
SUCCESS side: `/derived` still emits an always-empty `error` OBJECT
(`{"code":"","message":""}` for an arithmetic formula, `{"message":""}` for
`forecast()`/`anomalies()`) where `/query` has no `error` key at all. So neither
the presence of `error` nor its type tells you whether a `/derived` request
failed — **branch on `status`**.

## Retention and Downsampling (canonical semantics)

Retention policies now **run**. Both halves of the feature were previously dead
code: `setRetentionContext()` had no production caller, so per-point TTL
trimming never happened (only `sweepExpiredFiles()` deleting *wholly* expired
files) and downsampling never happened at all. Full API in
`docs/api-retention.md`; the rules that must not drift:

- **Compaction applies retention.** Every merge and every single-file rewrite
  routes through `executeCompaction()`, which resolves per-series context from
  an Engine-injected provider. A compaction that cannot obtain that context
  **fails** rather than silently compacting without retention — silent
  no-retention was exactly the original defect.
- **TTL is trimmed per point**, not per file. Whole blocks older than the cutoff
  are still dropped wholesale as a fast path.
- **`downsample` is an ordered cascade** of up to 4 tiers (1 Hz → 1m after 7d →
  15m after 90d). `downsampleTiers` is canonical and always serialised;
  `downsample` is a legacy mirror of tier 0, so an old reader degrades to the
  *finest* tier — finer than intended, never coarser.
- **Downsampling uses persisted V4 rollup state.** Counts, sums, original latest
  timestamps and aggregation methods survive compaction. Equal aggregate bucket
  labels are contributions to combine, while raw timestamp duplicates retain
  last-write-wins semantics. Do not feed aggregate values through raw dedup.
- **Age thresholds are interval-aligned.** The sweep also checks partially aged
  files by counting target buckets from block timestamps, without repeatedly
  rewriting already-folded regions.
- **Averages preserve sample weights through cascade stages.** Integers use a
  128-bit sum; integer result overflow fails without deleting inputs. Aggregate
  NaNs retain nonzero counts and must not disappear on a later fold.
- **V4 files carry checksummed input ancestry.** Startup excludes replaced input
  files before serving reads; registry replacement removes all inputs before
  suspending. Shard rebalancing must preserve rollup state and clear old shard
  ancestry. Older binaries cannot read V4; V2/V3 raw files stay readable.
- **Boolean/String never fold by default and are never coerced to 1.0/0.0.** The
  only opt-in is an explicit `fieldMethods` entry of `latest`, which reduces to
  LATEST-per-bucket in the written type — matching the query-time rule. A
  measurement-wide `"method": "latest"` does *not* enable it.
- **An invalid policy refuses to fold** (TTL still applies) rather than
  defaulting an unrecognised method to AVG, which would destructively average a
  totalizer on a typo. `timestar::retention::validateRetentionPolicy()` is the
  single definition, and `buildDownsampleStages()` is the single threshold
  resolver shared by the compactor and the age-driven sweep — a divergence
  between those two is an endless rewrite loop.
- **Storage resolution is not a query concept.** Downsampling changes *which
  points are stored*; it does not change how any path aggregates or labels them,
  so every rule in "Aggregation Result Shape" holds unchanged.

## Performance Logging Configuration

The TimeStar includes compile-time controls for verbose logging in performance-critical paths. This allows developers to enable detailed logging for debugging without impacting production performance.

### Logging Control Defines

Located in `lib/utils/logging_config.hpp`:

- **`TIMESTAR_LOG_INSERT_PATH`** (default: 0): Controls logging in the insert/write path
  - Includes: WAL writes, memory store inserts, TSM writes, HTTP write handler
  - Enable by setting to 1 or defining during compilation

- **`TIMESTAR_LOG_QUERY_PATH`** (default: 0): Controls logging in the query/read path  
  - Includes: Query parsing, planning, execution, result merging
  - Enable by setting to 1 or defining during compilation

### Enabling Logging

#### Method 1: Compile-time flags
```bash
# Enable insert path logging
cmake -DCMAKE_CXX_FLAGS="-DTIMESTAR_LOG_INSERT_PATH=1" ..
make

# Enable query path logging
cmake -DCMAKE_CXX_FLAGS="-DTIMESTAR_LOG_QUERY_PATH=1" ..
make

# Enable both
cmake -DCMAKE_CXX_FLAGS="-DTIMESTAR_LOG_INSERT_PATH=1 -DTIMESTAR_LOG_QUERY_PATH=1" ..
make
```

#### Method 2: Edit the header file
Edit `lib/utils/logging_config.hpp` and change the default values:
```cpp
#define TIMESTAR_LOG_INSERT_PATH 1  // Enable insert path logging
#define TIMESTAR_LOG_QUERY_PATH 1   // Enable query path logging
```

### Performance Impact

When disabled (default), the logging macros compile to no-ops with zero runtime overhead. When enabled, logging statements use Seastar's logging framework with appropriate log levels (trace, debug, info).

### Affected Components

**Insert Path:**
- `lib/storage/wal.cpp` - WAL operations
- `lib/storage/memory_store.cpp` - Memory store inserts
- `lib/http/http_write_handler.cpp` - HTTP write endpoint

**Query Path:**
- `lib/query/query_runner.cpp` - Query execution
- `lib/http/http_query_handler.cpp` - HTTP query endpoint (future)
