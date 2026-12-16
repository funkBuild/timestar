# Document store implementation plan

**Status:** IMPLEMENTED — all six phases are built. The body below is the plan
as proposed, kept for the record; where the code differs, "As built" at the end
of this document is authoritative. User-facing behaviour is specified in
`docs/api-kv.md` and `docs/api-docdb.md`.

**Requirement:** serve two kinds of iot-core workload from TimeStar, in the same
server process as the time-series engine but with no shared SSTables, WAL,
memtables or caches:

1. **Keyed tables** — DynamoDB-style items addressed by a partition key and an
   optional sort key, with conditional writes. Targets: `DeviceShadow`
   (`deviceId` + `displayName`, JSON value) and `ShadowSyncState` (`deviceId`,
   binary value, compare-and-set on every write).
2. **Document collections** — the iot-core `DocumentDb` API (`insert`,
   `insertMany`, `query`, `update`, `delete`, change subscription) with no
   index declarations. Indexes are created and removed by the server from
   observed usage.

Both are the same storage model: an item lives at `(ns, partition, table,
sortKey)`. A document collection is a partition whose sort key is the document
`id`. Everything a partition owns lives on one shard.

## Measured starting point (production, December 2026)

| | DocumentDb | DeviceShadow | ShadowSyncState |
|---|---|---|---|
| Items | 236,113 in 10,045 collections | 1,606 | 438 |
| Raw size | 163 MB (23 MB in our block format) | 3.4 MB | 0.9 MB |
| Writes/day | 425k | 290k (~7 KB each) | 297k |
| Reads/day | 2.6M collection reads, 1.07M by id | 300k gets, 670k per-device reads | 585k gets |
| Conditional writes | none | some (`ifVersion`) | all (`seq`) |

Consequences the design relies on:

- 9,971 of 10,045 collections fit in one 16 KB block; 9,583 are dynamically
  named (`notifications_new_<n>`). Per-partition overhead must be near zero and
  an index is only ever useful for a handful of large partitions.
- The shadow tables are a few megabytes rewritten ~180 times a day. Live data
  never fills a memtable, so memtable size cannot be the only flush trigger.
- Peak load is tens of operations per second. Nothing here is sized for
  throughput; the plan is about correctness and bounded resources.

## Data model

**Address:** `(ns, partition, table, sortKey)`, all client-supplied strings.
`ns`, `partition` and `table` may not contain `\0`; `sortKey` may contain any
byte and may be empty. No table or collection is ever declared.

**Routing:** `vshard = XXH3_64(ns \0 partition) & 4095`, owner core =
`placement().mapping(vshard).coreId`. One function,
`docstore::ownerShard(ns, partition)`, is the only place this is computed. The
table name is deliberately not hashed, so a device's rows in different tables
land on the same shard.

**Physical key** (one LSM per shard, at `shard_N/docstore/`):

```
vshard(u16 BE) | ns \0 | partition \0 | kind(u8) | ...
  kind 0x01 | table \0 | sortKey          -> item
  kind 0x02                               -> partition meta   (document collections)
  kind 0x03 | indexId(u8) | value | id    -> ""               (secondary index entries)
```

A partition is one contiguous key range and so is a vshard. Moving a vshard is
a range copy.

**Value envelope:** `format(u8) | rev(varint u64) | payload`. `format` is
`0x01` canonical JSON or `0x02` opaque bytes. `rev` starts at 1 and increments
on every write of that item. The envelope is never a single `\0` byte, which
the LSM reserves as its tombstone.

**Concurrency:** one lazily created lock per `(ns, partition)` on the owning
shard, held for the whole read-modify-write and erased when idle. Reads take no
lock. Every read is served by the owner, so all reads are strongly consistent.
A read may observe a write whose fsync is still in flight; that write has not
been acknowledged.

**Durability:** a write is acknowledged after its WAL record is fsynced, using
group commit (one fsync in flight, later writers join the next round).

## Phase 0 — a reusable LSM store

The LSM pieces are reusable; the engine that ties them together is private to
`NativeIndex`. No behaviour change to the index in this phase.

1. **Extract `LsmStore`** (`lib/index/native/lsm_store.{hpp,cpp}`) from
   `native_index.cpp:505-970`: memtable pair, WAL, manifest, compaction engine,
   SSTable readers, block cache, the flush state machine (`rotationPending_`,
   `pendingWrite_`, `flushFuture_`, `flushMutex_`) and `kvGet` / `kvExists` /
   `kvWriteBatch` / `kvPrefixScan`. `NativeIndex` becomes a client and registers
   a pre-flush hook for its dirty bitmap, HLL and bloom caches.
2. **Remove the shared read limiter.** `SSTableReader::blockReadSemaphore_`
   (`sstable.hpp:205`) is a thread-local static that `NativeIndex::open` points
   at its own member. Pass the semaphore to `SSTableReader::open` instead, so
   two stores on one shard cannot overwrite or dangle it.
3. **Flush on WAL size.** Add `max_wal_bytes` to the store options: when the
   active WAL exceeds it, flush regardless of memtable size. Today the only
   trigger is `write_buffer_size` (`native_index.cpp:851`) and an overwrite
   counts only its size difference (`memtable.cpp:10`). Disabled (0) for
   `NativeIndex`.
4. **Group-commit sync.** `LsmStore::syncDurable()` returns a future shared by
   every writer waiting on the current fsync round, built on `IndexWAL::sync()`.
5. **Bounded range scan.** Generalise `kvPrefixScan` to `scan(start, end, fn)`
   with a resumable start key, for paged reads.

**Tests:** the existing `test/unit/index/` suites must pass unchanged. New
`lsm_store_test.cpp`: two stores open on one shard; WAL-size flush under an
overwrite-only workload keeps WAL bytes bounded; concurrent `syncDurable`
callers share one fsync; crash-replay of the extracted state machine (reuse the
`index_fault_injection_test.cpp` seams).

**Exit:** `NativeIndex` runs entirely on `LsmStore`; all C++ suites pass.

## Phase 1 — the store core

New directory `lib/docstore/`, one `seastar::sharded<DocStore>` started beside
`g_engine` in `bin/timestar_http_server.cpp`.

1. **Keys and routing** (`docstore_keys.{hpp,cpp}`): encode/decode, validation,
   `ownerShard`. The hash and layout are on-disk format; pin them with fixed
   test vectors.
2. **Primitives** (`doc_store.{hpp,cpp}`), all executed on the owner:
   - `get(addr)` → value, rev
   - `put(addr, value, condition)` → rev; `condition` is none, `ifAbsent` or
     `ifRev(n)`
   - `remove(addr, condition)`
   - `range(ns, partition, table, startAfter, prefix, limitBytes)` → page + next
   - `removeRange(ns, partition, table)`
   - `applyBatch(ops)` — several ops in one partition, one WAL record, atomic
   A failed condition is a distinct result, not an exception.
3. **Partition locks** (`partition_locks.hpp`): refcounted map, entries erased
   when idle.
4. **Cross-shard calls:** the connection shard forwards request bytes to the
   owner, which copies what it keeps into its own memory (the shard-local rule
   in CLAUDE.md, `timestar::isShardLocalMemory`). Response bytes return as a
   `foreign_ptr`.
5. **Config** (`[docstore]` in `timestar_config.hpp`): `enabled` (default
   false; removed in 1.6.4, the store always runs), `write_buffer_size`,
   `max_wal_bytes` (64 MB), `block_cache_bytes`, `max_item_bytes` (1 MB, then
   4 MB from 1.6.4; largest document observed is 357 KB),
   `wal_sync_mode`, `page_bytes`. Budgets are added to the startup arena check
   in `NativeIndex::open`'s style.
6. **Isolation:** own scheduling groups (foreground, background) with
   configurable shares; own block cache and read semaphore.
7. **Shard-count changes.** `ShardRebalancer` drops the index and lets it
   rebuild from TSM (`shard_rebalancer.cpp:418`); documents have no other
   source. Add a re-route step between its phases D and E: stream every old
   shard's `docstore/` through a merge iterator and write each entry to the new
   owner's staging directory by vshard. Covered by the existing state file and
   cutover.
8. **Metrics** and **backup** (`docs/backup-restore.md`: add `docstore/`).

**Tests** (`test/unit/docstore/`): key round-trip and ordering; put/get/remove
with every condition outcome; `rev` monotonic across flush and compaction;
concurrent conditional puts on one item admit exactly one winner; batch
atomicity across a crash; range paging returns each item once under concurrent
writes to other items; re-route 2→3→2 shards preserves every item and `rev`;
restart after an overwrite-only run replays a bounded WAL.

**Exit:** primitives correct on `-c 1` and `-c 2`; store disabled by default
leaves no directory and no memory footprint.

## Phase 2 — keyed HTTP API

`lib/http/http_kv_handler.{hpp,cpp}`, registered in `set_routes`. Routes use
one remainder match and split the path themselves (segments percent-decoded).

| Request | Meaning |
|---|---|
| `GET /kv/{ns}/{table}/{partition}/items/{sortKey}` | Read one item. `ETag` carries `rev`; 404 when absent. |
| `PUT` same path | Write. `If-None-Match: *` = must not exist; `If-Match: "<rev>"` = must be at that revision. Returns the new `rev`. |
| `DELETE` same path | Delete, optionally with `If-Match`. |
| `GET /kv/{ns}/{table}/{partition}/items?prefix=&after=&limit=` | Items of the partition in sort-key order, paged. |
| `DELETE /kv/{ns}/{table}/{partition}/items` | Delete every item of the partition in that table. |

`Content-Type: application/json` stores canonical JSON; anything else stores
the bytes as sent. A failed condition is HTTP 412 with the canonical
`jsonError` body and `error_code: "CONDITION_FAILED"`. Bodies go through
`readRequestBody` with `max_item_bytes`.

**Tests:** handler unit tests with `injectedBody`; a Jest suite
(`test_api/http_api_tests/kv_api.test.js`) covering each row above, 412 paths,
binary round-trip, and oversize rejection.

**Exit:** `ShadowSyncState` (`load`, `store` with both conditions, delete) is
fully expressible; `DeviceShadow` is expressible except `ifVersion`, which
needs the field condition from phase 3.

## Phase 3 — JSON documents and the DocumentDb API

1. **Canonical JSON** (`doc_json.{hpp,cpp}`): parse into `glz::generic` and
   re-serialise compactly. The pinned Glaze (v9.1.0) keeps object keys in
   insertion order, so no custom DOM is needed. The server's serialiser is the
   single definition of the stored form; "an update that changes nothing writes
   nothing" compares canonical bytes.
2. **Matcher** (`doc_matcher.{hpp,cpp}`): `$eq $ne $gt $gte $lt $lte $all`,
   top-level AND, dotted paths, bare-value and array equality, and the
   byte-needle prefilter over stored JSON.
3. **Updater** (`doc_updater.{hpp,cpp}`): the 13 operators of
   `document_updater.js`, bare-key replacement, immutable `id`.
4. **Differential tests.** A generator script runs iot-core's
   `query_matcher.js` and `document_updater.js` over its spec fixtures plus
   randomised inputs and writes golden vectors to `test/fixtures/docdb/`. The
   C++ tests must reproduce every vector except an explicit, documented list of
   agreed divergences (see "Decisions").
5. **Field condition on keyed puts:** `If-Doc-Match: <query>` evaluates the
   matcher against the stored JSON under the partition lock. This completes
   `DeviceShadow.ifVersion`.
6. **Document endpoints** (`lib/http/http_docdb_handler.{hpp,cpp}`):

   | Request | Body | Behaviour |
   |---|---|---|
   | `POST /docdb/{ns}/{collection}/insert` | `{"document":{…}}` or `{"documents":[…]}` | Upsert; mints a UUID when `id` is missing or not a string; a repeated id keeps the last copy; one atomic batch. |
   | `POST …/query` | `{"query":{…}, "limit"?, "after"?}` | `{id}` or `{id:{$eq}}` is a point read plus residual filter; otherwise a scan. Results in id byte order, with `next` when paged. |
   | `POST …/update` | `{"query":{…}, "update":{…}}` | Atomic per collection; writes only changed documents; returns all matched. |
   | `POST …/delete` | `{"query":{…}}` | Returns the removed documents; `{}` removes all. |

   Large results stream with chunked encoding, pulled from the owner one page
   at a time.
7. **Partition meta** (kind `0x02`): document count, raw bytes and a change
   sequence, updated in the same batch as each write.

**Tests:** the differential suites; handler tests for each endpoint; a property
test that concurrent `$inc` updates never lose an increment; Jest suite
`docdb_api.test.js` ported from iot-core's `test/documentdb/*.spec.js` and
`test/api/core/v1/*/documentdb_*.spec.js`.

**Exit:** every `DocumentDb.*` call and every `DeviceShadow` call has an exact
equivalent.

## Phase 4 — change feed

1. **Registry on the owner shard:** subscribers per `(ns, collection)`, created
   and removed with the connection. No state for collections nobody watches.
2. **Events:** every committed write emits `{seq, operation, id, document,
   previous}` after its fsync. Bodies over 64 KB are omitted and flagged
   `truncated`, as today.
3. **Transport:** `GET /docdb/{ns}/{collection}/subscribe` as SSE on the
   connection shard, with a bounded queue per subscriber. The first event is
   `RESYNC`; overflow replaces the queue with one `RESYNC`; heartbeats use
   `streaming.heartbeat_interval_seconds`.

**Tests:** ordering by `seq` per collection; INSERT/UPDATE/DELETE carry the
right bodies; a slow reader gets `RESYNC`, never an unbounded queue; a
subscriber on a different shard from the owner; shutdown drains through the
handler's gate.

**Exit:** `change_subscriptions.js` can consume the stream with its RESYNC
handling unchanged.

## Phase 5 — adaptive indexes

An index is only ever a faster route to the same answer.

1. **Size gate.** A collection is eligible once its meta shows more than
   `index_min_collection_bytes` (default 64 KB). Below it, no statistics are
   kept. In production today that excludes all but 24 collections.
2. **Usage statistics** (in memory, owner shard, eligible collections only):
   per `(path, operator class)`, decayed counts of documents examined and
   returned. Only the scan path updates them; point reads, keyed operations and
   conditional puts never do.
3. **Creation rule:** examined-minus-returned above a threshold over the
   window, and returned/examined below a selectivity bound, and fewer than
   `index_max_per_collection` (4) indexes. Equality on scalar values first;
   ranges only if mixed-type comparison is defined as no match.
4. **Index entries:** kind `0x03`, value in a type-tagged, byte-comparable
   encoding (null, bool, number, string with a length cap), then the id.
5. **Lifecycle** (state in the partition meta, plus a shard-local catalogue of
   collections with an index in flight so startup does not scan every meta):
   - `building`: every write maintains the index from that moment; a
     background task backfills in id order, one chunk per lock acquisition.
   - `ready`: usable by queries. Writes diff previous and new values at indexed
     paths only, in the same batch as the document.
   - `dropping`: unused for `index_idle_days` (30). The definition is removed
     first, then entries are deleted in the background.
   A crash in `building` restarts the backfill; in `dropping` it resumes.
6. **Query route:** pick one indexed condition, collect candidate ids, sort
   them, fetch, and run the full matcher on each. Abandon the index for a scan
   when candidates exceed a fraction of the collection.
7. **Modes and visibility:** `index_mode = "off" | "advise" | "auto"`.
   `"explain": true` on a query returns the route and the examined/returned
   counts; `GET /docdb/{ns}/{collection}/indexes` lists indexes, state and the
   statistics behind them.

**Tests:** `adaptive_index_test.cpp` replays the same randomised workload with
indexes off, forced on, and created mid-run, and requires identical documents
in identical order; lifecycle transitions across injected crashes; a write
racing a backfill chunk; re-route (phase 1 step 7) carries indexes and their
state.

**Exit:** `advise` mode shipped and compared against production traffic before
`auto` is enabled anywhere.

## Decisions built into this plan

These are the defaults the phases above assume. The first two are departures
from iot-core's JavaScript behaviour and belong in the differential tests'
exclusion list.

| Decision | Default here | Affects |
|---|---|---|
| Unknown query operator, or an object value that is not a set of operators | HTTP 400 instead of matching nothing | Phase 3 |
| `$gt`/`$lt` across types (string vs number, null vs number) | No match instead of JS coercion | Phase 3; range indexes in phase 5 |
| Change feed granularity | One stream per collection; filtering stays in iot-core | Phase 4 |
| `insertMany` | All-or-nothing instead of partial failure | Phase 3 |

## Not in this plan

- **Size-capped compaction output.** Done since (13 December 2026): the last
  level is a run of files that do not overlap, and a job rewrites only the part
  beneath the files it takes.
- **Spreading one collection across shards**, and multi-server placement. The
  vshard prefix keeps both possible.
- **Server-side shadow merge**, and removing iot-core's Redis cache in front of
  `DeviceShadow`.
- **The iot-core adapters and data copy.** For reference, the mapping they need:

  | iot-core call | Request |
  |---|---|
  | `ShadowSyncState.load` | `GET /kv/…/ShadowSyncState/{deviceId}/item` |
  | `ShadowSyncState.store(seq = null)` | `PUT` with `If-None-Match: *` |
  | `ShadowSyncState.store(seq = n)` | `PUT` with `If-Match` |
  | `DeviceShadow.findOneForDevice` | `GET /kv/…/DeviceShadow/{deviceId}/items/{displayName}` |
  | `DeviceShadow.findAllForDevice` | `GET /kv/…/DeviceShadow/{deviceId}/items` |
  | `DeviceShadow` save | `PUT`, with `If-Doc-Match: {"version": n}` for `ifVersion` |
  | `DocumentDb.insert / insertMany / query / update / delete` | the four `/docdb` endpoints |
  | `subscribeDocumentChanges` | `GET /docdb/…/subscribe` |

## Documentation to update as phases land

`CLAUDE.md` (architecture, data storage, expected test counts), `docs/architecture.md`,
`docs/backup-restore.md`, and new `docs/api-kv.md` and `docs/api-docdb.md`.

## As built

### Departures from the plan

| Plan | As built | Why |
|---|---|---|
| Routing hash `XXH3_64(ns \0 partition)` | `XXH3_64(partition, seed = XXH3_64(ns))` | Hashes the pair without building the concatenation; pinned by `docstore_keys_test.cpp`. |
| Partition meta key (kind `0x02`) holding count, bytes, change sequence and index definitions, rewritten on every write | No meta key. Index definitions live in a shard-level catalogue (`0xFF 0xFF \| vshard \| ns \| partition`); sizes are learned from scans; the change sequence is in memory | A second key written on every document write, for 10,000 collections of which a couple of dozen can ever use an index, was the wrong trade. The catalogue is loaded with one short scan at startup and carries its vshard so a re-route can place it. |
| New `LsmStore::syncDurable()` group commit | `syncDurable()` forwards to `IndexWAL::sync()` | That function already is a group commit: callers queue, the first fsyncs everything buffered, later ones find nothing left to do. |
| Cross-shard responses as `foreign_ptr` | Returned by value | Seastar frees cross-shard memory correctly; what matters is that nothing long-lived holds foreign memory, and the store copies what it retains (memtable, change-feed inboxes). |
| Empty sort key addressed as `…/items/` | `…/item` | Seastar's router drops a trailing slash. |
| Change events emitted after the fsync | Emitted when the write is applied, under the partition lock | Keeps events in sequence order without re-ordering after the fsync. A crash in the window loses the write and drops every stream; the reconnect starts with `resync`. |
| Statistics per (path, operator class) | Per path, sampled one document in eight | One index serves equality and ranges on its path, so the class adds nothing. Sampling bounds the cost of evaluating every condition on documents the prefilter had ruled out. |
| Own foreground and background scheduling groups | One background group (index builds and drops) | Request handling runs in the HTTP server's group like every other handler. |
| `insert` returns `document` or `documents` | Always `documents` | One response shape for both request shapes. |

Additions the plan did not have:

- **Raw matching route** (`Matcher::matchesRaw`): scalar conditions are decided
  from canonical JSON text without building a DOM, held to the DOM matcher by
  `MatchesRawAgreesWithTheDomMatcher`.
- **Vectorised string escaping** (`doc_json_simd.cpp`, Highway) in the canonical writer.
- **Already-canonical writes are stored as sent** (`doc_canonical.cpp`): one
  pass verifies that the client's text is byte-for-byte what parse-and-rewrite
  would produce, and if so nothing is parsed. See "Codec pass" below.
- **Index entry values are read from document text** (`encodeIndexValueAt`), so
  index maintenance and backfill no longer parse a DOM per document.
- **A shared DOM-free text walker** (`doc_raw.cpp`) used by the matcher, the
  index and the insert route, with a vectorised container skip
  (`doc_scan_simd.cpp`).
- **Bodies are read before validation** in both handlers, after an API test
  showed an early `400` closing a keep-alive connection under the next request.
- **`timestar_docstore_test`**, a small test binary with only these suites.

Found in iot-core while generating the golden vectors, and not reproduced:
`DocumentUpdater` stores a `$set` value in the document by reference, so
`{"$set": {"a": {"n": 1}}, "$inc": {"a.n": 1}}` rewrites the update document
itself and the second matched document gets `n: 3` where the first got `2`.

### Known limits

- An item deleted and re-created restarts at `rev` 1, so a writer holding a
  revision from before the delete can pass `If-Match` by coincidence. iot-core's
  `seq` has the same property today.
- The change sequence resets when the server restarts (every stream reconnects
  and starts with `resync`, so nothing depends on it surviving).
- There is no API to pin an index or forbid one; `DocStore::createIndex` /
  `dropIndex` exist for operators and tests but are not exposed over HTTP.
- Compaction output was not size-capped in this plan; it is now (64 MB files,
  256 MB jobs, see `docs/table-api-plan.md`).

### Benchmark

`./test/benchmark/docstore_benchmark -c 1`: one shard, a dataset shaped like
production (2,000 collections of 17 documents, one collection of 50,000, 1,600
device shadows), `wal_sync_mode = "interval"`. Measured on a developer machine
that was under memory pressure from other work, so treat these as relative.

| Operation | First working version | After optimisation |
|---|---|---|
| `query {}` on a 17-document collection | 35.8 µs | 9.2 µs |
| `query {field: x}` on a 17-document collection | 12.9 µs | 7.3 µs |
| `query {id: x}` | 3.9 µs | 2.1 µs |
| Scan 50,000 documents, return all | 203 MB/s | 438 MB/s |
| Scan, equality on one field (88 match) | 1,239 MB/s | 2,715 MB/s |
| Scan, equality matching 1 in 7 | 799 MB/s | 2,387 MB/s |
| Scan, numeric range | 311 MB/s | 1,829 MB/s |
| Same equality through an index (88 candidates) | 317 µs | 89 µs |
| Same range through an index (1,458 candidates) | 5.16 ms | 1.86 ms |
| Insert one 650-byte document | 17.8 µs | 16.6 µs |
| Update one document by id | 15.1 µs | 13.7 µs |
| Overwrite a 2–7 KB shadow | 46.0 µs | 43.1 µs |
| Read a shadow | 3.0 µs | 2.5 µs |

The equality scan against its index is the adaptive-index case in miniature:
14.5 ms to scan the collection, 0.089 ms through the index.

The read-side gains came from three changes: not parsing a document at all for
an empty query, deciding scalar conditions from the stored text, and appending
matched bytes straight to the response.

### Codec pass (SIMD review)

A later review of where the JSON work itself goes. Before it, SIMD reached the
document codec in one place (the writer's escape scan) plus glibc's `memmem` /
`memchr` in the matcher; every write parsed its document into a DOM and wrote
it back out, and index maintenance parsed a DOM to read one field.

What changed:

1. **Verify instead of re-encode.** `isCanonicalJson()` decides in one pass
   whether text is already canonical — which is what `JSON.stringify` sends —
   and the insert and put paths then store the client's bytes untouched. A
   Highway kernel first marks every byte a string scanner must look at (quote,
   backslash, control, non-ASCII) in a bitmap, so scanning a string is a bit
   search however short it is. Numbers of the two everyday shapes (integers and
   plain decimals of at most 15 significant digits) are judged from their
   digits; the rest are converted and compared. Anything the verifier is not
   sure of takes the parse-and-rewrite route, which remains the definition.
2. **Index values from text.** `encodeIndexValueAt()` reads the indexed field
   with the text walker; only a path through an array parses the document.
3. **Block-mask container skip.** `skipJsonContainer()` classifies 64 bytes at a
   time into quote / backslash / open / close bitmasks, derives the in-string
   mask, and walks the depth over the bracket bits.

One design was measured and thrown away: a "find the next quote or bracket"
kernel, restarted at each one. On an array of small objects it ran at **0.5x**
the scalar loop (a vector load per eight bytes of text). The block-mask kernel
that replaced it is 6.8x the scalar loop on the same input, and its cost does
not depend on how dense the structure is.

`./test/benchmark/docstore_codec_benchmark` (no reactor, no storage; same
machine and the same caveat as above):

| Stage | General route | Fast route | |
|---|---|---|---|
| Encode a 617-byte notification | 1.90 µs (parse 1.40 + write 0.50) | 0.41 µs (verify) | 4.6x |
| Encode a 789-byte audit event, 21 fields | 2.99 µs | 0.56 µs | 5.4x |
| Encode a 3.5 KB shadow, 40 sensors | 30.6 µs | 3.5 µs | 8.7x |
| Encode an 8.6 KB shadow, 100 sensors | 74.4 µs | 9.4 µs | 7.9x |
| Split a 312 KB `insertMany` body into 500 documents | 1,069 µs | 156 µs | 6.9x |
| Range condition on the last field of the 3.5 KB shadow | 21.6 µs (DOM) | 1.03 µs (text) | 21x |
| Skip a 104 KB array of 4,000 small objects | 95.9 µs (scalar) | 14.1 µs (Highway) | 6.8x |

End to end (`docstore_benchmark`, "Write encoding"), the same writes sent in
canonical form and with one space added so that they take the general route.
These are **median** call times: a memtable flush runs inside whichever write
crosses the threshold, so with the two variants alternating, totals charged
every flush to the same side.

| Write | Parsed and rewritten | Already canonical | |
|---|---|---|---|
| Put a 5.2 KB shadow of 60 sensors | 37.9 µs | 7.8 µs | 4.9x |
| `insertMany`, 500 audit events per request, per document | 4.7 µs | 1.8 µs | 2.6x |
| Insert one 650-byte document | 4.2 µs | 2.5 µs | 1.7x |

What this does **not** change is sustained write throughput, which is set by
the LSM: the same benchmark's mean for inserting one document is about 15 µs
against a median of 2.5 µs, and the difference is memtable flushes (SSTable
build and compression) run on the write path. That, not the codec, is now the
cost of a write.

Left alone, with reasons: the canonical writer's number formatting (it runs only
on the general route and after `update`); the parser (Glaze — the point of the
pass is to not call it); and `update`, which has to build a DOM to apply
operators to.

