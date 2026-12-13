# Table API: plan

Status: **IN PROGRESS.** The table layer and the DynamoDB protocol endpoint are
implemented and tested (December 2026) — see "As built" directly below. The
native JSON API, the re-basing of `/docdb`, adaptive table-wide indexes and the
migration tooling are not started.

Written December 2026 from a survey of iot-core at `204df59dd` and of the
production DynamoDB account (table metadata and seven days of request counts;
no item data was read).

The aim is a DynamoDB-style table store inside TimeStar that iot-core's
existing DynamoDB models can move to, with automatic indexes. It is to replace
`/kv`, sit beside `/docdb`, and share one engine with it.

## Decisions (taken 11 December 2026)

1. **Wire-compatible first.** The DynamoDB protocol endpoint is built before
   the native JSON API.
2. **Migration is not planned yet** ("just get the API working"). Which tables
   may live on a single node stays open; phase 7 is untouched.
3. **Binary: the simple form first, then measure.** Binaries are stored as
   base64 inside the JSON item. Measured (`table_benchmark`): on disk a 256 KB
   attribute costs what its raw bytes would (block compression undoes the
   expansion — 51% of raw for half-random data, against 133% for the text);
   checking the base64 on a write runs at 1.5 GB/s, where a raw binary section
   would instead have to decode on every write (0.5 GB/s) and encode on every
   read (0.6 GB/s), because the wire format is base64 either way. The remaining
   cost is a third more memory in the memtable, WAL and block cache. **Base64
   stays.** What large values do need is below ("Still to do", flush stalls).

## As built

API reference: `docs/api-dynamodb.md`. Code: `lib/docstore/table_*.{hpp,cpp}`,
`lib/http/http_dynamodb_handler.*`.

**What exists**

- Declared tables (string, number or binary partition key, optional range key),
  per-namespace, identical on every shard; global secondary indexes declared at
  creation or added and removed later (existing items are indexed before the
  index becomes readable); TTL.
- `GetItem` `PutItem` `UpdateItem` `DeleteItem` `Query` `Scan` `BatchGetItem`
  `BatchWriteItem` `TransactWriteItems` `CreateTable` `DescribeTable`
  `UpdateTable` `DeleteTable` `ListTables` `UpdateTimeToLive`
  `DescribeTimeToLive`, with all five expression kinds.
- Reverse range iteration in `LsmStore` (engine prerequisite 1).
- Fan-out reads merged in key order with a cursor that survives a re-shard;
  cross-shard transactions with a replayed intent; start-up reconciliation of
  the table catalogue against shard 0; shard-count re-routing of table data.

**Where it departs from the plan below**

| Plan | Built | Why |
|---|---|---|
| Phase order 0–6, native API included | Protocol endpoint end to end; `/docdb` and `/kv` untouched, no `/tables` routes | Decision 1. The table layer sits beside the existing document store in the same LSM instead of replacing its key layout, so nothing existing moved. |
| Key tags `0x01`–`0x03`, table **name** in the key | Tags `0x20` (item) and `0x21` (index entry), a numeric table **id** in the key; `0xF0`–`0xF3` for declarations, metadata, intents, pending drops | The document store's keys already start with a virtual shard (`0x00`–`0x0F`). An id makes keys shorter and lets a dropped table be purged in the background while its name is reused. |
| Conditions and updates by extending the document matcher and updater | A separate expression engine (`table_expr.cpp`) over typed attribute values | DynamoDB's semantics differ from the document dialect's in too many small ways (type strictness, `<>` on a missing attribute, list indexes, static checks) to share an evaluator honestly. The native API can compile its filters to the same engine. |
| Numbers "rejected when not exactly a double" | As planned; arithmetic is done in decimal so `0.1 + 0.2` is `0.3` | A counter must not drift. |
| Table-wide indexes declared **or adaptive** | Declared only | Adaptive creation from observed scans belongs with the native API, where there are no index names. |
| Verified-unused features refused | As planned, except `contains`, `IN`, `list_append`, `size`, `attribute_type`, which cost nothing and are implemented | |
| Size-capped compaction output (prerequisite 2) | Done 13 December 2026, and compactions now run beside the flushes | A 7 GB fill: largest job 504 MB (8% of the store; it was all of it), worst write stall 7.5 s flat out (41 s with bounded jobs but flushes waiting for them). |
| Sets and binary keys "verified unused" | Implemented | **The survey was wrong.** It read the models; the timeseries series catalogue (`src/timeseries`: `SeriesInfo`, the measurement, field and tag indexes) uses the raw SDK, with a binary partition key and `ADD` to binary sets. Found by running iot-core's own suite. |

**How it is held to DynamoDB**

- `test_api/http_api_tests/dynamodb_api.test.js` sends every request to this
  server and to DynamoDB Local and compares the answers: scripted scenarios for
  each feature, an edge sweep (number spellings, odd names, nesting, key
  limits, start keys, an index added to live data), and a seeded random
  workload (2,500 operations on each of six seeds, plus the default 600, all
  equal).
- dynamoose 4.1.5 and `@aws-sdk/client-dynamodb` 3.x pass the same end-to-end
  script against both servers (`test_api/dynamodb/dynamoose_smoke.js`).
- Unit and protocol tests (`test/unit/docstore/table_*`): values and their
  three spellings, key layout (pinned bytes), expressions, and the protocol on
  a sharded store — restarts, fan-out paging, transaction recovery, TTL with a
  controlled clock, an index added to a table with data, and a model test whose
  indexes must hold exactly one entry per item.
- Crash tests (`table_crash_test.cpp`): a separate process is killed at every
  step of a transaction, at random moments, during recovery, during an index
  build and while data moves to another shard count, in both `always` and
  `interval` mode; afterwards a ledger must balance. They found one bug: in
  `interval` mode a cross-shard transaction could survive a crash that lost the
  earlier single-shard one it had read, leaving half of that one applied.
- **iot-core's own test suite** (13 December 2026), one worker, a sealed-off
  container with no network and a read-only checkout, TimeStar serving every
  table: of 14,697 tests 14,633 passed, 29 failed and 35 were skipped. 23 of
  the failures were gaps here, since fixed (booleans sent as strings,
  `AttributesToGet`) and rerun with their files: they pass. The other six:
  four write into the checkout and fail against DynamoDB Local too; two
  (`query/organisation.spec.js` and `ai/query_budget.spec.js`) depend on the
  order in which a `Scan` returns different partitions, which DynamoDB does
  not define and DynamoDB Local happens to answer the other way round. The
  whole suite has not been run again since those fixes.
- Every fast route against the route it shortcuts (`table_direct_test.cpp`,
  `table_expr_text_test.cpp`, and two protocol tests that run the same requests
  with the routes on and off).

**Measured** (`table_benchmark -c 1`, one shard, `wal_sync_mode = interval`,
including request parsing and response writing; 5 KB device shadow with one
index). "First build" is the endpoint as it first passed its tests; "now" is
after the optimisation round of 12 December 2026 described below. CPU is the
reactor thread's time per request, one request at a time; requests per second
is with 64 requests in flight and includes the WAL, flush and compaction work
the requests cause.

| Operation | CPU, first build | CPU, now | Allocations | Requests/s, first build | Requests/s, now |
|---|---|---|---|---|---|
| GetItem | 8.2 µs | 6.3 µs | 17 → 16 | 120,000 | 158,000 |
| GetItem, two attributes projected | 12.5 µs | 3.0 µs | 106 → 23 | 74,000 | 327,000 |
| PutItem, overwrite | 54.6 µs | 15.2 µs | 425 → 46 | 10,400 | 53,900 |
| PutItem, conditional | 71.6 µs | 15.4 µs | 519 → 64 | 9,400 | 41,300 |
| UpdateItem (one nested attribute and a counter) | 35.1 µs | 9.3 µs | 198 → 57 | 14,400 | 63,300 |
| TransactWriteItems, two items, one shard | 69.6 µs | 16.9 µs | 438 → 157 | 6,800 | 37,100 |
| Mixed: 70% GetItem, 20% UpdateItem, 10% PutItem | 20.0 µs | 9.5 µs | 96 → 33 | 33,500 | 83,100 |
| Query an index, 40 items (186 KB) | 369 µs | 221 µs | 582 → 548 | 2,980 | 4,560 |
| Scan, 100 items, two attributes projected | 1,151 µs | 146 µs | 9,687 → 1,490 | 870 | 5,980 |
| Query a whole 2,000-row partition (600 KB) | 1,029 µs | 787 µs | unchanged | 870 | 990 |
| The same, filtered to a third | 1,711 µs | 850 µs | 22,994 → 14,997 | 620 | 1,110 |
| Query the latest row of that partition | 8.3 µs | 7.7 µs | 178 → 152 | 131,000 | 143,000 |
| GetItem, 256 KB binary | 226 µs | 88 µs | unchanged | 4,560 | 15,600 |

Run to run these move by about a tenth. With `wal_sync_mode = always` a put
alone takes one `fdatasync` round, 3.1 ms on this disk (9 ms before the log
stopped growing on every round), and 64 writers in flight get 12,300 puts a
second from one shard.

Through real sockets (`dynamodb_http_load`, 32 keep-alive connections, a server
on two shards, same machine):

| Requests/s | `always`, first build | `always`, now | `interval`, first build | `interval`, now |
|---|---|---|---|---|
| GetItem | 88,500 | 106,500 | 90,000 | 107,600 |
| PutItem | 212 | 2,650 | 14,200 | 52,200 |
| UpdateItem | 234 | 2,650 | 16,900 | 64,900 |
| Mixed (70 / 20 / 10) | 814 | 8,600 | 40,100 | 79,400 |

In `always` mode a write waits for the disk, so throughput follows the number
of connections writing: with 128 connections the same server does 10,500 puts
a second (650 in the first build) and 31,200 of the mix (2,330). The server's
CPU time per request in `interval` mode, measured from its cgroup: GetItem
22 → 19 µs, PutItem 82 → 32 µs, UpdateItem 49 → 24 µs, the mix 36 → 24 µs.
Memory: the per-request figure that changed is allocations (above); the
server's peak resident memory under these loads did not go down (113 → 119 MB
in `interval` mode, where it now writes four times as much in the same time).

**The optimisation round** (12 December 2026). The profile said where the time
was, and it was not in the store:

- *Building items.* Three quarters of a put was parsing the request into a
  DOM, turning that into attribute values and writing those out again; an
  update or a conditional write did the same to the stored item. The hot
  operations now work on text and build nothing: `PutItem` rewrites the item's
  request text into stored text in one pass (`table_direct.cpp`), and
  `UpdateItem`, conditions, filters and projections of the common shapes edit
  or read the stored text (`table_expr_text.cpp`). Each answers "not sure"
  outside its shape and the value route, which remains the definition, runs
  instead; differential tests hold each to it, and
  `EveryRequestAnswersTheSameOnTheTextAndValueRoutes` runs one workload both
  ways through the protocol.
- *Waiting, not working.* With 64 writers in flight the first build's CPU cost
  allowed 17,000 puts a second and it managed 10,400; in the default
  `wal_sync_mode = always` it managed 212 with 32 connections. The WAL's
  "group commit" ran one fsync round per waiting writer; a full WAL buffer was
  written, with an fsync, while every writer queued behind it; a rotation
  fsynced megabytes under the store's write mutex; and each round changed the
  file's size, which on ext4 turns an `fdatasync` into a journal commit. All
  four are fixed in `index_wal.cpp` / `lsm_store.cpp` (and so for the
  time-series index, which shares them); the rules are in `CLAUDE.md`.
- *Smaller things.* Numbers are written and read through integer shortcuts
  (`appendJsNumber`, the stored reader); the read transcoder writes through a
  raw cursor (`TextOut`) and recognises plain numbers without parsing them; a
  write batch is moved, not copied, into the store.
- *A bug found on the way.* A merged scan could hand its caller a view of a
  memtable value that a concurrent write had since replaced; the merge
  iterator now owns such a value (`AMemtableValueSurvivesAConcurrentOverwrite`).

What a request costs now, end to end over a socket, is mostly not this code.
Profiled on one shard under socket load, a `GetItem` of a 5 KB item spends
about 30% of the server's CPU time in the kernel's send and about 35% in this
handler (two thirds of that writing the 4.6 KB reply); the rest is the HTTP
server, the reactor and the receive.

**The second round** (same day). Medians of three alternating runs of the
binary before it and the one after, `table_benchmark -c 1`, `interval` mode;
the machine was about a tenth slower than for the table above, so compare the
columns with each other and not with that table.

| Operation | CPU, before | CPU, after | Allocations | Requests/s, before | Requests/s, after |
|---|---|---|---|---|---|
| BatchWriteItem, 25 shadows | 1,736 µs | 328 µs | 16,970 → 1,113 | 390 | 2,430 |
| TransactWriteItems, two puts | 140 µs | 30 µs | 958 → 134 | 6,500 | 28,900 |
| UpdateItem, `SET n = if_not_exists(n, :0) + :1` | 27 µs | 12 µs | 139 → 60 | 32,800 | 69,100 |
| UpdateItem, constants and `ADD` | 10.5 µs | 11.3 µs | unchanged | 53,200 | 76,500 |
| PutItem, overwrite | 16.9 µs | 12.6 µs | 46 → 43 | 44,500 | 54,600 |
| PutItem, conditional | 18.6 µs | 15.6 µs | 63 → 60 | 36,400 | 49,100 |
| GetItem | 6.4 µs | 4.9 µs | unchanged | 156,000 | 198,000 |
| Query a whole 2,000-row partition | 882 µs | 574 µs | 16,323 → 4,422 | 920 | 1,500 |
| Query an index, 40 items | 207 µs | 184 µs | 468 → 221 | 4,440 | 5,520 |
| Query the latest row of a partition | 7.2 µs | 5.9 µs | 165 → 109 | 135,000 | 170,000 |
| PutItem, 256 KB binary | 1,434 µs | 669 µs | 461 → 62 | | |
| Mixed 70 / 20 / 10 | | | unchanged | 111,000 | 111,000 |

Through real sockets (two shards, before and after back to back):

| | Before | After |
|---|---|---|
| `always`, 32 connections: PutItem | 2,730/s, p50 11.5 ms | 4,760/s, p50 5.7 ms |
| `always`, 32 connections: UpdateItem | 2,650/s | 5,000/s |
| `always`, 32 connections: mixed | 7,990/s | 15,100/s |
| `always`, 128 connections: PutItem | 10,400/s | 14,700/s |
| `always`, 128 connections: UpdateItem | 11,100/s | 15,700/s |
| `always`, 128 connections: mixed | 31,900/s | 35,700/s |
| `interval`, 32 connections: PutItem | 47,100/s, p99.9 34 ms | 56,500/s, p99.9 20 ms |
| `interval`, 32 connections: mixed | 72,700/s, p99.9 10.2 ms | 77,900/s, p99.9 3.2 ms |

One connection on its own is unchanged (about 290 puts a second in `always`
mode: one disk sync each). What changed:

- *A log round waits for the writers the last one released.* Clients that wait
  for one write before sending the next had settled into two groups taking
  turns, so each write took two rounds.
- *Puts in batches and transactions take the direct route*, which only
  `PutItem` had: a batched put used to cost four times a single one.
- *More updates and conditions are answered from text*: `a + :v`,
  `if_not_exists`, copies of attributes; `BETWEEN`, `IN`, `begins_with`,
  `contains`.
- *Writers no longer wait for compactions* (a tenth of a second at every fourth
  flush), and a WAL rotation costs them one disk sync instead of two with two
  truncates. Flushes yield by bytes, not entries.
- *Scans step through a block without coroutines* and hand their rows on
  instead of copying them; descending scans decode sixteen entries, not a block.
- Names, numbers and short strings are read sixteen bytes at a time.

**Still to do**

- `wal_sync_mode = always` is bounded by the disk's `fdatasync` (3 ms on the
  development machine, and the disk serialises them: two shards syncing at once
  take 6 ms each). Recycling retired WAL files instead of deleting them would
  remove the occasional round that grows the file, at the price of replay
  having to tell a recycled file's old records from its new ones.
- Updates through a list index, `list_append`, and conditions with `size()`
  or `attribute_type` are left to the value route.
- Reads over a socket are now mostly the kernel's: 40% of the server's CPU
  time for a 5 KB `GetItem` is the send, 20% is writing the reply.
- A single writer fiber flat out can still wait seconds for the compactor
  (24 L0 files); smaller jobs lower down would shorten that.
- Flushes no longer wait for compactions, so right after a burst of overwrites
  a read can meet a few more files than before (a `Scan` in `table_benchmark`:
  7 instead of 5, 966 allocations instead of 773) until the compactor catches up.
- `BatchGetItem` always answers in full (no 16 MB `UnprocessedKeys` cut).
- `ItemCount` / `TableSizeBytes` are reported as 0. The metrics exported
  (`timestar_tables_*`, `timestar_docstore_compaction_*`) are per shard, not per
  table.
- The native `/tables` API, `/docdb` re-based on the table layer, `/kv`
  removed, adaptive table-wide indexes (phases 1, 4 and 6 in part).
- Migration tooling (phase 7).

## What iot-core uses

### Scale

| | |
|---|---|
| Tables (excluding the eight `Timeseries*` tables TimeStar already replaces) | 80 |
| Items | 709,075 |
| Size | 1,188 MB, of which 820 MB is seven tables of compressed file contents and crash dumps |
| Requests, last 7 days | 48.8 million, 81 per second on average |
| Largest item (average) | `CrashReport`, 66 KB; DynamoDB's limit is 400 KB |

Four tables are 95% of the traffic: `DocumentDbDocuments` 53%, `DeviceShadow`
17%, `Device` 13%, `ShadowSyncState` 12%. Six tables had no requests at all.

| Operation | 7-day count | Share |
|---|---|---|
| GetItem | 21,214,618 | 43% |
| Query | 21,096,087 | 43% |
| PutItem | 5,180,227 | 11% |
| BatchWriteItem | 1,105,144 | 2% (all but 20 from `DocumentDbDocuments`) |
| UpdateItem | 126,475 | |
| Scan | 77,638 | across 20 tables |
| TransactWriteItems | 5,867 | across 10 tables |
| BatchGetItem | 4,941 | |
| DeleteItem | 77 | |
| TransactGetItems | 0 | |

Nothing here is sized for throughput. The work is semantics, atomicity and
operations.

### Shape

- **81 dynamoose models**, plus raw AWS SDK calls in `src/documentdb/`,
  `src/service/ai/`, the codec and code-revision services and
  `src/models/device/device_writes.js`.
- **Keys:** 27 tables have a partition key only, 53 add a range key. Partition
  keys are all strings. Range keys are strings (46) or numbers (7: timestamps
  and version numbers). No binary keys outside the timeseries tables.
- **Secondary indexes:** 36 global indexes on 19 tables, every one projecting
  all attributes, seven with a range key. No local secondary indexes. The largest
  indexed table holds 7,531 items.
- **TTL:** five tables (`AIConsoleState`, `AuthClient`,
  `AuthRefreshTokenRevokedFamily`, `FunctionHttpInvocation`,
  `FunctionLuaInvocation`).
- **Streams:** none enabled.
- **Attribute types:** string, number, boolean, object, array, date (stored as a
  number) and 16 binary attributes. No sets in the models; the timeseries
  catalogue, which does not use dynamoose, has binary sets and binary keys.

### Features in use, and where TimeStar stands

Counts are call sites in `src/`. "Exists" means the document store already does
it; "extend" means a small addition; "new" means it is not there.

| Feature | Use in iot-core | Today |
|---|---|---|
| Get / put / delete by key | everywhere | exists |
| Strongly consistent reads (`.consistent()`, 17 queries) | hot paths | exists (every read is) |
| Create only if absent (`overwrite: false`, 14) | uniqueness | exists (`If-None-Match`) |
| Condition on the existing item: `=`, `<`, `<=`, `>`, `attribute_exists`, `attribute_not_exists`, `AND`, `OR`, parentheses (38 dynamoose conditions, 26 raw expressions) | optimistic concurrency, leases, fences | extend: the matcher has comparisons only; needs exists, and/or/not |
| Query a partition (153 sites) | most reads | exists |
| Range-key condition: `begins_with` (3), `between` (1) | file paths, ledgers | extend: prefix and range on the sort key |
| Typed (numeric) range keys | 7 tables | new: sort keys are raw strings today |
| Descending order (11) with a limit | "latest N" | **new: the LSM has no reverse iteration** |
| `Limit`, applied before the filter (12) | paging | new semantics |
| Cursor paging: `startAt` / `LastEvaluatedKey` (10), `.all()` (61) | lists | extend: cursors exist for `/docdb` |
| Filter on non-key attributes: `=`, `<>`, exists, `begins_with`, `<` (10) | within a partition and on scans | extend |
| Projection (`.attributes()`, 18) | key-only listings | new, small |
| Query a global index (44 sites, 36 indexes) | lookups by email, slug, username, devEUI, status | **new: cross-partition indexes and fan-out** |
| Global index with a range key, ordered (7) | invoices by date, audit log | new |
| Scan a whole table (29 sites, 20 tables), sometimes filtered | small tables, sweeps | new |
| Update operators: SET, REMOVE on nested paths (29), ADD as an atomic counter (5), `if_not_exists` (2) | targeted writes | extend: `$set`/`$unset`/`$inc` exist; needs set-if-missing |
| Update creates the item if absent, returns the new item | counters, sequences | new, small |
| BatchGetItem across partitions (7 files) | users, projects | new, small |
| BatchWriteItem puts/deletes across partitions (27 files) | cascading deletes | new, small |
| **Transactions**: put / update / condition-check on several items in different tables, all or nothing, with a reason per item (10 sites, 8 files) | code revisions, codec releases, AI console state, invocation locks | **new** |
| TTL attribute | 5 tables | new |
| Binary attributes up to hundreds of KB | 7 file tables, sync state | extend |
| Create / describe / delete table | dynamoose on start-up, scripts | new |

Verified unused, and therefore rejected with a clear error rather than
implemented: local secondary indexes, sets, streams, PartiQL, parallel scan,
`TransactGetItems`, `contains`, `IN`, `list_append`, set `DELETE`, binary keys
(sets and binary keys turned out to be used, see "As built"),
key-only or include projections on indexes, consumed-capacity reporting.

## Design

### Layers

```
LsmStore                         memtable, WAL, SSTables, compaction (exists)
  TableStore                     items, conditions, updates, indexes, TTL, transactions
    /docdb                       document collections (exists; becomes a view)
    /tables                      native JSON table API (replaces /kv)
    DynamoDB protocol endpoint   for existing clients
```

`TableStore` is today's `DocStore` with the table made a first-class part of
every address. The front-ends are thin: they parse a request into the same
calls. `/docdb` keeps its API, its dialect and its golden vectors; a collection
is a partition of a reserved table whose range key is the document id.

### Data model

- **Namespace** — the environment (`production`). Tables are declared per
  namespace.
- **Table** — declared once: partition key (name, string or number), optional
  range key (name, string or number), optional TTL attribute, optional index
  hints. Nothing else is declared.
- **Item** — a JSON object that contains its own key attributes. The store
  derives the key from the item on a put.
- **Routing** — `hash(namespace, partition key value)`; the table is not
  hashed, so the same key value in two tables is on the same shard (a device's
  shadow and its sync state can be written in one atomic batch).

Type mapping, used by both front-ends:

| DynamoDB | Stored as |
|---|---|
| S, BOOL, NULL, M, L | string, boolean, null, object, array |
| N | number. A value that is not exactly a double is **rejected**, never rounded. Every number iot-core writes is a JavaScript number already. |
| B | a reserved one-key object holding base64. An ordinary map that collides with the reserved key is escaped. |
| SS, NS, BS | rejected (unused) |

Storing binary as base64 text costs a third more on the wire and in memory.
On disk most of it comes back, because block compression entropy-codes the
64-symbol alphabet. Phase 2 measures this on `CoreFunctionFile`-shaped data
before the format is frozen.

### Key layout (on-disk format — changed now, while nothing is deployed)

```
0x01 | ns | table | vshard | partitionKey | sortKey                  item
0x02 | ns | table | vshard | partitionKey | indexId | value | sortKey     index entry, one partition
0x03 | ns | table | indexId | value | vshard | partitionKey | sortKey     index entry, whole table (this shard's items)
0xF0 | ns | table                                                    table declaration (copied to every shard)
0xF1 | ns | table | ...                                              index catalogue
0xF2 | transaction id                                                transaction intent
```

- The table comes **before** the partition, so a table is one contiguous range
  on each shard (scan, drop, statistics) and a partition is one contiguous range
  inside it.
- Key values use the existing order-preserving value encoding (type tag, then
  escaped bytes or a sign-flipped big-endian double), without the length cap the
  index applies to strings. Numeric range keys therefore sort numerically.
- The virtual shard stays in the key so a shard-count change can find what to
  move. Re-routing becomes one pass per table instead of one range per virtual
  shard.

### Reads

- **Get** by full key. **Batch get** fans out by shard.
- **Query** a partition: optional range-key condition (equal, comparison,
  between, prefix), optional filter, ascending or descending, limit, cursor,
  projection.
- **Query an index**, **scan a table**: fan out to every shard; each shard
  answers from its own slice; the coordinator merges in key order and cuts at
  the limit. The cursor is the last key returned, so a page can resume on any
  shard.
- Every read is strongly consistent, including through an index: index entries
  are written in the same batch as the item, on the same shard. (DynamoDB's
  global indexes are eventually consistent; code written for that still works.)
- `Limit` counts items examined, before the filter, as DynamoDB does.

### Writes

- **Put** (whole item), **update** (operators on one item, creating it if
  absent), **delete**. Each takes a condition on the existing item and can
  return the old or new item.
- **Batch write**: puts and deletes in any partitions; not atomic; a result per
  item. This is DynamoDB's contract too.
- **Delete partition** and **drop table**, for cascades.
- A write holds its partition's lock across read, condition, index maintenance
  and write, as today.

### Conditions, filters and updates

One predicate language for conditions and filters: the existing matcher, with
an extended dialect for tables — exists, and / or / not, prefix. The `/docdb`
dialect is unchanged and stays pinned by its golden vectors; the extra operators
are behind a dialect flag.

The updater gains set-if-missing. `$inc` on a missing attribute already starts
from zero, which is what DynamoDB's `ADD` does.

### Indexes

Two scopes, one mechanism, and the existing contract: **an index is only a
faster route to the same answer.**

| Scope | Serves | Created |
|---|---|---|
| One partition (exists) | a filter inside a partition query | adaptively, per partition, gated by partition size |
| Whole table, per shard (new) | an index query; a filtered scan | from a hint in the table declaration, or adaptively from observed scans |

- An index named in the table declaration (which is how an existing DynamoDB
  global index arrives) is built immediately and never dropped for idleness.
- An undeclared one is created when filtered scans of a table keep wasting
  work. The gate is cumulative wasted work over time rather than table size:
  the indexed tables here are all under 5 MB, so a size gate would never fire,
  yet a lookup run several times a second is still worth indexing.
- An index entry can carry a second value, so an index with a range key returns
  its results in order without sorting.
- The index route is used only where it is the same answer. A query with both a
  limit and a filter takes the scan route, because the limit counts examined
  items in key order and an index cannot reproduce that.
- Uniqueness is not enforced by an index (nor by DynamoDB). iot-core enforces it
  with conditional puts on a key.

### Transactions

All shards are in one process, which makes this much simpler than the general
problem.

1. Group the actions by owning shard and take the partition locks in one global
   order (no deadlock between transactions).
2. On each shard, under the lock: read, evaluate every condition, and compute
   the exact writes, including index entries and revisions. Nothing is applied.
3. If any condition failed, release and return a reason per action.
4. Write one **intent record** holding every shard's computed writes to the
   coordinator's WAL and make it durable.
5. Apply each shard's writes, then delete the intent and release the locks.

Recovery replays any intent it finds before serving: the writes are final
values, so replay is idempotent. A transaction that touches one shard skips the
intent and is a single atomic batch.

Isolation: writers and conditional writers are serialised by the locks. A point
read of a partition waits while a transaction is applying to it, so it sees
all or none. A query or scan that spans partitions may see one shard applied
and another not for the length of the apply step, which is the read-committed
guarantee DynamoDB gives the same operations.

### TTL

The table declares a TTL attribute holding epoch seconds. An expired item **does
not exist** for any operation — reads, conditions, updates — from the moment it
expires. A background sweep deletes expired items through the normal write path
so indexes are maintained. (DynamoDB may return expired items for up to two
days; code that defends against that keeps working.)

## Front-ends

### Why a wire-compatible front-end

The alternative is a JSON API plus an adapter in iot-core that imitates
dynamoose. The survey argues against relying on that alone:

- 81 models, 184 query and scan call sites, 39 hand-written condition and update
  expressions, and 10 transactions built from raw DynamoDB items would all have
  to be adapted or rewritten, with nothing to check the result against.
- dynamoose does a great deal client-side (validation, defaults, timestamps,
  date conversion, unknown attributes). Speaking its protocol keeps all of that
  running unchanged.
- **A reference implementation exists.** iot-core already runs against DynamoDB
  Local in development and tests. Every request can be replayed against both
  and the responses compared, and iot-core's own test suite becomes the
  acceptance test. That is the same discipline as the matcher's golden vectors.
- Migration becomes a per-table endpoint switch, and so does rollback.

The cost is a protocol layer: typed attribute values, four expression grammars
and DynamoDB's error shapes. It is bounded by the survey — only what is used is
implemented, and everything else is refused.

### A. DynamoDB protocol endpoint

`POST /` with `X-Amz-Target: DynamoDB_20120810.<Operation>`.

| Group | Operations |
|---|---|
| Items | GetItem, PutItem, UpdateItem, DeleteItem |
| Reads | Query, Scan |
| Batches | BatchGetItem, BatchWriteItem |
| Transactions | TransactWriteItems |
| Tables | CreateTable, DescribeTable, UpdateTable (index changes), DeleteTable, ListTables, DescribeTimeToLive, UpdateTimeToLive |

Expressions: key condition, filter, condition, update (SET with
`if_not_exists` and arithmetic, REMOVE, ADD on numbers) and projection, with
name and value placeholders, nested paths and list indexes. Each compiles to
the same predicate or update the native API produces.

Errors use DynamoDB's names (`ConditionalCheckFailedException`,
`TransactionCanceledException` with a reason per action, `ValidationException`,
`ResourceNotFoundException`), because iot-core branches on them in 26 files.
Anything unsupported is a `ValidationException` naming the feature.

Request signatures are accepted and not verified; access control is whatever
fronts the server today.

### B. Native JSON API

```
PUT    /tables/{ns}/{table}                         declare
GET    /tables/{ns}/{table}                         describe (keys, indexes, sizes)
DELETE /tables/{ns}/{table}

GET    /tables/{ns}/{table}/items/{pk}[/{sk}]       get
PUT    /tables/{ns}/{table}/items                   put (key taken from the item)
PATCH  /tables/{ns}/{table}/items/{pk}[/{sk}]       update
DELETE /tables/{ns}/{table}/items/{pk}[/{sk}]

POST   /tables/{ns}/{table}/query                   one partition
POST   /tables/{ns}/{table}/scan                    whole table: the expensive verb is explicit
POST   /tables/{ns}/batch-get | batch-write | transact
GET    /tables/{ns}/{table}/subscribe?partition=    change feed (exists)
GET    /tables/{ns}/{table}/indexes                 what exists, and why
```

Same filters and update operators as `/docdb`, plus the table dialect. No index
names anywhere: `scan` with a filter uses whatever index exists.

## Engine prerequisites

Found by the survey; none exists today.

1. **Reverse range iteration** in `LsmStore` (memtable, SSTable blocks, merge).
   Without it "latest N" reads a whole partition; `CrashReport` items average
   66 KB.
2. **Size-capped compaction output.** Compaction writes one file and the last
   level is a single file. The existing plan says to revisit that at about 1 GB
   per shard; this migration is 1.2 GB before it grows.
3. **Large values.** Items up to 1 MB against 16 KB blocks: confirm block,
   cache and bloom behaviour with a test at the size limit, and set the item
   limit so a 400 KB DynamoDB item fits after base64.

## Correctness

- **Differential test against DynamoDB Local** for the protocol endpoint: a
  generator of requests over the surveyed feature set, replayed against both,
  comparing responses and final table contents. Known, deliberate differences
  (stronger consistency, prompt TTL) are tagged, as in the matcher vectors.
- **iot-core's own test suite** pointed at TimeStar is the acceptance test.
- **Existing contracts extend to the new routes:** an index never changes an
  answer (now also for table-scope indexes and fan-out, checked against a model
  with indexes off, building, ready and dropping); the raw and DOM routes agree
  on the new operators; a transaction interrupted at every step recovers to all
  or nothing (crash tests, as `IndexProcessCrashTest` does today).
- **Never silently wrong:** an unrepresentable number, an unsupported feature or
  a type mismatch on a key is an error.

## Phases

Each phase ends with all tests passing and a benchmark row.

| Phase | Work | Exit |
|---|---|---|
| 0 | Engine: reverse iteration, capped compaction output, large-value test | reverse scan equals a forward scan reversed, on generated data; a 2 GB store compacts without rewriting it whole |
| 1 | Table layer: declared tables, new key layout, typed keys, table-scoped indexes and feed, `/docdb` re-based on it, `/kv` removed | every existing document-store test passes on the new layout; re-route test per table |
| 2 | Single-item semantics: put-from-item, update with upsert and return values, extended conditions, projection, TTL, binary; base64 measurement | conditions and updates agree with DynamoDB Local on generated cases |
| 3 | Query: sort-key conditions, descending, limit-before-filter, cursors | paged results equal the unpaged result in both directions |
| 4 | Cross-shard: batch get and write, scan, table-scope indexes (declared, then adaptive), merged paging | index differential test with fan-out, on one and several shards |
| 5 | Transactions, with crash tests at every step | all-or-nothing after a kill at each point; per-action reasons match DynamoDB Local |
| 6 | DynamoDB protocol endpoint and expression grammars; native `/tables` routes | differential suite green; dynamoose creates its tables and runs iot-core's model tests |
| 7 | Migration tooling: copy, verify, switch, roll back | one table moved and moved back with no difference |

Phases 0 to 3 are enough for `DeviceShadow` and `ShadowSyncState` through the
native API. Everything else needs 4 to 6.

## Migration

- **Copy:** scan the DynamoDB table, write to TimeStar, then compare counts and
  a per-item digest. The whole estate is 1.2 GB; the largest table is 568 MB.
- **Switch:** dynamoose 4 can hold more than one client (`dynamoose.Instance`),
  each with its own endpoint, so tables move one group at a time. Tables written together in a transaction must move
  together. Seen so far: the codec tables with `Device`; `CodeRevision` with the
  function, application and sync file and version tables. `AIConsoleState` and
  `FunctionLuaInvocation` only transact with themselves.
- **Order:** high-volume and rebuildable first (`DocumentDbDocuments` through
  `/docdb`, then the shadow tables, device and function tables), system of
  record last (users, organisations, auth, billing) — see decision 2.
- **Raw expression call sites** need no change under the protocol endpoint.
  Under the native API alone, 39 of them would be rewritten.

## Risks

- **Single node.** No replication. Backup and restore exist
  (`docs/backup-restore.md`) but there is no point-in-time recovery.
- **Scope of the protocol layer.** Bounded by the survey, but a feature iot-core
  starts using later will be refused until it is added. The refusal is loud by
  design.
- **Fan-out cost.** An index query asks every shard. At these rates (the busiest
  indexed table sees about 0.4 queries a second) that is immaterial; it would
  matter at thousands a second.
- **Blob tables.** 820 MB of large values in an LSM means compaction rewrites
  them. Capped compaction output bounds the damage; separating large values from
  keys is the next step if it is not enough.
- **Numbers.** Values beyond double precision are refused. None exist today.
