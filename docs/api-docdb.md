# Document Collections API

Schemaless JSON documents in named collections, queried with a small
Mongo-style dialect. This is iot-core's `DocumentDb` API served from TimeStar,
with the same operations and no index declarations: the server creates and
removes secondary indexes itself, from the queries it sees.

The document store is always available; nothing has to be enabled (see
[Keyed Tables](api-kv.md) for how it runs beside the time-series engine).

## Model

A document is a JSON object with a string `id`. It lives in a **collection**
inside a **namespace** (iot-core uses the project id). Neither is declared.

Everything a collection owns — documents, indexes, change subscribers — lives
on one shard, chosen by hashing `(ns, collection)`. Requests are routed by the
URL alone, so the body is parsed once, on the shard that owns the data.

## Insert

`POST /docdb/{ns}/{collection}/insert`

```bash
curl -X POST http://localhost:8086/docdb/proj-1/valves/insert \
  -H "Content-Type: application/json" \
  -d '{"documents":[{"id":"v1","controller":{"type":"lorawan"}},{"name":"no id yet"}]}'
```

The body is `{"document": {…}}` or `{"documents": [{…}, …]}`.

```json
{"status":"success","documents":[{"id":"v1","controller":{"type":"lorawan"}},{"name":"no id yet","id":"3f6c…"}],"count":2,"written":2}
```

- **Insert is an upsert**: a document whose `id` already exists replaces it.
- A document with no `id`, or an `id` that is not a non-empty string, is given
  a UUID.
- A repeated `id` within one request keeps the **last** copy.
- The request is **all or nothing**: one invalid document writes none of them.
- `documents` echoes every input document (with its id); `written` counts the
  ones that actually changed something. Re-inserting an identical document
  writes nothing.

## Query

`POST /docdb/{ns}/{collection}/query`

```json
{
  "query": {"controller.type": "lorawan"},
  "limit": 100,
  "after": "v1",
  "explain": true
}
```

| Field | Meaning |
|---|---|
| `query` | required; `{}` matches everything. See [Query dialect](#query-dialect). |
| `limit` | optional; at most this many documents |
| `after` | optional; resume after this document id (exclusive) |
| `explain` | optional; report how the query was answered |

```json
{
  "status": "success",
  "documents": [{"id":"v3","controller":{"type":"lorawan"}}],
  "count": 1,
  "next": "v3",
  "explain": {"route":"index","index":"controller.type","examined":1,"examinedBytes":48,"returned":1}
}
```

Documents come back in **id byte order**, always. `next` appears only when
`limit` stopped the result with more possibly remaining; pass it as `after`.

A query that pins the id — `{"id": "x"}` or `{"id": {"$eq": "x"}}`, with or
without other conditions — reads that one document. Anything else reads the
collection (or an index, if the server has built one).

Large results are streamed with chunked transfer encoding.

### Query dialect

Top-level keys are **dotted field paths**, combined with AND.

| Form | Matches when |
|---|---|
| `{"a": 5}` | the value at `a` is strictly equal (type and value) |
| `{"a": ["x","y"]}` | `a` is an array of the same scalars, in any order |
| `{"a": {"$eq": v}}` / `{"$ne": v}` | strictly equal / not equal |
| `{"a": {"$gt": v}}` `$gte` `$lt` `$lte` | number vs number, or string vs string (byte order) |
| `{"a": {"$all": [..]}}` | `a` is an array containing every listed value |

- A missing field is not `null`: `{"a": null}` matches only an explicit null,
  and `{"a": {"$ne": 1}}` matches documents with no `a`.
- An object value is always a set of operators. To match a nested field write
  the dotted path: `{"shipping.city": "Perth"}`.
- Paths walk through objects and array indices (`arr.0`, `arr.length`).

There is no `$or`, `$and`, `$in`, `$regex` or `$exists`.

**Differences from iot-core's JavaScript matcher** (each is deliberate):

| Query | JavaScript | TimeStar |
|---|---|---|
| unknown operator, top-level `$…` key, or an object value whose keys are not operators | silently matched nothing | `400`, naming the problem |
| `$gt`/`$lt` across types (`"10" > 5`, `null >= 0`) | coerced, sometimes `true` | never matches |
| a path into a string (`name.length`, `name.0`) | the string's length / character | no such field |

## Update

`POST /docdb/{ns}/{collection}/update`

```json
{"query": {"valveId": "v1"}, "update": {"$set": {"open": true}, "$inc": {"cycles": 1}}}
```

```json
{"status":"success","documents":[{"id":"s1","valveId":"v1","open":true,"cycles":8}],"count":1,"written":1}
```

`documents` holds **every matched** document as it now stands; `written` counts
those the update actually changed.

Operators: `$set` `$unset` `$inc` `$mul` `$rename` `$min` `$max`
`$currentDate` `$addToSet` `$pop` `$pull` `$push` `$pullAll`. A bare (non-`$`)
key replaces that top-level field outright and is **not** split on dots.

- **An update is atomic for the collection.** Finding the documents, changing
  them and writing them happen under one lock, so two concurrent `$inc`s both
  count. (iot-core's implementation could lose one.)
- **It is all or nothing.** If the update fails on any matched document,
  nothing is written.
- A document's `id` cannot be changed or removed.

**Differences from iot-core's JavaScript updater:**

| Update | JavaScript | TimeStar |
|---|---|---|
| `$inc`/`$mul` on a string or boolean | concatenated or coerced | `400` |
| a path through a number or string, or an array addressed by a non-index | silently did nothing, or threw | `400` |
| `$min`/`$max` across types | coerced | leaves the field alone |

Two JavaScript behaviours are **kept**, because existing functions may rely on
them: `$mul` reads the field with "or 1", so a field holding `0` multiplies
from 1; and `$unset`/`$rename` create the intermediate objects of the paths
they walk.

## Delete

`POST /docdb/{ns}/{collection}/delete`

```json
{"query": {"date": {"$lt": "2026-01-01"}}}
```

```json
{"status":"success","documents":[{"id":"d1","date":"2025-12-31"}],"count":1,"written":1}
```

Returns the documents it removed. `query` is required; `{}` removes every
document in the collection.

## List collections

`GET /docdb/{ns}`

```json
{"status":"success","collections":["valveStates","valves"],"count":2}
```

Every collection of the namespace that holds at least one document, in name byte
order. It reads one key per collection, not the documents. A collection exists
while it has documents, so one that has been emptied is not listed. Keyed tables
(`/kv`) are not listed.

The list is not a snapshot: a collection created or emptied while it is being
built may or may not be in it.

## Change feed

`GET /docdb/{ns}/{collection}/subscribe` — a server-sent event stream of every
write to the collection.

```
retry: 5000

event: resync
data: {"resync":true}

event: change
data: {"seq":1,"changedAt":1765447200123,"operation":"UPDATE","id":"v1","previousKnown":true,"documentTruncated":false,"previousTruncated":false,"document":{"id":"v1","open":true},"previous":{"id":"v1","open":false}}
```

- `operation` is `INSERT`, `UPDATE` or `DELETE`. `document` is the document
  after the write (null for a delete); `previous` is it before (null for an
  insert). Both are always known.
- `seq` increases by one per event within a collection.
- A document or previous version over 64 KB is sent as `null` with its
  `…Truncated` flag set: read it again.
- A write that changes nothing produces no event.

**`resync` means "read your query again".** It is the first event of every
stream, and it is sent again whenever events may have been missed — the
subscriber fell too far behind (`docstore.feed_queue_size`). Delivery is at
most once; `resync` is what makes that safe. After a server restart the
connection drops and the reconnect starts with `resync`.

An event is published when the write is applied, slightly before it is
durable. A crash in that window loses the write and drops every stream, so no
subscriber is left believing in a write that did not survive.

A heartbeat comment (`:heartbeat`) is sent every
`streaming.heartbeat_interval_seconds`.

## Adaptive indexes

Nobody declares an index. The server watches which queries have to read
documents they do not return, and builds an index when that keeps happening.

**When an index is built** (`index_mode = "auto"`):

1. **The collection is big enough to matter.** Nothing is tracked until a scan
   of the collection has had to read `index_min_collection_bytes` (64 KB). A
   collection that fits in a few blocks is faster to scan than to index, and
   costs nothing here.
2. **A condition keeps wasting work.** For each field a query filters on, the
   server keeps decayed counts of documents examined and documents that
   condition accepted. An index is justified when the wasted reads pass
   `index_create_wasted_docs`, the condition accepts at most
   `index_max_selectivity` of what it examines, and it has been observed for
   `index_min_observation_seconds` — one burst is not a pattern.
3. **There is room**: at most `index_max_per_collection` (4).

**How it is built.** The definition is recorded first, and from that moment
every write maintains the index. A background task then backfills existing
documents in small steps, each under the collection's lock, so a write never
waits long and the index is never half of a write behind. Queries start using
it when the backfill finishes.

**How it is used.** One index serves equality and range conditions on its
field. The server collects candidate ids from the index, fetches those
documents and runs the **full query** on each — so an index can only ever make
a query faster, never change its answer. If an index would return more than
`index_max_candidate_fraction` of the collection, the query scans instead.

**What it costs.** A write to an indexed collection writes index entries only
for indexed fields whose value actually changed.

**When it is removed.** An automatic index that no query has used for
`index_idle_days` (30) is dropped. It will be rebuilt if the pattern returns.

`index_mode` is `"advise"` by default: usage is tracked and recommendations
are reported, but nothing is built. `"off"` tracks nothing.

### Inspecting

`GET /docdb/{ns}/{collection}/indexes`

```json
{
  "status": "success",
  "mode": "auto",
  "tracked": true,
  "approxDocuments": 53132,
  "approxBytes": 44057295,
  "indexes": [
    {"path":"requestId","state":"ready","automatic":true,"createdAt":1765447200123,"lastUsedAt":1765450800000,"entries":51922,"uses":1840}
  ],
  "usage": [
    {"path":"eventType","examined":212528,"matched":61040,"scans":4,"recommended":false}
  ]
}
```

`state` is `building`, `ready` or `dropping`. `usage` shows the decayed
statistics behind the decisions, and `recommended` marks what `auto` mode
would build now.

`"explain": true` on a query reports the route it took (`id`, `scan` or
`index`), which index, and how many documents it read against how many it
returned.

## Errors

The canonical body `{"status":"error","error_code":…,"message":…,"error":"<string>"}`.

| Status | `error_code` | When |
|---|---|---|
| 400 | `INVALID_REQUEST` | malformed JSON, unsupported query or update, missing `query`, changing an `id` |
| 404 | `NOT_FOUND` | not a `/docdb` endpoint |
| 413 | `TOO_LARGE` | a document exceeds `docstore.max_item_bytes`, or the body `docstore.max_body_bytes` |
| 503 | `UNAVAILABLE` | the store is shutting down, or the shard's subscriber limit is reached |

A streamed query that fails after its first page cannot change its status
line; it ends the `documents` array and puts `"status":"error"` and `"error"`
in the trailer, so the body is still valid JSON and the failure is visible.

## Configuration

```toml
[docstore]
write_buffer_size = 16777216      # memtable bytes per shard before a flush (2x while one is running)
max_wal_bytes = 67108864          # flush when the WAL reaches this, whatever the memtable holds (2x likewise)
block_cache_bytes = 67108864      # decompressed-block cache, whole server
max_item_bytes = 4194304          # largest document / item
max_body_bytes = 33554432         # largest request body
wal_sync_mode = "always"          # "always": ack after fsync. "interval": ack once buffered
page_bytes = 1048576              # size of one page of a streamed result
feed_queue_size = 1000            # change events buffered per subscriber before a resync
index_mode = "advise"             # "off" | "advise" | "auto"
index_min_collection_bytes = 65536
index_max_per_collection = 4
index_create_wasted_docs = 50000
index_max_selectivity = 0.25
index_min_observation_seconds = 600
index_stats_half_life_seconds = 3600
index_idle_days = 30
index_max_candidate_fraction = 0.5
```
