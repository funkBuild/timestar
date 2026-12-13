# Keyed Tables API

Items addressed by a partition key and an optional sort key, with conditional
writes. This is the DynamoDB-shaped half of the document store: it is what
tables such as iot-core's `DeviceShadow` (`deviceId` + `displayName`) and
`ShadowSyncState` (`deviceId`) map onto.

The document store is off by default. Enable it in `timestar.toml`:

```toml
[docstore]
enabled = true
```

It runs in the same server process as the time-series engine but shares no
storage or memory with it: each shard has its own LSM store under
`shard_N/docstore/`.

## Model

An item lives at **(namespace, table, partition, sort key)**:

| Part | Rules |
|---|---|
| `ns` | 1–512 bytes, no NUL. A tenant, an environment — whatever scopes your tables. |
| `table` | 1–512 bytes, no NUL. Never declared; it exists once something is written to it. |
| `partition` | 1–512 bytes, no NUL. Decides which shard owns the item. |
| `sortKey` | 0–1024 bytes. Empty for tables that have no sort key (see `…/item` below). |

All items that share `(ns, partition)` live on one shard, **whatever their
table**. A device's rows in `DeviceShadow` and in `ShadowSyncState` are
therefore co-located.

Every item carries a **revision**, `rev`: 1 when it is created, +1 on every
write. It is returned as an `ETag` and is the compare-and-set token. A deleted
and re-created item starts again at 1.

A value is either **JSON** (sent with `Content-Type: application/json`; stored
in canonical compact form) or **opaque bytes** (any other content type; stored
exactly as sent).

Path segments are percent-decoded individually, so a sort key that contains
`/` is written `%2F`.

## Read an item

`GET /kv/{ns}/{table}/{partition}/items/{sortKey}`

```bash
curl -i http://localhost:8086/kv/prod/DeviceShadow/device-1/items/default
```

```
HTTP/1.1 200 OK
Content-Type: application/json
ETag: "7"

{"version":3,"reportedState":{"temp":21.5}}
```

`404` with `error_code: "NOT_FOUND"` when there is no such item.

A table with no sort key (one item per partition) addresses that item as
**`/kv/{ns}/{table}/{partition}/item`** — singular, no key. Everything below
that takes `…/items/{sortKey}` takes `…/item` too.

Reads are strongly consistent: one shard owns the item and serves every read.

## Write an item

`PUT /kv/{ns}/{table}/{partition}/items/{sortKey}`

```bash
curl -X PUT http://localhost:8086/kv/prod/DeviceShadow/device-1/items/default \
  -H "Content-Type: application/json" \
  -d '{"version":3,"reportedState":{"temp":21.5}}'
```

```json
{"status":"success","rev":7,"created":false}
```

`201` when the item was created, `200` when it replaced one. The response
carries the new revision in `ETag` as well. The write is acknowledged after it
is durable (see `docstore.wal_sync_mode`).

### Conditional writes

Give **at most one** condition:

| Header | The write happens only if… |
|---|---|
| `If-None-Match: *` | the item does not exist |
| `If-Match: "<rev>"` | the item exists and is at that revision |
| `If-Doc-Match: <query>` | the item exists, is JSON, and satisfies the [document query](api-docdb.md#query-dialect) |

A condition that does not hold is **`412`** with `error_code:
"CONDITION_FAILED"`; nothing is written, and `ETag` reports the revision the
item is actually at. The check and the write are atomic.

```bash
# Create only (ShadowSyncState.store with seq = null)
curl -X PUT …/kv/prod/ShadowSyncState/device-1/item -H 'If-None-Match: *' --data-binary @state.bin

# Compare-and-set on the revision (ShadowSyncState.store with seq = n)
curl -X PUT …/kv/prod/ShadowSyncState/device-1/item -H 'If-Match: "41"' --data-binary @state.bin

# Compare-and-set on a field of the stored document (DeviceShadow `ifVersion`)
curl -X PUT …/kv/prod/DeviceShadow/device-1/items/default \
  -H 'Content-Type: application/json' -H 'If-Doc-Match: {"version":3}' \
  -d '{"version":3,"reportedState":{"temp":22}}'
```

`If-Match` and `If-Doc-Match` are different guarantees. `If-Match` fails if
*anything* wrote the item in between. `If-Doc-Match` fails only if the fields
it names changed — a writer that only cares whether `version` moved is not
disturbed by an unrelated write.

## Delete an item

`DELETE /kv/{ns}/{table}/{partition}/items/{sortKey}` — optionally with
`If-Match` or `If-Doc-Match`.

```json
{"status":"success","deleted":true}
```

Deleting an item that does not exist succeeds with `"deleted": false`.

## List a partition

`GET /kv/{ns}/{table}/{partition}/items`

| Query parameter | Meaning |
|---|---|
| `prefix` | only sort keys starting with this |
| `after` | resume after this sort key (exclusive) |
| `limit` | at most this many items (default 1000, maximum 10000) |

```json
{
  "status": "success",
  "items": [
    {"sortKey": "config",  "rev": 2, "value": {"interval": 60}},
    {"sortKey": "default", "rev": 7, "value": {"version": 3}}
  ],
  "count": 2,
  "next": "default"
}
```

Items come back in sort-key byte order. `next` is present when there may be
more: pass it as `after`. A JSON item appears as `value`; an opaque one as
`valueBase64`.

## Delete a partition's items

`DELETE /kv/{ns}/{table}/{partition}/items` removes every item of that table in
that partition (and only that table).

```json
{"status":"success","deleted":3}
```

## Errors

Every failure is the canonical body
`{"status":"error","error_code":…,"message":…,"error":"<string>"}`.

| Status | `error_code` | When |
|---|---|---|
| 400 | `INVALID_REQUEST` | bad name or sort key, malformed JSON, malformed or conflicting preconditions |
| 404 | `NOT_FOUND` | no such item, or not a `/kv` path |
| 412 | `CONDITION_FAILED` | a conditional write's condition did not hold |
| 413 | `TOO_LARGE` | the item exceeds `docstore.max_item_bytes` (default 1 MB) |
| 503 | `UNAVAILABLE` | the store is shutting down |

## Operational notes

- **Overwrite-heavy tables are bounded.** A few megabytes of live data
  rewritten all day never fill a memtable, so the store also flushes when its
  write-ahead log reaches `docstore.max_wal_bytes` (default 64 MB). Without
  that the log, and restart time, would grow without limit. While an earlier
  flush is still running the log may reach twice that before writes wait.
- **Concurrency.** Writes to one partition are serialised; writes to different
  partitions are independent, and partitions spread across shards by hash.
- **Changing the shard count** re-routes every item to its new owner at
  startup, as a step of the existing shard rebalance.
