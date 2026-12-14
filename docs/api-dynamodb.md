# DynamoDB Protocol Endpoint

TimeStar's table store, spoken to in DynamoDB's own wire protocol. A program
that uses the AWS SDK or dynamoose works against it by changing its endpoint:
tables with a partition key and an optional range key, items that carry their
own keys, global secondary indexes, conditional writes, update expressions,
transactions and TTL.

It is a front-end of the document store, which is off by default:

```toml
[docstore]
enabled = true
```

It shares the document store's per-shard LSM (`shard_N/docstore/`) and nothing
with the time-series engine. The design record is `docs/table-api-plan.md`.

## Endpoint

```
POST /dynamodb            namespace "default"
POST /dynamodb/{ns}       another namespace
POST /                    the same as /dynamodb, for clients that cannot set a path
```

with the headers every DynamoDB client sends:

```
Content-Type: application/x-amz-json-1.0
X-Amz-Target: DynamoDB_20120810.<Operation>
```

A **namespace** is a separate set of tables (an environment, a tenant). It
replaces the account and region of a DynamoDB endpoint; the region a client is
configured with is ignored.

**Signatures are not verified.** If the server has an auth token, a request
must present it either as `Authorization: Bearer <token>` or as the *access key
id* of its AWS signature, which is how an AWS SDK is given it:

```js
const { DynamoDBClient } = require('@aws-sdk/client-dynamodb');
const client = new DynamoDBClient({
  endpoint: 'http://timestar:8086/dynamodb/production',
  region: 'us-east-1', // required by the SDK, ignored by the server
  credentials: { accessKeyId: process.env.TIMESTAR_TOKEN || 'none', secretAccessKey: 'unused' },
});
```

```js
const dynamoose = require('dynamoose');
dynamoose.aws.ddb.set(new dynamoose.aws.ddb.DynamoDB({ endpoint, region, credentials }));
```

Without a matching token the answer is `UnrecognizedClientException`.

## Operations

| Group | Operations |
|---|---|
| Items | `GetItem` `PutItem` `UpdateItem` `DeleteItem` |
| Reads | `Query` `Scan` |
| Batches | `BatchGetItem` (100 keys) `BatchWriteItem` (25 requests) |
| Transactions | `TransactWriteItems` (100 actions: `Put` `Update` `Delete` `ConditionCheck`) |
| Tables | `CreateTable` `DescribeTable` `UpdateTable` `DeleteTable` `ListTables` |
| TTL | `UpdateTimeToLive` `DescribeTimeToLive` |
| Accepted, no effect | `ListTagsOfResource` (always empty) `TagResource` `UntagResource` |

Parameters: `ConditionExpression`, `FilterExpression`, `KeyConditionExpression`,
`UpdateExpression`, `ProjectionExpression`, `ExpressionAttributeNames`,
`ExpressionAttributeValues`, `ReturnValues` (all five modes),
`ReturnValuesOnConditionCheckFailure`, `ConsistentRead`, `Limit`,
`ExclusiveStartKey`, `ScanIndexForward`, `IndexName`, `Select` (all four).

### Expressions

```
conditions   =  <>  <  <=  >  >=    BETWEEN x AND y    IN (x, y, ...)
             attribute_exists(p)  attribute_not_exists(p)  attribute_type(p, :t)
             begins_with(p, :s)   contains(p, :v)   size(p)
             AND  OR  NOT  ( )
updates      SET p = v [, ...]     v := operand | operand + operand | operand - operand
                 operand := path | :value | if_not_exists(path, operand) | list_append(operand, operand)
             REMOVE p [, ...]      ADD p :number [, ...]
paths        a   a.b   a[2]   a.b[0].c   #placeholder
```

The semantics are DynamoDB's, including the ones that surprise: a comparison
with a missing attribute is false except `<>`, which is true; types never
coerce; every right-hand side of an update reads the item as it was before the
update; `Limit` counts items examined, before the filter; a query stopped by
`Limit` returns a `LastEvaluatedKey` even if nothing follows.

So are the checks made on the expression alone: reserved words (the 573 of the
DynamoDB Developer Guide) must be written through a `#placeholder`; a
placeholder that is defined must be used; `((a = :v))` is refused for its
redundant parentheses; an operand may not be compared with itself; a constant
given to `<`, `>` or `BETWEEN` must be a string, number or binary, and
`BETWEEN`'s constant bounds must be of one type and in order.

## Data

| DynamoDB | Stored as | |
|---|---|---|
| `S` `BOOL` `NULL` `M` `L` | string, boolean, null, object, array | |
| `N` | number (IEEE double) | **A number a double cannot hold exactly is refused**, never rounded: up to 15 significant digits always fit, 16 or 17 when they survive the round trip. Numbers are returned in plain notation, as DynamoDB returns them. Arithmetic (`SET a = a + :v`, `ADD`) is decimal: `0.1 + 0.2` is `0.3`. |
| `B` | base64 text inside the item | Costs nothing extra on disk (block compression undoes the expansion) and a third more in memory. |
| `SS` `NS` `BS` | a marked array inside the item | Returned in order (strings and binaries by byte, numbers by value); DynamoDB leaves the order undefined. `ADD` and `DELETE` work on them, as do `contains`, `size`, `=` and `attribute_type`. An operation on a set builds the item, so it costs what the item costs. |

Items are stored as plain JSON, in one canonical form, so that every front-end
reads the same bytes. An item may be up to `docstore.max_item_bytes` (1 MB by
default) as stored; DynamoDB's own limit is 400 KB.

Key attributes are strings, numbers or binaries. A numeric range key sorts
numerically, a string one by UTF-8 bytes and a binary one by unsigned byte, as
in DynamoDB.

## Consistency, order and paging

- **Every read is strongly consistent**, including a read through an index:
  index entries are written in the same atomic batch as the item, on the same
  shard. `ConsistentRead: true` on an index is still refused, as DynamoDB
  refuses it, so that code written here also runs there.
- A table lives on every shard, split by partition key. `Query` on a table goes
  to the one shard that owns the partition. `Scan`, and `Query` or `Scan` on an
  index, ask every shard and merge.
- **A `Scan` returns items in this server's key order**, not DynamoDB's (which
  is by an internal hash). Neither is specified; both are stable, and a
  `LastEvaluatedKey` resumes exactly.
- A page ends at `Limit` or after 1 MB of items examined. It may also end early
  when shards answer unevenly — always with a `LastEvaluatedKey`, so a client
  that pages (as every SDK paginator does) sees no difference.

## Indexes

Global secondary indexes are declared in `CreateTable`, or added and removed
later with `UpdateTable` (one change per call). Adding one indexes the existing
items before the call returns. Only `ProjectionType: ALL` is supported.

An index entry is a pointer to its item, checked on every read: a stale entry
costs a read and can never produce a wrong answer.

## Transactions

`TransactWriteItems` is all-or-nothing across any tables and partitions, with
a reason per action when it is cancelled (`CancellationReasons`), and the old
item where `ReturnValuesOnConditionCheckFailure: ALL_OLD` asks for it.

Writers are serialised by per-partition locks taken in one global order. A
transaction confined to one shard is a single atomic batch. One that spans
shards writes a durable intent first; if the server stops between the intent
and the last shard's write, start-up completes the transaction before serving.

`ClientRequestToken` is accepted and ignored: a retried transaction is
evaluated again (and typically cancelled by its own conditions).

## TTL

`UpdateTimeToLive` names an attribute holding epoch seconds. **From the second
it expires, an item does not exist** — not for reads, not for conditions
(`attribute_not_exists` succeeds), not for updates (which start from nothing).
A sweep removes expired items and their index entries once a minute. DynamoDB
may return an expired item for up to two days; code that defends against that
keeps working. As in DynamoDB, a value more than five years in the past is not
treated as a deadline.

## Errors

DynamoDB's names and shapes, HTTP 400:

```json
{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","message":"The conditional request failed"}
```

`ValidationException`, `ResourceNotFoundException`, `ResourceInUseException`,
`ConditionalCheckFailedException` (with `Item` when asked),
`TransactionCanceledException` (with `CancellationReasons`),
`LimitExceededException`, `SerializationException`, `UnknownOperationException`.
An internal failure is HTTP 500 `InternalServerError`.

## Differences from DynamoDB

Deliberate, and each one either stronger than DynamoDB or refused by name:

| | DynamoDB | Here |
|---|---|---|
| Numbers | 38-digit decimal | doubles; an inexact value is refused |
| Index reads | eventually consistent | strongly consistent |
| TTL | deleted within days | gone at the deadline |
| Scan order | internal hash | key order |
| `UPDATED_OLD` / `UPDATED_NEW` on a nested path | the updated attributes | the whole top-level attribute (what DynamoDB Local returns; a superset of the nested part) |
| Item size limit | 400 KB | `docstore.max_item_bytes` (1 MB) |
| Capacity, throttling | provisioned or on demand | none; `ProvisionedThroughput` and `BillingMode` are accepted and ignored |
| `ItemCount`, `TableSizeBytes` | updated every six hours | always 0 |

Refused with a `ValidationException` that names the feature: local secondary indexes; index
projections other than `ALL`; streams; parallel scan (`Segment`);
`TransactGetItems`; PartiQL (`ExecuteStatement` and friends);
`ReturnConsumedCapacity` and `ReturnItemCollectionMetrics` other than `NONE`;
the legacy parameters (`Expected`, `AttributeUpdates`, `KeyConditions`,
`QueryFilter`, `ScanFilter`, `ConditionalOperator`). `AttributesToGet` is
supported where no expression is used beside it, as in DynamoDB; dynamoose sends
it in `BatchGetItem`.

A few key-validation messages follow DynamoDB's wording where DynamoDB Local
words them differently ("Missing the key pk in the item").

## Throughput and durability

What bounds the requests a server answers per second depends on which
durability mode it runs in (`[docstore] wal_sync_mode`, or
`TIMESTAR_DOCSTORE_WAL_SYNC_MODE`):

- **`always`** (the default): a write is acknowledged once it is on disk.
  Writers share fsync rounds — one round at a time, covering every write that
  arrived before it started, and waiting a moment for the writers the last
  round released — so write throughput per shard is about *the
  writers sharing a round ÷ the disk's `fdatasync` time*. It is bounded by the
  disk and by how many connections are writing, not by CPU: a disk that syncs
  in 3 to 4 ms gives each shard some 300 rounds a second, however many writes
  each carries.
- **`interval`**: a write is acknowledged once it is in the log's buffer and
  the log is synced every `wal_sync_interval_ms` (100 ms), so at most that
  much is lost in a crash. Writes are then bounded by CPU.

Reads never wait for the log in either mode.

Measured through real sockets with `dynamodb_http_load` on a development
machine (a server on two shards, 32 keep-alive connections, 5 KB items with one
index, client on the same host; the disk syncs in about 3.6 ms):

| Requests/s | `always` | `interval` |
|---|---|---|
| GetItem | 95,600 | 99,100 |
| PutItem | 4,760 | 56,500 |
| UpdateItem | 5,000 | 65,800 |
| 70% GetItem, 20% UpdateItem, 10% PutItem | 15,100 | 77,900 |

In `always` mode more connections mean fuller rounds: 128 connections give
14,700 puts a second and 35,700 of the mix on the same server. A median write
takes 6 to 7 ms here: two shards sync the same disk, which does one at a time.

The measurements are of 5 KB items; a request's cost is close to proportional
to the size of the item it carries or returns. Per request, on one core,
before the HTTP server and the kernel's share: `GetItem` 5 µs, `PutItem` 13 µs (the same per item in a `BatchWriteItem`),
`UpdateItem` of a few attributes 11 µs, a two-item transaction 20 to 30 µs (`./test/benchmark/table_benchmark -c 1` prints
the full table; `docs/table-api-plan.md` has it with what changed).

Requests that keep a shard's CPU cost low:

- `ProjectionExpression` naming top-level attributes: the reply is cut from
  the stored text, and costs what the selected attributes cost.
- `UpdateItem` with `SET` (constants, other attributes, `if_not_exists`, `+`
  and `-`), `ADD attribute :number` and `REMOVE attribute`, nested attributes
  of maps included, edits the stored text. `list_append` and list indexes
  build the item first, which costs two to three times as much.
- Conditions and filters that compare an attribute with a number, a string or
  a boolean (`BETWEEN`, `IN`, `begins_with` and `contains` on a string
  included), or test `attribute_exists` / `attribute_not_exists`, combined
  with `AND` / `OR` / `NOT`, are read from the stored text. `size()`,
  `attribute_type` and comparisons between two attributes build the item.
- Items sent as an SDK sends them (compact JSON, `JSON.stringify`'s escapes;
  whitespace between tokens is fine) are stored without being built.
  Anything else is stored correctly, by the slower route.

## Testing

- `./test/timestar_docstore_test -c 2 --gtest_filter='Table*'` — values,
  expressions, key layout, and the protocol against a sharded store (restarts,
  fan-out, transaction recovery, TTL with a controlled clock, a model test).
- `test_api/http_api_tests/dynamodb_api.test.js` — **the same requests sent to
  this server and to DynamoDB Local, answers compared**, including a seeded
  random workload:

  ```bash
  docker run -p 8011:8000 amazon/dynamodb-local -jar DynamoDBLocal.jar -inMemory -sharedDb
  TIMESTAR_DOCSTORE=1 DYNAMODB_LOCAL_URL=http://localhost:8011 npm test -- dynamodb_api
  DYNAMODB_SEED=7 DYNAMODB_STEPS=2500 ...   # widen the random search
  ```

- `test_api/dynamodb/dynamoose_smoke.js` — dynamoose and the AWS SDK v3 end to
  end; it must pass against both servers.
- `./test/benchmark/table_benchmark -c 1` — the operations iot-core's tables
  see, through the protocol: latency, CPU time and allocations per request,
  and requests per second with 64 in flight. `--sync always|interval`,
  `--profile FILE` (then `test/benchmark/symbolize_profile.py`).
- `./test/benchmark/dynamodb_http_load --port 8086 --workload mix` — requests
  per second through real sockets against a running server.
