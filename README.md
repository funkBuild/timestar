# TimeStar

A high-performance time series database built with C++23 and the Seastar framework.

[![CI](https://github.com/funkBuild/timestar/actions/workflows/ci.yml/badge.svg)](https://github.com/funkBuild/timestar/actions/workflows/ci.yml)
[![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)

## Features

**Storage Engine**
- TSM (Time-Structured Merge) files with tiered compaction
- Write-ahead log for crash recovery
- In-memory buffer for fast recent reads
- Per-measurement retention policies with downsampling

**Data Types & Compression**
- Float, integer, boolean, and string value types
- ALP + Gorilla XOR float compression (~44% better than XOR alone)
- Simple8b integer compression
- zstd string compression
- XOR delta-of-delta timestamp compression

**Query System**
- 11 aggregation methods (avg, min, max, sum, count, latest, first, median, stddev, stdvar, spread)
- Time-bucketed aggregation with flexible interval syntax
- Tag filtering with exact match, wildcards, and regex
- Group-by on arbitrary tag keys
- 40+ expression functions (math, transforms, rolling windows, cross-series, gap-fill, smoothing)
- Derived queries combining multiple sub-queries with formulas

**Analytics**
- Anomaly detection (basic rolling window, agile Holt-Winters, causal robust median/MAD)
- Forecasting (linear regression, seasonal autoregression, multi-seasonal STL)
- Confidence intervals and anomaly scoring

**Streaming**
- Real-time Server-Sent Events (SSE) subscriptions
- Multi-query streaming with cross-query formulas
- Optional historical backfill on connect

**Infrastructure**
- Shard-per-core via Seastar (lock-free, linear scaling)
- Per-shard NativeIndex metadata (custom LSM-tree, co-located with data)
- TOML configuration with Seastar tuning passthrough
- React dashboard frontend

## Quick Start

### Build

```bash
# Install dependencies (Ubuntu/Debian)
sudo apt install cmake g++-15 libssl-dev \
  libboost-all-dev liblz4-dev libgnutls28-dev libsctp-dev libhwloc-dev \
  libnuma-dev libpciaccess-dev libcrypto++-dev libxml2-dev xfslibs-dev \
  systemtap-sdt-dev libyaml-cpp-dev libxxhash-dev ragel

# Clone and build
git clone --recursive https://github.com/funkBuild/timestar.git
cd timestar
mkdir -p build && cd build
cmake ..
make -j$(nproc)
```

#### CMake presets

With CMake ≥ 3.25 you can use the bundled presets instead of the classic flow
above (the `release` preset uses the same `build/` directory, so both flows are
interchangeable):

```bash
cmake --preset release          # configure (build/)
cmake --build --preset release  # build
ctest --preset release          # run tests

# Other presets: debug (build-debug/), relwithdebinfo (build-relwithdebinfo/),
# asan (build-asan/, ASan + UBSan for both TimeStar and Seastar)
cmake --preset debug && cmake --build --preset debug
```

#### Build options

| Option | Default | Description |
| --- | --- | --- |
| `TIMESTAR_BUILD_TESTS` | `ON` | Build the C++ test executables (`test/`) |
| `TIMESTAR_NATIVE_ARCH` | `OFF` | Compile for the host CPU (`-march=native`), including the benchmark targets. Off by default so binaries stay portable; SIMD hot paths use runtime dispatch via Google Highway either way |
| `TIMESTAR_ENABLE_LTO` | `OFF` | Enable interprocedural / link-time optimization |
| `TIMESTAR_WARNINGS_AS_ERRORS` | `OFF` | Treat compiler warnings as errors (`-Werror`); warning flags are centralized in `cmake/CompilerWarnings.cmake` |

```bash
# Example: CPU-pinned local benchmark build with warnings-as-errors
cmake -DTIMESTAR_NATIVE_ARCH=ON -DTIMESTAR_WARNINGS_AS_ERRORS=ON ..
```

#### Install

```bash
# Installs bin/timestar_http_server and share/timestar/timestar.toml.sample.
# --component timestar keeps embedded dependencies (glaze, roaring, zstd, ...)
# out of the install tree; a plain `cmake --install build` also runs their
# bundled install rules.
cmake --install build --component timestar --prefix /usr/local
```

### Run

```bash
./bin/timestar_http_server --port 8086
```

### Write Data

```bash
curl -X POST http://localhost:8086/write \
  -H "Content-Type: application/json" \
  -d '{
    "measurement": "temperature",
    "tags": {"location": "us-west", "sensor": "temp-01"},
    "fields": {"value": 23.5, "humidity": 65.0},
    "timestamp": 1704067200000000000
  }'
```

> **Note:** rewriting an identical measurement + tags + field + timestamp appends
> another point rather than overwriting (unlike InfluxDB's last-write-wins).
> See [docs/api-write.md](docs/api-write.md) for details.

### Query Data

```bash
curl -X POST http://localhost:8086/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "avg:temperature(value){location:us-west} by {sensor}",
    "startTime": 1704067200000000000,
    "endTime": 1704153600000000000,
    "aggregationInterval": "5m"
  }'
```

### Derived Query with Anomaly Detection

```bash
curl -X POST http://localhost:8086/derived \
  -H "Content-Type: application/json" \
  -d '{
    "queries": [{"query": "avg:temperature(value){location:us-west}", "name": "a"}],
    "formula": "anomalies(a, '\''basic'\'', 2)",
    "startTime": 1704067200000000000,
    "endTime": 1704153600000000000,
    "aggregationInterval": "5m"
  }'
```

## Configuration

Generate a default TOML config and customize it:

```bash
./bin/timestar_http_server --dump-config > timestar.toml
./bin/timestar_http_server --config timestar.toml
```

Key config sections: `[server]`, `[storage]`, `[http]`, `[index]`, `[engine]`, `[streaming]`, `[seastar]`. See [docs/architecture.md](docs/architecture.md) for details.

## API Overview

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/write` | [Ingest time series data](docs/api-write.md) |
| POST | `/query` | [Query with aggregation and filtering](docs/api-query.md) |
| POST | `/derived` | [Derived queries, anomaly detection, forecasting](docs/api-derived.md) |
| POST | `/delete` | [Delete data by series, pattern, or time range](docs/api-delete.md) |
| GET | `/measurements` | [List measurements](docs/api-metadata.md) |
| GET | `/tags` | [Get tag keys and values](docs/api-metadata.md) |
| GET | `/fields` | [Get field names and types](docs/api-metadata.md) |
| GET | `/cardinality` | [Estimate series cardinality (HLL)](docs/api-metadata.md) |
| POST | `/subscribe` | [SSE streaming subscriptions](docs/api-streaming.md) |
| GET | `/subscriptions` | [List active subscriptions](docs/api-streaming.md) |
| PUT/GET/DELETE | `/retention` | [Retention and downsampling policies](docs/api-retention.md) |
| GET | `/health` | [Health check](docs/api-health.md) |
| GET/PUT/DELETE | `/kv/...` | [Keyed tables with conditional writes](docs/api-kv.md) (document store, off by default) |
| POST/GET | `/docdb/...` | [Document collections, change feed, adaptive indexes](docs/api-docdb.md) (document store, off by default) |
| POST | `/dynamodb[/{ns}]` | [DynamoDB protocol endpoint](docs/api-dynamodb.md): tables, indexes, transactions, TTL for existing DynamoDB clients (document store, off by default) |

## Query Language

```
method:measurement(fields){scopes} by {groupKeys}
```

**Methods:** `avg`, `min`, `max`, `sum`, `count`, `latest`, `first`, `median`, `stddev`, `stdvar`, `spread`

**Scopes:** exact (`host:server-01`), wildcard (`host:server-*`), regex (`host:~server-[0-9]+`)

**Intervals:** `"5m"`, `"1h"`, `"30s"`, `"1.5d"` (units: ns, us, ms, s, m, h, d)

See [docs/query-language.md](docs/query-language.md) and [docs/expression-functions.md](docs/expression-functions.md).

## Project Structure

```
timestar/
├── lib/                    Core library
│   ├── core/              Engine orchestration
│   ├── storage/           TSM, WAL, MemoryStore
│   ├── encoding/          Compression (float, int, bool, string, timestamp)
│   ├── query/             Query parser, runner, aggregator, expressions
│   │   ├── anomaly/       Anomaly detection algorithms
│   │   ├── forecast/      Forecasting and STL decomposition
│   │   └── transform/     SIMD-optimized transform functions
│   ├── http/              HTTP API handlers
│   ├── index/             Per-shard NativeIndex (custom LSM-tree metadata) and the LSM store it runs on
│   ├── docstore/          Optional document store: keyed tables and document collections
│   ├── functions/         Arithmetic, interpolation, smoothing functions
│   ├── config/            TOML configuration
│   ├── retention/         Retention policy enforcement
│   └── utils/             Logging, signals
├── bin/                    Server and benchmark executables
├── test/                   C++ unit tests (Google Test)
├── test_api/               JavaScript API integration tests
├── frontend/               React dashboard
├── docs/                   Documentation
└── external/               Seastar submodule
```

## Testing

### C++ Unit Tests

```bash
cd build

# All tests (~2865+ tests across 194+ suites)
./test/timestar_unit_test

# Specific suite
./test/timestar_unit_test --gtest_filter="QueryParserTest.*"

# List all tests
./test/timestar_unit_test --gtest_list_tests
```

### API Integration Tests

```bash
# Start the server first
./bin/timestar_http_server --port 8086

# In another terminal
cd test_api && npm install && npm test
```

## Performance

Benchmarked against InfluxDB 2.7 with 100M points (10 fields, 10K batch size, 8 client threads):

| Cores | Insert (pts/sec) | vs InfluxDB | Query (total ms) | vs InfluxDB |
|------:|------------------:|------------:|------------------:|------------:|
| 1 | 21.49M | **24.0x** | 1,788 | **3.3x** |
| 4 | 33.46M | **10.0x** | 735 | **6.1x** |
| 12 | 35.09M | **6.6x** | 512 | **8.0x** |

Full results, methodology, and reproduction instructions: **[BENCHMARKS.md](BENCHMARKS.md)**

## License

[AGPL-3.0](LICENSE)
