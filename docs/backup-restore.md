# Backup and Restore

TimeStar includes built-in **zero-downtime online snapshots** and **native S3 backup/restore** (supporting AWS S3 and S3-compatible stores such as MinIO, Cloudflare R2, Ceph RGW, and LocalStack) directly inside the server binary.

## How Native Snapshots Work

1. **Per-shard consistent capture (no downtime, sub-millisecond critical section):**
   - Each shard syncs active WALs and performs a non-blocking memtable rotation (`<1 ms` critical section). Compaction is **never** blocked: active SSTables and rotated WALs are pinned against unlinking via a snapshot pin counter until hardlinking/copying completes outside all locks.
   - Immutable files (`*.tsm`, `*.sst`) are **hardlinked** (`O(1)`, zero extra disk copy) into `<snapshot_dir>/<snapshot_id>/` (falling back to async DMA copy across filesystems).
   - Mutable files (`MANIFEST`, active `*.wal`, `*.tombstone`, `shard_count.meta`, `placement.json`) are copied asynchronously via Seastar DMA I/O.
2. **Incremental content-addressed S3 uploads (low-priority background I/O):**
   - SHA-256 hashing and S3 uploads run inside a dedicated low-priority Seastar scheduling group (`ts_backup`, 100 shares) so backup CPU/TLS/I/O never starves foreground reads or writes.
   - Immutable files (`*.tsm`, `*.sst`) cache their SHA-256 by `(dev, ino, size, mtime)` across snapshots, eliminating repeated disk reads for unchanged files.
   - Immutable files are stored in S3 under `<prefix>/blobs/<sha256>` and deduplicated across snapshots via `HEAD` + an in-memory cache—only new or compacted files are ever uploaded.
   - Mutable files are uploaded under `<prefix>/snapshots/<snapshot_id>/<rel_path>`.
   - Files larger than `multipart_threshold_bytes` (default 32 MiB) automatically use S3 Multipart Upload.
   - `<prefix>/snapshots/<snapshot_id>/snapshot.json` is uploaded **last** as the atomic commit marker.
   - Required AWS IAM permissions: `s3:ListBucket` (on the bucket ARN, required for `HEAD` 404 responses and `latest` resolution) plus `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject`, and `s3:AbortMultipartUpload` (on `<bucket>/<prefix>/*`).
3. **Verified restore:**
   - Restoring from S3 streams files in parallel into a staging directory, verifying every file's SHA-256 digest on the fly before promoting into `server.data_dir`.
   - Because `shard_count.meta` and `placement.json` are preserved, restoring onto a host with a different CPU count automatically triggers TimeStar's `ShardRebalancer` on startup.

## S3 Configuration

### TOML (`timestar.toml`)

```toml
[backup]
# Local snapshot directory (default: <server.data_dir>/.snapshots).
# Keep on the same filesystem as server.data_dir for instant O(1) hardlinks.
snapshot_dir = ""
delete_local_after_upload = true

# Optional automatic periodic backups (seconds; 0 = disabled).
scheduled_interval_seconds = 3600
scheduled_retain_local = 1

[backup.s3]
bucket = "my-timestar-backups"
prefix = "prod/cluster-1"
region = "us-east-1"
# Leave endpoint empty for AWS S3. Set e.g. "http://minio:9000" for S3-compatible stores.
endpoint = ""
access_key_id = ""
secret_access_key = ""
session_token = ""
# Credential provider: "auto" (static -> ECS/Pod Identity -> EC2 IMDSv2 -> anonymous),
# "static", "ecs", "imds", or "anonymous".
credential_provider = "auto"
path_style = false
verify_tls = true
max_concurrency = 4
max_retries = 4
multipart_threshold_bytes = 33554432  # 32 MiB
multipart_part_bytes = 8388608        # 8 MiB
```

### Environment Variables

All settings can be configured via environment variables (env vars override `timestar.toml`):

- `TIMESTAR_BACKUP_SNAPSHOT_DIR`
- `TIMESTAR_BACKUP_DELETE_LOCAL_AFTER_UPLOAD`
- `TIMESTAR_BACKUP_SCHEDULED_INTERVAL_SECONDS`
- `TIMESTAR_BACKUP_SCHEDULED_RETAIN_LOCAL`
- `TIMESTAR_BACKUP_S3_BUCKET`
- `TIMESTAR_BACKUP_S3_PREFIX`
- `TIMESTAR_BACKUP_S3_REGION` (falls back to `AWS_REGION` / `AWS_DEFAULT_REGION`)
- `TIMESTAR_BACKUP_S3_ENDPOINT` (falls back to `AWS_ENDPOINT_URL_S3` / `AWS_ENDPOINT_URL`)
- `TIMESTAR_BACKUP_S3_ACCESS_KEY_ID` (falls back to `AWS_ACCESS_KEY_ID`)
- `TIMESTAR_BACKUP_S3_SECRET_ACCESS_KEY` (falls back to `AWS_SECRET_ACCESS_KEY`)
- `TIMESTAR_BACKUP_S3_SESSION_TOKEN` (falls back to `AWS_SESSION_TOKEN` when `AWS_ACCESS_KEY_ID` is used)
- `TIMESTAR_BACKUP_S3_CREDENTIAL_PROVIDER` (`auto`, `static`, `ecs`, `imds`, `anonymous`)
- `TIMESTAR_BACKUP_S3_PATH_STYLE`
- `TIMESTAR_BACKUP_S3_VERIFY_TLS`
- `TIMESTAR_BACKUP_S3_MAX_CONCURRENCY`
- `TIMESTAR_BACKUP_S3_MAX_RETRIES`
- `TIMESTAR_BACKUP_S3_MULTIPART_THRESHOLD_BYTES`
- `TIMESTAR_BACKUP_S3_MULTIPART_PART_BYTES`

### AWS Credential Provider Chain (ECS Task Roles, EKS Pod Identity & EC2 IMDSv2)

When `credential_provider = "auto"` (the default), TimeStar resolves credentials automatically in standard AWS SDK order—no static keys required on ECS or EC2:

1. **Static / Explicit credentials**: Per-request API `s3.*` fields, `timestar.toml`, `TIMESTAR_BACKUP_S3_*`, or `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`.
2. **ECS Task Role & EKS Pod Identity**:
   - `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` (`http://169.254.170.2<uri>`) — injected automatically by Amazon ECS (Fargate & EC2 launch types).
   - `AWS_CONTAINER_CREDENTIALS_FULL_URI` with optional `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` or `AWS_CONTAINER_AUTHORIZATION_TOKEN` — injected automatically by Amazon EKS Pod Identity (enforces HTTPS or loopback/AWS link-local hosts).
3. **EC2 Instance Profile (IMDSv2)**: Queries `http://169.254.169.254` (or `AWS_EC2_METADATA_SERVICE_ENDPOINT` / `AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE=IPv6`) using IMDSv2 session tokens unless `AWS_EC2_METADATA_DISABLED=true`.
4. **Anonymous**: Falls back to unsigned requests if no credentials are available.

Temporary credentials are cached on shard 0, coalesced across concurrent upload fibers, proactively refreshed 5 minutes before `Expiration` (with stale-while-valid fallback + cooldown during transient metadata outages), and reactively refreshed on `ExpiredToken` / `InvalidToken` responses—so long-running multipart uploads and scheduled backups rotate seamlessly.

On **ECS Fargate**, simply attach an IAM Task Role with S3 permissions and set:
```bash
TIMESTAR_BACKUP_S3_BUCKET=my-timestar-backups
TIMESTAR_BACKUP_S3_PREFIX=prod/cluster-1
TIMESTAR_BACKUP_SCHEDULED_INTERVAL_SECONDS=3600
AWS_REGION=us-east-1
```

## HTTP Backup API

All `/admin/snapshots` endpoints require the Bearer token when `[server] auth_enabled = true`.

### Create Snapshot (and Upload to S3)

Using configured S3 credentials:

```bash
curl -X POST http://localhost:8086/admin/snapshots \
  -H "Authorization: Bearer $TIMESTAR_AUTH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{}'
```

Providing S3 credentials per request (credentials are never logged or echoed in responses):

```bash
curl -X POST http://localhost:8086/admin/snapshots \
  -H "Authorization: Bearer $TIMESTAR_AUTH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "manual-2026-12-14",
    "components": ["tsdb", "docstore"],
    "flush": true,
    "upload": true,
    "wait": false,
    "delete_local": true,
    "s3": {
      "bucket": "my-timestar-backups",
      "prefix": "prod/cluster-1",
      "region": "us-east-1",
      "access_key_id": "AKIA...",
      "secret_access_key": "..."
    }
  }'
```

When `"wait": false`, TimeStar creates the local hardlink snapshot, starts the S3 upload in the background, and returns HTTP `202 Accepted` immediately. Poll progress with `GET /admin/snapshots/:id`.

### List and Inspect Snapshots

```bash
# Local and recent in-memory snapshots
curl http://localhost:8086/admin/snapshots \
  -H "Authorization: Bearer $TIMESTAR_AUTH_TOKEN"

# Include remote snapshots stored in S3
curl "http://localhost:8086/admin/snapshots?remote=true" \
  -H "Authorization: Bearer $TIMESTAR_AUTH_TOKEN"

# Inspect one snapshot / poll async upload progress
curl http://localhost:8086/admin/snapshots/manual-2026-12-14 \
  -H "Authorization: Bearer $TIMESTAR_AUTH_TOKEN"
```

### Delete Snapshot

```bash
# Remove local copy only
curl -X DELETE http://localhost:8086/admin/snapshots/manual-2026-12-14 \
  -H "Authorization: Bearer $TIMESTAR_AUTH_TOKEN"

# Remove local copy and S3 snapshot manifest/mutable files (shared blobs are preserved)
curl -X DELETE "http://localhost:8086/admin/snapshots/manual-2026-12-14?remote=true" \
  -H "Authorization: Bearer $TIMESTAR_AUTH_TOKEN"
```

## Restoring from S3

### Step-by-Step Procedure

1. **Stop TimeStar** if it is running against the target data directory.
   - `--restore-from-s3` acquires TimeStar's exclusive `DataDirLock` before writing to `server.data_dir` and will immediately exit with an error if another TimeStar process holds the lock.
2. **(Optional) Identify a snapshot ID** if you want a specific point-in-time snapshot rather than `latest`:
   - From a running server: `GET /admin/snapshots?remote=true`
   - Or directly in S3: `aws s3 ls s3://<bucket>/<prefix>/snapshots/`
3. **Run the one-shot CLI restore** into `server.data_dir` (`TIMESTAR_DATA_DIR`):

```bash
# Restore the newest completed snapshot into an empty data directory
TIMESTAR_DATA_DIR=/var/lib/timestar \
TIMESTAR_BACKUP_S3_BUCKET=my-timestar-backups \
TIMESTAR_BACKUP_S3_PREFIX=prod/cluster-1 \
AWS_REGION=us-east-1 \
AWS_ACCESS_KEY_ID=AKIA... \
AWS_SECRET_ACCESS_KEY=... \
timestar_http_server --restore-from-s3 latest --smp 1

# Point-in-time restore of a specific snapshot, overwriting an existing non-empty data directory
timestar_http_server \
  --config /etc/timestar/timestar.toml \
  --restore-from-s3 20261214T100000Z-a1b2c3d4 \
  --force \
  --smp 1
```

4. **Start TimeStar normally:**

```bash
timestar_http_server --config /etc/timestar/timestar.toml
```

### What `--restore-from-s3` Guarantees

- **Incomplete snapshots are ignored:** `"latest"` only considers snapshots whose atomic commit marker (`<prefix>/snapshots/<id>/snapshot.json`) exists in S3.
- **Non-destructive by default:** Refuses to overwrite an existing directory containing `shard_*`, `shard_count.meta`, or `placement.json` unless `--force` is passed.
- **Full SHA-256 verification before promotion:** All files (shared `<prefix>/blobs/<sha256>` objects and per-snapshot mutable files) are downloaded concurrently into `<data_dir>/.restore_staging_<id>` and SHA-256 verified on the fly. If any download fails or a checksum mismatches, staging is deleted and existing data is left untouched.
- **Automatic WAL replay & shard rebalancing:** Once `--restore-from-s3` exits with code `0`, starting `timestar_http_server` replays any active WAL files automatically. For time-series data, restoring onto a host with a different CPU/shard count automatically triggers `ShardRebalancer` using the restored `shard_count.meta`. If `[docstore] enabled = true`, start the restored server with the same shard count (`--smp`) as the source cluster.

### Docker / Kubernetes Restore Example

You can run the same one-shot command before starting the server container (for example, as a Kubernetes `initContainer` sharing the data volume):

```bash
docker run --rm \
  -v /var/lib/timestar:/data \
  -e TIMESTAR_DATA_DIR=/data \
  -e TIMESTAR_BACKUP_S3_BUCKET=my-timestar-backups \
  -e TIMESTAR_BACKUP_S3_PREFIX=prod/cluster-1 \
  -e AWS_REGION=us-east-1 \
  -e AWS_ACCESS_KEY_ID=AKIA... \
  -e AWS_SECRET_ACCESS_KEY=... \
  funkbuild/timestar:latest \
  --restore-from-s3 latest --smp 1
```

## S3 Bucket Layout

```text
s3://<bucket>/<prefix>/
  blobs/
    <sha256>                               # Content-addressed immutable *.tsm & *.sst files
  snapshots/
    <snapshot_id>/
      shard_0/0000000000.wal               # Active TSDB WAL (if non-empty)
      shard_0/tsm/0_1.tombstone            # Optional TSM tombstone sidecars
      shard_0/native_index/MANIFEST        # Clean v2 CRC-framed index manifest
      shard_0/native_index/wal/idx_*.wal   # Active index WAL (if non-empty)
      shard_0/docstore/MANIFEST            # Clean v2 CRC-framed docstore manifest (if enabled)
      shard_0/docstore/wal/idx_*.wal       # Active docstore WAL (if non-empty)
      shard_count.meta                     # Original shard count (for ShardRebalancer)
      placement.json                       # Original shard placement
      snapshot.json                        # Atomic commit manifest (uploaded LAST)
```

## Data Directory Structure

TimeStar stores data in per-shard directories under `[server] data_dir`:

```text
shard_0/
  0000000000.wal # TSDB write-ahead log segments
  tsm/           # Immutable compressed TSM files (.tsm) and optional .tombstone sidecars
  native_index/  # NativeIndex LSM store (MANIFEST, idx_*.sst, wal/idx_*.wal)
  docstore/      # Document store LSM (MANIFEST, idx_*.sst, wal/idx_*.wal; when [docstore] enabled)
shard_count.meta
placement.json
```

## Cold Backup (Offline Alternative)

If you prefer offline backups without S3:

1. Stop `timestar_http_server`.
2. Copy all `shard_*/` directories along with `shard_count.meta` and `placement.json`.
3. Restart `timestar_http_server`.
