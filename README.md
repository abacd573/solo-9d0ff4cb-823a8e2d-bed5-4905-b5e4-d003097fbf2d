# Gateway latency histogram with chain samples

FastAPI service that ingests gateway latency reports and tracer call chains in
**any arrival order** and serves a bucketed latency histogram where every
bucket carries the **full chain of its latest chain-bearing request**.

State is durable: every accepted report/chain is fsync-ed to a write-ahead
log before it is acknowledged, so a crashed container rebuilt over the same
volume comes back with the confirmed bucket counts, first-report order and
retained chains intact.

## Run

```bash
docker compose up --build      # http://localhost:8000/docs
```

Compose mounts the named volume `histogram-data` at `/data`, where the
write-ahead log lives. Rebuilding or replacing the container with the same
compose file (`docker compose kill`, `docker compose up -d`, …) keeps the
state; `docker compose down -v` deletes it.

Configuration (environment):

| variable | default | meaning |
|---|---|---|
| `HISTOGRAM_BUCKET_WIDTH_MS` | `100` | bucket width in milliseconds |
| `HISTOGRAM_MAX_CHAINS` | `100` | how many chains to retain (most recent) |
| `HISTOGRAM_DATA_DIR` | `/data` in the image, unset otherwise | write-ahead log directory; unset = memory-only |
| `HISTOGRAM_COMPACT_AFTER` | `1000` | max log records appended before the log is compacted |
| `HOST_PORT` | `8000` | host port mapped by Compose |

Without Docker: `pip install -r requirements.txt` then
`HISTOGRAM_DATA_DIR=/tmp/histogram uvicorn app.main:app --port 8000`
(omit the variable to run memory-only).

## API

| method | path | purpose |
|---|---|---|
| POST | `/reports` | one gateway report: `{route, duration_ms, trace_id}` |
| POST | `/chains` | one full chain: `{trace_id, payload}` (payload is opaque JSON) |
| GET | `/viz/buckets?route=/a&route=/b` | histogram for one or many routes (omit `route` for all) |
| POST | `/viz/query` | same, routes in a JSON body `{routes: [...]}` |
| GET | `/stats` | report/bucket/chain counters |
| GET | `/healthz` | liveness + configuration + `started_at` of this process |

`/docs` has all schemas, and the two query endpoints can be run from there.

## Semantics

* **Bucketing** — `bucket index = floor(duration_ms / width)` using `Decimal`,
  so exact boundaries (100ms → bucket 1) and sub-ms widths are not distorted by
  binary floating point.
* **Dedup** — the first report for a `trace_id` fixes its route, bucket and
  report order; later reports for the same trace are acked with
  `duplicate=true` and never counted. The dedup index is persisted, so this
  holds across container rebuilds.
* **Chain retention** — only the `HISTOGRAM_MAX_CHAINS` most recently received
  chains are kept (LRU by receipt order), in memory *and* on disk.
  Re-delivering a trace refreshes its payload and recency instead of consuming
  a second slot. Eviction only drops chains; **bucket counts are never
  decremented**. Receipt order survives restarts, so eviction continues from
  where the service left off.
* **Sample selection** — per bucket, among requests whose chain is *still
  retained*, the one with the latest **first report** wins; ties cannot occur
  because report sequence numbers are unique. Buckets with no surviving
  chain-bearing request return `sample: null` while keeping their count.
* **Atomic multi-route queries** — a query takes one snapshot (counters +
  per-bucket sample candidates) under the store lock, then renders outside it.
  Reports and evictions arriving mid-query are processed normally; the response
  reflects the instant of the snapshot. Queries never wait on disk I/O.

## Durability

* **Write-ahead log** — a mutation is appended to
  `$HISTOGRAM_DATA_DIR/histogram-wal.jsonl` and fsync-ed **before** it is
  applied in memory and before the service answers 202. A 202 therefore means
  the data survives `kill -9` / container loss. Duplicate reports mutate
  nothing and need no disk write; their data is already durable from the
  first report.
* **Failure → 503, nothing changes** — if the write fails, the response is
  `503` and bucket counts, the dedup index and chain retention are left
  untouched, so the same payload can simply be retried (a retried report that
  did get persisted before a crash is deduplicated, never double-counted).
* **Recovery** — startup replays the log and rebuilds the exact pre-crash
  state: counts, dedup records with first-report order, retained chains in
  receipt order, and the mutation version. A chain that arrived before the
  crash still matches its gateway report arriving after the rebuild. A torn
  final record (crash mid-append) is truncated automatically; it was never
  acknowledged.
* **Bounded chain bodies** — the log is compacted (atomic temp-file rename)
  whenever a chain body is evicted or refreshed, and at latest every
  `HISTOGRAM_COMPACT_AFTER` records, so persistent state retains only the
  `max_chains` most recent chain bodies. Compaction failure never fails a
  request — the mutation is already durable — and is retried later.

## Demo: crash recovery from /docs

1. `docker compose up --build`, open http://localhost:8000/docs.
2. **POST /reports** `{"route": "/checkout", "duration_ms": 150, "trace_id": "t1"}`,
   then **POST /chains** `{"trace_id": "t1", "payload": {"spans": [{"service": "orders"}]}}`.
3. **GET /viz/buckets** with `route=/checkout` → bucket 1, `count=1`, sample `t1`.
4. Rebuild the container: `docker compose kill histogram && docker compose up -d`
   (SIGKILL — no graceful shutdown). **GET /healthz** shows a new `started_at`.
5. **GET /viz/buckets** again → identical counts, sample and `snapshot_version`.
6. **POST /reports** with the old `trace_id` but a different route/duration,
   e.g. `{"route": "/other", "duration_ms": 999, "trace_id": "t1"}` →
   `duplicate: true`, original bucket, `bucket_count` still 1.
7. Chain-first across the crash: **POST /chains** `{"trace_id": "t9", ...}`
   *before* the rebuild, then **POST /reports** for `t9` *after* it → the
   sample attaches.

`scripts/demo_recovery.py` runs the same transcript end-to-end and checks it:

```bash
python scripts/demo_recovery.py http://127.0.0.1:8000 \
    --restart "docker compose kill histogram && docker compose up -d"
```

`scripts/demo.py` still drives the in-memory semantics (arrival orders,
eviction) against a running service.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Covers both arrival orders, duplicate reports, sample selection by
first-report order, eviction (including buckets losing their sample),
multi-route atomicity, a gated-slow-query test proving ingest/eviction
continue during a query, and the persistence behaviour: crash recovery of
counts/order/chains, dedup across restarts, chain-first matching after
rebuild, receipt-order eviction after recovery, log compaction and torn-tail
repair, and 503-with-retry on write failure.

## Notes / limits

* Single-process, single-writer: one uvicorn worker owns the log file.
  Horizontal scaling would need a shared store.
* The duplicate-suppression index keeps one small record per distinct trace
  ID, so memory *and* the compacted log grow with the number of *distinct*
  traces seen, not just with the retained chains.
* Compaction rewrites the full dedup index; with `HISTOGRAM_COMPACT_AFTER`
  records (default 1000) between compactions the write amplification stays
  bounded, and chain bodies on disk are always bounded by `max_chains`.
* Reports for traces whose chain is evicted stay counted, but those requests
  are no longer eligible as bucket samples.
* Rebuilding with a *different* bucket width re-buckets the recovered
  durations consistently; rebuilding with a smaller `max_chains` evicts the
  surplus chains during recovery. Rebuild with the original configuration to
  get the exact pre-crash view.
* The chain payload is stored verbatim; its size is bounded only by the HTTP
  request body limit of the server in front of it.
