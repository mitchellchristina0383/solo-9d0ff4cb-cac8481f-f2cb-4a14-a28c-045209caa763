# Gateway latency histogram with chain samples

FastAPI service that ingests gateway latency reports and tracer call chains in
**any arrival order** and serves a bucketed latency histogram where every
bucket carries the **full chain of its latest chain-bearing request**.

## Run

```bash
docker compose up --build      # http://localhost:8000/docs
```

Configuration (environment):

| variable | default | meaning |
|---|---|---|
| `HISTOGRAM_BUCKET_WIDTH_MS` | `100` | bucket width in milliseconds |
| `HISTOGRAM_MAX_CHAINS` | `100` | how many chains to retain (most recent) |
| `HOST_PORT` | `8000` | host port mapped by Compose |

Without Docker: `pip install -r requirements.txt` then
`uvicorn app.main:app --port 8000`.

## API

| method | path | purpose |
|---|---|---|
| POST | `/reports` | one gateway report: `{route, duration_ms, trace_id}` |
| POST | `/chains` | one full chain: `{trace_id, payload}` (payload is opaque JSON) |
| GET | `/viz/buckets?route=/a&route=/b` | histogram for one or many routes (omit `route` for all) |
| POST | `/viz/query` | same, routes in a JSON body `{routes: [...]}` |
| GET | `/viz/attribution?route=/a&bucket=1` | downstream wait attribution for one route + bucket number |
| POST | `/viz/attribution` | same attribution query with body `{route, bucket}` |
| GET | `/stats` | report/bucket/chain/attribution counters |
| GET | `/healthz` | liveness + configuration |

`/docs` has all schemas, and the two query endpoints can be run from there.
The attribution query is also reachable under the compatibility aliases
`/attribution`, `/viz/bucket-attribution`, `/viz/wait-attribution`,
`/viz/downstream-attribution`, `/viz/attributions` and
`/viz/downstream-waits` (same response; the GET parameter also accepts
`bucket_index` or `index` instead of `bucket`).

## Wait attribution (slow-bucket downstream ranking)

A chain payload may carry a gateway-recorded `downstream_spans` array of
direct downstream wait intervals on one shared millisecond clock:

```json
{
  "trace_id": "t1",
  "downstream_spans": [
    {"service": "gateway", "start_ms": 0, "end_ms": 12},
    {"service": "orders", "start_ms": 8, "end_ms": 25},
    {"service": "payments", "start_ms": 20, "end_ms": 30}
  ]
}
```

Each interval needs a non-empty string `service` and finite numeric
`start_ms`/`end_ms` with `start_ms < end_ms`.  The query
`GET /viz/attribution?route=/checkout&bucket=1` returns one snapshot (the
numbers below are the real partition of the intervals above: gateway is alone
on `[0,8)`, orders alone on `[12,20)`, payments alone on `[25,30)`, and the
two overlap stretches `[8,12)` + `[20,25)` total 9ms):

```json
{
  "route": "/checkout",
  "bucket_index": 1,
  "range_ms": [100.0, 200.0],
  "total_requests": 1,
  "attributable_requests": 1,
  "services": [
    {"service": "gateway", "exclusive_wait_ms": 8.0, "exclusive_ms": 8.0},
    {"service": "orders", "exclusive_wait_ms": 8.0, "exclusive_ms": 8.0},
    {"service": "payments", "exclusive_wait_ms": 5.0, "exclusive_ms": 5.0}
  ],
  "multi_service_overlap_ms": 9.0,
  "snapshot_version": 4,
  "index": 1,
  "count": 1,
  "bucket_count": 1,
  "attributable_count": 1,
  "overlap_ms": 9.0,
  "multi_overlap_ms": 9.0,
  "service_exclusive_ms": {"gateway": 8.0, "orders": 8.0, "payments": 5.0}
}
```

Canonical fields are `total_requests` (every report counted in the bucket),
`attributable_requests`, `services[].service` /
`services[].exclusive_wait_ms` (per-service **exclusive** wait totals,
longest first, name tie-break) and `multi_service_overlap_ms`.  The extra
keys (`index`, `count`, `bucket_count`, `request_count`, `attributable_count`,
`attributed_requests`, `overlap_ms`, `overlap_total_ms`, `multi_overlap_ms`,
`exclusive_by_service`, `service_exclusive_ms`,
`service_exclusive_wait_ms`, and each service's `exclusive_ms`) are
naming-compatibility aliases with identical values.

Overlap rules, evaluated per request with exact `Decimal` arithmetic and
summed across the bucket:

* overlapping intervals of the **same service** are merged, so a service is
  counted once for any wall-clock segment it covers;
* a segment covered by exactly one service adds to that service's exclusive
  total;
* a segment covered by two or more distinct services adds to the single
  `multi_service_overlap_ms` total (a three-service segment counts once, not
  three times); touching intervals (`end == other.start`) do not overlap.

Lifecycle rules:

* `downstream_spans: []` is a **valid** attribution: the request counts as
  attributable with zero downstream wait;
* a missing `downstream_spans` key, a non-array value, or any illegal
  interval is handled exactly like a chain: `/chains` still returns `202` and
  stores the chain, but the trace's previous attribution is withdrawn;
* re-delivering a trace replaces its attribution with the new body;
* attribution joins to the `/reports` record by `trace_id`, so either arrival
  order works and the route/bucket is fixed by the first report;
* once paired with a report, attribution is retained independently of chain
  retention — evicting the chain body (the bucket sample may become `null`)
  does **not** remove the attribution;
* a chain evicted by `HISTOGRAM_MAX_CHAINS` **before** its report exists takes
  its pending attribution with it; that trace must be re-delivered to become
  attributable (the re-delivery pairs immediately if the report has since
  arrived);
* each query takes an atomic snapshot at open time and aggregates outside the
  lock with periodic yields; reports and chains are acknowledged normally
  while a large bucket is summed.

## Semantics

* **Bucketing** — `bucket index = floor(duration_ms / width)` using `Decimal`,
  so exact boundaries (100ms → bucket 1) and sub-ms widths are not distorted by
  binary floating point.
* **Dedup** — the first report for a `trace_id` fixes its route, bucket and
  report order; later reports for the same trace are acked with
  `duplicate=true` and never counted.
* **Chain retention** — only the `HISTOGRAM_MAX_CHAINS` most recently received
  chains are kept (LRU by receipt order). Re-delivering a trace refreshes its payload
  and recency instead of consuming a second slot. Eviction only drops chains;
  **bucket counts are never decremented**.
* **Sample selection** — per bucket, among requests whose chain is *still
  retained*, the one with the latest **first report** wins; ties cannot occur
  because report sequence numbers are unique. Buckets with no surviving
  chain-bearing request return `sample: null` while keeping their count.
* **Atomic multi-route queries** — a query takes one snapshot (counters +
  per-bucket sample candidates) under the store lock, then renders outside it.
  Reports and evictions arriving mid-query are processed normally; the response
  reflects the instant of the snapshot. Snapshot capture is bounded by
  `max_chains` + bucket lookups, so the lock is never held for long.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Covers both arrival orders, duplicate reports, sample selection by first-report
order, eviction (including buckets losing their sample), multi-route atomicity,
and a gated-slow-query test proving ingest/eviction continue during a query.
`tests/test_wait_attribution.py` covers the attribution feature: overlap
partition math (same-service merge, two/three-service overlap, touching
intervals, Decimal boundaries), empty arrays, missing/illegal arrays
withdrawing the old attribution, retransmission replacement, eviction after
pairing (attribution kept while the sample is lost), eviction before pairing
plus re-delivery and later withdrawal, snapshot isolation for the
attribution endpoint, and concurrent ingest/query over 260 traces.

`scripts/demo.py` drives a running service through the two arrival orders and
eviction and prints the resulting histogram:

```bash
python scripts/demo.py http://127.0.0.1:8000
```

`scripts/verify_attribution_live.py` is an assertive live self-check for the
attribution scenarios (overlap, empty array, eviction/retransmit/withdraw)
against a Compose/uvicorn service:

```bash
docker compose up --build        # in one terminal
python scripts/verify_attribution_live.py http://127.0.0.1:8000
```

## Notes / limits

* State is in memory and single-process (no persistence, no cross-worker
  sharing); the container runs one uvicorn worker. Horizontal scaling would need
  a shared store.
* The duplicate-suppression index keeps one small record per distinct trace
  ID, so process memory grows with the number of *distinct* traces seen, not
  just with the retained chains.  The attribution index likewise keeps one
  validated interval tuple set per trace that delivered a usable
  `downstream_spans` array; paired attributions are intentionally retained
  after chain eviction, so it grows with attributable distinct traces.
* Reports for traces whose chain is evicted stay counted, but those requests
  are no longer eligible as bucket samples.  Their attribution, once paired,
  is still served by `/viz/attribution`.
* The chain payload is stored verbatim; its size is bounded only by the HTTP
  request body limit of the server in front of it.  Only the
  `downstream_spans` array is parsed for attribution.
