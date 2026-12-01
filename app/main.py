"""FastAPI application: ingestion, histogram query, and demo-friendly docs."""

from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Query, Request

from .attribution import aggregate_wait_attribution, decimal_to_ms
from .config import Settings
from .models import (
    AttributionOut,
    AttributionQueryIn,
    BucketOut,
    BucketSample,
    ChainAccepted,
    ChainIn,
    QueryIn,
    QueryResult,
    ReportAccepted,
    ReportIn,
    RouteBucket,
    ServiceAttributionOut,
    StatsOut,
)
from .store import AttributionSnapshot, HistogramStore, Snapshot

# How many buckets to render between event-loop yields inside one response.
# Keeps a wide query from monopolising the loop while it serialises itself.
RENDER_CHUNK = 256

DESCRIPTION = """
Ingests gateway latency reports (route, duration, trace ID) and tracer call
chains (full trace), in either arrival order, and serves a bucketed latency
histogram where each bucket carries the full chain of its latest
chain-bearing request.

* Reports are counted once per trace ID. Repeated reports are acknowledged but
  not re-counted.
* Only the last ``HISTOGRAM_MAX_CHAINS`` chains received are retained;
  eviction never changes bucket counts.
* A bucket's sample is the still-retained chain-bearing request with the
  *latest* first report; buckets with no surviving chain return null.
* One query may span several routes and always reflects a single instant.
* Reports and evictions keep working while a query is in flight.
* ``GET /viz/attribution?route=...&bucket=...`` ranks the downstream waits
  recorded in ``payload.downstream_spans`` for one bucket: per-service
  exclusive wait totals plus the multi-service overlap total. Attribution is
  paired to a report and survives chain-body eviction; chains evicted before
  pairing must be re-delivered.

Configure via ``HISTOGRAM_BUCKET_WIDTH_MS`` (default 100) and
``HISTOGRAM_MAX_CHAINS`` (default 100).
"""


def create_app(
    settings: Settings | None = None,
    store: HistogramStore | None = None,
    *,
    title: str = "Gateway Latency Histogram",
) -> FastAPI:
    resolved = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.store = store or HistogramStore(resolved)
        app.state.settings = resolved
        yield

    app = FastAPI(
        title=title,
        version="1.0.0",
        description=DESCRIPTION,
        lifespan=lifespan,
        openapi_tags=[
            {"name": "ingest", "description": "Reports and call chains from upstream."},
            {"name": "query", "description": "Bucketed latency histograms."},
            {"name": "ops", "description": "Health and counters."},
        ],
    )

    def get_store(request: Request) -> HistogramStore:
        return request.app.state.store

    StoreDep = Annotated[HistogramStore, Depends(get_store)]

    # ---------------------------------------------------------------- ingest

    @app.post(
        "/reports",
        response_model=ReportAccepted,
        status_code=202,
        tags=["ingest"],
        summary="Report one gateway request",
        description=(
            "Counts the request in the bucket for (route, duration). A second "
            "report with the same trace_id is acknowledged with `duplicate=true` "
            "and is not counted again."
        ),
    )
    async def add_report(payload: ReportIn, store: StoreDep) -> ReportAccepted:
        result = await store.add_report(
            payload.route, payload.duration_ms, payload.trace_id
        )
        bucket = None
        if result.bucket_key is not None:
            bucket = _bucket_label(result.bucket_key, store)
        return ReportAccepted(
            duplicate=result.duplicate,
            trace_id=result.trace_id,
            counted=not result.duplicate,
            bucket=bucket,
            bucket_count=result.bucket_count,
        )

    @app.post(
        "/chains",
        response_model=ChainAccepted,
        status_code=202,
        tags=["ingest"],
        summary="Deliver a full call chain",
        description=(
            "Retains the chain among the most recent `max_chains` received. "
            "Chains are accepted before or after their report. Repeat "
            "delivery of the same trace refreshes it without using a second slot."
        ),
    )
    async def add_chain(payload: ChainIn, store: StoreDep) -> ChainAccepted:
        result = await store.add_chain(payload.trace_id, payload.payload)
        return ChainAccepted(
            trace_id=result.trace_id,
            refreshed=result.refreshed,
            retained=result.retained,
            evicted_trace_id=result.evicted_trace_id,
        )

    # ----------------------------------------------------------------- query

    @app.get(
        "/viz/buckets",
        response_model=QueryResult,
        tags=["query"],
        summary="Histogram across one or more routes",
        description=(
            "Pass `route` repeatedly to cover several routes in one atomic "
            "snapshot, or omit it for all routes. Each bucket returns its count "
            "and the full chain of its latest still-retained request, or `null`."
        ),
    )
    async def query_buckets(
        store: StoreDep,
        route: Annotated[
            list[str] | None,
            Query(
                description="Route to include; repeat the parameter for several routes."
            ),
        ] = None,
    ) -> QueryResult:
        return await _render_query(store, _clean_routes(route))

    @app.post(
        "/viz/query",
        response_model=QueryResult,
        tags=["query"],
        summary="Histogram across one or more routes (JSON body)",
        description=(
            "Same atomic snapshot as GET /viz/buckets, but takes the route set "
            "in a JSON body for routes with characters awkward in a query string."
        ),
    )
    async def query_buckets_post(payload: QueryIn, store: StoreDep) -> QueryResult:
        return await _render_query(store, payload.routes)

    # --------------------------------------------------------- wait attribution

    attribution_description = """
Wait-attribution for **one route and bucket number** (`bucket` is the bucket
index shown by `/viz/buckets`).

Reads the gateway-recorded direct downstream intervals in each paired chain's
`payload.downstream_spans`:

```json
{"downstream_spans": [
  {"service": "gateway", "start_ms": 0, "end_ms": 12},
  {"service": "orders", "start_ms": 5, "end_ms": 20}
]}
```

Semantics:

* intervals share one millisecond clock, are finite, and satisfy
  `start_ms < end_ms`;
* overlapping intervals of the **same service** are merged and counted once;
* time covered by exactly one service is that service's
  `exclusive_wait_ms`; time covered by two or more services at once is the
  single `multi_service_overlap_ms`;
* `downstream_spans: []` is attributable with zero wait; a missing array or
  any illegal interval withdraws that trace's attribution;
* attribution is paired with the `/reports` record and survives chain-body
  eviction; chains evicted before pairing need re-delivery;
* the answer is a snapshot at query start; aggregation yields while reports
  and chains keep being acknowledged.

The response keeps the canonical fields (`total_requests`,
`attributable_requests`, `services[].exclusive_wait_ms`,
`multi_service_overlap_ms`) plus a few compact compatibility aliases.
"""

    @app.get(
        "/viz/attribution",
        response_model=AttributionOut,
        tags=["query"],
        summary="Downstream wait attribution for one route + bucket",
        description=attribution_description,
    )
    @app.get(
        "/viz/bucket-attribution",
        response_model=AttributionOut,
        include_in_schema=False,
    )
    @app.get(
        "/viz/wait-attribution",
        response_model=AttributionOut,
        include_in_schema=False,
    )
    @app.get(
        "/viz/downstream-attribution",
        response_model=AttributionOut,
        include_in_schema=False,
    )
    @app.get(
        "/viz/attributions",
        response_model=AttributionOut,
        include_in_schema=False,
    )
    @app.get(
        "/viz/downstream-waits",
        response_model=AttributionOut,
        include_in_schema=False,
    )
    @app.get(
        "/attribution",
        response_model=AttributionOut,
        include_in_schema=False,
    )
    async def get_attribution(
        store: StoreDep,
        route: Annotated[
            str,
            Query(
                min_length=1,
                description="Route name, exactly as posted to /reports.",
            ),
        ],
        bucket: Annotated[
            int | None,
            Query(
                ge=0,
                description="Bucket number (index from /viz/buckets).",
            ),
        ] = None,
        bucket_index: Annotated[
            int | None, Query(ge=0, include_in_schema=False)
        ] = None,
        index: Annotated[int | None, Query(ge=0, include_in_schema=False)] = None,
    ) -> AttributionOut:
        bucket_no = _resolve_bucket_number(bucket, bucket_index, index)
        route_name = route.strip()
        if not route_name:
            raise HTTPException(status_code=422, detail="route must not be blank")
        return await _render_attribution(store, route_name, bucket_no)

    @app.post(
        "/viz/attribution",
        response_model=AttributionOut,
        tags=["query"],
        summary="Downstream wait attribution (JSON body)",
        description=(
            "Same snapshot and aggregation as `GET /viz/attribution`, taking "
            "`{\"route\": ..., \"bucket\": ...}` in the request body."
        ),
    )
    async def post_attribution(
        payload: AttributionQueryIn, store: StoreDep
    ) -> AttributionOut:
        try:
            bucket_no = payload.resolved_bucket()
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return await _render_attribution(store, payload.route, bucket_no)

    # ------------------------------------------------------------------- ops

    @app.get("/healthz", tags=["ops"], summary="Liveness and counters")
    async def healthz(store: StoreDep) -> dict[str, Any]:
        stats = await store.stats()
        return {
            "status": "ok",
            "bucket_width_ms": stats.bucket_width_ms,
            "max_chains": stats.max_chains,
            "unique_reports": stats.unique_reports,
            "used_buckets": stats.used_buckets,
            "chains_retained": stats.chains_retained,
            "wait_attributions": stats.wait_attributions,
            "version": stats.version,
        }

    @app.get("/stats", response_model=StatsOut, tags=["ops"], summary="Store counters")
    async def stats(store: StoreDep) -> StatsOut:
        current = await store.stats()
        return StatsOut(
            unique_reports=current.unique_reports,
            used_buckets=current.used_buckets,
            chains_retained=current.chains_retained,
            max_chains=current.max_chains,
            bucket_width_ms=current.bucket_width_ms,
            version=current.version,
            wait_attributions=current.wait_attributions,
        )

    return app


def _clean_routes(routes: list[str] | None) -> list[str] | None:
    """Trim query-string routes and drop blank ones; ``None`` means all routes."""
    if routes is None:
        return None
    cleaned = [route.strip() for route in routes if route.strip()]
    return cleaned or None


def _resolve_bucket_number(*candidates: int | None) -> int:
    """Pick the bucket number from the supported query parameter spellings."""
    for value in candidates:
        if value is not None:
            return value
    raise HTTPException(
        status_code=422,
        detail="A non-negative 'bucket' (or 'bucket_index') query parameter is required.",
    )


async def _render_attribution(
    store: HistogramStore, route: str, bucket_index: int
) -> AttributionOut:
    """Render one frozen attribution snapshot into the public response."""
    snap: AttributionSnapshot = await store.attribution_query(route, bucket_index)
    # Aggregation runs outside the store lock and yields in chunks, so ingest
    # keeps being acknowledged while a large bucket is summed.
    summary = await aggregate_wait_attribution(snap.items)

    low, high = store.bucket_bounds(bucket_index)
    # The on-call question is "which downstream is waited on longest": rank
    # exclusive totals descending, with a stable name tie-break.
    ranked = sorted(
        summary.exclusive_by_service.items(),
        key=lambda item: (-item[1], item[0]),
    )
    services = [
        ServiceAttributionOut(
            service=service,
            exclusive_wait_ms=decimal_to_ms(total),
            exclusive_ms=decimal_to_ms(total),
        )
        for service, total in ranked
    ]
    service_exclusive_ms = {
        service: decimal_to_ms(total) for service, total in ranked
    }
    overlap_ms = decimal_to_ms(summary.multi_overlap_ms)
    attributable = summary.attributable_requests

    return AttributionOut(
        route=route,
        bucket_index=bucket_index,
        range_ms=(low, high),
        total_requests=snap.total_requests,
        attributable_requests=attributable,
        services=services,
        multi_service_overlap_ms=overlap_ms,
        snapshot_version=snap.version,
        # Compact compatibility aliases for alternative client naming.
        index=bucket_index,
        range=(low, high),
        count=snap.total_requests,
        bucket_count=snap.total_requests,
        request_count=snap.total_requests,
        attributable_count=attributable,
        attributed_requests=attributable,
        attributed_count=attributable,
        overlap_ms=overlap_ms,
        overlap_total_ms=overlap_ms,
        multi_overlap_ms=overlap_ms,
        service_exclusive_ms=service_exclusive_ms,
        exclusive_by_service=service_exclusive_ms,
        service_exclusive_wait_ms=service_exclusive_ms,
    )


def _bucket_label(key: tuple[str, int], store: HistogramStore) -> str:
    route, index = key
    low, high = store.bucket_bounds(index)
    return f"{route}:[{low:g},{high:g})ms"


async def _render_query(store: HistogramStore, routes: list[str] | None) -> QueryResult:
    """Render one atomic snapshot, yielding periodically for wide results."""
    snapshot: Snapshot = await store.query(routes)
    # Rendering happens outside the store lock; chunked yields let ingestion
    # proceed even while a large response is being assembled.
    if routes is None:
        ordered_routes = sorted({key[0] for key in snapshot.counts})
    else:
        # Preserve the caller's order, dropping duplicates, while still
        # listing every requested route (empty ones included).
        seen: set[str] = set()
        ordered_routes = []
        for route_name in routes:
            if route_name not in seen:
                seen.add(route_name)
                ordered_routes.append(route_name)

    route_outputs: list[RouteBucket] = []
    total_buckets = 0
    buckets_with_sample = 0
    rendered = 0
    for route_name in ordered_routes:
        buckets: list[BucketOut] = []
        for key in sorted(
            (k for k in snapshot.counts if k[0] == route_name), key=lambda k: k[1]
        ):
            count = snapshot.counts[key]
            sample = snapshot.samples.get(key)
            if sample is not None:
                buckets_with_sample += 1
            low, high = store.bucket_bounds(key[1])
            buckets.append(
                BucketOut(
                    index=key[1],
                    range_ms=(low, high),
                    count=count,
                    sample=(
                        BucketSample(
                            trace_id=sample.trace_id,
                            duration_ms=sample.duration_ms,
                            first_reported_seq=sample.first_reported_seq,
                            chain=sample.chain,
                        )
                        if sample is not None
                        else None
                    ),
                )
            )
            rendered += 1
            if rendered % RENDER_CHUNK == 0:
                await store.render_yield_point()
        total_buckets += len(buckets)
        route_outputs.append(RouteBucket(route=route_name, buckets=buckets))

    return QueryResult(
        snapshot_version=snapshot.version,
        bucket_width_ms=snapshot.bucket_width_ms,
        routes=route_outputs,
        total_buckets=total_buckets,
        buckets_with_sample=buckets_with_sample,
    )


app = create_app()
