"""FastAPI application: ingestion, histogram query, and demo-friendly docs."""

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Query, Request

from .config import Settings
from .models import (
    BucketOut,
    BucketSample,
    ChainAccepted,
    ChainIn,
    QueryIn,
    QueryResult,
    ReportAccepted,
    ReportIn,
    RouteBucket,
    StatsOut,
)
from .persistence import PersistenceError
from .store import HistogramStore, Snapshot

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
* With ``HISTOGRAM_DATA_DIR`` set, every accepted report/chain is fsync-ed to
  a write-ahead log before it is acknowledged, and the state is rebuilt from
  the log on restart. A persistence failure answers 503 and changes nothing,
  so the same payload can be retried.

Configure via ``HISTOGRAM_BUCKET_WIDTH_MS`` (default 100),
``HISTOGRAM_MAX_CHAINS`` (default 100), ``HISTOGRAM_DATA_DIR`` (unset =
memory-only) and ``HISTOGRAM_COMPACT_AFTER`` (default 1000).
"""

PERSISTENCE_FAILURE = {
    503: {
        "description": (
            "The mutation could not be persisted. Counts, the dedup index and "
            "chain retention are unchanged; it is safe to retry the same payload."
        )
    }
}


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
        app.state.started_at = datetime.now(timezone.utc).isoformat()
        # Rebuild counts, the dedup index and retained chains from the
        # write-ahead log before the first request is served.
        await app.state.store.recover()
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
            "and is not counted again. With persistence enabled, a counted "
            "report is durable on disk before this endpoint returns."
        ),
        responses=PERSISTENCE_FAILURE,
    )
    async def add_report(payload: ReportIn, store: StoreDep) -> ReportAccepted:
        try:
            result = await store.add_report(
                payload.route, payload.duration_ms, payload.trace_id
            )
        except PersistenceError as exc:
            raise HTTPException(
                status_code=503,
                detail=(
                    "report could not be persisted; counts, dedup records and "
                    "chain retention are unchanged — safe to retry"
                ),
            ) from exc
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
            "delivery of the same trace refreshes it without using a second slot. "
            "With persistence enabled, the chain is durable on disk before "
            "this endpoint returns."
        ),
        responses=PERSISTENCE_FAILURE,
    )
    async def add_chain(payload: ChainIn, store: StoreDep) -> ChainAccepted:
        try:
            result = await store.add_chain(payload.trace_id, payload.payload)
        except PersistenceError as exc:
            raise HTTPException(
                status_code=503,
                detail=(
                    "chain could not be persisted; counts, dedup records and "
                    "chain retention are unchanged — safe to retry"
                ),
            ) from exc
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

    # ------------------------------------------------------------------- ops

    @app.get("/healthz", tags=["ops"], summary="Liveness and counters")
    async def healthz(request: Request, store: StoreDep) -> dict[str, Any]:
        stats = await store.stats()
        return {
            "status": "ok",
            "bucket_width_ms": stats.bucket_width_ms,
            "max_chains": stats.max_chains,
            "unique_reports": stats.unique_reports,
            "used_buckets": stats.used_buckets,
            "chains_retained": stats.chains_retained,
            "version": stats.version,
            "persistence_enabled": store.persistence_enabled,
            "data_dir": store.settings.data_dir,
            # Changes on every process start, so a demo can prove the
            # container was rebuilt while the state survived.
            "started_at": request.app.state.started_at,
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
            persistence_enabled=store.persistence_enabled,
        )

    return app


def _clean_routes(routes: list[str] | None) -> list[str] | None:
    """Trim query-string routes and drop blank ones; ``None`` means all routes."""
    if routes is None:
        return None
    cleaned = [route.strip() for route in routes if route.strip()]
    return cleaned or None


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
