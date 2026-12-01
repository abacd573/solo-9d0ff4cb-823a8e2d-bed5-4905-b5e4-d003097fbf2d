"""End-to-end semantics tests, driven through the HTTP API with ASGI transport."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from app.config import Settings
from app.main import create_app


def chain(trace_id: str, *services: str, **extra: Any) -> dict[str, Any]:
    """A plausible tracer payload; the API treats it as opaque JSON."""
    return {
        "trace_id": trace_id,
        "spans": [
            {"service": svc, "duration_ms": 10 * (i + 1)}
            for i, svc in enumerate(services)
        ]
        or [{"service": "gateway", "duration_ms": 1}],
        **extra,
    }


@pytest.fixture
def settings() -> Settings:
    return Settings(bucket_width_ms=100, max_chains=3)


@pytest.fixture
async def client(settings: Settings):
    app = create_app(settings)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as ac:
        async with app.router.lifespan_context(app):
            yield ac


async def report(client, route: str, duration_ms: float, trace_id: str) -> dict:
    resp = await client.post(
        "/reports",
        json={"route": route, "duration_ms": duration_ms, "trace_id": trace_id},
    )
    assert resp.status_code == 202, resp.text
    return resp.json()


async def send_chain(client, trace_id: str, *services: str, **extra: Any) -> dict:
    resp = await client.post(
        "/chains",
        json={"trace_id": trace_id, "payload": chain(trace_id, *services, **extra)},
    )
    assert resp.status_code == 202, resp.text
    return resp.json()


async def query(client, *routes: str) -> dict:
    params = [("route", r) for r in routes]
    resp = await client.get("/viz/buckets", params=params)
    assert resp.status_code == 200, resp.text
    return resp.json()


def buckets_of(result: dict, route: str) -> list[dict]:
    for entry in result["routes"]:
        if entry["route"] == route:
            return entry["buckets"]
    raise AssertionError(f"route {route!r} missing from query result")


# ---------------------------------------------------------------- arrival order


async def test_report_then_chain_attaches_sample(client):
    await report(client, "/checkout", 150, "t1")
    await send_chain(client, "t1", "gateway", "orders", "payments")

    result = await query(client, "/checkout")
    buckets = buckets_of(result, "/checkout")
    assert [(b["index"], b["count"]) for b in buckets] == [(1, 1)]
    sample = buckets[0]["sample"]
    assert sample is not None
    assert sample["trace_id"] == "t1"
    assert sample["duration_ms"] == 150
    assert [s["service"] for s in sample["chain"]["spans"]] == [
        "gateway",
        "orders",
        "payments",
    ]


async def test_chain_then_report_attaches_sample(client):
    # The tracer can be first; the chain must still attach once the report
    # names the route and bucket.
    await send_chain(client, "t1", "gateway", "inventory")
    early = await query(client, "/checkout")
    assert buckets_of(early, "/checkout") == []  # no report yet -> no bucket

    await report(client, "/checkout", 240, "t1")
    result = await query(client, "/checkout")
    buckets = buckets_of(result, "/checkout")
    assert [(b["index"], b["count"]) for b in buckets] == [(2, 1)]
    sample = buckets[0]["sample"]
    assert sample["trace_id"] == "t1"
    assert sample["chain"]["trace_id"] == "t1"


async def test_chain_for_unknown_trace_is_retained_but_never_sampled(client):
    await send_chain(client, "orphan", "gateway")
    await report(client, "/checkout", 150, "t1")

    result = await query(client, "/checkout")
    assert buckets_of(result, "/checkout")[0]["sample"] is None
    stats = (await client.get("/stats")).json()
    assert stats["chains_retained"] == 1  # orphan occupies a slot
    assert stats["unique_reports"] == 1


# ---------------------------------------------------------------- duplicate reports


async def test_duplicate_report_counts_once_and_keeps_first_bucket(client):
    first = await report(client, "/checkout", 150, "t1")
    assert first["duplicate"] is False and first["counted"] is True
    assert first["bucket_count"] == 1

    second = await report(
        client, "/checkout", 999, "t1"
    )  # different bucket, same trace
    assert second["duplicate"] is True and second["counted"] is False
    assert second["bucket_count"] == 1
    assert second["bucket"] == first["bucket"]  # reports do not migrate

    await report(client, "/checkout", 999, "t2")
    result = await query(client, "/checkout")
    buckets = buckets_of(result, "/checkout")
    assert [(b["index"], b["count"]) for b in buckets] == [(1, 1), (9, 1)]


async def test_duplicate_report_after_chain_does_not_move_sample(client):
    await report(client, "/checkout", 150, "t1")
    await report(client, "/checkout", 150, "t2")
    await send_chain(client, "t1", "a")
    await send_chain(client, "t2", "b")
    # Re-report t2 at the same duration: not counted twice, and its first-report
    # sequence must not be bumped, so t2 stays the newest chain-bearing request.
    await report(client, "/checkout", 150, "t2")

    result = await query(client, "/checkout")
    sample = buckets_of(result, "/checkout")[0]["sample"]
    assert buckets_of(result, "/checkout")[0]["count"] == 2
    assert sample["trace_id"] == "t2"


# ---------------------------------------------------------------- sample selection


async def test_bucket_picks_latest_chain_bearing_request_by_first_report(client):
    # Three requests in bucket 1; only the first and third have retained chains.
    await report(client, "/checkout", 110, "t1")
    await report(client, "/checkout", 120, "t2")
    await report(client, "/checkout", 190, "t3")
    await send_chain(client, "t1", "a")
    await send_chain(client, "t3", "c")
    # t2 has no chain: the newest *chain-bearing* request is t3, not t2.

    result = await query(client, "/checkout")
    bucket = buckets_of(result, "/checkout")[0]
    assert bucket["count"] == 3
    assert bucket["sample"]["trace_id"] == "t3"
    assert bucket["sample"]["duration_ms"] == 190


async def test_latest_chain_bearing_is_earliest_report_among_survivors(client):
    # Chain arrival order is reversed relative to report order; selection
    # follows *first report* order, not chain arrival order.
    await report(client, "/checkout", 150, "early")
    await report(client, "/checkout", 160, "late")
    await send_chain(client, "late", "z")
    await send_chain(client, "early", "y")

    result = await query(client, "/checkout")
    assert buckets_of(result, "/checkout")[0]["sample"]["trace_id"] == "late"


async def test_bucket_without_any_chain_returns_null_sample(client):
    await report(client, "/search", 50, "t1")
    await report(client, "/search", 60, "t2")
    result = await query(client, "/search")
    bucket = buckets_of(result, "/search")[0]
    assert bucket["count"] == 2
    assert bucket["sample"] is None
    assert result["buckets_with_sample"] == 0


# ---------------------------------------------------------------- eviction


async def test_eviction_drops_chain_without_changing_counts(client):
    # max_chains=3: report four requests, oldest chain gets evicted.
    for i, trace in enumerate(["t1", "t2", "t3", "t4"], start=1):
        await report(client, "/checkout", 100 + i, trace)
    for trace in ["t1", "t2", "t3", "t4"]:
        await send_chain(client, trace, trace)
    last = await send_chain(client, "t5", "t5")  # orphan chain, evicts t2
    assert last["evicted_trace_id"] == "t2"
    assert last["retained"] == 3

    result = await query(client, "/checkout")
    bucket = buckets_of(result, "/checkout")[0]
    # Counts are untouched by eviction: four distinct reports counted.
    assert bucket["count"] == 4
    # t2's chain is gone, so the newest surviving chain-bearing request wins.
    assert bucket["sample"]["trace_id"] == "t4"
    stats = (await client.get("/stats")).json()
    assert stats["unique_reports"] == 4
    assert stats["chains_retained"] == 3


async def test_eviction_can_empty_a_bucket_sample(client):
    await report(client, "/checkout", 150, "only")
    await send_chain(client, "only", "a")
    for trace in ["x1", "x2", "x3"]:
        await send_chain(client, trace, trace)  # pushes "only" out (max_chains=3)

    result = await query(client, "/checkout")
    bucket = buckets_of(result, "/checkout")[0]
    assert bucket["count"] == 1  # still counted
    assert bucket["sample"] is None


async def test_eviction_does_not_affect_other_buckets(client):
    await report(client, "/checkout", 150, "keep")
    await send_chain(client, "keep", "a")
    await report(client, "/search", 30, "noise1")
    await report(client, "/search", 40, "noise2")
    await send_chain(client, "noise1", "n1")
    await send_chain(client, "noise2", "n2")
    await send_chain(client, "keep", "a", "again")  # refresh: no eviction
    assert (await client.get("/stats")).json()["chains_retained"] == 3

    # max_chains=3; one more chain must evict "noise1" (oldest receipt), not
    # "keep" (recently refreshed).
    sent = await send_chain(client, "noise3", "n3")
    assert sent["evicted_trace_id"] == "noise1"

    result = await query(client, "/checkout", "/search")
    checkout_bucket = buckets_of(result, "/checkout")[0]
    assert checkout_bucket["count"] == 1
    assert checkout_bucket["sample"]["trace_id"] == "keep"
    search_sample = buckets_of(result, "/search")[0]["sample"]
    assert search_sample["trace_id"] == "noise2"


async def test_repeated_chain_refreshes_slot_instead_of_evicting(client):
    await report(client, "/checkout", 120, "t1")
    await send_chain(client, "t1", "t1")
    await send_chain(client, "x1", "x1")
    await send_chain(client, "x2", "x2")  # fills max_chains=3
    refreshed = await send_chain(client, "t1", "t1", "retry")
    assert refreshed["refreshed"] is True
    assert refreshed["evicted_trace_id"] is None
    assert refreshed["retained"] == 3

    # Latest chain payload wins for the same trace.
    result = await query(client, "/checkout")
    sample = buckets_of(result, "/checkout")[0]["sample"]
    assert sample["trace_id"] == "t1"
    assert [s["service"] for s in sample["chain"]["spans"]] == ["t1", "retry"]


# ---------------------------------------------------------------- multi-route / atomicity


async def test_multi_route_query_is_ordered_and_complete(client):
    await report(client, "/checkout", 150, "a")
    await report(client, "/search", 50, "b")
    await report(client, "/search", 250, "c")
    await send_chain(client, "c", "search-svc")

    result = await query(client, "/search", "/checkout", "/missing")
    assert [entry["route"] for entry in result["routes"]] == [
        "/search",
        "/checkout",
        "/missing",
    ]
    assert [b["index"] for b in buckets_of(result, "/search")] == [0, 2]
    assert [b["index"] for b in buckets_of(result, "/checkout")] == [1]
    assert buckets_of(result, "/missing") == []
    assert result["total_buckets"] == 3
    assert result["buckets_with_sample"] == 1


async def test_route_filter_excludes_other_routes_and_all_route_query_sees_all(client):
    await report(client, "/checkout", 150, "a")
    await report(client, "/search", 50, "b")

    only_checkout = await query(client, "/checkout")
    assert [e["route"] for e in only_checkout["routes"]] == ["/checkout"]

    everything = await query(client)
    assert sorted(e["route"] for e in everything["routes"]) == ["/checkout", "/search"]


async def test_blank_query_param_is_ignored(client):
    await report(client, "/checkout", 150, "a")
    await report(client, "/search", 50, "b")
    # A blank `?route=` (e.g. an unfilled form in /docs) must not create an
    # empty route; it degrades to "all routes".
    blank = await query(client, "")
    assert blank["routes"] == (await query(client))["routes"]
    assert [e["route"] for e in blank["routes"]] == ["/checkout", "/search"]


async def test_post_query_body_matches_get(client):
    await report(client, "/checkout", 150, "a")
    await send_chain(client, "a", "svc")
    got = await query(client, "/checkout")
    posted = await client.post("/viz/query", json={"routes": ["/checkout"]})
    assert posted.status_code == 200
    body = posted.json()
    assert body["snapshot_version"] == got["snapshot_version"]
    assert body["routes"] == got["routes"]
