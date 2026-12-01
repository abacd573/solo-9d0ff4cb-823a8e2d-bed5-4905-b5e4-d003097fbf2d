"""Concurrency and snapshot-isolation tests.

These exercise the requirement that a slow multi-route query reflects a single
instant while reports and chain evictions keep being processed concurrently.
"""

from __future__ import annotations

import asyncio

import httpx
import pytest

from app.config import Settings
from app.main import create_app
from app.store import HistogramStore


class GatedStore(HistogramStore):
    """Store whose query pauses after the snapshot, before rendering.

    ``entered`` fires once the snapshot is frozen; the query then waits on
    ``release``.  Mutations issued while the query is open therefore happen
    strictly after the snapshot was taken.
    """

    def __init__(self, settings: Settings) -> None:
        super().__init__(settings)
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def after_snapshot(self) -> None:
        self.entered.set()
        await self.release.wait()


@pytest.fixture
def settings() -> Settings:
    return Settings(bucket_width_ms=100, max_chains=2)


@pytest.fixture
async def gated_client(settings: Settings):
    store = GatedStore(settings)
    app = create_app(settings, store=store)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as ac:
        async with app.router.lifespan_context(app):
            yield ac, store


async def test_slow_query_does_not_block_ingest_and_reports_later_state(gated_client):
    client, store = gated_client
    await client.post(
        "/reports", json={"route": "/checkout", "duration_ms": 150, "trace_id": "t1"}
    )
    await client.post(
        "/chains",
        json={
            "trace_id": "t1",
            "payload": {"trace_id": "t1", "spans": [{"service": "a"}]},
        },
    )

    # Start a query and freeze it right after its snapshot.
    query_task = asyncio.create_task(
        client.get("/viz/buckets", params={"route": "/checkout"})
    )
    await asyncio.wait_for(store.entered.wait(), timeout=5)
    assert query_task.done() is False  # still open

    # While the query is held open, ingest more and evict t1's chain.
    for trace in ["t2", "t3"]:
        resp = await client.post(
            "/reports",
            json={"route": "/checkout", "duration_ms": 160, "trace_id": trace},
        )
        assert resp.status_code == 202
        assert resp.json()["duplicate"] is False
    await client.post("/chains", json={"trace_id": "t2", "payload": {"spans": []}})
    await client.post("/chains", json={"trace_id": "t3", "payload": {"spans": []}})
    # max_chains=2, so t1's chain has now been evicted.

    store.release.set()
    response = await asyncio.wait_for(query_task, timeout=5)
    assert response.status_code == 200
    body = response.json()

    # The in-flight query reflects the pre-ingest instant: one count, t1's chain.
    bucket = body["routes"][0]["buckets"][0]
    assert bucket["count"] == 1
    assert bucket["sample"]["trace_id"] == "t1"
    assert body["snapshot_version"] == 2  # one report + one chain

    # A fresh query sees the later instant: three counts, t3's chain, t1 evicted.
    fresh = (await client.get("/viz/buckets", params={"route": "/checkout"})).json()
    assert fresh["routes"][0]["buckets"][0]["count"] == 3
    assert fresh["routes"][0]["buckets"][0]["sample"]["trace_id"] == "t3"
    stats = (await client.get("/stats")).json()
    assert stats["chains_retained"] == 2


async def test_concurrent_ingest_while_many_queries_run(gated_client):
    """Interleaved queries and writes must never produce torn results."""
    client, store = gated_client
    assert store.settings.max_chains == 2

    async def writer(tag: str, n: int) -> None:
        for i in range(n):
            await client.post(
                "/reports",
                json={
                    "route": "/bulk",
                    "duration_ms": (i * 7) % 500,
                    "trace_id": f"{tag}-{i}",
                },
            )

    async def reader() -> list[dict]:
        held = await client.get("/viz/buckets", params={"route": "/bulk"})
        assert held.status_code == 200
        return held.json()["routes"][0]["buckets"]

    store.release.set()  # let every gated query through immediately
    await asyncio.gather(writer("a", 40), writer("b", 40), reader(), reader(), reader())

    final = (await client.get("/viz/buckets", params={"route": "/bulk"})).json()
    counts = [b["count"] for b in final["routes"][0]["buckets"]]
    assert sum(counts) == 80
    # offset = (i*7) % 500 for i in 0..39 peaks at 273, so buckets 0/1/2.
    assert len(final["routes"][0]["buckets"]) == 3
    assert all(count > 0 for count in counts)
