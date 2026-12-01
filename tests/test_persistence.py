"""Persistence tests: crash recovery, dedup across restarts, write failures.

A "crash" is simulated by abandoning the store/app without any shutdown —
every acknowledged mutation has already been fsync-ed, so a fresh store over
the same data directory must rebuild the exact pre-crash state.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from app.config import Settings
from app.main import create_app
from app.persistence import WAL_FILENAME, PersistenceError, WalPersistence
from app.store import HistogramStore


def make_settings(data_dir: Path, **overrides: Any) -> Settings:
    kwargs: dict[str, Any] = {
        "bucket_width_ms": 100,
        "max_chains": 3,
        "data_dir": str(data_dir),
    }
    kwargs.update(overrides)
    return Settings(**kwargs)


async def make_client(settings: Settings, store: HistogramStore | None = None):
    """An ASGI client whose app has completed startup (incl. recovery)."""
    app = create_app(settings, store=store)
    transport = httpx.ASGITransport(app=app)
    client = httpx.AsyncClient(transport=transport, base_url="http://gw")
    await app.router.lifespan_context(app).__aenter__()
    return client, app


async def report(client, route: str, duration_ms: float, trace_id: str) -> httpx.Response:
    return await client.post(
        "/reports",
        json={"route": route, "duration_ms": duration_ms, "trace_id": trace_id},
    )


async def send_chain(client, trace_id: str, *services: str) -> httpx.Response:
    return await client.post(
        "/chains",
        json={
            "trace_id": trace_id,
            "payload": {
                "trace_id": trace_id,
                "spans": [{"service": s} for s in services] or [{"service": "gw"}],
            },
        },
    )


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


def wal_records(data_dir: Path) -> list[dict]:
    path = data_dir / WAL_FILENAME
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


# ------------------------------------------------------------------ recovery


async def test_recovery_restores_counts_order_and_chains(tmp_path):
    settings = make_settings(tmp_path)
    client, app = await make_client(settings)
    try:
        await report(client, "/checkout", 150, "t1")
        await report(client, "/checkout", 160, "t2")
        await report(client, "/search", 40, "s1")
        await send_chain(client, "t1", "gateway", "orders")
        await send_chain(client, "t2", "gateway", "inventory")
        before = await query(client, "/checkout", "/search")
        stats_before = (await client.get("/stats")).json()
    finally:
        await client.aclose()  # abandons the app like a crash would (no shutdown)

    # Rebuild the "container" over the same data directory.
    client2, app2 = await make_client(settings)
    try:
        after = await query(client2, "/checkout", "/search")
        assert after == before  # same instant: counts, samples, version
        stats_after = (await client2.get("/stats")).json()
        assert stats_after["unique_reports"] == stats_before["unique_reports"] == 3
        assert stats_after["chains_retained"] == stats_before["chains_retained"] == 2
        assert stats_after["version"] == stats_before["version"]

        # First-report order survived: t2 is still the latest chain-bearing
        # request of bucket 1, and its first_reported_seq was restored.
        sample = buckets_of(after, "/checkout")[0]["sample"]
        assert sample["trace_id"] == "t2"
        assert sample["first_reported_seq"] == 2
    finally:
        await client2.aclose()


async def test_resend_after_recovery_uses_first_report_and_stays_uncounted(tmp_path):
    settings = make_settings(tmp_path)
    client, _ = await make_client(settings)
    first = (await report(client, "/checkout", 150, "t1")).json()
    await client.aclose()

    client2, _ = await make_client(settings)
    try:
        # Resend the old trace ID with a *different* route and duration: the
        # original first report's route and bucket must be reused.
        resent = (await report(client2, "/other", 999, "t1")).json()
        assert resent["duplicate"] is True
        assert resent["counted"] is False
        assert resent["bucket"] == first["bucket"]
        assert resent["bucket_count"] == 1

        result = await query(client2, "/checkout")
        assert buckets_of(result, "/checkout")[0]["count"] == 1
        assert (await client2.get("/stats")).json()["unique_reports"] == 1
    finally:
        await client2.aclose()


async def test_chain_received_before_crash_matches_late_report(tmp_path):
    settings = make_settings(tmp_path)
    client, _ = await make_client(settings)
    # Chain arrives first; its gateway report is still in flight at crash time.
    await send_chain(client, "t9", "gateway", "payments")
    await client.aclose()

    client2, _ = await make_client(settings)
    try:
        # The late gateway report must still match the retained chain.
        await report(client2, "/checkout", 240, "t9")
        result = await query(client2, "/checkout")
        sample = buckets_of(result, "/checkout")[0]["sample"]
        assert sample["trace_id"] == "t9"
        assert [s["service"] for s in sample["chain"]["spans"]] == [
            "gateway",
            "payments",
        ]
    finally:
        await client2.aclose()


async def test_eviction_continues_in_receipt_order_after_recovery(tmp_path):
    settings = make_settings(tmp_path, max_chains=2)
    client, _ = await make_client(settings)
    for trace in ["c1", "c2"]:
        await report(client, "/checkout", 150, trace)
        await send_chain(client, trace, trace)
    await client.aclose()

    client2, _ = await make_client(settings)
    try:
        # Receipt order survived the rebuild: c1 is the oldest retained chain.
        accepted = (await send_chain(client2, "c3", "c3")).json()
        assert accepted["evicted_trace_id"] == "c1"
        accepted = (await send_chain(client2, "c4", "c4")).json()
        assert accepted["evicted_trace_id"] == "c2"
        assert accepted["retained"] == 2

        # Bucket counts were never decremented by the evictions.
        result = await query(client2, "/checkout")
        bucket = buckets_of(result, "/checkout")[0]
        assert bucket["count"] == 2
        assert bucket["sample"] is None  # c1/c2 chains are gone, c3/c4 unreported
    finally:
        await client2.aclose()


async def test_compaction_snapshot_and_events_replay_together(tmp_path):
    settings = make_settings(tmp_path, max_chains=2)
    client, _ = await make_client(settings)
    # Force one compaction (chain displacement), then append more events so
    # the log holds a state record followed by fresh event records.
    for trace in ["a", "b", "c"]:  # c evicts a -> compaction
        await send_chain(client, trace, trace)
    await report(client, "/checkout", 120, "r1")
    await send_chain(client, "r1", "r1")  # evicts b -> compaction again
    await report(client, "/checkout", 130, "r2")
    await client.aclose()

    client2, _ = await make_client(settings)
    try:
        stats = (await client2.get("/stats")).json()
        assert stats["unique_reports"] == 2
        assert stats["chains_retained"] == 2
        result = await query(client2, "/checkout")
        assert buckets_of(result, "/checkout")[0]["sample"]["trace_id"] == "r1"
    finally:
        await client2.aclose()


async def test_torn_tail_is_discarded_and_repaired(tmp_path):
    settings = make_settings(tmp_path)
    client, _ = await make_client(settings)
    await report(client, "/checkout", 150, "t1")
    await client.aclose()

    # Simulate a crash in the middle of an append: partial JSON at the tail.
    wal_path = tmp_path / WAL_FILENAME
    with open(wal_path, "ab") as handle:
        handle.write(b'{"type": "report", "trace_id": "torn", "rou')

    client2, _ = await make_client(settings)
    try:
        stats = (await client2.get("/stats")).json()
        assert stats["unique_reports"] == 1  # only the acked report survived
        # The log was truncated to the last complete record, so new appends
        # land right after it and recovery stays clean.
        await report(client2, "/checkout", 160, "t2")
    finally:
        await client2.aclose()

    client3, _ = await make_client(settings)
    try:
        assert (await client3.get("/stats")).json()["unique_reports"] == 2
    finally:
        await client3.aclose()


# ------------------------------------------------------- persistent retention


async def test_persistent_state_keeps_only_retained_chain_bodies(tmp_path):
    settings = make_settings(tmp_path, max_chains=2)
    client, _ = await make_client(settings)
    try:
        await send_chain(client, "keep-1", "svc-one")
        await send_chain(client, "keep-2", "svc-two")
        await send_chain(client, "gone", "svc-gone")  # displaces keep-1? no...
    finally:
        await client.aclose()
    # max_chains=2: "gone" evicts "keep-1" (oldest receipt).
    raw = (tmp_path / WAL_FILENAME).read_text()
    assert "svc-gone" in raw and "svc-two" in raw
    assert "svc-one" not in raw  # evicted body compacted away


async def test_refreshed_chain_body_replaces_old_body_on_disk(tmp_path):
    settings = make_settings(tmp_path)
    client, _ = await make_client(settings)
    try:
        await send_chain(client, "t1", "old-marker")
        await send_chain(client, "t1", "new-marker")  # refresh displaces old body
    finally:
        await client.aclose()
    raw = (tmp_path / WAL_FILENAME).read_text()
    assert "new-marker" in raw
    assert "old-marker" not in raw


async def test_compact_after_threshold_bounds_log_growth(tmp_path):
    settings = make_settings(tmp_path, compact_after=5)
    client, _ = await make_client(settings)
    try:
        for i in range(6):
            await report(client, "/r", 10, f"t{i}")
    finally:
        await client.aclose()
    records = wal_records(tmp_path)
    # Compaction fired at the 5th record: one state record + one event.
    assert [r["type"] for r in records] == ["state", "report"]
    assert len(records[0]["reports"]) == 5


# -------------------------------------------------------------- write failure


class FlakyPersistence(WalPersistence):
    """Persistence whose appends/compactions can be switched to fail."""

    def __init__(self, data_dir, **kwargs):
        super().__init__(data_dir)
        self.fail_appends = False

    def append(self, record):
        if self.fail_appends:
            raise PersistenceError("injected disk failure")
        return super().append(record)


@pytest.fixture
async def flaky(tmp_path):
    settings = make_settings(tmp_path)
    persistence = FlakyPersistence(tmp_path)
    store = HistogramStore(settings, persistence=persistence)
    client, app = await make_client(settings, store=store)
    try:
        yield client, persistence
    finally:
        await client.aclose()


async def test_failed_report_write_returns_503_and_changes_nothing(flaky):
    client, persistence = flaky
    persistence.fail_appends = True
    resp = await report(client, "/checkout", 150, "t1")
    assert resp.status_code == 503
    assert "safe to retry" in resp.json()["detail"]

    stats = (await client.get("/stats")).json()
    assert stats["unique_reports"] == 0
    assert stats["used_buckets"] == 0
    assert stats["version"] == 0

    # Retry after the disk recovers: counted exactly once.
    persistence.fail_appends = False
    assert (await report(client, "/checkout", 150, "t1")).status_code == 202
    assert (await report(client, "/checkout", 150, "t1")).json()["duplicate"] is True
    assert (await client.get("/stats")).json()["unique_reports"] == 1


async def test_failed_chain_write_returns_503_and_keeps_retention(flaky):
    client, persistence = flaky
    await send_chain(client, "ok", "ok")
    persistence.fail_appends = True
    resp = await send_chain(client, "bad", "bad")
    assert resp.status_code == 503

    stats = (await client.get("/stats")).json()
    assert stats["chains_retained"] == 1  # the failed chain took no slot
    assert stats["version"] == 1

    persistence.fail_appends = False
    accepted = (await send_chain(client, "bad", "bad")).json()
    assert accepted["retained"] == 2


async def test_duplicate_report_needs_no_disk_write(flaky):
    client, persistence = flaky
    await report(client, "/checkout", 150, "t1")
    persistence.fail_appends = True
    # A duplicate mutates nothing, so it is acknowledged even with the disk
    # failing — its data is already durable from the first report.
    resp = await report(client, "/checkout", 150, "t1")
    assert resp.status_code == 202
    assert resp.json()["duplicate"] is True


async def test_failed_write_does_not_corrupt_later_recovery(flaky, tmp_path):
    client, persistence = flaky
    await report(client, "/checkout", 150, "t1")
    persistence.fail_appends = True
    assert (await report(client, "/checkout", 160, "t2")).status_code == 503
    persistence.fail_appends = False
    await client.aclose()

    # The failed report left no trace in the log; recovery sees only t1.
    client2, _ = await make_client(make_settings(tmp_path))
    try:
        stats = (await client2.get("/stats")).json()
        assert stats["unique_reports"] == 1
        # t2 can be reported now and is counted as new.
        assert (await report(client2, "/checkout", 160, "t2")).json()[
            "duplicate"
        ] is False
    finally:
        await client2.aclose()


# ------------------------------------------------------------------ settings


async def test_persistence_settings_from_env(monkeypatch, tmp_path):
    monkeypatch.setenv("HISTOGRAM_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("HISTOGRAM_COMPACT_AFTER", "25")
    settings = Settings.from_env()
    assert settings.data_dir == str(tmp_path)
    assert settings.compact_after == 25

    monkeypatch.setenv("HISTOGRAM_COMPACT_AFTER", "0")
    with pytest.raises(ValueError):
        Settings.from_env()

    monkeypatch.setenv("HISTOGRAM_COMPACT_AFTER", "25")
    monkeypatch.setenv("HISTOGRAM_DATA_DIR", "   ")
    assert Settings.from_env().data_dir is None


async def test_memory_only_when_no_data_dir():
    store = HistogramStore(Settings(bucket_width_ms=100, max_chains=3))
    assert store.persistence_enabled is False
    await store.recover()  # no-op
    assert (await store.stats()).unique_reports == 0
