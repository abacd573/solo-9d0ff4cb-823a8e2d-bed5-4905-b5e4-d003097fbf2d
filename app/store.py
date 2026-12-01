"""In-memory histogram store.

Concurrency model
-----------------
All state lives on the asyncio event loop and is guarded by a single ``asyncio.Lock``
that is never held across an ``await``.  Mutations (report/chain ingestion and
chain eviction) are therefore atomic and cheap.

A query is split in two phases:

1. Under the lock, take an immutable snapshot: a copy of the bucket counters
   relevant to the requested routes plus the latest chain-bearing request per
   bucket.  This is bounded work (at most ``max_chains`` chain look-ups plus a
   copy of the counters).
2. Outside the lock, build the response.  The event loop is yielded to
   periodically, so reports and chain evictions that arrive while the query is
   slow are processed normally.  Because the snapshot was taken atomically,
   the result still reflects one single instant.

Chain eviction only removes an entry from the chain cache; bucket counters are
never decremented by it.  A request therefore remains counted but stops being
eligible as a bucket's sample once its chain is gone.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Iterable

from .config import Settings

BucketKey = tuple[str, int]
ChainPayload = dict[str, Any] | list[Any]


@dataclass(frozen=True, slots=True)
class ReportRecord:
    seq: int
    route: str
    duration_ms: float
    bucket_index: int

    @property
    def bucket_key(self) -> BucketKey:
        return (self.route, self.bucket_index)


@dataclass(frozen=True, slots=True)
class ChainRecord:
    trace_id: str
    payload: ChainPayload
    receipt_seq: int


@dataclass(frozen=True, slots=True)
class SampleCandidate:
    trace_id: str
    duration_ms: float
    first_reported_seq: int
    chain: ChainPayload


@dataclass(frozen=True, slots=True)
class Snapshot:
    """State frozen at one instant, safe to render outside the lock."""

    version: int
    bucket_width_ms: float
    counts: dict[BucketKey, int]
    samples: dict[BucketKey, SampleCandidate]


@dataclass(frozen=True, slots=True)
class AddReportResult:
    trace_id: str
    duplicate: bool
    bucket_key: BucketKey | None
    bucket_count: int
    seq: int | None


@dataclass(frozen=True, slots=True)
class AddChainResult:
    trace_id: str
    refreshed: bool
    evicted_trace_id: str | None
    retained: int


@dataclass(frozen=True, slots=True)
class Stats:
    unique_reports: int
    used_buckets: int
    chains_retained: int
    max_chains: int
    bucket_width_ms: float
    version: int


class HistogramStore:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._width = Decimal(str(settings.bucket_width_ms))
        # Guards every structure below.  Held only for synchronous blocks.
        self._lock = asyncio.Lock()

        self._reports: dict[str, ReportRecord] = {}
        self._counts: dict[BucketKey, int] = {}
        self._chains: OrderedDict[str, ChainRecord] = OrderedDict()
        # Monotonic counters: report order (selection) and mutation version
        # (observability).  Both only ever increase.
        self._report_seq = 0
        self._receipt_seq = 0
        self._version = 0

    # ------------------------------------------------------------------ ingest

    async def add_report(
        self, route: str, duration_ms: float, trace_id: str
    ) -> AddReportResult:
        """Count one gateway report.

        The first report for a trace ID defines its route, bucket and report
        order.  Re-reports of the same trace ID are ignored entirely, so the
        request is counted exactly once.
        """
        bucket_index = self.bucket_index(duration_ms)
        bucket_key = (route, bucket_index)
        async with self._lock:
            existing = self._reports.get(trace_id)
            if existing is not None:
                return AddReportResult(
                    trace_id=trace_id,
                    duplicate=True,
                    bucket_key=existing.bucket_key,
                    bucket_count=self._counts.get(existing.bucket_key, 0),
                    seq=existing.seq,
                )
            self._report_seq += 1
            record = ReportRecord(
                seq=self._report_seq,
                route=route,
                duration_ms=duration_ms,
                bucket_index=bucket_index,
            )
            self._reports[trace_id] = record
            count = self._counts.get(bucket_key, 0) + 1
            self._counts[bucket_key] = count
            self._version += 1
            return AddReportResult(
                trace_id=trace_id,
                duplicate=False,
                bucket_key=bucket_key,
                bucket_count=count,
                seq=record.seq,
            )

    async def add_chain(self, trace_id: str, payload: ChainPayload) -> AddChainResult:
        """Keep the chain among the ``max_chains`` most recently received.

        A repeated chain for the same trace refreshes its payload and recency
        rather than consuming a second slot.  Evicting the oldest chain never
        touches bucket counters.
        """
        async with self._lock:
            refreshed = trace_id in self._chains
            if refreshed:
                del self._chains[trace_id]
            self._receipt_seq += 1
            self._chains[trace_id] = ChainRecord(
                trace_id=trace_id,
                payload=payload,
                receipt_seq=self._receipt_seq,
            )
            evicted_trace_id: str | None = None
            while len(self._chains) > self.settings.max_chains:
                evicted_trace_id, _ = self._chains.popitem(last=False)
            self._version += 1
            return AddChainResult(
                trace_id=trace_id,
                refreshed=refreshed,
                evicted_trace_id=evicted_trace_id,
                retained=len(self._chains),
            )

    # ------------------------------------------------------------------- query

    async def snapshot(self, routes: Iterable[str] | None = None) -> Snapshot:
        """Freeze state for the routes of interest, atomically.

        ``routes=None`` snapshots every route.  The chain candidates are
        resolved inside the lock so that a report arriving later cannot retro-
        actively attach itself to a chain that was already in the snapshot.
        """
        wanted = set(routes) if routes is not None else None
        async with self._lock:
            counts = {
                key: value
                for key, value in self._counts.items()
                if wanted is None or key[0] in wanted
            }
            samples: dict[BucketKey, SampleCandidate] = {}
            # At most ``max_chains`` entries: only chain-bearing traces can
            # contribute a sample, which is precisely the selection rule.
            for trace_id, chain in self._chains.items():
                report = self._reports.get(trace_id)
                if report is None:
                    continue
                if wanted is not None and report.route not in wanted:
                    continue
                current = samples.get(report.bucket_key)
                if current is None or report.seq > current.first_reported_seq:
                    samples[report.bucket_key] = SampleCandidate(
                        trace_id=trace_id,
                        duration_ms=report.duration_ms,
                        first_reported_seq=report.seq,
                        chain=chain.payload,
                    )
            return Snapshot(
                version=self._version,
                bucket_width_ms=self.settings.bucket_width_ms,
                counts=counts,
                samples=samples,
            )

    async def query(self, routes: Iterable[str] | None = None) -> Snapshot:
        """Take an atomic snapshot and then yield to the event loop.

        The yield happens after the snapshot is complete and before the caller
        renders it.  Ingestion and eviction that arrive during this window are
        processed normally; they are simply not part of the snapshot, so the
        rendered result still reflects one single instant.
        """
        snap = await self.snapshot(routes)
        await self.after_snapshot()
        return snap

    async def after_snapshot(self) -> None:
        """Extension point between snapshot and render, outside the lock.

        By default it merely yields once; tests override it to hold a query
        open while concurrently ingesting.  It must not touch store state.
        """
        await asyncio.sleep(0)

    async def render_yield_point(self) -> None:
        """Extension point used periodically while rendering many buckets."""
        await asyncio.sleep(0)

    # --------------------------------------------------------------- inspection

    async def stats(self) -> Stats:
        async with self._lock:
            return Stats(
                unique_reports=len(self._reports),
                used_buckets=len(self._counts),
                chains_retained=len(self._chains),
                max_chains=self.settings.max_chains,
                bucket_width_ms=self.settings.bucket_width_ms,
                version=self._version,
            )

    # ------------------------------------------------------------------- utils

    def bucket_bounds(self, bucket_index: int) -> tuple[float, float]:
        lower = Decimal(bucket_index) * self._width
        upper = Decimal(bucket_index + 1) * self._width
        return (float(lower), float(upper))

    def bucket_index(self, duration_ms: float) -> int:
        # Decimal arithmetic on the decimal spelling of the value puts exact
        # boundaries (e.g. 0.3 / 0.1) in the intended bucket instead of
        # suffering binary-float rounding (0.3 / 0.1 -> 2.999...).
        return int(Decimal(str(duration_ms)) // self._width)
