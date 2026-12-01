"""In-memory histogram store with optional write-ahead-log durability.

Concurrency model
-----------------
All state lives on the asyncio event loop.  Two locks cooperate:

* ``_state_lock`` guards every state structure and is never held across an
  ``await``.  Mutations apply under it in one synchronous block, so queries
  always see a consistent state and never wait on disk I/O.
* ``_mutation_lock`` serialises the ingest pipeline (dedup check -> persist
  -> apply -> maybe compact).  Because mutations are serial, the check and
  the later apply cannot be interleaved by another mutation, while queries
  keep running against committed state in between.

A query is split in two phases:

1. Under the state lock, take an immutable snapshot: a copy of the bucket
   counters relevant to the requested routes plus the latest chain-bearing
   request per bucket.  This is bounded work (at most ``max_chains`` chain
   look-ups plus a copy of the counters).
2. Outside the lock, build the response.  The event loop is yielded to
   periodically, so reports and chain evictions that arrive while the query
   is slow are processed normally.  Because the snapshot was taken
   atomically, the result still reflects one single instant.

Chain eviction only removes an entry from the chain cache; bucket counters
are never decremented by it.  A request therefore remains counted but stops
being eligible as a bucket's sample once its chain is gone.

Durability model
----------------
When a :class:`~app.persistence.WalPersistence` is attached (``data_dir``
configured), every mutation is appended to the write-ahead log and fsync-ed
*before* it is applied in memory and before the caller is acknowledged.
If the append fails, :class:`~app.persistence.PersistenceError` propagates
and the in-memory state — bucket counts, the dedup index, chain retention —
is left exactly as it was, so the client can retry the same payload.

After a mutation is durable, the log is compacted when (a) the mutation
displaced a chain body (eviction or refresh) — so persistent state retains
only the ``max_chains`` most recently received chain bodies — or (b) the
number of appended records since the last compaction reached
``compact_after``.  Compaction rewrites the live state atomically; its
failure is logged and retried on a later mutation without failing the
request, because the mutation itself is already durable in the log.

:meth:`recover` replays the log at startup and rebuilds the exact pre-crash
state: bucket counts, the dedup index with first-report order, the mutation
version, and the retained chains in their original receipt order, so
eviction continues from where the service left off.
"""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Iterable

from .config import Settings
from .persistence import WalPersistence

logger = logging.getLogger(__name__)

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
    def __init__(
        self, settings: Settings, persistence: WalPersistence | None = None
    ) -> None:
        self.settings = settings
        self._width = Decimal(str(settings.bucket_width_ms))
        # Guards every structure below.  Held only for synchronous blocks.
        self._state_lock = asyncio.Lock()
        # Serialises the ingest pipeline so a mutation's dedup check, WAL
        # append, in-memory apply and compaction cannot interleave with
        # another mutation.  Queries never take this lock.
        self._mutation_lock = asyncio.Lock()

        if persistence is not None:
            self._persistence: WalPersistence | None = persistence
        elif settings.data_dir is not None:
            self._persistence = WalPersistence(settings.data_dir)
        else:
            self._persistence = None

        self._reports: dict[str, ReportRecord] = {}
        self._counts: dict[BucketKey, int] = {}
        self._chains: OrderedDict[str, ChainRecord] = OrderedDict()
        # Monotonic counters: report order (selection) and mutation version
        # (observability).  Both only ever increase.
        self._report_seq = 0
        self._receipt_seq = 0
        self._version = 0

        # Compaction bookkeeping; only touched under the mutation lock.
        self._records_since_compact = 0

    # ------------------------------------------------------------------ ingest

    async def add_report(
        self, route: str, duration_ms: float, trace_id: str
    ) -> AddReportResult:
        """Count one gateway report.

        The first report for a trace ID defines its route, bucket and report
        order.  Re-reports of the same trace ID are ignored entirely, so the
        request is counted exactly once.  A counted report is persisted
        before it is applied; if persistence fails nothing changes and the
        caller may retry.
        """
        bucket_index = self.bucket_index(duration_ms)
        bucket_key = (route, bucket_index)
        async with self._mutation_lock:
            async with self._state_lock:
                existing = self._reports.get(trace_id)
                if existing is not None:
                    # Already durable from the first report: no disk write
                    # is needed to acknowledge a duplicate.
                    return AddReportResult(
                        trace_id=trace_id,
                        duplicate=True,
                        bucket_key=existing.bucket_key,
                        bucket_count=self._counts.get(existing.bucket_key, 0),
                        seq=existing.seq,
                    )
                seq = self._report_seq + 1
                version = self._version + 1
            record = ReportRecord(
                seq=seq,
                route=route,
                duration_ms=duration_ms,
                bucket_index=bucket_index,
            )
            await self._persist(
                {
                    "type": "report",
                    "trace_id": trace_id,
                    "route": route,
                    "duration_ms": duration_ms,
                    "seq": seq,
                    "version": version,
                }
            )
            async with self._state_lock:
                count = self._apply_report_locked(trace_id, record, version)
            await self._after_mutation_locked(displaced_body=False)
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
        touches bucket counters.  The chain (and the retention change it
        causes) is persisted before it is applied; if persistence fails
        nothing changes and the caller may retry.
        """
        async with self._mutation_lock:
            async with self._state_lock:
                refreshed = trace_id in self._chains
                receipt_seq = self._receipt_seq + 1
                version = self._version + 1
            await self._persist(
                {
                    "type": "chain",
                    "trace_id": trace_id,
                    "payload": payload,
                    "receipt_seq": receipt_seq,
                    "version": version,
                }
            )
            async with self._state_lock:
                evicted_trace_id = self._apply_chain_locked(
                    trace_id, payload, receipt_seq, version
                )
                retained = len(self._chains)
            await self._after_mutation_locked(
                displaced_body=refreshed or evicted_trace_id is not None
            )
            return AddChainResult(
                trace_id=trace_id,
                refreshed=refreshed,
                evicted_trace_id=evicted_trace_id,
                retained=retained,
            )

    # ------------------------------------------------------------- durability

    @property
    def persistence_enabled(self) -> bool:
        return self._persistence is not None

    async def _persist(self, record: dict[str, Any]) -> None:
        """Append one record durably; raise before touching memory on failure."""
        if self._persistence is None:
            return
        await asyncio.to_thread(self._persistence.append, record)

    async def _after_mutation_locked(self, *, displaced_body: bool) -> None:
        """Compaction bookkeeping; called with the mutation lock held."""
        self._records_since_compact += 1
        if self._persistence is None:
            return
        if not (
            displaced_body
            or self._records_since_compact >= self.settings.compact_after
        ):
            return
        async with self._state_lock:
            state = self._snapshot_state_locked()
        try:
            await asyncio.to_thread(self._persistence.compact, state)
        except Exception as exc:  # noqa: BLE001 - compaction is best-effort
            # The mutation itself is already durable in the uncompacted log,
            # so the request must not fail.  The trigger condition stays true
            # and compaction is retried on a later mutation.
            logger.warning("WAL compaction failed, will retry later: %s", exc)
            return
        self._records_since_compact = 0

    def _snapshot_state_locked(self) -> dict[str, Any]:
        """Full durable state as one compaction record (state lock held)."""
        return {
            "type": "state",
            "version": self._version,
            "report_seq": self._report_seq,
            "receipt_seq": self._receipt_seq,
            "reports": [
                {
                    "trace_id": trace_id,
                    "route": record.route,
                    "duration_ms": record.duration_ms,
                    "seq": record.seq,
                }
                for trace_id, record in self._reports.items()
            ],
            "chains": [
                {
                    "trace_id": chain.trace_id,
                    "receipt_seq": chain.receipt_seq,
                    "payload": chain.payload,
                }
                for chain in self._chains.values()
            ],
        }

    async def recover(self) -> None:
        """Rebuild the pre-crash state by replaying the write-ahead log."""
        if self._persistence is None:
            return
        records = await asyncio.to_thread(self._persistence.load)
        async with self._state_lock:
            for record in records:
                kind = record.get("type")
                if kind == "state":
                    self._apply_state_locked(record)
                elif kind == "report":
                    self._replay_report_locked(record)
                elif kind == "chain":
                    self._replay_chain_locked(record)
                else:
                    logger.warning("ignoring unknown WAL record type %r", kind)
        if records:
            logger.info(
                "recovered %d reports, %d retained chains, version %d from %d WAL records",
                len(self._reports),
                len(self._chains),
                self._version,
                len(records),
            )

    # ---------------------------------------------------------- apply helpers
    # All *_locked helpers are synchronous and run with the state lock held.
    # They are shared by live mutations and by recovery replay so both paths
    # produce identical state.

    def _apply_report_locked(
        self, trace_id: str, record: ReportRecord, version: int
    ) -> int:
        self._reports[trace_id] = record
        key = record.bucket_key
        count = self._counts.get(key, 0) + 1
        self._counts[key] = count
        self._report_seq = max(self._report_seq, record.seq)
        self._version = max(self._version, version)
        return count

    def _apply_chain_locked(
        self, trace_id: str, payload: ChainPayload, receipt_seq: int, version: int
    ) -> str | None:
        """Insert or refresh a chain and evict; return the evicted trace ID."""
        if trace_id in self._chains:
            del self._chains[trace_id]
        self._chains[trace_id] = ChainRecord(
            trace_id=trace_id,
            payload=payload,
            receipt_seq=receipt_seq,
        )
        evicted_trace_id: str | None = None
        while len(self._chains) > self.settings.max_chains:
            evicted_trace_id, _ = self._chains.popitem(last=False)
        self._receipt_seq = max(self._receipt_seq, receipt_seq)
        self._version = max(self._version, version)
        return evicted_trace_id

    def _apply_state_locked(self, record: dict[str, Any]) -> None:
        """Reset to a compaction snapshot (recovery only)."""
        self._reports.clear()
        self._counts.clear()
        self._chains.clear()
        self._report_seq = 0
        self._receipt_seq = 0
        self._version = 0
        for entry in record["reports"]:
            self._replay_report_locked(entry)
        for entry in record["chains"]:
            self._replay_chain_locked(entry)
        self._report_seq = max(self._report_seq, int(record["report_seq"]))
        self._receipt_seq = max(self._receipt_seq, int(record["receipt_seq"]))
        self._version = max(self._version, int(record["version"]))

    def _replay_report_locked(self, record: dict[str, Any]) -> None:
        trace_id = record["trace_id"]
        if trace_id in self._reports:
            return  # duplicates were never logged; tolerate replay anyway
        duration_ms = float(record["duration_ms"])
        report = ReportRecord(
            seq=int(record["seq"]),
            route=record["route"],
            duration_ms=duration_ms,
            bucket_index=self.bucket_index(duration_ms),
        )
        # Snapshot entries carry no per-entry version; the enclosing state
        # record restores the counters afterwards.
        self._apply_report_locked(trace_id, report, int(record.get("version", 0)))

    def _replay_chain_locked(self, record: dict[str, Any]) -> None:
        self._apply_chain_locked(
            record["trace_id"],
            record["payload"],
            int(record["receipt_seq"]),
            int(record.get("version", 0)),
        )

    # ------------------------------------------------------------------- query

    async def snapshot(self, routes: Iterable[str] | None = None) -> Snapshot:
        """Freeze state for the routes of interest, atomically.

        ``routes=None`` snapshots every route.  The chain candidates are
        resolved inside the lock so that a report arriving later cannot retro-
        actively attach itself to a chain that was already in the snapshot.
        """
        wanted = set(routes) if routes is not None else None
        async with self._state_lock:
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
        async with self._state_lock:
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
