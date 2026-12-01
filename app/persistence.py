"""Write-ahead log (WAL) persistence for the histogram store.

Layout
------
All durable state lives in one append-only file inside the data directory:

* ``histogram-wal.jsonl`` — one JSON record per line.  Three record types:

  - ``report``  — a counted gateway report (duplicates mutate nothing, so
    they are never logged),
  - ``chain``   — an accepted call chain (including re-deliveries, which
    refresh payload and recency),
  - ``state``   — a full snapshot written by compaction.  Replaying a
    ``state`` record resets the reconstructed state before later records
    are applied, so the file after compaction is exactly one snapshot plus
    the events that arrived afterwards.

Durability protocol
-------------------
Every mutation is appended and ``fsync``-ed *before* it is applied in memory
and before the client is acknowledged, so a 202 response implies the record
survives a process crash (including ``kill -9``).  A failed append raises
:class:`PersistenceError`; the in-memory state is then left untouched and the
client may retry.

Compaction rewrites the whole live state (dedup index + retained chains) to a
temporary file, fsyncs it, and atomically ``os.replace``-es it over the log,
followed by a directory fsync.  A crash at any point leaves either the old or
the new complete file — never a mixture — and chain bodies that were evicted
or refreshed disappear from disk once compaction succeeds.

Recovery
--------
:meth:`WalPersistence.load` replays the records in order.  A trailing
unparseable line is a torn write from a crash between append and fsync (the
mutation was never acknowledged); the file is truncated to the last complete
record and replay continues.  Corruption anywhere else is fatal and raises
:class:`PersistenceError` so the operator sees it instead of silently
starting from a partial history.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

WAL_FILENAME = "histogram-wal.jsonl"


class PersistenceError(Exception):
    """A durable write or a recovery step failed.

    Raised before any in-memory mutation is applied, so the operation that
    hit it changed nothing and can be retried by the caller.
    """


class WalPersistence:
    """Append-only JSON-lines log with atomic snapshot compaction.

    All methods are synchronous and perform blocking file I/O; the store
    calls them via ``asyncio.to_thread`` so the event loop is never stalled
    by an fsync.  Instances are not thread-safe on their own — the store
    serialises all mutations (and therefore all calls here) through its
    mutation lock.
    """

    def __init__(self, data_dir: str | os.PathLike[str]) -> None:
        self._dir = Path(data_dir)
        self._wal_path = self._dir / WAL_FILENAME
        self._tmp_path = self._dir / (WAL_FILENAME + ".tmp")

    # --------------------------------------------------------------- recover

    def load(self) -> list[dict[str, Any]]:
        """Read every record in the log, repairing a torn tail if present."""
        try:
            self._dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise PersistenceError(
                f"cannot create data directory {self._dir}: {exc}"
            ) from exc
        # A leftover temp file means a compaction crashed before the rename;
        # the main log is still authoritative, so the temp file is discarded.
        try:
            self._tmp_path.unlink(missing_ok=True)
        except OSError as exc:
            raise PersistenceError(
                f"cannot remove stale compaction temp file {self._tmp_path}: {exc}"
            ) from exc

        try:
            raw = self._wal_path.read_bytes()
        except FileNotFoundError:
            return []
        except OSError as exc:
            raise PersistenceError(f"cannot read {self._wal_path}: {exc}") from exc

        records: list[dict[str, Any]] = []
        lines = raw.splitlines(keepends=True)
        offset = 0
        for index, line in enumerate(lines):
            if not line.strip():
                offset += len(line)
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                if index == len(lines) - 1:
                    # Torn tail: the crash interrupted an append whose
                    # mutation was never acknowledged.  Drop the partial
                    # record; the client will retry it.
                    self._truncate(offset)
                    break
                raise PersistenceError(
                    f"corrupt WAL record at byte {offset} in {self._wal_path}"
                ) from exc
            if not isinstance(record, dict) or "type" not in record:
                raise PersistenceError(
                    f"malformed WAL record at byte {offset} in {self._wal_path}"
                )
            records.append(record)
            offset += len(line)
        return records

    def _truncate(self, size: int) -> None:
        try:
            with open(self._wal_path, "r+b") as handle:
                handle.truncate(size)
                os.fsync(handle.fileno())
        except OSError as exc:
            raise PersistenceError(
                f"cannot repair torn tail of {self._wal_path}: {exc}"
            ) from exc

    # ---------------------------------------------------------------- append

    def append(self, record: dict[str, Any]) -> None:
        """Append one record and fsync before returning.

        Raises :class:`PersistenceError` if the record is not durable; the
        caller must then leave its in-memory state unchanged.
        """
        line = _encode(record)
        try:
            existed = self._wal_path.exists()
            with open(self._wal_path, "ab") as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())
            if not existed:
                # Make the directory entry of the freshly created log durable.
                self._fsync_dir()
        except OSError as exc:
            raise PersistenceError(
                f"failed to persist {record.get('type', '?')} record: {exc}"
            ) from exc

    # -------------------------------------------------------------- compact

    def compact(self, state: dict[str, Any]) -> None:
        """Replace the whole log with one snapshot record, atomically."""
        line = _encode(state)
        try:
            with open(self._tmp_path, "wb") as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(self._tmp_path, self._wal_path)
            self._fsync_dir()
        except OSError as exc:
            raise PersistenceError(f"compaction failed: {exc}") from exc

    # ----------------------------------------------------------------- utils

    def _fsync_dir(self) -> None:
        fd = os.open(self._dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _encode(record: dict[str, Any]) -> bytes:
    return (
        json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        + b"\n"
    )
