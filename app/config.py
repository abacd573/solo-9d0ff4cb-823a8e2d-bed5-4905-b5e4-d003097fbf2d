"""Runtime configuration, read once from environment variables at startup."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass

BUCKET_WIDTH_ENV = "HISTOGRAM_BUCKET_WIDTH_MS"
MAX_CHAINS_ENV = "HISTOGRAM_MAX_CHAINS"
DATA_DIR_ENV = "HISTOGRAM_DATA_DIR"
COMPACT_AFTER_ENV = "HISTOGRAM_COMPACT_AFTER"


def _positive_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number, got {raw!r}")
    return value


def _positive_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"{name} must be >= 1, got {raw!r}")
    return value


def _optional_path(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return None
    return raw.strip()


@dataclass(frozen=True, slots=True)
class Settings:
    """Immutable settings shared by the store and the API layer."""

    bucket_width_ms: float = 100.0
    max_chains: int = 100
    # Directory of the write-ahead log.  ``None`` keeps the service
    # memory-only (no durability across restarts).
    data_dir: str | None = None
    # Append at most this many records before compacting the log, even when
    # no chain body has been displaced meanwhile.
    compact_after: int = 1000

    def __post_init__(self) -> None:
        if not math.isfinite(self.bucket_width_ms) or self.bucket_width_ms <= 0:
            raise ValueError("bucket_width_ms must be a positive finite number")
        if self.max_chains < 1:
            raise ValueError("max_chains must be >= 1")
        if self.compact_after < 1:
            raise ValueError("compact_after must be >= 1")
        if self.data_dir is not None and not self.data_dir.strip():
            raise ValueError("data_dir must not be blank")

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bucket_width_ms=_positive_float(BUCKET_WIDTH_ENV, 100.0),
            max_chains=_positive_int(MAX_CHAINS_ENV, 100),
            data_dir=_optional_path(DATA_DIR_ENV),
            compact_after=_positive_int(COMPACT_AFTER_ENV, 1000),
        )
