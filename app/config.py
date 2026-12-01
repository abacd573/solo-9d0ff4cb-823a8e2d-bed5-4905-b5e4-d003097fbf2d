"""Runtime configuration, read once from environment variables at startup."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass

BUCKET_WIDTH_ENV = "HISTOGRAM_BUCKET_WIDTH_MS"
MAX_CHAINS_ENV = "HISTOGRAM_MAX_CHAINS"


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


@dataclass(frozen=True, slots=True)
class Settings:
    """Immutable settings shared by the store and the API layer."""

    bucket_width_ms: float = 100.0
    max_chains: int = 100

    def __post_init__(self) -> None:
        if not math.isfinite(self.bucket_width_ms) or self.bucket_width_ms <= 0:
            raise ValueError("bucket_width_ms must be a positive finite number")
        if self.max_chains < 1:
            raise ValueError("max_chains must be >= 1")

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bucket_width_ms=_positive_float(BUCKET_WIDTH_ENV, 100.0),
            max_chains=_positive_int(MAX_CHAINS_ENV, 100),
        )
