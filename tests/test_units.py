"""Unit tests for bucketing math, duplicate identity, and validation."""

from __future__ import annotations

import pytest

from app.config import Settings
from app.store import HistogramStore


async def test_bucket_boundaries_are_decimal_exact():
    store = HistogramStore(Settings(bucket_width_ms=100, max_chains=10))
    cases = {
        0.0: 0,
        0.1: 0,
        99.999: 0,
        100.0: 1,  # exact boundary belongs to the upper bucket
        150.0: 1,
        200.0: 2,
    }
    for duration, expected in cases.items():
        assert store.bucket_index(duration) == expected
    assert store.bucket_bounds(1) == (100.0, 200.0)

    # Sub-millisecond width exercises the Decimal path: binary floats would
    # round 0.3 / 0.1 to 2.999... and put 0.3 in bucket 2.
    narrow = HistogramStore(Settings(bucket_width_ms=0.1, max_chains=10))
    assert narrow.bucket_index(0.1) == 1
    assert narrow.bucket_index(0.3) == 3
    assert narrow.bucket_bounds(3) == (0.3, 0.4)


async def test_settings_validate_environment(monkeypatch):
    monkeypatch.setenv("HISTOGRAM_BUCKET_WIDTH_MS", "250")
    monkeypatch.setenv("HISTOGRAM_MAX_CHAINS", "7")
    settings = Settings.from_env()
    assert settings.bucket_width_ms == 250
    assert settings.max_chains == 7

    monkeypatch.setenv("HISTOGRAM_MAX_CHAINS", "0")
    with pytest.raises(ValueError):
        Settings.from_env()

    monkeypatch.setenv("HISTOGRAM_MAX_CHAINS", "7")
    monkeypatch.setenv("HISTOGRAM_BUCKET_WIDTH_MS", "abc")
    with pytest.raises(ValueError):
        Settings.from_env()


async def test_non_finite_durations_rejected():
    with pytest.raises(ValueError):
        Settings(bucket_width_ms=float("nan"))
    with pytest.raises(ValueError):
        Settings(max_chains=0)
