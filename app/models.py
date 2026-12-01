"""Pydantic request/response models for the public API."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Trace IDs are opaque gateway/tracker identifiers; bound the length so a
# malformed upstream payload cannot balloon memory.  Route names likewise.
MAX_ID_LENGTH = 256


class ReportIn(BaseModel):
    """A single gateway report: which route, how long it took, which trace."""

    model_config = ConfigDict(extra="forbid")

    route: str = Field(min_length=1, max_length=MAX_ID_LENGTH)
    duration_ms: float = Field(ge=0, allow_inf_nan=False)
    trace_id: str = Field(min_length=1, max_length=MAX_ID_LENGTH)

    @field_validator("route", "trace_id")
    @classmethod
    def _strip(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("must not be blank")
        return stripped


class ChainIn(BaseModel):
    """A full call chain delivered by the tracer.  ``payload`` is opaque."""

    model_config = ConfigDict(extra="forbid")

    trace_id: str = Field(min_length=1, max_length=MAX_ID_LENGTH)
    payload: dict[str, Any] | list[Any]

    @field_validator("trace_id")
    @classmethod
    def _strip(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("must not be blank")
        return stripped


class ReportAccepted(BaseModel):
    accepted: bool = True
    duplicate: bool
    trace_id: str
    counted: bool
    bucket: str | None
    bucket_count: int


class ChainAccepted(BaseModel):
    accepted: bool = True
    trace_id: str
    refreshed: bool
    retained: int
    evicted_trace_id: str | None


class BucketSample(BaseModel):
    """The latest chain-bearing request of a bucket, if one is still retained."""

    trace_id: str
    duration_ms: float
    first_reported_seq: int
    chain: dict[str, Any] | list[Any]


class BucketOut(BaseModel):
    index: int
    range_ms: tuple[float, float]
    count: int
    sample: BucketSample | None


class RouteBucket(BaseModel):
    route: str
    buckets: list[BucketOut]


class QueryResult(BaseModel):
    snapshot_version: int
    bucket_width_ms: float
    routes: list[RouteBucket]
    # Total buckets reported across the requested routes, and how many of
    # those carried a retained chain at snapshot time.
    total_buckets: int
    buckets_with_sample: int


class QueryIn(BaseModel):
    """Optional request body for ``POST /viz/query`` (large route lists)."""

    model_config = ConfigDict(extra="forbid")

    routes: list[str] = Field(min_length=1)

    @field_validator("routes")
    @classmethod
    def _no_blank_routes(cls, value: list[str]) -> list[str]:
        cleaned = [route.strip() for route in value]
        if any(not route for route in cleaned):
            raise ValueError("routes must not contain blank entries")
        return cleaned


class StatsOut(BaseModel):
    unique_reports: int
    used_buckets: int
    chains_retained: int
    max_chains: int
    bucket_width_ms: float
    version: int
    persistence_enabled: bool = False
