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


class AttributionQueryIn(BaseModel):
    """Request body for ``POST /viz/attribution``: one route + bucket number."""

    # Extra spellings of the bucket parameter are accepted so the POST body
    # mirrors the GET query aliases.
    model_config = ConfigDict(extra="ignore")

    route: str = Field(min_length=1, max_length=MAX_ID_LENGTH)
    bucket: int | None = Field(default=None, ge=0)
    bucket_index: int | None = Field(default=None, ge=0)
    index: int | None = Field(default=None, ge=0)

    @field_validator("route")
    @classmethod
    def _strip_route(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("must not be blank")
        return stripped

    def resolved_bucket(self) -> int:
        """First non-null bucket spelling; raises ``ValueError`` if absent."""
        for value in (self.bucket, self.bucket_index, self.index):
            if value is not None:
                return value
        raise ValueError("one of 'bucket', 'bucket_index' or 'index' is required")


class ServiceAttributionOut(BaseModel):
    """One service's exclusive downstream wait total in the bucket."""

    service: str
    # Canonical field: total milliseconds where this service was the only
    # downstream waited on by the request (same-service overlaps merged).
    exclusive_wait_ms: float
    # Compatibility alias carrying the same value for clients that use the
    # shorter naming.
    exclusive_ms: float


class AttributionOut(BaseModel):
    """Wait-attribution totals for a single (route, bucket) at one snapshot."""

    route: str
    bucket_index: int
    range_ms: tuple[float, float]
    # Every gateway report counted in the bucket (attributed or not).
    total_requests: int
    # Requests whose latest chain carried a valid downstream_spans array
    # (an empty array counts: the request had no downstream wait).
    attributable_requests: int
    # Per-service exclusive wait totals, longest first.
    services: list[ServiceAttributionOut]
    # Wall-clock ms spent waiting on >= 2 distinct services at once, summed
    # over requests (a segment with three services counts once).
    multi_service_overlap_ms: float
    snapshot_version: int

    # ---- Compatibility aliases (same values, alternate field names) ----
    index: int
    range: tuple[float, float]
    count: int
    bucket_count: int
    request_count: int
    attributable_count: int
    attributed_requests: int
    attributed_count: int
    overlap_ms: float
    overlap_total_ms: float
    multi_overlap_ms: float
    service_exclusive_ms: dict[str, float]
    exclusive_by_service: dict[str, float]
    service_exclusive_wait_ms: dict[str, float]


class StatsOut(BaseModel):
    unique_reports: int
    used_buckets: int
    chains_retained: int
    max_chains: int
    bucket_width_ms: float
    version: int
    wait_attributions: int = 0
