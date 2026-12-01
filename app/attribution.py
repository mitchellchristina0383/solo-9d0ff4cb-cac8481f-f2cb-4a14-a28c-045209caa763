"""Wait-attribution extraction and overlap aggregation.

The gateway may attach ``payload.downstream_spans`` to a chain: a list of
direct downstream wait intervals recorded on one shared millisecond clock::

    {"service": "orders", "start_ms": 12, "end_ms": 40.5}

Contract implemented here (see the feature request):

* every interval uses finite millisecond values on the same clock and has
  ``start_ms < end_ms``;
* a missing ``downstream_spans`` key, a non-list array, or any illegal
  interval makes the whole attribution of that trace invalid -- the chain is
  still accepted and the trace's previous attribution is withdrawn;
* an empty list is a *valid* attribution: the request is attributable and
  simply had no downstream wait;
* within one request, overlapping intervals of the **same service** are
  counted once (union of that service's intervals);
* wall-clock segments covered by exactly one distinct service accumulate that
  service's **exclusive** wait; segments covered by two or more distinct
  services accumulate the single **multi-service overlap** total (a segment
  with three services counts once, not three times).

All arithmetic uses ``Decimal`` on the JSON decimal spellings, matching the
bucket math: binary floats must not turn e.g. ``0.3 - 0.1`` into
``0.199999...`` in the reported totals.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Iterable

# Yield to the event loop after this many requests while aggregating, so a
# bucket holding a huge number of attributions cannot stall ingestion.
AGGREGATE_CHUNK = 256


@dataclass(frozen=True, slots=True)
class WaitInterval:
    """One validated downstream wait interval on the shared ms clock."""

    service: str
    start_ms: Decimal
    end_ms: Decimal


@dataclass(frozen=True, slots=True)
class AttributionSummary:
    """Aggregated totals for one (route, bucket) snapshot."""

    attributable_requests: int
    # Service name -> total exclusive wait (Decimal ms), sorted later by the
    # API layer for presentation.
    exclusive_by_service: dict[str, Decimal]
    multi_overlap_ms: Decimal


def parse_downstream_spans(
    payload: Any,
) -> tuple[tuple[WaitInterval, ...], bool]:
    """Extract and validate ``payload["downstream_spans"]``.

    Returns ``(intervals, valid)``.  ``valid=False`` means the body carries no
    usable array (key absent, payload not an object, wrong type, or any
    malformed interval); the store must withdraw the trace's prior
    attribution.  ``([], True)`` is the valid "no downstream wait" case.
    """
    if not isinstance(payload, dict):
        return (), False
    if "downstream_spans" not in payload:
        return (), False

    raw_spans = payload["downstream_spans"]
    if not isinstance(raw_spans, list):
        return (), False

    intervals: list[WaitInterval] = []
    for raw in raw_spans:
        if not isinstance(raw, dict):
            return (), False
        service = raw.get("service")
        start = raw.get("start_ms")
        end = raw.get("end_ms")

        if not isinstance(service, str):
            return (), False
        service = service.strip()
        if not service:
            return (), False

        # ``bool`` is a subclass of ``int`` in Python but ``true`` is not a
        # millisecond reading.
        if isinstance(start, bool) or isinstance(end, bool):
            return (), False
        if not isinstance(start, (int, float)) or not isinstance(end, (int, float)):
            return (), False

        start_dec = Decimal(str(start))
        end_dec = Decimal(str(end))
        if not start_dec.is_finite() or not end_dec.is_finite():
            return (), False
        if start_dec >= end_dec:
            return (), False

        intervals.append(
            WaitInterval(service=service, start_ms=start_dec, end_ms=end_dec)
        )

    return tuple(intervals), True


def _accumulate_request(
    intervals: tuple[WaitInterval, ...],
    exclusive: dict[str, Decimal],
    multi_overlap: Decimal,
) -> Decimal:
    """Sweep one request's intervals into the running totals.

    Returns the updated multi-overlap total (the exclusive map is mutated).
    The sweep batches all events at the same timestamp, so touching intervals
    (one ending where another starts) never creates a phantom overlap.
    """
    # Every service named in a valid array gets an entry, even when all of
    # its wait time overlaps other services (its exclusive total is then 0).
    for interval in intervals:
        exclusive.setdefault(interval.service, Decimal(0))

    events: list[tuple[Decimal, str, int]] = []
    for interval in intervals:
        events.append((interval.start_ms, interval.service, 1))
        events.append((interval.end_ms, interval.service, -1))
    # Time is the primary key; the rest only makes ordering deterministic.
    events.sort(key=lambda event: (event[0], event[1], event[2]))

    # Number of currently active raw intervals per service.  A service with
    # several overlapping intervals stays present exactly once, which is the
    # "same-service overlap counts once" rule.
    active: dict[str, int] = {}
    previous: Decimal | None = None
    index = 0
    total_events = len(events)

    while index < total_events:
        moment = events[index][0]

        # The open segment [previous, moment) was covered by the active set as
        # left by the events at ``previous``.
        if previous is not None and moment > previous:
            length = moment - previous
            solo_services = [
                service for service, count in active.items() if count > 0
            ]
            if len(solo_services) == 1:
                service = solo_services[0]
                exclusive[service] = exclusive.get(service, Decimal(0)) + length
            elif len(solo_services) >= 2:
                multi_overlap += length

        # Apply every event sharing this timestamp before the next segment.
        while index < total_events and events[index][0] == moment:
            _time, service, delta = events[index]
            new_count = active.get(service, 0) + delta
            if new_count > 0:
                active[service] = new_count
            else:
                active.pop(service, None)
            index += 1

        previous = moment

    return multi_overlap


def summarize_attribution(
    items: Iterable[tuple[str, tuple[WaitInterval, ...]]],
) -> AttributionSummary:
    """Aggregate a snapshot's ``(trace_id, intervals)`` items synchronously.

    Every item is an attributable request (its chain carried a valid array,
    possibly empty).  Used by unit tests and as the reference implementation
    of the async chunked aggregation below.
    """
    exclusive: dict[str, Decimal] = {}
    multi_overlap = Decimal(0)
    attributable = 0
    for _trace_id, intervals in items:
        attributable += 1
        multi_overlap = _accumulate_request(intervals, exclusive, multi_overlap)
    return AttributionSummary(
        attributable_requests=attributable,
        exclusive_by_service=exclusive,
        multi_overlap_ms=multi_overlap,
    )


async def aggregate_wait_attribution(
    items: tuple[tuple[str, tuple[WaitInterval, ...]], ...]
    | list[tuple[str, tuple[WaitInterval, ...]]],
    *,
    chunk: int = AGGREGATE_CHUNK,
) -> AttributionSummary:
    """Like :func:`summarize_attribution` but yields to the event loop.

    The snapshot is already frozen; yielding only keeps concurrent report
    and chain ingestion responsive while a very large bucket is summed.
    """
    exclusive: dict[str, Decimal] = {}
    multi_overlap = Decimal(0)
    attributable = 0
    for position, (_trace_id, intervals) in enumerate(items, start=1):
        attributable += 1
        multi_overlap = _accumulate_request(intervals, exclusive, multi_overlap)
        if position % chunk == 0:
            await asyncio.sleep(0)
    return AttributionSummary(
        attributable_requests=attributable,
        exclusive_by_service=exclusive,
        multi_overlap_ms=multi_overlap,
    )


def decimal_to_ms(value: Decimal) -> float:
    """Serialise an exact Decimal millisecond total as a JSON number."""
    return float(value)
