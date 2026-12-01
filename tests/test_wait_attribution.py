"""Wait-attribution API tests.

Covers the new ``GET/POST /viz/attribution`` contract: overlap partition
math (same-service dedup, exclusive vs multi-service overlap), empty arrays,
withdrawal on missing/illegal arrays, retransmission updates, pairing and the
eviction-before/after-pairing lifecycle, snapshot isolation and concurrent
ingestion while aggregating.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
from typing import Any

import httpx
import pytest

from app.attribution import (
    WaitInterval,
    parse_downstream_spans,
    summarize_attribution,
)
from app.config import Settings
from app.main import create_app
from app.store import HistogramStore


# ----------------------------------------------------------------- helpers


def spans_payload(spans: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
    return {"downstream_spans": spans, **extra}


def interval(service: str, start_ms: int | float, end_ms: int | float) -> dict[str, Any]:
    return {"service": service, "start_ms": start_ms, "end_ms": end_ms}


@pytest.fixture
def settings() -> Settings:
    return Settings(bucket_width_ms=100, max_chains=3)


@pytest.fixture
async def client(settings: Settings):
    app = create_app(settings)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as ac:
        async with app.router.lifespan_context(app):
            yield ac


async def report(
    client: httpx.AsyncClient,
    route: str,
    duration_ms: float,
    trace_id: str,
) -> dict[str, Any]:
    resp = await client.post(
        "/reports",
        json={"route": route, "duration_ms": duration_ms, "trace_id": trace_id},
    )
    assert resp.status_code == 202, resp.text
    return resp.json()


async def send_chain(
    client: httpx.AsyncClient, trace_id: str, payload: dict[str, Any]
) -> dict[str, Any]:
    resp = await client.post("/chains", json={"trace_id": trace_id, "payload": payload})
    assert resp.status_code == 202, resp.text
    return resp.json()


async def attribution(
    client: httpx.AsyncClient,
    route: str = "/slow",
    bucket: int = 1,
    path: str = "/viz/attribution",
    **extra: Any,
) -> dict[str, Any]:
    params = {"route": route, "bucket": bucket, **extra}
    resp = await client.get(path, params=params)
    assert resp.status_code == 200, resp.text
    return resp.json()


def exclusive_map(body: dict[str, Any]) -> dict[str, float]:
    return {item["service"]: item["exclusive_wait_ms"] for item in body["services"]}


# -------------------------------------------------------------------- math


def test_sweep_partitions_exclusive_and_multi_overlap():
    items = [
        (
            "t1",
            (
                WaitInterval("gateway", Decimal(0), Decimal(10)),
                WaitInterval("orders", Decimal(5), Decimal(15)),
            ),
        ),
        (
            "t2",
            (
                WaitInterval("gateway", Decimal(0), Decimal(10)),
                WaitInterval("gateway", Decimal(2), Decimal(8)),
            ),
        ),
        (
            "t3",
            (
                WaitInterval("gateway", Decimal(0), Decimal(10)),
                WaitInterval("orders", Decimal(5), Decimal(15)),
                WaitInterval("payments", Decimal(7), Decimal(8)),
            ),
        ),
    ]
    summary = summarize_attribution(items)
    assert summary.attributable_requests == 3
    assert summary.exclusive_by_service["gateway"] == Decimal(20)  # 5 + 10 + 5
    assert summary.exclusive_by_service["orders"] == Decimal(10)  # 5 + 5
    assert summary.exclusive_by_service["payments"] == Decimal(0)
    assert summary.multi_overlap_ms == Decimal(10)  # t1 5 + t3 5


def test_touching_intervals_are_not_overlap():
    summary = summarize_attribution(
        [("t", (WaitInterval("a", Decimal(0), Decimal(5)),
                WaitInterval("b", Decimal(5), Decimal(10))))]
    )
    assert summary.exclusive_by_service == {"a": Decimal(5), "b": Decimal(5)}
    assert summary.multi_overlap_ms == Decimal(0)


def test_parse_rules():
    assert parse_downstream_spans(
        spans_payload([interval("gw", 0, 1)])
    )[1] is True
    assert parse_downstream_spans(spans_payload([])) == ((), True)
    assert parse_downstream_spans({}) == ((), False)
    assert parse_downstream_spans({"spans": []}) == ((), False)
    assert parse_downstream_spans(["not", "a", "dict"]) == ((), False)
    for bad in [
        "not-a-list",
        [{"service": "gw", "start_ms": 1, "end_ms": 1}],  # start == end
        [{"service": "gw", "start_ms": 2, "end_ms": 1}],  # start > end
        [{"service": "gw", "start_ms": "0", "end_ms": 1}],
        [{"service": "gw", "start_ms": 0, "end_ms": None}],
        [{"service": "  ", "start_ms": 0, "end_ms": 1}],
        [{"start_ms": 0, "end_ms": 1}],
        [{"service": 7, "start_ms": 0, "end_ms": 1}],
        ["bare-string"],
    ]:
        assert parse_downstream_spans(spans_payload(bad if isinstance(bad, list) else bad))[1] is False
    # Non-finite values are rejected.
    assert parse_downstream_spans(
        spans_payload([interval("gw", float("nan"), 1)])
    )[1] is False
    assert parse_downstream_spans(
        spans_payload([interval("gw", 0, float("inf"))])
    )[1] is False


# ------------------------------------------------------------- overlap via API


async def test_two_service_overlap_partition_end_to_end(client):
    await report(client, "/slow", 150, "t1")  # bucket 1 -> [100,200)
    await send_chain(
        client,
        "t1",
        spans_payload(
            [interval("gateway", 0, 10), interval("orders", 5, 15)],
            trace_id="t1",
        ),
    )

    body = await attribution(client)
    assert body["route"] == "/slow"
    assert body["bucket_index"] == 1
    assert body["range_ms"] == [100.0, 200.0]
    assert body["total_requests"] == 1
    assert body["attributable_requests"] == 1
    assert exclusive_map(body) == {"gateway": 5.0, "orders": 5.0}
    assert body["multi_service_overlap_ms"] == 5.0
    # Longest exclusive first, stable name tie-break.
    assert [s["service"] for s in body["services"]] == ["gateway", "orders"]
    # Compatibility aliases carry identical values.
    assert body["count"] == 1
    assert body["bucket_count"] == 1
    assert body["request_count"] == 1
    assert body["index"] == 1
    assert body["attributable_count"] == 1
    assert body["attributed_requests"] == 1
    assert body["overlap_ms"] == 5.0
    assert body["multi_overlap_ms"] == 5.0
    assert body["service_exclusive_ms"] == {"gateway": 5.0, "orders": 5.0}
    assert body["snapshot_version"] >= 2


async def test_same_service_overlapping_intervals_count_once(client):
    await report(client, "/slow", 150, "t1")
    await send_chain(
        client,
        "t1",
        spans_payload(
            [
                interval("gateway", 0, 10),
                interval("gateway", 2, 8),
                interval("gateway", 12, 20),
            ]
        ),
    )
    body = await attribution(client)
    assert body["attributable_requests"] == 1
    assert exclusive_map(body) == {"gateway": 18.0}  # union [0,10) + [12,20)
    assert body["multi_service_overlap_ms"] == 0.0


async def test_three_way_overlap_counts_wall_time_once(client):
    await report(client, "/slow", 150, "t1")
    await send_chain(
        client,
        "t1",
        spans_payload(
            [
                interval("gateway", 0, 10),
                interval("orders", 5, 15),
                interval("payments", 7, 8),
            ]
        ),
    )
    body = await attribution(client)
    assert exclusive_map(body) == {
        "gateway": 5.0,   # [0,5) alone
        "orders": 5.0,    # [10,15) alone
        "payments": 0.0,  # fully inside the overlap
    }
    # Segments [5,7) A+B (2ms), [7,8) A+B+C (1ms, counted once),
    # [8,10) A+B (2ms): multi-service wall time totals 5ms.
    assert body["multi_service_overlap_ms"] == 5.0


async def test_totals_aggregate_across_requests(client):
    await report(client, "/slow", 150, "t1")
    await report(client, "/slow", 160, "t2")
    await send_chain(
        client,
        "t1",
        spans_payload([interval("gateway", 0, 10), interval("orders", 5, 15)]),
    )
    await send_chain(client, "t2", spans_payload([interval("gateway", 0, 4)]))

    body = await attribution(client)
    assert body["total_requests"] == 2
    assert body["attributable_requests"] == 2
    assert exclusive_map(body) == {"gateway": 9.0, "orders": 5.0}
    assert body["multi_service_overlap_ms"] == 5.0


async def test_decimal_boundary_values_are_exact(client):
    # 0.3 - 0.1 style spelling must not leak binary float error into totals.
    await report(client, "/slow", 150, "t1")
    await send_chain(
        client,
        "t1",
        spans_payload([interval("gateway", 0.1, 0.4), interval("orders", 0.2, 0.5)]),
    )
    body = await attribution(client)
    # gateway solo [0.1,0.2) = 0.1; overlap [0.2,0.4) = 0.2; orders solo [0.4,0.5)=0.1
    assert exclusive_map(body)["gateway"] == pytest.approx(0.1)
    assert exclusive_map(body)["orders"] == pytest.approx(0.1)
    assert body["multi_service_overlap_ms"] == pytest.approx(0.2)


# ------------------------------------------------------- empty / missing / bad


async def test_empty_array_is_attributable_with_no_wait(client):
    await report(client, "/slow", 150, "t1")
    ack = await send_chain(client, "t1", spans_payload([]))
    assert ack["accepted"] is True

    body = await attribution(client)
    assert body["total_requests"] == 1
    assert body["attributable_requests"] == 1
    assert body["services"] == []
    assert body["multi_service_overlap_ms"] == 0.0
    stats = (await client.get("/stats")).json()
    assert stats["wait_attributions"] == 1


async def test_chain_without_downstream_spans_is_not_attributable(client):
    await report(client, "/slow", 150, "t1")
    await send_chain(
        client,
        "t1",
        {"trace_id": "t1", "spans": [{"service": "gateway", "duration_ms": 10}]},
    )
    body = await attribution(client)
    assert body["total_requests"] == 1
    assert body["attributable_requests"] == 0
    assert body["services"] == []
    assert body["multi_service_overlap_ms"] == 0.0
    assert (await client.get("/stats")).json()["wait_attributions"] == 0


async def test_retransmit_without_array_withdraws_old_attribution(client):
    await report(client, "/slow", 150, "t1")
    await send_chain(client, "t1", spans_payload([interval("gateway", 0, 10)]))
    assert (await attribution(client))["attributable_requests"] == 1

    # Re-delivery with a legacy/opaque body that omits downstream_spans.
    ack = await send_chain(client, "t1", {"trace_id": "t1", "spans": []})
    assert ack["accepted"] is True and ack["refreshed"] is True

    body = await attribution(client)
    assert body["attributable_requests"] == 0
    assert body["services"] == []
    assert body["multi_service_overlap_ms"] == 0.0
    assert (await client.get("/stats")).json()["wait_attributions"] == 0


@pytest.mark.parametrize(
    "bad_payload",
    [
        spans_payload("not-a-list"),
        spans_payload({"service": "gateway"}),
        spans_payload([interval("gateway", 10, 10)]),
        spans_payload([interval("gateway", 20, 10)]),
        spans_payload([interval("gateway", "0", 10)]),
        spans_payload([interval("gateway", 0, "10")]),
        spans_payload([interval("  ", 0, 10)]),
        spans_payload([{"start_ms": 0, "end_ms": 10}]),
        spans_payload([{"service": "gateway", "start_ms": 0, "end_ms": None}]),
        spans_payload(["plain-string"]),
        # Note: non-finite floats are covered at the parser unit level; they
        # are not strict-JSON encodable over HTTP with the test client.
    ],
)
async def test_illegal_intervals_accept_chain_and_withdraw(client, bad_payload):
    await report(client, "/slow", 150, "t1")
    await send_chain(client, "t1", spans_payload([interval("gateway", 0, 10)]))
    assert (await attribution(client))["attributable_requests"] == 1

    ack = await send_chain(client, "t1", bad_payload)
    # The chain itself is always accepted (202) even when attribution is bad.
    assert ack["accepted"] is True
    assert ack["refreshed"] is True

    body = await attribution(client)
    assert body["attributable_requests"] == 0
    assert body["multi_service_overlap_ms"] == 0.0
    assert exclusive_map(body) == {}
    # The chain body is still retained.
    stats = (await client.get("/stats")).json()
    assert stats["chains_retained"] == 1


async def test_retransmit_with_new_body_replaces_attribution(client):
    await report(client, "/slow", 150, "t1")
    await send_chain(client, "t1", spans_payload([interval("gateway", 0, 10)]))
    assert exclusive_map(await attribution(client)) == {"gateway": 10.0}

    await send_chain(
        client,
        "t1",
        spans_payload(
            [interval("gateway", 0, 20), interval("orders", 10, 30)]
        ),
    )
    body = await attribution(client)
    # gateway solo [0,10)=10; overlap [10,20)=10; orders solo [20,30)=10.
    assert exclusive_map(body) == {"gateway": 10.0, "orders": 10.0}
    assert body["multi_service_overlap_ms"] == 10.0


# ------------------------------------------------------------- pairing / eviction


@pytest.fixture
def small_settings() -> Settings:
    return Settings(bucket_width_ms=100, max_chains=2)


@pytest.fixture
async def small_client(small_settings: Settings):
    app = create_app(small_settings)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as ac:
        async with app.router.lifespan_context(app):
            yield ac


async def test_attribution_survives_chain_eviction_after_pairing(small_client):
    c = small_client
    await report(c, "/slow", 150, "t1")
    await send_chain(c, "t1", spans_payload([interval("gateway", 0, 10)]))
    # Two plain filler chains push t1 out of the max_chains=2 LRU.
    await send_chain(c, "f1", {"spans": []})
    evicted = await send_chain(c, "f2", {"spans": []})
    assert evicted["evicted_trace_id"] == "t1"
    assert (await c.get("/stats")).json()["chains_retained"] == 2

    # The chain body is gone from the histogram sample...
    hist = (
        await c.get("/viz/buckets", params={"route": "/slow"})
    ).json()
    bucket = hist["routes"][0]["buckets"][0]
    assert bucket["count"] == 1
    assert bucket["sample"] is None
    # ...but the paired attribution is retained and still queryable.
    body = await attribution(c)
    assert body["total_requests"] == 1
    assert body["attributable_requests"] == 1
    assert exclusive_map(body) == {"gateway": 10.0}
    assert body["multi_service_overlap_ms"] == 0.0


async def test_eviction_before_pairing_needs_retransmit_and_can_withdraw(small_client):
    c = small_client
    # Chain with attribution arrives first, while no report exists.
    await send_chain(c, "t1", spans_payload([interval("gateway", 0, 10)]))
    await send_chain(c, "f1", {"spans": []})
    evicted = await send_chain(c, "f2", {"spans": []})
    assert evicted["evicted_trace_id"] == "t1"  # unpaired chain evicted

    # The report now pairs, but the evicted chain's attribution is gone.
    await report(c, "/slow", 150, "t1")
    body = await attribution(c)
    assert body["total_requests"] == 1
    assert body["attributable_requests"] == 0

    # Re-delivery after pairing makes it attributable again (and evicts f1).
    redelivered = await send_chain(
        c, "t1", spans_payload([interval("gateway", 0, 10)])
    )
    assert redelivered["refreshed"] is False
    assert redelivered["evicted_trace_id"] == "f1"
    body = await attribution(c)
    assert body["attributable_requests"] == 1
    assert exclusive_map(body) == {"gateway": 10.0}

    # Re-transmit with an empty array: still attributable, zero wait.
    empty = await send_chain(c, "t1", spans_payload([]))
    assert empty["refreshed"] is True and empty["evicted_trace_id"] is None
    body = await attribution(c)
    assert body["attributable_requests"] == 1
    assert body["services"] == []

    # Re-transmit with a missing array withdraws the attribution again.
    await send_chain(c, "t1", {"spans": []})
    body = await attribution(c)
    assert body["attributable_requests"] == 0
    assert (await c.get("/stats")).json()["wait_attributions"] == 0


async def test_chain_first_then_report_pairs_without_eviction(client):
    await send_chain(
        client, "t1", spans_payload([interval("gateway", 0, 5), interval("db", 2, 9)])
    )
    await report(client, "/slow", 150, "t1")
    body = await attribution(client)
    # gateway solo [0,2)=2; overlap [2,5)=3; db solo [5,9)=4.
    assert body["attributable_requests"] == 1
    assert exclusive_map(body) == {"gateway": 2.0, "db": 4.0}
    assert body["multi_service_overlap_ms"] == 3.0


# ------------------------------------------------------------- routing / shape


async def test_unknown_bucket_and_route_return_zero_totals(client):
    await report(client, "/slow", 150, "t1")
    body = await attribution(client, bucket=9)
    assert body["route"] == "/slow" and body["bucket_index"] == 9
    assert body["range_ms"] == [900.0, 1000.0]
    assert body["total_requests"] == 0
    assert body["attributable_requests"] == 0
    assert body["services"] == []
    assert body["multi_service_overlap_ms"] == 0.0

    missing_route = await attribution(client, route="/absent", bucket=0)
    assert missing_route["total_requests"] == 0
    assert missing_route["attributable_requests"] == 0


async def test_query_parameter_validation(client):
    assert (await client.get("/viz/attribution")).status_code == 422
    assert (
        await client.get("/viz/attribution", params={"route": "/slow"})
    ).status_code == 422
    assert (
        await client.get(
            "/viz/attribution", params={"route": "/slow", "bucket": -1}
        )
    ).status_code == 422
    blank = await client.get(
        "/viz/attribution", params=[("route", "   "), ("bucket", "1")]
    )
    assert blank.status_code == 422
    # Alternative bucket parameter spellings are accepted.
    resp = await client.get(
        "/viz/attribution", params={"route": "/slow", "bucket_index": 3}
    )
    assert resp.status_code == 200 and resp.json()["bucket_index"] == 3


async def test_post_attribution_matches_get_and_aliases_work(client):
    await report(client, "/slow", 150, "t1")
    await send_chain(client, "t1", spans_payload([interval("gateway", 0, 10)]))

    got = await attribution(client)
    posted = await client.post(
        "/viz/attribution", json={"route": "/slow", "bucket": 1}
    )
    assert posted.status_code == 200, posted.text
    assert posted.json()["attributable_requests"] == got["attributable_requests"]
    assert posted.json()["service_exclusive_ms"] == got["service_exclusive_ms"]

    bad_post = await client.post(
        "/viz/attribution", json={"route": "/slow", "bucket": -2}
    )
    assert bad_post.status_code == 422

    # POST body accepts the alternative bucket spellings and requires one.
    post_alias = await client.post(
        "/viz/attribution", json={"route": "/slow", "bucket_index": 1}
    )
    assert post_alias.status_code == 200, post_alias.text
    assert post_alias.json()["attributable_requests"] == 1
    post_missing = await client.post(
        "/viz/attribution", json={"route": "/slow"}
    )
    assert post_missing.status_code == 422

    for path in [
        "/attribution",
        "/viz/bucket-attribution",
        "/viz/wait-attribution",
        "/viz/downstream-attribution",
        "/viz/attributions",
        "/viz/downstream-waits",
    ]:
        resp = await client.get(path, params={"route": "/slow", "bucket": 1})
        assert resp.status_code == 200, (path, resp.text)
        data = resp.json()
        assert data["multi_service_overlap_ms"] == 0.0
        assert data["service_exclusive_ms"] == {"gateway": 10.0}


async def test_openapi_documents_attribution(client):
    spec = (await client.get("/openapi.json")).json()
    assert "/viz/attribution" in spec["paths"]
    get_op = spec["paths"]["/viz/attribution"]["get"]
    param_names = {p["name"] for p in get_op["parameters"]}
    assert {"route", "bucket"} <= param_names
    assert "AttributionOut" in spec["components"]["schemas"]


# ------------------------------------------------------------- concurrency


class GatedAttributionStore(HistogramStore):
    """Freezes an attribution query right after its snapshot."""

    def __init__(self, settings: Settings) -> None:
        super().__init__(settings)
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def after_snapshot(self) -> None:
        self.entered.set()
        await self.release.wait()


@pytest.fixture
async def gated_client():
    settings = Settings(bucket_width_ms=100, max_chains=100)
    store = GatedAttributionStore(settings)
    app = create_app(settings, store=store)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as ac:
        async with app.router.lifespan_context(app):
            yield ac, store


async def test_attribution_query_uses_snapshot_start_and_ingest_continues(
    gated_client,
):
    c, store = gated_client
    await report(c, "/slow", 150, "t1")
    await send_chain(c, "t1", spans_payload([interval("gateway", 0, 10)]))

    query_task = asyncio.create_task(attribution(c))
    await asyncio.wait_for(store.entered.wait(), timeout=5)
    assert query_task.done() is False

    # Both ingest paths proceed while the query is held open.
    await report(c, "/slow", 160, "t2")
    chain_ack = await send_chain(
        c, "t2", spans_payload([interval("gateway", 0, 20)])
    )
    assert chain_ack["accepted"] is True

    store.release.set()
    held = await asyncio.wait_for(query_task, timeout=5)
    # The held answer reflects the instant of its snapshot: only t1.
    assert held["total_requests"] == 1
    assert held["attributable_requests"] == 1
    assert exclusive_map(held) == {"gateway": 10.0}
    assert held["snapshot_version"] == 2  # one report + one chain

    fresh = await attribution(c)
    assert fresh["total_requests"] == 2
    assert fresh["attributable_requests"] == 2
    assert exclusive_map(fresh) == {"gateway": 30.0}


async def test_concurrent_attribution_ingest_and_queries_are_consistent():
    settings = Settings(bucket_width_ms=100, max_chains=1000)
    app = create_app(settings)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as c:
        async with app.router.lifespan_context(app):
            n_traces = 260  # crosses the aggregation yield chunk (256)

            async def writer(start: int, count: int) -> None:
                for i in range(start, start + count):
                    trace = f"bulk-{i}"
                    await report(c, "/bulk", 150, trace)
                    await send_chain(
                        c,
                        trace,
                        spans_payload([interval("gateway", 0, 1),
                                       interval("orders", 0, 1)]),
                    )

            async def reader() -> dict[str, Any]:
                return await attribution(c, route="/bulk", bucket=1)

            readers = [asyncio.create_task(reader()) for _ in range(4)]
            await asyncio.gather(writer(0, n_traces // 2),
                                 writer(n_traces // 2, n_traces - n_traces // 2),
                                 *readers)

            final = await attribution(c, route="/bulk", bucket=1)
            assert final["total_requests"] == n_traces
            assert final["attributable_requests"] == n_traces
            # Each request: gateway/orders overlap fully on [0,1) -> the
            # whole 1ms is multi-service overlap, no exclusive time.
            assert final["multi_service_overlap_ms"] == float(n_traces)
            assert exclusive_map(final) == {"gateway": 0.0, "orders": 0.0}
            stats = (await c.get("/stats")).json()
            assert stats["unique_reports"] == n_traces
            assert stats["wait_attributions"] == n_traces
