"""Live end-to-end self-check for the wait-attribution API.

Runs against a started service (e.g. ``docker compose up --build`` then)::

    python scripts/verify_attribution_live.py http://127.0.0.1:8000

It drives the exact scenarios called out in the task:

1. overlapping downstream waits (same-service merge + exclusive vs
   multi-service overlap partition);
2. an empty ``downstream_spans`` array counting as attributable;
3. attribution surviving chain-body eviction after report pairing;
4. a chain evicted before pairing being unattributable until re-delivered,
   and an illegal re-delivery withdrawing the attribution;
5. the OpenAPI document exposing the endpoint for /docs.

Exits non-zero on the first failed assertion.  Requires only httpx.
"""

from __future__ import annotations

import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
RUN = f"v{int(time.time() * 1000) % 1000000}"
ROUTE = "/verify-attribution"

failures: list[str] = []


def check(name: str, condition: bool, detail: object = "") -> None:
    marker = "PASS" if condition else "FAIL"
    print(f"  [{marker}] {name}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        failures.append(name)


def iv(service: str, start: float, end: float) -> dict:
    return {"service": service, "start_ms": start, "end_ms": end}


def main() -> int:
    with httpx.Client(base_url=BASE, timeout=15) as c:
        health = c.get("/healthz")
        check("healthz 200", health.status_code == 200, health.text)
        spec = c.get("/openapi.json").json()
        check(
            "openapi exposes /viz/attribution",
            "/viz/attribution" in spec.get("paths", {}),
        )

        # ------------------------------------------------- 1. overlap partition
        print("1) overlapping waits: same-service merge + overlap partition")
        c.post("/reports", json={"route": ROUTE, "duration_ms": 150, "trace_id": f"ov-{RUN}"})
        c.post(
            "/chains",
            json={
                "trace_id": f"ov-{RUN}",
                "payload": {
                    "downstream_spans": [
                        iv("gateway", 0, 10),
                        iv("gateway", 2, 8),   # same-service overlap -> merged
                        iv("orders", 5, 15),   # overlaps gateway [5,10)
                    ]
                },
            },
        )
        body = c.get(
            "/viz/attribution", params={"route": ROUTE, "bucket": 1}
        ).json()
        smap = {s["service"]: s["exclusive_wait_ms"] for s in body["services"]}
        # gateway union [0,10): solo [0,5)=5; overlap [5,10)=5 with orders.
        # orders [5,15): overlap [5,10)=5; solo [10,15)=5.
        check("total_requests=1", body["total_requests"] == 1, body)
        check("attributable_requests=1", body["attributable_requests"] == 1, body)
        check("gateway exclusive 5", smap.get("gateway") == 5.0, smap)
        check("orders exclusive 5", smap.get("orders") == 5.0, smap)
        check("multi overlap 5", body["multi_service_overlap_ms"] == 5.0, body)
        check("alias fields consistent", body["count"] == 1 and body["overlap_ms"] == 5.0)

        # ------------------------------------------------- 2. empty array
        print("2) empty downstream_spans counts as attributable")
        c.post("/reports", json={"route": ROUTE, "duration_ms": 160, "trace_id": f"empty-{RUN}"})
        c.post(
            "/chains",
            json={"trace_id": f"empty-{RUN}", "payload": {"downstream_spans": []}},
        )
        body = c.get(
            "/viz/attribution", params={"route": ROUTE, "bucket": 1}
        ).json()
        check("total_requests=2", body["total_requests"] == 2, body)
        check("attributable_requests=2", body["attributable_requests"] == 2, body)

        # --------------------------------------- 3. eviction after pairing keeps
        print("3) paired attribution survives chain-body eviction")
        stats = c.get("/stats").json()
        max_chains = stats["max_chains"]
        t_keep = f"keep-{RUN}"
        c.post("/reports", json={"route": ROUTE, "duration_ms": 170, "trace_id": t_keep})
        c.post(
            "/chains",
            json={"trace_id": t_keep, "payload": {"downstream_spans": [iv("gateway", 0, 7)]}},
        )
        # Push the retained chain out with plain filler chains.
        for i in range(max_chains + 1):
            c.post(
                "/chains",
                json={"trace_id": f"keep-fill-{RUN}-{i}", "payload": {"spans": []}},
            )
        hist = c.get("/viz/buckets", params={"route": ROUTE}).json()
        bucket1 = next(b for r in hist["routes"] for b in r["buckets"] if b["index"] == 1)
        check("chain sample evicted (sample null or other trace)",
              bucket1["sample"] is None or bucket1["sample"]["trace_id"] != t_keep,
              bucket1.get("sample"))
        body = c.get("/viz/attribution", params={"route": ROUTE, "bucket": 1}).json()
        smap = {s["service"]: s["exclusive_wait_ms"] for s in body["services"]}
        check("kept attribution still counts t_keep's 7ms gateway",
              body["attributable_requests"] >= 3 and smap.get("gateway", 0) >= 7.0,
              body)

        # ----------------------------- 4. eviction before pairing + retransmit
        print("4) evicted-before-pairing needs retransmit; bad retransmit withdraws")
        route2 = "/verify-evict"
        t_early = f"early-{RUN}"
        c.post(
            "/chains",
            json={"trace_id": t_early, "payload": {"downstream_spans": [iv("gateway", 0, 10)]}},
        )
        for i in range(max_chains + 1):
            c.post(
                "/chains",
                json={"trace_id": f"early-fill-{RUN}-{i}", "payload": {"spans": []}},
            )
        c.post("/reports", json={"route": route2, "duration_ms": 150, "trace_id": t_early})
        body = c.get("/viz/attribution", params={"route": route2, "bucket": 1}).json()
        check("evicted-before-pairing -> not attributable",
              body["attributable_requests"] == 0, body)

        redeliver = c.post(
            "/chains",
            json={"trace_id": t_early, "payload": {"downstream_spans": [iv("gateway", 0, 10)]}},
        )
        check("retransmit accepted 202", redeliver.status_code == 202, redeliver.text)
        body = c.get("/viz/attribution", params={"route": route2, "bucket": 1}).json()
        smap = {s["service"]: s["exclusive_wait_ms"] for s in body["services"]}
        check("retransmit -> attributable with gateway 10ms",
              body["attributable_requests"] == 1 and smap.get("gateway") == 10.0, body)

        bad = c.post(
            "/chains",
            json={
                "trace_id": t_early,
                "payload": {"downstream_spans": [iv("gateway", 10, 10)]},  # start == end
            },
        )
        check("illegal retransmit still acked 202", bad.status_code == 202, bad.text)
        body = c.get("/viz/attribution", params={"route": route2, "bucket": 1}).json()
        check("illegal retransmit withdraws attribution",
              body["attributable_requests"] == 0 and body["services"] == [], body)

        # POST body variant + alias path sanity.
        posted = c.post("/viz/attribution", json={"route": route2, "bucket": 1}).json()
        check("POST /viz/attribution works", posted["total_requests"] == 1, posted)
        alias = c.get("/attribution", params={"route": ROUTE, "bucket": 1})
        check("alias path /attribution works", alias.status_code == 200, alias.text)

    print()
    if failures:
        print(f"VERIFY FAILED: {len(failures)} check(s): {failures}")
        return 1
    print("ALL LIVE ATTRIBUTION CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
