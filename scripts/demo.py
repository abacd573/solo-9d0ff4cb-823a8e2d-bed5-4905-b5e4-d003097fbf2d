"""Drive the running service through the two arrival orders and eviction.

Usage:  python scripts/demo.py [base_url]

Prints a short transcript so an operator can see counts and samples after each
step.  Requires only httpx (a dev dependency).
"""

from __future__ import annotations

import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
# Unique per run so repeated demos against the same service stay meaningful.
RUN = f"r{int(time.time() * 1000) % 100000}"


def show(result: dict) -> None:
    for route in result["routes"]:
        for bucket in route["buckets"]:
            sample = bucket["sample"]
            trace = sample["trace_id"] if sample else "-"
            services = (
                [span.get("service") for span in sample["chain"].get("spans", [])]
                if sample
                else []
            )
            print(
                f"  {route['route']:<10} bucket {bucket['index']:>2} "
                f"[{bucket['range_ms'][0]:g},{bucket['range_ms'][1]:g})ms "
                f"count={bucket['count']} sample={trace} services={services}"
            )
    print(
        f"  version={result['snapshot_version']} buckets={result['total_buckets']} "
        f"with_sample={result['buckets_with_sample']}"
    )


def main() -> None:
    with httpx.Client(base_url=BASE, timeout=10) as c:
        c.get("/healthz").raise_for_status()
        print("A) report first, chain later")
        c.post(
            "/reports",
            json={"route": "/checkout", "duration_ms": 150, "trace_id": f"a-{RUN}"},
        )
        c.post(
            "/reports",
            json={"route": "/checkout", "duration_ms": 150, "trace_id": f"a-{RUN}"},
        )
        print(
            "  duplicate report accepted:",
            c.post(
                "/reports",
                json={"route": "/checkout", "duration_ms": 150, "trace_id": f"a-{RUN}"},
            ).json()["duplicate"],
        )
        c.post(
            "/chains",
            json={
                "trace_id": f"a-{RUN}",
                "payload": {
                    "trace_id": f"a-{RUN}",
                    "spans": [
                        {"service": "gateway"},
                        {"service": "orders"},
                        {"service": "payments"},
                    ],
                },
            },
        )
        show(c.get("/viz/buckets", params={"route": "/checkout"}).json())

        print("B) chain first, report later")
        c.post(
            "/chains",
            json={
                "trace_id": f"b-{RUN}",
                "payload": {
                    "trace_id": f"b-{RUN}",
                    "spans": [{"service": "gateway"}, {"service": "inventory"}],
                },
            },
        )
        c.post(
            "/reports",
            json={"route": "/checkout", "duration_ms": 250, "trace_id": f"b-{RUN}"},
        )
        show(c.get("/viz/buckets", params={"route": "/checkout"}).json())

        print("C) eviction: push chains past HISTOGRAM_MAX_CHAINS, counts stay put")
        stats = c.get("/stats").json()
        for i in range(stats["max_chains"] + 2):
            c.post(
                "/chains",
                json={"trace_id": f"filler-{RUN}-{i}", "payload": {"spans": []}},
            )
        evicted = c.post(
            "/chains", json={"trace_id": f"filler-{RUN}-last", "payload": {"spans": []}}
        ).json()
        print(
            "  last chain evicted:",
            evicted["evicted_trace_id"],
            "retained:",
            evicted["retained"],
        )
        show(c.get("/viz/buckets", params={"route": "/checkout"}).json())
        print("  stats:", c.get("/stats").json())


if __name__ == "__main__":
    main()
