"""Demonstrate crash recovery against a running service.

Usage:
    python scripts/demo_recovery.py [base_url] [--restart "CMD"]

Phase 1 ingests reports and chains in both arrival orders and prints the
histogram.  The script then restarts the service — either by running
``--restart`` (e.g. ``--restart "docker compose kill histogram && docker compose up -d"``)
or, without it, by waiting for you to restart the container yourself — and
phase 2 verifies that confirmed counts, first-report order and retained
chains survived, that resending an old trace ID stays a no-op, and that a
chain received before the crash still matches its late gateway report.

Requires only httpx (a dev dependency).
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time

import httpx

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    CHECKS.append((name, ok, detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def show(result: dict) -> None:
    for route in result["routes"]:
        for bucket in route["buckets"]:
            sample = bucket["sample"]
            trace = sample["trace_id"] if sample else "-"
            print(
                f"  {route['route']:<10} bucket {bucket['index']:>2} "
                f"[{bucket['range_ms'][0]:g},{bucket['range_ms'][1]:g})ms "
                f"count={bucket['count']} sample={trace}"
            )
    print(
        f"  version={result['snapshot_version']} buckets={result['total_buckets']} "
        f"with_sample={result['buckets_with_sample']}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_url", nargs="?", default="http://127.0.0.1:8000")
    parser.add_argument(
        "--restart",
        metavar="CMD",
        help="shell command that restarts the service (default: wait for a manual restart)",
    )
    args = parser.parse_args()
    base = args.base_url
    run = f"r{int(time.time() * 1000) % 100000}"

    with httpx.Client(base_url=base, timeout=10) as c:
        health = c.get("/healthz").json()
        started_at = health["started_at"]
        print(f"service up (started_at={started_at}, persistence={health['persistence_enabled']})")
        if not health["persistence_enabled"]:
            print("ERROR: persistence is disabled; start with HISTOGRAM_DATA_DIR set.")
            return 1

        print("\n== phase 1: ingest before the crash ==")
        t_report = f"a-{run}"  # report first, chain later
        c.post("/reports", json={"route": "/checkout", "duration_ms": 150, "trace_id": t_report})
        c.post("/chains", json={"trace_id": t_report, "payload": {"spans": [{"service": "gateway"}, {"service": "orders"}]}})
        t_chain = f"b-{run}"  # chain first, report later
        c.post("/chains", json={"trace_id": t_chain, "payload": {"spans": [{"service": "gateway"}, {"service": "inventory"}]}})
        c.post("/reports", json={"route": "/checkout", "duration_ms": 250, "trace_id": t_chain})
        t_orphan = f"c-{run}"  # chain only; its report arrives after the rebuild
        c.post("/chains", json={"trace_id": t_orphan, "payload": {"spans": [{"service": "gateway"}, {"service": "payments"}]}})

        before = c.get("/viz/buckets", params={"route": "/checkout"}).json()
        print("histogram before restart:")
        show(before)

        print("\n== restarting the container ==")
        if args.restart:
            subprocess.run(args.restart, shell=True, check=True)
        else:
            print("restart it now, e.g.:  docker compose kill histogram && docker compose up -d")
        deadline = time.time() + 120
        while time.time() < deadline:
            try:
                new_health = c.get("/healthz").json()
                if new_health["started_at"] != started_at:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(1)
        else:
            print("ERROR: service did not come back within 120s")
            return 1
        print(f"service back (started_at={new_health['started_at']})")

        print("\n== phase 2: verify after the rebuild ==")
        after = c.get("/viz/buckets", params={"route": "/checkout"}).json()
        print("histogram after restart:")
        show(after)
        check("counts and samples identical across rebuild", after == before)

        resent = c.post(
            "/reports",
            json={"route": "/other", "duration_ms": 999, "trace_id": t_report},
        ).json()
        recount = c.get("/viz/buckets", params={"route": "/checkout"}).json()
        check(
            "resent old trace ID keeps first route/bucket, not recounted",
            resent["duplicate"] is True
            and resent["counted"] is False
            and resent["bucket"].startswith("/checkout:")
            and recount["routes"] == after["routes"],
            f"response={resent}",
        )

        c.post("/reports", json={"route": "/checkout", "duration_ms": 350, "trace_id": t_orphan})
        matched = c.get("/viz/buckets", params={"route": "/checkout"}).json()
        orphan_sample = None
        for route in matched["routes"]:
            for bucket in route["buckets"]:
                if bucket["sample"] and bucket["sample"]["trace_id"] == t_orphan:
                    orphan_sample = bucket["sample"]
        check(
            "pre-crash chain matched its late gateway report",
            orphan_sample is not None,
        )

        stats = c.get("/stats").json()
        print(f"\nstats: {stats}")
        check(
            "retained chains still bounded by max_chains",
            stats["chains_retained"] <= stats["max_chains"],
        )

    failed = [name for name, ok, _ in CHECKS if not ok]
    print(f"\n{len(CHECKS) - len(failed)}/{len(CHECKS)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
