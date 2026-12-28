"""Bounded, read-only Flask/Trino and isolated CDC projection benchmarks."""

import argparse
import hashlib
import json
import math
import resource
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from unittest.mock import patch

import dashboard.app as api
from code_etl.streaming.realtime import projection_rows
from dashboard import trino
from dashboard.auth import local_client
from tools.insights.readiness import snapshots


def summary(samples, elapsed):
    values = sorted(samples)
    stats = dict(
        n=len(values),
        min_ms=values[0],
        median_ms=median(values),
        max_ms=values[-1],
        per_second=round(len(values) / elapsed, 2),
        errors=0,
    )
    if len(values) >= 100:
        for p in (50, 95, 99):
            stats[f"p{p}_ms"] = values[math.ceil(len(values) * p / 100) - 1]
    return stats


def measure(fn, n, workers=1):
    statements = {}

    def read(response):
        body = json.load(response)
        if body.get("id") and not body.get("nextUri"):
            statements[body["id"]] = body["stats"]
        return body

    def once(i):
        start = time.perf_counter()
        fn(i)
        return round((time.perf_counter() - start) * 1000, 3)

    with patch.object(trino, "json", SimpleNamespace(load=read)):
        start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=workers) as pool:
            samples = list(pool.map(once, range(n)))
        result = summary(samples, time.perf_counter() - start)
    result["queries"] = len(statements)
    for key in ("processedBytes", "physicalInputBytes", "cpuTimeMillis", "spilledBytes", "peakMemoryBytes"):
        values = [s[key] for s in statements.values() if key in s]
        result[key] = (max(values) if key == "peakMemoryBytes" else sum(values)) if values else None
    return result


def get(path):
    with local_client(api.app) as client:
        response = client.get(path)
        if response.status_code != 200:
            raise RuntimeError(f"HTTP {response.status_code}")
        if response.is_json and response.json.get("status") == "unavailable":
            raise RuntimeError("Unavailable data")
        return response.data


def benchmark():
    observer = trino.Trino(user="ml_readiness_observer")
    before = snapshots(observer)
    merchant = observer.query("""SELECT min(merchant_id) id FROM lakehouse.serving.v_merchant_360_latest""")[0]["id"]
    paths = ["/api/dashboard/" + tab for tab in ("overview", "merchant", "region", "pos")]
    paths.extend(["/api/merchant/" + merchant, "/api/insights/alerts"])
    results = {}
    for key, path in zip(("overview", "mcc", "regions", "pos", "merchant360", "insights"), paths, strict=True):
        results[key + "_first"] = measure(lambda _, url=path: get(url), 1)
        results[key + "_warm"] = measure(lambda _, url=path: get(url), 120)
        print(key, flush=True)
    api._responses.clear()
    api._cache.clear()
    results["merged_requests"] = measure(lambda _: get(paths[0]), 4, 4)
    results["mixed"] = measure(lambda i: get(paths[i % len(paths)]), 120, 2)
    digests = set()

    def export(_):
        body = get("/api/dashboard/merchant/export?mcc_code=5812")
        if len(body.splitlines()) < 27:
            raise ValueError("Expected a multi-page export")
        digests.add(hashlib.sha256(body).hexdigest())

    for size in (25, 500):
        with patch.object(api, "EXPORT_PAGE_SIZE", size):
            results[f"export_{size}_first"] = measure(export, 1)
            results[f"export_{size}"] = measure(export, 5)
    if len(digests) != 1:
        raise ValueError("CSV changed")
    end = datetime(2026, 11, 30, 12, tzinfo=UTC)
    events = [
        dict(
            op="c",
            txn_type="PAYMENT",
            event_time=end - timedelta(seconds=i + 1),
            amount="1000.00",
            status="FAILED" if i % 25 == 0 else "SUCCESS",
        )
        for i in range(500)
    ]

    def cdc(_):
        rows = projection_rows(events, end, end - timedelta(hours=1), end)
        if [r["transaction_count"] for r in rows] != [300, 500, 500]:
            raise ValueError("CDC window drift")

    results["cdc_projection_500"] = measure(cdc, 120)
    if snapshots(observer) != before:
        raise ValueError("Source changed during measurements")
    return dict(
        results=results,
        export_sha256=digests.pop(),
        snapshots={k: v[0]["snapshot_id"] for k, v in before.items()},
        rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = benchmark()
    with args.output.open("x") as out:
        json.dump(report, out, indent=2)
        out.write("\n")
