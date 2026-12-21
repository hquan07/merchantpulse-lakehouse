"""Repeat in a checkout of the reference and candidate with identical synthetic rows."""

import json
import time

from dashboard.cache import ResultCache
from tools.benchmark.serving import summary


def run():
    cache = ResultCache()
    rows = [dict(rank=i if i % 5 else None, revenue="1250000.00", values=[i, 2 * i]) for i in range(500)]

    def miss():
        raise AssertionError("Unexpected miss")

    cache.get_or_load("snapshot", 300, lambda: rows)
    samples = []
    started = time.perf_counter()
    for _ in range(500):
        start = time.perf_counter()
        response = cache.get_or_load("snapshot", 300, miss)
        samples.append(round((time.perf_counter() - start) * 1000, 3))
        response[0]["values"].append(-1)
    if cache.get_or_load("snapshot", 300, miss) != rows:
        raise AssertionError("Mutated cached response")
    return summary(samples, time.perf_counter() - started)


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
