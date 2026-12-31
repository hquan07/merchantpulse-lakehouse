"""Time injected API failures in a fresh local process, with no live writes."""

import json
from time import monotonic, sleep
from unittest.mock import patch

from dashboard.app import app
from dashboard.auth import local_client
from tests.test_insights import ApiTests


def measure():
    http = local_client(app)
    result = {}
    with (
        patch("dashboard.app.read_freshness", return_value=[{"gold_updated_at": "same"}]),
        patch("dashboard.app.trino.query", return_value=[{"expected_days": 61, "complete_days": 59}]),
    ):
        start = monotonic()
        status = http.get("/api/freshness/batch").get_json()["status"]
        result["gap"] = dict(status=status, ms=round((monotonic() - start) * 1000, 2))
        if status != "partial":
            raise ValueError(result)
    with (
        patch("dashboard.app.read_freshness", side_effect=[[{"token": "a"}], [{"token": "b"}]]),
        patch("dashboard.app.trino.query", return_value=[]),
    ):
        start = monotonic()
        response = http.get("/api/dashboard/overview/export?start=2026-11-01&end=2026-11-30")
        result["export"] = dict(status=response.status_code, ms=round((monotonic() - start) * 1000, 2))
        if response.status_code != 503 or "attachment" in response.headers.get("Content-Disposition", ""):
            raise ValueError(result)
    fixture = ApiTests()
    fixture.setUp()
    path = "/api/insights/metadata"
    if fixture.http.get(path).get_json()["status"] != "historical":
        raise ValueError("Expected a published historical run")
    start = monotonic()
    fixture.client.source_matches = False
    while fixture.http.get(path).get_json()["status"] != "stale":
        if monotonic() - start > 5:
            raise TimeoutError("Missing stale state")
        sleep(0.05)
    result["insights"] = dict(status="stale", ms=round((monotonic() - start) * 1000, 2))
    return result


if __name__ == "__main__":
    print(json.dumps(measure(), indent=2))
