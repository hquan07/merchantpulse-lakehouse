"""Small bounded Trino JSON protocol client; no storage credentials or SQL from clients."""

from __future__ import annotations

import json
import os
import re
import time
from urllib.error import URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen


class QueryError(RuntimeError):
    pass


class Trino:
    def __init__(self, url=None, user="merchantpulse_dashboard"):
        self.url = (url or os.getenv("DASHBOARD_TRINO_URL", "http://127.0.0.1:8085")).rstrip("/")
        self.headers = {
            "X-Trino-User": user,
            "X-Trino-Source": "merchantpulse-dashboard",
            "X-Trino-Time-Zone": "Asia/Ho_Chi_Minh",
            "X-Trino-Session": "query_max_run_time=45s",
        }

    def query(self, sql, *, timeout_seconds=50, max_rows=500):
        if not re.match(r"^\s*(SELECT|WITH)\b", sql, re.IGNORECASE) or ";" in sql:
            raise ValueError("Only one SELECT is allowed")
        if not 1 <= timeout_seconds <= 50 or not 1 <= max_rows <= 5000:
            raise ValueError("Trino query limits are outside the allowed range")
        rows, columns, next_url = [], [], None
        deadline = time.monotonic() + timeout_seconds
        headers = dict(self.headers)
        if timeout_seconds != 50:
            headers["X-Trino-Session"] = f"query_max_run_time={timeout_seconds}s"
        request = Request(self.url + "/v1/statement", data=sql.encode(), headers=headers, method="POST")
        try:
            while True:
                if time.monotonic() >= deadline:
                    raise QueryError("Trino query timed out")
                with urlopen(request, timeout=min(10, max(0.1, deadline - time.monotonic()))) as response:
                    body = json.load(response)
                if "error" in body:
                    raise QueryError(body["error"].get("errorName", "TRINO_ERROR"))
                columns = [c["name"] for c in body.get("columns", [])] or columns
                rows.extend(body.get("data", []))
                if len(rows) > max_rows:
                    raise QueryError("Result exceeds dashboard row limit")
                next_uri = body.get("nextUri")
                if not next_uri:
                    return [dict(zip(columns, row, strict=True)) for row in rows]
                # Local Docker coordinator advertises its internal hostname. Keep the configured origin.
                part = urlsplit(next_uri)
                if not part.path.startswith("/v1/statement/"):
                    raise QueryError("Unexpected Trino continuation")
                origin = urlsplit(self.url)
                next_url = urlunsplit((origin.scheme, origin.netloc, part.path, part.query, ""))
                request = Request(next_url, headers=headers)
        except (URLError, TimeoutError, OSError) as exc:
            raise QueryError("Trino is unavailable or timed out") from exc
        finally:
            if next_url and time.monotonic() >= deadline:
                try:
                    urlopen(Request(next_url, headers=self.headers, method="DELETE"), timeout=2).close()
                except (URLError, TimeoutError, OSError):
                    pass
