"""Bounded streaming Trino reads for offline ML workers."""

from __future__ import annotations

import json
import os
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


def stream_query(sql, *, url=None, max_rows=250000, max_bytes=256 * 1024 * 1024, timeout=120):
    url = (url or os.getenv("DASHBOARD_TRINO_URL", "http://127.0.0.1:8085")).rstrip("/")
    headers = {
        "X-Trino-User": "ml_readiness_observer",
        "X-Trino-Time-Zone": "Asia/Ho_Chi_Minh",
        "X-Trino-Session": f"query_max_run_time={timeout}s",
    }
    request = Request(url + "/v1/statement", data=sql.encode(), headers=headers, method="POST")
    deadline = time.monotonic() + timeout
    columns = []
    count = size = 0
    continuation = None
    finished = False
    try:
        while True:
            if time.monotonic() > deadline:
                raise TimeoutError("ML extraction timed out")
            with urlopen(request, timeout=min(15, max(0.1, deadline - time.monotonic()))) as response:
                raw = response.read(max_bytes - size + 1)
            size += len(raw)
            if size > max_bytes:
                raise ValueError("ML extraction byte budget exceeded")
            body = json.loads(raw)
            if "error" in body:
                raise RuntimeError(body["error"]["message"])
            columns = [c["name"] for c in body.get("columns", [])] or columns
            uri = body.get("nextUri")
            if uri:
                part = urlsplit(uri)
                if not part.path.startswith("/v1/statement/"):
                    raise ValueError("Unexpected Trino continuation")
                continuation = url + part.path + ("?" + part.query if part.query else "")
            for row in body.get("data", []):
                count += 1
                if count > max_rows:
                    raise ValueError("ML extraction row budget exceeded")
                yield dict(zip(columns, row, strict=True))
            if not uri:
                finished = True
                return
            request = Request(continuation, headers=headers)
    finally:
        if continuation and not finished:
            try:
                urlopen(Request(continuation, headers=headers, method="DELETE"), timeout=3).close()
            except OSError:
                pass
