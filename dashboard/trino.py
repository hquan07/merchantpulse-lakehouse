"""Small bounded Trino JSON protocol client; no storage credentials or SQL from clients."""

from __future__ import annotations

import json
import os
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen

from dashboard import metrics


class QueryError(RuntimeError):
    def __init__(self, message, *, code="QUERY_ERROR", query_id=None):
        super().__init__(message)
        self.code = code
        self.query_id = query_id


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
        started = time.monotonic()
        result = "success"
        try:
            return self._query(sql, timeout_seconds=timeout_seconds, max_rows=max_rows)
        except QueryError as exc:
            result = "error"
            metrics.increment("mp_trino_query_errors_total", error_class=metrics.error_class(exc.code))
            metrics.log_event("trino", error_class=metrics.error_class(exc.code), query_id=exc.query_id)
            raise
        except Exception:
            result = "error"
            metrics.increment("mp_trino_query_errors_total", error_class="internal_error")
            raise
        finally:
            metrics.increment("mp_trino_queries_total", result=result)
            metrics.observe("mp_trino_query_duration_seconds", time.monotonic() - started, result=result)

    def _query(self, sql, *, timeout_seconds=50, max_rows=500):
        if not re.match(r"^\s*(SELECT|WITH)\b", sql, re.IGNORECASE) or ";" in sql:
            raise ValueError("Only one SELECT is allowed")
        if not 1 <= timeout_seconds <= 50 or not 1 <= max_rows <= 5000:
            raise ValueError("Trino query limits are outside the allowed range")
        rows, columns, next_url, query_id = [], [], None, None
        deadline = time.monotonic() + timeout_seconds
        headers = dict(self.headers)
        if timeout_seconds != 50:
            headers["X-Trino-Session"] = f"query_max_run_time={timeout_seconds}s"
        request = Request(self.url + "/v1/statement", data=sql.encode(), headers=headers, method="POST")
        try:
            while True:
                if time.monotonic() >= deadline:
                    raise QueryError("Trino query timed out", code="TIMEOUT", query_id=query_id)
                with urlopen(request, timeout=min(10, max(0.1, deadline - time.monotonic()))) as response:
                    body = json.load(response)
                candidate = body.get("id")
                if isinstance(candidate, str) and re.fullmatch(r"[0-9]{8}_[0-9]{6}_[0-9]+_[a-z0-9]+", candidate):
                    query_id = candidate
                if "error" in body:
                    name = body["error"].get("errorName", "TRINO_ERROR")
                    if not isinstance(name, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,79}", name):
                        name = "TRINO_ERROR"
                    raise QueryError(name, code=name, query_id=query_id)
                columns = [c["name"] for c in body.get("columns", [])] or columns
                rows.extend(body.get("data", []))
                if len(rows) > max_rows:
                    raise QueryError("Result exceeds dashboard row limit", code="ROW_LIMIT", query_id=query_id)
                next_uri = body.get("nextUri")
                if not next_uri:
                    metrics.log_event("trino", query_id=query_id, outcome="success")
                    return [dict(zip(columns, row, strict=True)) for row in rows]
                # Local Docker coordinator advertises its internal hostname. Keep the configured origin.
                part = urlsplit(next_uri)
                if not part.path.startswith("/v1/statement/"):
                    raise QueryError("Unexpected Trino continuation", code="INVALID_CONTINUATION", query_id=query_id)
                origin = urlsplit(self.url)
                next_url = urlunsplit((origin.scheme, origin.netloc, part.path, part.query, ""))
                request = Request(next_url, headers=headers)
        except HTTPError as exc:
            raise QueryError("Trino is unavailable or timed out", code=f"HTTP_{exc.code}", query_id=query_id) from exc
        except (URLError, TimeoutError, OSError) as exc:
            cause = exc.reason if isinstance(exc, URLError) else exc
            code = "TIMEOUT" if isinstance(cause, TimeoutError) else "CONNECTION_ERROR"
            raise QueryError("Trino is unavailable or timed out", code=code, query_id=query_id) from exc
        finally:
            if next_url and time.monotonic() >= deadline:
                try:
                    urlopen(Request(next_url, headers=self.headers, method="DELETE"), timeout=2).close()
                except (URLError, TimeoutError, OSError):
                    pass
