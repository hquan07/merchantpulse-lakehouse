"""Small bounded Trino JSON protocol client; no storage credentials or SQL from clients."""

from __future__ import annotations

import os
import re
import time
from contextlib import closing
from urllib.error import HTTPError, URLError

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.shared.utils.trino import Statement, TrinoError, run_time
from dashboard import metrics

DEFAULT_URL = "http://127.0.0.1:8085"
ERROR_NAME = re.compile(r"[A-Z][A-Z0-9_]{0,79}")


def trino_url(url=None):
    return (url or os.getenv("DASHBOARD_TRINO_URL", DEFAULT_URL)).rstrip("/")


class QueryError(RuntimeError):
    def __init__(self, message, *, code="QUERY_ERROR", query_id=None):
        super().__init__(message)
        self.code = code
        self.query_id = query_id


class Trino:
    def __init__(self, url=None, user="merchantpulse_dashboard"):
        self.url = trino_url(url)
        self.headers = {
            "X-Trino-User": user,
            "X-Trino-Source": "merchantpulse-dashboard",
            "X-Trino-Time-Zone": BIZ_TZ,
            **run_time(45),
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
        headers = self.headers if timeout_seconds == 50 else {**self.headers, **run_time(timeout_seconds)}
        statement = Statement(self.url, sql, headers, timeout=timeout_seconds)
        rows, columns = [], []

        def failed(message, code):
            return QueryError(message, code=code, query_id=statement.query_id)

        try:
            with closing(statement.pages()) as pages:
                for body in pages:
                    columns = [c["name"] for c in body.get("columns", [])] or columns
                    rows.extend(body.get("data", []))
                    if len(rows) > max_rows:
                        raise failed("Result exceeds dashboard row limit", "ROW_LIMIT")
        except TrinoError as exc:
            # Only the error name leaves this module: a Trino message can quote data values.
            name = exc.name if isinstance(exc.name, str) and ERROR_NAME.fullmatch(exc.name) else "TRINO_ERROR"
            raise failed(name, name) from exc
        except HTTPError as exc:
            raise failed("Trino is unavailable or timed out", f"HTTP_{exc.code}") from exc
        except OSError as exc:  # URLError and TimeoutError included
            cause = exc.reason if isinstance(exc, URLError) else exc
            code = "TIMEOUT" if isinstance(cause, TimeoutError) else "CONNECTION_ERROR"
            raise failed("Trino is unavailable or timed out", code) from exc
        metrics.log_event("trino", query_id=statement.query_id, outcome="success")
        return [dict(zip(columns, row, strict=True)) for row in rows]
