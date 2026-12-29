"""Bounded streaming Trino reads for offline ML workers."""

from __future__ import annotations

from contextlib import closing

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.shared.utils.trino import Statement, run_time
from dashboard.trino import trino_url


def stream_query(sql, *, url=None, max_rows=250000, max_bytes=256 * 1024 * 1024, timeout=120):
    headers = {"X-Trino-User": "ml_readiness_observer", "X-Trino-Time-Zone": BIZ_TZ, **run_time(timeout)}
    statement = Statement(trino_url(url), sql, headers, timeout=timeout, request_timeout=15, max_bytes=max_bytes)
    columns, count = [], 0
    with closing(statement.pages()) as pages:
        for body in pages:
            columns = [c["name"] for c in body.get("columns", [])] or columns
            for row in body.get("data", []):
                count += 1
                if count > max_rows:
                    raise ValueError("ML extraction row budget exceeded")
                yield dict(zip(columns, row, strict=True))
