"""Local read-only UI/API; SQL and Trino access remain on the server."""

from __future__ import annotations

import logging
import threading
import time

from flask import Flask, jsonify, render_template, request
from werkzeug.exceptions import HTTPException

from dashboard import queries
from dashboard.trino import QueryError, Trino

app = Flask(__name__)
app.json.sort_keys = False
trino = Trino()
_cache = {}
_lock = threading.Lock()


def execute(sqls):
    return {key: trino.query(sql) for key, sql in sqls.items()}


def cached(key, loader):
    # Freshness is deliberately uncached. Any Gold commit changes the result cache key.
    freshness = trino.query(queries.FRESHNESS)
    token = repr(freshness)
    now = time.monotonic()
    with _lock:
        item = _cache.get((key, token))
        if item and now - item[0] < 30:
            return item[1]
    data = loader()
    after = trino.query(queries.FRESHNESS)
    if after != freshness:
        raise QueryError("Gold vừa cập nhật. Vui lòng tải lại để đọc cùng một phiên dữ liệu.")
    result = dict(data, freshness=freshness, cache_seconds=30)
    with _lock:
        if len(_cache) >= 64:
            _cache.clear()
        _cache[(key, token)] = (now, result)
    return result


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/metadata")
def metadata():
    return jsonify(cached("metadata", lambda: dict(execute(queries.METADATA), sort_columns=queries.SORT_COLUMNS)))


@app.get("/api/dashboard/<tab>")
def dashboard(tab):
    p = queries.parse(tab, request.args)
    sqls = queries.build(tab, p)

    def load():
        data = execute(sqls)
        coverage = data.get("coverage", [{}])[0]
        complete = coverage.get("current_complete", True) and coverage.get("previous_complete", True)
        if not complete:
            for row in data["rows"]:
                for field in ("growth_pct", "rank_change", "prev_rank", "growth_rank", "is_fast_growing"):
                    if field in row:
                        row[field] = None
        return dict(
            data, filters=p, page_size=25, comparison_complete=complete, query_contract=f"dashboard/queries.py: {tab}"
        )

    return jsonify(cached((tab, tuple(p.items())), load))


@app.get("/api/merchant/<merchant_id>")
def merchant(merchant_id):
    sqls = queries.merchant_queries(merchant_id)

    def load():
        data = execute(sqls)
        profile = data["profile"]
        cutoff = profile[0]["cob_dt"] if profile else ""
        coverage = {r["period_type"]: r["is_complete"] for r in data["coverage"] if r["period_end"] == cutoff}
        if profile:
            from datetime import date, timedelta

            month = date.fromisoformat(cutoff).replace(day=1)
            prev_end = str(month - timedelta(days=1))
            coverage["M"] = coverage.get("M", False) and any(
                r["period_type"] == "M" and r["period_end"] == prev_end and r["is_complete"] for r in data["coverage"]
            )
        # Snapshot profile is explicitly latest/as-is, independent of ranking period filters.
        if data["profile"] and not coverage.get("30D", False):
            for field in ("growth_15d",):
                data["profile"][0][field] = None
        if data["profile"] and not coverage.get("M", False):
            data["profile"][0]["growth_mtd"] = None
        return data

    return jsonify(cached(("merchant", merchant_id), load))


@app.errorhandler(ValueError)
def bad_filter(exc):
    return jsonify(error=str(exc)), 400


@app.errorhandler(QueryError)
def query_failed(exc):
    logging.warning("Dashboard query failed: %s", exc)
    return jsonify(error=str(exc), retryable=True), 503


@app.errorhandler(Exception)
def unexpected_error(exc):
    if isinstance(exc, HTTPException):
        if request.path.startswith("/api/"):
            message = {404: "Không tìm thấy API.", 405: "Phương thức API không được hỗ trợ"}.get(
                exc.code, "Yêu cầu API không hợp lệ"
            )
            return jsonify(error=message), exc.code
        return exc
    logging.error("Dashboard request failed (%s)", type(exc).__name__)
    return jsonify(error="Lỗi nội bộ dashboard. Vui lòng thử tải lại."), 500


@app.after_request
def headers(response):
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; connect-src 'self'; script-src 'self'; style-src 'self'; "
        "img-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'self'"
    )
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Cache-Control"] = "no-store"
    return response
