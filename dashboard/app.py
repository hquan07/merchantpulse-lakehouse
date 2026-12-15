"""Local read-only UI/API; SQL and Trino access remain on the server."""

from __future__ import annotations

import logging

from flask import Flask, jsonify, render_template, request
from werkzeug.exceptions import HTTPException

from dashboard import queries
from dashboard.cache import ResultCache, SingleFlight
from dashboard.trino import QueryError, Trino

app = Flask(__name__)
app.json.sort_keys = False
trino = Trino()
# Snapshot tokens invalidate immediately; TTL bounds reuse while the token is unchanged.
REPORT_CACHE_SECONDS = 300
METADATA_CACHE_SECONDS = 900
_cache = ResultCache(max_entries=256)
_requests = SingleFlight()
_freshness = SingleFlight()


def execute(sqls, token, ttl=REPORT_CACHE_SECONDS):
    return {
        key: _cache.get_or_load((token, ttl, sql), ttl, lambda sql=sql: trino.query(sql))
        for key, sql in sqls.items()
    }


def read_freshness():
    # Coalesce concurrent checks only. Never reuse a completed freshness check by TTL.
    return _freshness.run("gold", lambda: trino.query(queries.FRESHNESS))


def cached(key, loader, ttl=REPORT_CACHE_SECONDS):
    def load():
        freshness = read_freshness()
        token = repr(freshness)
        data = loader(token)
        after = read_freshness()
        if after != freshness:
            raise QueryError("Gold vừa cập nhật. Vui lòng tải lại để đọc cùng một phiên dữ liệu.")
        return dict(data, freshness=freshness, cache_seconds=ttl)
    # A completed response is never reused here: every request checks Gold again.
    return _requests.run(key, load)


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/metadata")
def metadata():
    return jsonify(cached(
        "metadata",
        lambda token: dict(
            execute(queries.METADATA, token, METADATA_CACHE_SECONDS),
            sort_columns=queries.SORT_COLUMNS,
        ),
        METADATA_CACHE_SECONDS,
    ))


@app.get("/api/dashboard/<tab>")
def dashboard(tab):
    p = queries.parse(tab, request.args)
    sqls = queries.build(tab, p)

    def load(token):
        data = execute(sqls, token)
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

    return jsonify(cached((tab, tuple(sorted(p.items()))), load))


@app.get("/api/merchant/<merchant_id>")
def merchant(merchant_id):
    sqls = queries.merchant_queries(merchant_id)

    def load(token):
        data = execute(sqls, token)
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
