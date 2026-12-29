"""Local read-only UI/API; SQL and Trino access remain on the server."""

from __future__ import annotations

import logging
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from flask import Flask, Response, g, jsonify, render_template, request
from werkzeug.exceptions import HTTPException

from code_etl.shared.business.definitions import BIZ_TZ
from dashboard import auth, metrics, queries
from dashboard.analytics import ID
from dashboard.analytics import report as analytics_report
from dashboard.cache import ResultCache, SingleFlight
from dashboard.insights import register as register_insights
from dashboard.producer import producer_status
from dashboard.realtime import validated_series
from dashboard.trino import QueryError, Trino
from dashboard.workflow import register as register_workflow

app = Flask(__name__)
app.json.sort_keys = False
trino = Trino()
# Optional separate read-only serving source for an isolated CDC demo.
realtime_trino = (
    Trino(os.environ["DASHBOARD_REALTIME_TRINO_URL"]) if os.getenv("DASHBOARD_REALTIME_TRINO_URL") else None
)
# Snapshot tokens invalidate SQL cache entries when Gold is checked.
REPORT_CACHE_SECONDS = 300
METADATA_CACHE_SECONDS = 900
_cache = ResultCache(max_entries=256, name="sql")
_requests = SingleFlight()
_freshness = SingleFlight()
# Cache only validated batch responses. CDC bypasses this cache entirely.
_freshness_seconds = os.getenv("DASHBOARD_FRESHNESS_CACHE_SECONDS", "3")
if not _freshness_seconds.isdecimal() or not 0 <= int(_freshness_seconds) <= 5:
    raise ValueError("DASHBOARD_FRESHNESS_CACHE_SECONDS must be an integer from 0 to 5")
FRESHNESS_CACHE_SECONDS = int(_freshness_seconds)
_responses = ResultCache(max_entries=256, name="report")
# Shared by all HTTP requests in this process, not a new pool per request.
_query_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="dashboard-sql")
REALTIME_PROJECTION = "lakehouse.serving.v_realtime_payment_dashboard"
REALTIME_WINDOWS = (5, 15, 60)
REALTIME_TIMEOUT_SECONDS = 5
REALTIME_TIMEZONE = ZoneInfo(BIZ_TZ)


def execute(sqls, token, ttl=REPORT_CACHE_SECONDS):
    def read(item):
        key, sql = item
        return key, _cache.get_or_load((token, ttl, sql), ttl, lambda: trino.query(sql))

    futures = [_query_pool.submit(copy_context().run, read, item) for item in sqls.items()]
    # Drain every task before propagating an error so requests leave no background SQL.
    values, error = [], None
    for future in futures:
        try:
            values.append(future.result())
        except Exception as exc:
            error = error or exc
    if error is not None:
        raise error
    return dict(values)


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
        return dict(data, freshness=freshness, cache_seconds=ttl, freshness_cache_seconds=FRESHNESS_CACHE_SECONDS)

    def validated():
        return _requests.run(key, load)

    if FRESHNESS_CACHE_SECONDS == 0:
        return validated()
    # A result is admitted only after both snapshot checks succeed. After expiry,
    # a new check is mandatory, even when every SQL result remains cached.
    return _responses.get_or_load(key, FRESHNESS_CACHE_SECONDS, validated)


@app.get("/")
def index():
    return render_template("index.html")


def load_metadata():
    return cached(
        "metadata",
        lambda token: dict(
            execute(queries.METADATA, token, METADATA_CACHE_SECONDS),
            sort_columns=queries.SORT_COLUMNS,
        ),
        METADATA_CACHE_SECONDS,
    )


@app.get("/api/metadata")
def metadata():
    return jsonify(load_metadata())


def latest_month():
    """Tháng mới nhất có trong Gold, dùng khi request không truyền ngày."""
    for row in load_metadata()["periods"]:
        if row["period_type"] == "M":
            return row["period_start"], row["period_end"]
    raise QueryError("Gold chưa có kỳ báo cáo nào.")


@app.get("/api/freshness/batch")
def batch_freshness():
    def load(_token):
        coverage = trino.query(queries.BATCH_FRESHNESS_COVERAGE, max_rows=1)[0]
        return {"coverage": coverage, "checked_at": datetime.now(REALTIME_TIMEZONE).isoformat()}

    payload = cached("batch-freshness", load, 0)
    coverage = payload["coverage"]
    expected = coverage["expected_days"]
    if not expected or not payload["freshness"]:
        status = "unavailable"
    elif coverage["complete_days"] != expected or any(not row["gold_updated_at"] for row in payload["freshness"]):
        status = "partial"
    else:
        status = "complete"
    return jsonify({**payload, "status": status})


@app.get("/api/service-status")
def service_status():
    result = {"API": "Sẵn sàng"}
    try:
        trino.query("SELECT 1 ok", timeout_seconds=3, max_rows=1)
        result["Trino batch"] = "Sẵn sàng"
    except QueryError:
        result["Trino batch"] = "Không kết nối được hoặc quá thời gian chờ"
    data = _realtime_payload(15)
    result["CDC"] = data.get("message") or data["status"]
    result["Nguồn phát"] = (data.get("producer") or {}).get("message", "Chưa cấu hình")
    return jsonify(result)


EXPORT_PAGE_SIZE = 500
EXPORT_MAX_ROWS = 50_000


@app.get("/api/dashboard/<tab>/export")
def export_dashboard(tab):
    import csv
    import io

    from flask import Response

    p = queries.parse(tab, request.args, latest_month)
    before = read_freshness()
    import time

    deadline = time.monotonic() + 120
    rows = []
    comparison = (
        (trino.query(queries.coverage_sql(p, True)) or [{}])[0] if tab in ("sales", "merchant", "region") else {}
    )
    complete = comparison.get("current_complete", True) and comparison.get("previous_complete", True)
    for page in range(1, EXPORT_MAX_ROWS // EXPORT_PAGE_SIZE + 2):
        if time.monotonic() > deadline:
            raise QueryError("Xuất dữ liệu quá thời gian, hãy thu hẹp bộ lọc")
        page_params = dict(p, page=page)
        sql = queries._build(tab, page_params, page_size=EXPORT_PAGE_SIZE)["rows"]
        batch = trino.query(sql)
        if not complete:
            for item in batch:
                for field in ("growth_pct", "prev_rank", "rank_change", "growth_rank", "is_fast_growing"):
                    if field in item:
                        item[field] = None
        rows.extend(batch)
        if len(rows) > EXPORT_MAX_ROWS:
            raise ValueError("Phạm vi vượt 50.000 dòng, hãy thu hẹp bộ lọc trước khi xuất")
        if len(batch) < EXPORT_PAGE_SIZE:
            break
    if read_freshness() != before:
        raise QueryError("Gold vừa cập nhật trong khi xuất, vui lòng thử lại")
    output = io.StringIO()
    if rows:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    k: ("'" + v if isinstance(v, str) and v.lstrip().startswith(("=", "+", "-", "@")) else v)
                    for k, v in row.items()
                }
            )
    return Response(
        "\ufeff" + output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename=merchantpulse-{tab}.csv"},
    )


@app.get("/api/dashboard/<tab>")
def dashboard(tab):
    p = queries.parse(tab, request.args, latest_month)
    sqls = queries.build(tab, p)

    def load(token):
        data = execute(sqls, token)
        coverage = data.get("coverage", [{}])[0]
        complete = coverage.get("current_complete", True) and coverage.get("previous_complete", True)
        if not complete:
            for row in [
                r
                for part in ("rows", "chart", "leaders_growth", "leaders_decline", "region_growth")
                for r in data.get(part, [])
            ]:
                for field in ("growth_pct", "rank_change", "prev_rank", "growth_rank", "is_fast_growing"):
                    if field in row:
                        row[field] = None
        return dict(
            data, filters=p, page_size=25, comparison_complete=complete, query_contract=f"dashboard/queries.py: {tab}"
        )

    return jsonify(cached((tab, tuple(sorted(p.items()))), load))


def _realtime_scope():
    label = os.getenv("DASHBOARD_REALTIME_SOURCE_LABEL", "").strip()
    return "Chỉ giao dịch sau CDC cutover" + (f" · {label}" if label else "")


def _realtime_unavailable(message, window_minutes, *, generated_at=None):
    return {
        "status": "unavailable",
        "message": message,
        "data": None,
        "series": None,
        "series_status": "unavailable",
        "generated_at": generated_at or datetime.now(REALTIME_TIMEZONE).isoformat(),
        "latest_event_at": None,
        "source_watermark_at": None,
        "projection_updated_at": None,
        "cutover_at": None,
        "lag_seconds": None,
        "freshness_threshold_seconds": None,
        "window_minutes": window_minutes,
        "window_start": None,
        "window_end": None,
        "timezone": BIZ_TZ,
        "scope": _realtime_scope(),
        "producer": producer_status(),
    }


def _realtime_timestamp(value):
    if value is None:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Projection timestamps must include an explicit timezone")
    return parsed.astimezone(REALTIME_TIMEZONE).isoformat()


def _realtime_freshness_threshold():
    raw = os.getenv("DASHBOARD_REALTIME_STALE_AFTER_SECONDS", "")
    if not raw.isdecimal():
        return None
    value = int(raw)
    return value if 1 <= value <= 86_400 else None


@app.get("/api/dashboard/realtime")
def realtime_dashboard():
    if set(request.args) - {"window_minutes"}:
        raise ValueError("Unsupported realtime filter")
    args = request.args.getlist("window_minutes")
    if len(args) > 1 or (args and (not args[0].isdecimal() or int(args[0]) not in REALTIME_WINDOWS)):
        raise ValueError("window_minutes must be one of 5, 15 or 60")
    window_minutes = int(args[0]) if args else 15
    return jsonify(_realtime_payload(window_minutes))


def _realtime_payload(window_minutes, filters=None):
    generated = datetime.now(REALTIME_TIMEZONE)
    threshold = _realtime_freshness_threshold()
    if threshold is None:
        return _realtime_unavailable(
            "Chưa cấu hình ngưỡng freshness cho endpoint realtime.",
            window_minutes,
            generated_at=generated.isoformat(),
        )
    # This view is a dedicated, non-PII summary projection. Its ACL and writer are
    # deliberately managed outside the dashboard/API deployment.
    sql = f"""SELECT transaction_count, cast(amount_total AS varchar) amount_total, success_count, failed_count,
        latest_event_at, source_watermark_at, projection_updated_at, cutover_at, series_json, analytics_json
      FROM {REALTIME_PROJECTION}
      WHERE window_minutes = {window_minutes}
      LIMIT 2"""
    started = time.monotonic()
    try:
        rows = (realtime_trino or trino).query(sql, timeout_seconds=REALTIME_TIMEOUT_SECONDS, max_rows=2)
    except QueryError as exc:
        logging.warning(
            "Realtime serving projection is unavailable code=%s query_id=%s window_minutes=%d elapsed_ms=%d",
            exc.code,
            exc.query_id or "unknown",
            window_minutes,
            round((time.monotonic() - started) * 1000),
        )
        return _realtime_unavailable(
            "Projection CDC chưa sẵn sàng hoặc API chưa có quyền đọc projection.",
            window_minutes,
            generated_at=generated.isoformat(),
        )
    if len(rows) != 1:
        return _realtime_unavailable(
            "Projection chưa có đúng một bản tổng hợp cho cửa sổ này.",
            window_minutes,
            generated_at=generated.isoformat(),
        )

    row = rows[0]
    try:
        if isinstance(row["amount_total"], (float, bool)):
            raise ValueError("Amount must be an exact decimal")
        amount = Decimal(str(row["amount_total"]))
        counts = [row[key] for key in ("transaction_count", "success_count", "failed_count")]
        if any(type(count) is not int or count > 9_007_199_254_740_991 for count in counts):
            raise ValueError("Invalid count")
        latest = _realtime_timestamp(row.get("latest_event_at"))
        watermark = _realtime_timestamp(row.get("source_watermark_at"))
        updated = _realtime_timestamp(row.get("projection_updated_at"))
        cutover = _realtime_timestamp(row.get("cutover_at"))
        if not amount.is_finite() or min(counts) < 0 or not watermark or not updated or not cutover:
            raise ValueError("invalid projection row")
        if latest is None and counts[0] != 0:
            raise ValueError("latest event missing")
        if counts[1] + counts[2] != counts[0] or amount < 0:
            raise ValueError("inconsistent aggregate")
        if counts[0] == 0 and (amount != 0 or latest is not None):
            raise ValueError("inconsistent empty aggregate")
        if any(datetime.fromisoformat(value) > generated for value in (watermark, updated, cutover)):
            raise ValueError("future projection timestamps")
    except (KeyError, TypeError, ValueError, InvalidOperation):
        return _realtime_unavailable(
            "Projection CDC trả contract không hợp lệ; số liệu chưa được hiển thị.",
            window_minutes,
            generated_at=generated.isoformat(),
        )

    updated_dt = datetime.fromisoformat(updated)
    watermark_dt = datetime.fromisoformat(watermark)
    lag_seconds = max(0, int((generated - watermark_dt).total_seconds()))
    status = "stale" if max((generated - updated_dt).total_seconds(), lag_seconds) > threshold else "fresh"
    payload = {
        "status": status,
        "message": "Dữ liệu đã cũ theo ngưỡng freshness cấu hình." if status == "stale" else None,
        "data": {
            "transaction_count": counts[0],
            "amount_total": format(amount, "f"),
            "success_count": counts[1],
            "failed_count": counts[2],
        },
        "generated_at": generated.isoformat(),
        "latest_event_at": latest,
        "source_watermark_at": watermark,
        "projection_updated_at": updated,
        "cutover_at": cutover,
        "lag_seconds": lag_seconds,
        "freshness_threshold_seconds": threshold,
        "window_minutes": window_minutes,
        "window_start": (watermark_dt - timedelta(minutes=window_minutes)).isoformat(),
        "window_end": watermark,
        "timezone": BIZ_TZ,
        "scope": _realtime_scope(),
        "producer": producer_status(),
    }
    try:
        payload["series"] = validated_series(row.get("series_json"), window_minutes, watermark_dt, payload["data"])
    except (ValueError, TypeError, KeyError, InvalidOperation, AttributeError):
        payload["series"] = None
    payload["series_status"] = "available" if payload["series"] is not None else "unavailable"
    payload["series_message"] = None if payload["series"] is not None else "Dữ liệu biểu đồ chưa khớp với số tổng."
    try:
        payload["analytics"] = analytics_report(
            row.get("analytics_json"), window_minutes, watermark_dt, payload["data"], filters or {}
        )
        payload["analytics_status"] = "available"
    except (ValueError, TypeError, KeyError, InvalidOperation, AttributeError):
        payload["analytics"] = None
        payload["analytics_status"] = "unavailable"
    return payload


@app.get("/api/dashboard/realtime/analytics")
def realtime_analytics():
    if set(request.args) - {"window_minutes", "merchant_id", "store_id"}:
        raise ValueError("Unsupported CDC analytics filter")
    for key in request.args:
        if len(request.args.getlist(key)) != 1:
            raise ValueError("Duplicate CDC analytics filter")
    minutes = request.args.get("window_minutes", "15")
    if minutes not in ("5", "15", "60"):
        raise ValueError("window_minutes must be 5/15/60")
    filters = {key: request.args[key] for key in ("merchant_id", "store_id") if request.args.get(key)}
    if any(not ID.fullmatch(value) for value in filters.values()):
        raise ValueError("Invalid CDC merchant/store filter")
    payload = _realtime_payload(int(minutes), filters)
    data = payload.pop("analytics", None)
    payload.pop("series", None)
    payload.pop("data", None)
    if payload.get("analytics_status") != "available":
        payload.update(
            status="unavailable",
            message="Dữ liệu phân tích CDC chưa sẵn sàng.",
            summary=None,
            chart=[],
            merchants=[],
            stores=[],
            metadata=[],
            filters=filters,
        )
    else:
        payload.update(data)
    return jsonify(payload)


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
    if metrics.enabled():
        g.telemetry_error = metrics.error_class(exc.code)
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
    if metrics.enabled():
        g.telemetry_error = "internal_error"
    logging.error("Dashboard request failed (%s)", type(exc).__name__)
    return jsonify(error="Lỗi nội bộ dashboard. Vui lòng thử tải lại."), 500


@app.before_request
def start_telemetry():
    if metrics.enabled() and request.path != "/metrics":
        g.telemetry_start = time.monotonic()
        g.telemetry_id = uuid.uuid4().hex
        g.telemetry_token = metrics.request_id.set(g.telemetry_id)


@app.teardown_request
def end_telemetry(_error):
    token = g.pop("telemetry_token", None)
    if token is not None:
        metrics.request_id.reset(token)


@app.get("/metrics")
def prometheus_metrics():
    if not metrics.enabled():
        return Response(status=404)
    return Response(metrics.render(), content_type="text/plain; version=0.0.4; charset=utf-8")


@app.after_request
def record_telemetry(response):
    if hasattr(g, "telemetry_start"):
        duration = time.monotonic() - g.telemetry_start
        route = request.url_rule.rule if request.url_rule else "unmatched"
        method = request.method if request.method in ("GET", "HEAD", "POST", "OPTIONS") else "OTHER"
        status = f"{response.status_code // 100}xx"
        metrics.increment("mp_api_requests_total", route=route, method=method, status=status)
        metrics.observe("mp_api_request_duration_seconds", duration, route=route, method=method)
        metrics.log_event("http", request_id=g.telemetry_id, route=route, method=method,
                          status=response.status_code, duration_ms=round(duration * 1000),
                          error_class=getattr(g, "telemetry_error", None))
        response.headers["X-Request-ID"] = g.telemetry_id
    return response


@app.after_request
def headers(response):
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; connect-src 'self'; script-src 'self'; style-src 'self'; "
        "img-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'self'"
    )
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Cache-Control"] = "no-store"
    return response


auth.register(app)
register_insights(app, lambda: trino)
register_workflow(app, lambda: trino)
