"""Read-only published ML insights. Training and model loading stay offline."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

from flask import jsonify, request

from dashboard.cache import ResultCache
from dashboard.queries import literal
from dashboard.trino import QueryError

V = "lakehouse.serving."
CACHE_SECONDS = 2
MAX_ROWS = 5000
SEVERITIES = ("high", "medium", "low")
PAGE_SIZE = {"heatmap": 12}
STORED_KIND = {"heatmap": "merchant", "segments_all": "segments"}
EVALUATION_FIELDS = (
    "train_end",
    "validation_end",
    "holdout_start",
    "train_rows",
    "validation_rows",
    "holdout_rows",
    "production_detector",
    "scenario_validation",
    "scenario_holdout",
    "deep_learning",
)
DEEP_LEARNING_FIELDS = (
    "architecture",
    "promoted",
    "reason",
    "holdout_precision_at_20",
    "validation_gain",
    "holdout_gain",
)
ORDERINGS = {
    "date": "data_date DESC,merchant_id,payload",
    "severity": (
        "CASE severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END,data_date DESC,merchant_id,payload"
    ),
    "revenue": "try_cast(json_extract_scalar(payload,'$.revenue_30d') AS double) DESC NULLS LAST,merchant_id",
    "growth": "try_cast(json_extract_scalar(payload,'$.growth') AS double) DESC NULLS LAST,merchant_id",
    "merchant": "merchant_id,data_date DESC,payload",
}
HEATMAP_ORDER = (
    "cardinality(filter(slice(cast(json_extract(payload,'$.series') AS array(json)),-14,14), "
    "x -> coalesce(json_extract_scalar(x,'$.signal_reasons'),'')<>'')) DESC,merchant_id"
)


def parse(args):
    if set(args) - {"start", "end", "merchant_id", "mcc_code", "severity", "page", "run_id", "sort"}:
        raise ValueError("Bộ lọc insight không hợp lệ")
    p = dict(args)
    p["page"] = int(p.get("page", 1))
    if not 1 <= p["page"] <= 2000:
        raise ValueError("Trang phải từ 1 tới 2000")
    if p.get("severity") and p["severity"] not in SEVERITIES:
        raise ValueError("Mức cảnh báo không hợp lệ")
    for field in ("merchant_id", "mcc_code", "run_id"):
        if p.get(field):
            literal(p[field])
    for field in ("start", "end"):
        if p.get(field):
            p[field] = str(date.fromisoformat(p[field]))
    if p.get("start") and p.get("end") and p["start"] > p["end"]:
        raise ValueError("Ngày bắt đầu sau ngày kết thúc")
    if p.get("sort", "date") not in ORDERINGS:
        raise ValueError("Thứ tự insight không hợp lệ")
    return p


def unavailable():
    return dict(status="unavailable", rows=[], count=0, run_id=None, checked_at=datetime.now(UTC).isoformat())


def run_metadata(query, run, manifest):
    """What every answer says about the published run and whether Gold has moved on since."""
    freshness = query(f"SELECT table_name,cast(gold_updated_at AS varchar) updated_at FROM {V}v_gold_freshness")
    expected = manifest["source_snapshots"]["gold.rpt_store_daily"][0]["committed_at"]
    observed = next((r["updated_at"] for r in freshness if r["table_name"] == "rpt_store_daily"), None)
    return dict(
        status="historical" if observed == expected and run.get("source_matches", True) else "stale",
        run_id=run["run_id"],
        data_date=manifest["data_date"],
        checked_at=datetime.now(UTC).isoformat(),
        model_version=manifest["model_version"],
        published_at=manifest["published_at"],
        evaluation_mode=manifest["evaluation_mode"],
        freshness=freshness,
        cache_seconds=CACHE_SECONDS,
    )


def evaluation_summary(manifest):
    """The evaluation belonging to this published run only; never load offline models or local evidence here."""
    evaluation = manifest.get("evaluation", {})
    return dict(evaluation={k: evaluation[k] for k in EVALUATION_FIELDS if k in evaluation})


def run_summary(query, run, manifest):
    results = f"FROM {V}v_insights_results WHERE run_id={literal(run['run_id'])}"
    counts = query(f"SELECT kind,count(*) n {results} GROUP BY kind")
    merchants = query(f"SELECT count(distinct merchant_id) n {results} AND kind='alerts'")
    evaluation = manifest["evaluation"]
    return dict(
        counts=counts,
        merchants_to_review=merchants[0]["n"],
        segmentation=evaluation["segmentation"],
        forecast_summary={
            series: {
                metric: {k: v for k, v in report.items() if k in ("selected", "holdout", "status")}
                for metric, report in metrics.items()
            }
            for series, metrics in evaluation.get("forecast", {}).items()
            if "status" not in metrics
        },
        deep_learning={k: v for k, v in evaluation.get("deep_learning", {}).items() if k in DEEP_LEARNING_FIELDS},
        data_start=manifest.get("data_start"),
    )


def result_filter(run, kind, p):
    where = f"run_id={literal(run['run_id'])} AND kind={literal(kind)}"
    for field in ("merchant_id", "mcc_code", "severity"):
        if p.get(field):
            where += f" AND {field}={literal(p[field])}"
    for field, op in [("start", ">="), ("end", "<=")]:
        if p.get(field):
            where += f" AND data_date{op}DATE {literal(p[field])}"
    return where


def alert_trend(query, run, p):
    levels = ", ".join(
        f"count(distinct CASE WHEN severity='{level}' THEN merchant_id END) {level}" for level in SEVERITIES
    )
    rows = query(
        f"SELECT cast(data_date AS varchar) data_date, {levels} "
        f"FROM {V}v_insights_results WHERE {result_filter(run, 'anomalies', p)} GROUP BY 1 ORDER BY 1"
    )
    return dict(rows=rows)


def add_observed_days(query, manifest, forecasts):
    """Put the real figures of days that have since been published next to each forecast."""
    origin = date.fromisoformat(manifest["data_date"])
    last = origin + timedelta(days=7)
    daily = query(
        "SELECT cast(txn_date AS varchar) data_date,mcc_code,sum(revenue) revenue,sum(txn_count) txn_count "
        f"FROM {V}v_store_sales_daily WHERE txn_date>DATE '{origin}' AND txn_date<=DATE '{last}' "
        "GROUP BY 1,2"
    )
    for forecast in forecasts:
        field = "revenue" if forecast["metric"] == "revenue" else "txn_count"
        by_date = {}
        for item in daily:
            if forecast["series_id"] in ("SYSTEM", f"MCC_{item['mcc_code']}"):
                by_date[item["data_date"]] = by_date.get(item["data_date"], 0) + float(item[field])
        for point in forecast["chart"]:
            if point["data_date"] in by_date:
                point["actual"] = by_date[point["data_date"]]
        forecast["observed_future_days"] = len(by_date)


def result_page(query, run, manifest, kind, p):
    """One page of a result kind. "heatmap" reads merchant rows; "segments_all" is every segment on one page."""
    whole = kind == "segments_all"
    page = 1 if whole else p["page"]
    page_size = MAX_ROWS if whole else PAGE_SIZE.get(kind, 50)
    where = result_filter(run, STORED_KIND.get(kind, kind), p)
    count = query(f"SELECT count(*) n FROM {V}v_insights_results WHERE {where}")[0]["n"]
    ordering = HEATMAP_ORDER if kind == "heatmap" else ORDERINGS[p.get("sort", "date")]
    rows = query(
        f"SELECT payload FROM {V}v_insights_results WHERE {where} "
        f"ORDER BY {ordering} OFFSET {(page - 1) * page_size} LIMIT {page_size}"
    )
    decoded = [json.loads(r["payload"]) for r in rows]
    if whole and count > MAX_ROWS:
        raise ValueError("Quá 5.000 merchant, hãy lọc MCC")
    if kind == "forecasts" and decoded:
        add_observed_days(query, manifest, decoded)
    if kind == "heatmap":
        decoded = [dict(merchant_id=r["merchant_id"], series=r["series"][-14:]) for r in decoded]
    return dict(rows=decoded, count=count, page=page, page_size=page_size)


def answer(query, kind, p):
    selector = "run_id=" + literal(p["run_id"]) if p.get("run_id") else "is_active"
    runs = query(f"SELECT run_id,manifest,source_matches FROM {V}v_insights_runs WHERE {selector} LIMIT 2")
    if len(runs) != 1:
        return unavailable()
    run, manifest = runs[0], json.loads(runs[0]["manifest"])
    metadata = run_metadata(query, run, manifest)
    if kind == "evaluation":
        return dict(metadata, **evaluation_summary(manifest))
    if kind is None:
        return dict(metadata, **run_summary(query, run, manifest))
    if kind == "alert-trend":
        return dict(metadata, **alert_trend(query, run, p))
    return dict(metadata, **result_page(query, run, manifest, kind, p))


def register(app, get_client):
    cache = ResultCache(max_entries=128, name="insights")

    def query(sql):
        return cache.get_or_load(
            sql, CACHE_SECONDS, lambda: get_client().query(sql, timeout_seconds=8, max_rows=MAX_ROWS)
        )

    def load(kind=None, merchant=None):
        try:
            p = parse(request.args)
            if merchant:
                literal(merchant)
                p["merchant_id"] = merchant
            return jsonify(answer(query, kind, p))
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        except (QueryError, KeyError, TypeError):
            return jsonify(unavailable())

    def route(path, endpoint, kind=None):
        app.add_url_rule("/api/insights/" + path, endpoint, lambda: load(kind))

    route("metadata", "insights_metadata")
    route("segments-all", "insights_segments_all", "segments_all")
    for kind in ("alert-trend", "evaluation", "alerts", "anomalies", "forecasts", "heatmap", "segments"):
        route(kind, "insights_" + kind.replace("-", "_"), kind)
    app.add_url_rule(
        "/api/merchant/<merchant>/insights", "merchant_insights", lambda merchant: load("merchant", merchant)
    )
