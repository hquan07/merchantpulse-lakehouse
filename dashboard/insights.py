"""Read-only published ML insights. Training and model loading stay offline."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

from flask import jsonify, request

from dashboard.cache import ResultCache
from dashboard.queries import literal
from dashboard.trino import QueryError

V = "lakehouse.serving."


def parse(args):
    if set(args) - {"start", "end", "merchant_id", "mcc_code", "severity", "page", "run_id", "sort"}:
        raise ValueError("Bộ lọc insight không hợp lệ")
    p = dict(args)
    p["page"] = int(p.get("page", 1))
    if not 1 <= p["page"] <= 2000:
        raise ValueError("Trang phải từ 1 tới 2000")
    if p.get("severity") and p["severity"] not in ("high", "medium", "low"):
        raise ValueError("Mức cảnh báo không hợp lệ")
    for field in ("merchant_id", "mcc_code", "run_id"):
        if p.get(field):
            literal(p[field])
    for field in ("start", "end"):
        if p.get(field):
            p[field] = str(date.fromisoformat(p[field]))
    if p.get("start") and p.get("end") and p["start"] > p["end"]:
        raise ValueError("Ngày bắt đầu sau ngày kết thúc")
    if p.get("sort", "date") not in ("date", "severity", "revenue", "growth", "merchant"):
        raise ValueError("Thứ tự insight không hợp lệ")
    return p


def register(app, get_client):
    cache = ResultCache(max_entries=128, name="insights")

    def query(sql):
        return cache.get_or_load(sql, 2, lambda: get_client().query(sql, timeout_seconds=8, max_rows=5000))

    def load(kind=None, merchant=None):
        try:
            p = parse(request.args)
            if merchant:
                literal(merchant)
                p["merchant_id"] = merchant
            selector = "run_id=" + literal(p["run_id"]) if p.get("run_id") else "is_active"
            runs = query(f"SELECT run_id,manifest,source_matches FROM {V}v_insights_runs WHERE {selector} LIMIT 2")
            if len(runs) != 1:
                return jsonify(dict(status="unavailable", rows=[], count=0, run_id=None,
                                    checked_at=datetime.now(UTC).isoformat()))
            run = runs[0]
            manifest = json.loads(run["manifest"])
            freshness = query(f"SELECT table_name,cast(gold_updated_at AS varchar) updated_at FROM {V}v_gold_freshness")
            expected = manifest["source_snapshots"]["gold.rpt_store_daily"][0]["committed_at"]
            observed = next((r["updated_at"] for r in freshness if r["table_name"] == "rpt_store_daily"), None)
            status = "historical" if observed == expected and run.get("source_matches", True) else "stale"
            metadata = dict(
                status=status,
                run_id=run["run_id"],
                data_date=manifest["data_date"],
                checked_at=datetime.now(UTC).isoformat(),
                model_version=manifest["model_version"],
                published_at=manifest["published_at"],
                evaluation_mode=manifest["evaluation_mode"],
                freshness=freshness,
                cache_seconds=2,
            )
            if kind == "evaluation":
                # Read the evaluation belonging to this published run only.
                # Never load offline models or local evidence in a request.
                evaluation = manifest.get("evaluation", {})
                fields = (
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
                return jsonify(dict(metadata, evaluation={k: evaluation[k] for k in fields if k in evaluation}))
            if kind is None:
                counts = query(
                    f"SELECT kind,count(*) n FROM {V}v_insights_results "
                    f"WHERE run_id={literal(run['run_id'])} GROUP BY kind"
                )
                merchants = query(
                    f"SELECT count(distinct merchant_id) n FROM {V}v_insights_results "
                    f"WHERE run_id={literal(run['run_id'])} AND kind='alerts'"
                )
                return jsonify(
                    dict(
                        metadata,
                        counts=counts,
                        merchants_to_review=merchants[0]["n"],
                        segmentation=manifest["evaluation"]["segmentation"],
                        forecast_summary={
                            series: {
                                metric: {k: v for k, v in report.items() if k in ("selected", "holdout", "status")}
                                for metric, report in metrics.items()
                            }
                            for series, metrics in manifest["evaluation"].get("forecast", {}).items()
                            if "status" not in metrics
                        },
                        deep_learning={
                            k: v
                            for k, v in manifest["evaluation"].get("deep_learning", {}).items()
                            if k
                            in (
                                "architecture",
                                "promoted",
                                "reason",
                                "holdout_precision_at_20",
                                "validation_gain",
                                "holdout_gain",
                            )
                        },
                        data_start=manifest.get("data_start"),
                    )
                )
            if kind == "segments_all":
                kind = "segments"
                p["page"] = 1
                all_segments = True
            else:
                all_segments = False
            where = f"run_id={literal(run['run_id'])} AND kind={literal('merchant' if kind == 'heatmap' else kind)}"
            for field in ("merchant_id", "mcc_code", "severity"):
                if p.get(field):
                    where += f" AND {field}={literal(p[field])}"
            for field, op in [("start", ">="), ("end", "<=")]:
                if p.get(field):
                    where += f" AND data_date{op}DATE {literal(p[field])}"
            if kind == "alert-trend":
                where = where.replace("kind='alert-trend'", "kind='anomalies'")
                rows = query(
                    f"SELECT cast(data_date AS varchar) data_date, "
                    f"count(distinct CASE WHEN severity='high' THEN merchant_id END) high, "
                    f"count(distinct CASE WHEN severity='medium' THEN merchant_id END) medium, "
                    f"count(distinct CASE WHEN severity='low' THEN merchant_id END) low "
                    f"FROM {V}v_insights_results WHERE {where} GROUP BY 1 ORDER BY 1"
                )
                return jsonify(dict(metadata, rows=rows))
            count = query(f"SELECT count(*) n FROM {V}v_insights_results WHERE {where}")[0]["n"]
            ordering = {
                "date": "data_date DESC,merchant_id,payload",
                "severity": (
                    "CASE severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END,"
                    "data_date DESC,merchant_id,payload"
                ),
                "revenue": (
                    "try_cast(json_extract_scalar(payload,'$.revenue_30d') AS double) DESC NULLS LAST,merchant_id"
                ),
                "growth": "try_cast(json_extract_scalar(payload,'$.growth') AS double) DESC NULLS LAST,merchant_id",
                "merchant": "merchant_id,data_date DESC,payload",
            }[p.get("sort", "date")]
            if kind == "heatmap":
                ordering = (
                    "cardinality(filter(slice(cast(json_extract(payload,'$.series') AS array(json)),-14,14), "
                    "x -> coalesce(json_extract_scalar(x,'$.signal_reasons'),'')<>'')) DESC,merchant_id"
                )
            page_size = 5000 if all_segments else (12 if kind == "heatmap" else 50)
            rows = query(
                f"SELECT payload FROM {V}v_insights_results WHERE {where} "
                f"ORDER BY {ordering} OFFSET {(p['page'] - 1) * page_size} LIMIT {page_size}"
            )
            decoded = [json.loads(r["payload"]) for r in rows]
            if kind == "forecasts" and decoded:
                from datetime import timedelta

                origin = date.fromisoformat(manifest["data_date"])
                last = origin + timedelta(days=7)
                daily = query(
                    "SELECT cast(txn_date AS varchar) data_date,mcc_code,sum(revenue) revenue,sum(txn_count) txn_count "
                    f"FROM {V}v_store_sales_daily WHERE txn_date>DATE '{origin}' AND txn_date<=DATE '{last}' "
                    "GROUP BY 1,2"
                )
                for forecast in decoded:
                    by_date = {}
                    for item in daily:
                        if forecast["series_id"] != "SYSTEM" and forecast["series_id"] != "MCC_" + str(
                            item["mcc_code"]
                        ):
                            continue
                        field = "revenue" if forecast["metric"] == "revenue" else "txn_count"
                        by_date[item["data_date"]] = by_date.get(item["data_date"], 0) + float(item[field])
                    for point in forecast["chart"]:
                        if point["data_date"] in by_date:
                            point["actual"] = by_date[point["data_date"]]
                    forecast["observed_future_days"] = len(by_date)
            if all_segments and count > 5000:
                return jsonify(error="Quá 5.000 merchant, hãy lọc MCC"), 400
            if kind == "heatmap":
                decoded = [dict(merchant_id=r["merchant_id"], series=r["series"][-14:]) for r in decoded]
            return jsonify(dict(metadata, rows=decoded, count=count, page=p["page"], page_size=page_size))
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        except (QueryError, KeyError, TypeError):
            return jsonify(status="unavailable", rows=[], count=0, run_id=None,
                           checked_at=datetime.now(UTC).isoformat())

    app.add_url_rule("/api/insights/alert-trend", "insights_alert_trend", lambda: load("alert-trend"))
    app.add_url_rule("/api/insights/metadata", "insights_metadata", lambda: load())
    app.add_url_rule("/api/insights/evaluation", "insights_evaluation", lambda: load("evaluation"))
    app.add_url_rule("/api/insights/alerts", "insights_alerts", lambda: load("alerts"))
    app.add_url_rule("/api/insights/anomalies", "insights_anomalies", lambda: load("anomalies"))
    app.add_url_rule("/api/insights/forecasts", "insights_forecasts", lambda: load("forecasts"))
    app.add_url_rule("/api/insights/heatmap", "insights_heatmap", lambda: load("heatmap"))
    app.add_url_rule("/api/insights/segments-all", "insights_segments_all", lambda: load("segments_all"))
    app.add_url_rule("/api/insights/segments", "insights_segments", lambda: load("segments"))
    app.add_url_rule(
        "/api/merchant/<merchant>/insights", "merchant_insights", lambda merchant: load("merchant", merchant)
    )
