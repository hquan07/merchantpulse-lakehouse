"""Read-only published ML insights. Training and model loading stay offline."""

from __future__ import annotations

import json
from datetime import date

from flask import jsonify, request

from dashboard.queries import literal
from dashboard.trino import QueryError

V = "lakehouse.serving."


def parse(args):
    if set(args) - {"start", "end", "merchant_id", "mcc_code", "severity", "page", "run_id"}:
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
    return p


def register(app, get_client):
    def query(sql):
        return get_client().query(sql, timeout_seconds=8, max_rows=100)

    def load(kind=None, merchant=None):
        try:
            p = parse(request.args)
            if merchant:
                literal(merchant)
                p["merchant_id"] = merchant
            selector = "run_id=" + literal(p["run_id"]) if p.get("run_id") else "is_active"
            runs = query(f"SELECT run_id,manifest,source_matches FROM {V}v_insights_runs WHERE {selector} LIMIT 2")
            if len(runs) != 1:
                return jsonify(dict(status="unavailable", rows=[], count=0, run_id=None))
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
                model_version=manifest["model_version"],
                published_at=manifest["published_at"],
                evaluation_mode=manifest["evaluation_mode"],
                freshness=freshness,
            )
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
                    )
                )
            where = f"run_id={literal(run['run_id'])} AND kind={literal(kind)}"
            for field in ("merchant_id", "mcc_code", "severity"):
                if p.get(field):
                    where += f" AND {field}={literal(p[field])}"
            for field, op in [("start", ">="), ("end", "<=")]:
                if p.get(field):
                    where += f" AND data_date{op}DATE {literal(p[field])}"
            count = query(f"SELECT count(*) n FROM {V}v_insights_results WHERE {where}")[0]["n"]
            rows = query(
                f"SELECT payload FROM {V}v_insights_results WHERE {where} "
                f"ORDER BY data_date DESC,merchant_id,payload OFFSET {(p['page'] - 1) * 50} LIMIT 50"
            )
            return jsonify(
                dict(metadata, rows=[json.loads(r["payload"]) for r in rows], count=count, page=p["page"], page_size=50)
            )
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        except (QueryError, KeyError, TypeError):
            return jsonify(status="unavailable", rows=[], count=0, run_id=None)

    app.add_url_rule("/api/insights/metadata", "insights_metadata", lambda: load())
    app.add_url_rule("/api/insights/alerts", "insights_alerts", lambda: load("alerts"))
    app.add_url_rule("/api/insights/anomalies", "insights_anomalies", lambda: load("alerts"))
    app.add_url_rule("/api/insights/segments", "insights_segments", lambda: load("segments"))
    app.add_url_rule(
        "/api/merchant/<merchant>/insights", "merchant_insights", lambda merchant: load("merchant", merchant)
    )
