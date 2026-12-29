"""Local case journal. All analytical queries use SELECT on serving views."""

import json
import os
import re
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from flask import jsonify, request

from code_etl.shared.business.kpi_rules import digest, incident
from dashboard import metrics
from dashboard.auth import actor
from dashboard.queries import literal

NEXT = {
    "new": "acknowledged",
    "acknowledged": "investigating",
    "investigating": "resolved",
    "resolved": "investigating",
}
UNITS = {"revenue": "VND", "txn_count": "count"}
ALERT_FIELDS = set(
    "merchant_id data_date incident_id severity source reason actual threshold unit rule_version".split()
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS journal(
 id TEXT, version INTEGER, payload TEXT NOT NULL, PRIMARY KEY(id,version));
CREATE TABLE IF NOT EXISTS rules(
 id TEXT, version INTEGER, payload TEXT NOT NULL, PRIMARY KEY(id,version));
CREATE TABLE IF NOT EXISTS receipts(
 token TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, result TEXT NOT NULL);
"""


def connect():
    path = Path(os.getenv("MP_CASE_DB", "artifacts/workflow/cases.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=5)
    db.executescript(SCHEMA)
    collect(db, Path(os.getenv("MP_KPI_ALERTS", "artifacts/kpi_alerts")))
    return db


def created(alert, at, by):
    return dict(
        id=alert["incident_id"],
        alert=alert,
        version=1,
        previous=None,
        status="new",
        action="created",
        at=at,
        note="",
        owner="",
        actor=by,
        reason="",
    )


def collect(db, folder):
    """Import incidents left by the daily pipeline (code_etl/ops/kpi_alerts.py). A bad file never blocks cases."""
    files = {path.stem: path for path in folder.glob("kpi-*.json")} if folder.is_dir() else {}
    known = {row[0] for row in db.execute("SELECT id FROM journal WHERE version=1 AND id LIKE 'kpi-%'")}
    for key in files.keys() - known:
        try:
            record = json.loads(files[key].read_text())
            alert = record["alert"]
            if alert["incident_id"] != key or set(alert) != ALERT_FIELDS or alert["reason"] not in UNITS:
                raise ValueError("Unexpected incident")
            item = created(alert, datetime.fromisoformat(record["at"]).isoformat(), "pipeline")
        except (OSError, ValueError, KeyError, TypeError) as error:
            metrics.log_event("workflow", outcome="incident_rejected", error_class=type(error).__name__)
            continue
        db.execute("INSERT OR IGNORE INTO journal VALUES (?,1,?)", (key, json.dumps(item)))
    db.commit()


def field(body, key, limit, required=True):
    value = body.get(key, "")
    if not isinstance(value, str) or len(value) > limit or (required and not value.strip()):
        raise ValueError(f"Giá trị {key} không hợp lệ")
    return value.strip()


def history(db, key):
    return [
        json.loads(row[0]) for row in db.execute("SELECT payload FROM journal WHERE id=? ORDER BY version DESC", (key,))
    ]


def receipt(db, token, fingerprint):
    row = db.execute("SELECT fingerprint,result FROM receipts WHERE token=?", (token,)).fetchone()
    if row:
        if row[0] != fingerprint:
            return jsonify(error="Mã yêu cầu đã dùng cho thao tác khác."), 409
        return jsonify(json.loads(row[1]))


def write(body, prepare, commit):
    token = field(body, "request_id", 80)
    if type(body.get("version")) is not int or body["version"] < 0:
        raise ValueError("Thiếu phiên bản")
    fingerprint = digest([request.path, actor(), body])
    with closing(connect()) as db, db:
        replay = receipt(db, token, fingerprint)
        if replay:
            return replay
        prepared = prepare(db)
        db.execute("BEGIN IMMEDIATE")
        replay = receipt(db, token, fingerprint)
        if replay:
            return replay
        result = commit(db, prepared, datetime.now(UTC).isoformat())
        if result is None:
            return jsonify(error="Dữ liệu đã thay đổi ở tab khác. Tải lại trước khi lưu."), 409
        db.execute("INSERT INTO receipts VALUES (?,?,?)", (token, fingerprint, json.dumps(result)))
        return jsonify(result)


def evaluate(client, body):
    metric = field(body, "metric", 16)
    merchant = field(body, "merchant_id", 64)
    severity = field(body, "severity", 10)
    if metric not in UNITS or body.get("unit") != UNITS[metric] or severity not in ("low", "medium", "high"):
        raise ValueError("Sai chỉ số, đơn vị hoặc mức độ")
    value = field(body, "threshold", 20)
    if not re.fullmatch(r"[0-9]{1,16}([.][0-9]{1,2})?" if metric == "revenue" else r"[0-9]{1,9}", value):
        raise ValueError("Ngưỡng phải là số không âm đúng đơn vị")
    start, end = (date.fromisoformat(field(body, key, 10)) for key in ("start", "end"))
    if not 0 <= (end - start).days <= 365:
        raise ValueError("Chọn từ 1 đến 366 ngày")
    rows = client.query(f"""SELECT cast(txn_date AS varchar) d,cast(sum({metric}) AS varchar) actual
        FROM lakehouse.serving.v_store_sales_daily WHERE merchant_id={literal(merchant)}
        AND txn_date BETWEEN DATE '{start}' AND DATE '{end}'
        AND txn_date IN (SELECT period_start FROM lakehouse.serving.v_batch_coverage
        WHERE period_type='D' AND is_complete) GROUP BY 1 ORDER BY 1""")
    if not rows or any(row["actual"] is None for row in rows):
        raise ValueError("Không có dữ liệu hợp lệ để đánh giá")
    hits = [row for row in rows if Decimal(row["actual"]) < Decimal(value)]
    return dict(
        id=f"{merchant}:{metric}",
        merchant_id=merchant,
        metric=metric,
        severity=severity,
        unit=UNITS[metric],
        threshold=value,
        start=str(start),
        end=str(end),
        observed=len(rows),
        missing=(end - start).days + 1 - len(rows),
        hits=hits,
        input_hash=digest(rows),
    )


def body_json():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        raise ValueError("Cần JSON")
    return data


def published_alert(client, run, key):
    """The alert as the chosen ML run published it, so a case never starts from text sent by the browser."""
    rows = client.query(f"""SELECT payload FROM lakehouse.serving.v_insights_results
                WHERE kind='alerts' AND run_id={literal(run)}
                AND json_extract_scalar(payload,'$.incident_id')={literal(key)} LIMIT 2""")
    if len(rows) != 1:
        raise ValueError("Sự kiện không còn trong run đã chọn. Hãy tải lại Insights.")
    alert = json.loads(rows[0]["payload"])
    alert["source"] = "POS" if alert["reason"].startswith("POS_") else "ML"
    return dict(alert, run_id=run)


def next_entry(db, change, expected_version, alert, now):
    """Append one step to a case; None when somebody else changed it first."""
    entries = history(db, change["id"])
    version = len(entries)
    if version != expected_version:
        return None
    status, previous = change["status"], entries[0]["status"] if entries else "new"
    if status not in (previous, NEXT[previous]):
        raise ValueError("Không thể bỏ qua bước xử lý")
    if status != previous and "resolved" in (previous, status) and not change["reason"]:
        raise ValueError("Cần lý do đóng hoặc mở lại")
    item = dict(
        id=change["id"],
        alert=alert,
        status=status,
        previous=previous,
        owner=change["owner"],
        actor=actor(),
        note=change["note"],
        reason=change["reason"],
        at=now,
        version=version + 1,
        action="edit" if previous == status else status,
    )
    db.execute("INSERT INTO journal VALUES (?,?,?)", (change["id"], version + 1, json.dumps(item)))
    return item


def publish_rule(db, body, result, now):
    """Save a previewed rule and open one case per day it hits; None when the rule or its data moved on."""
    key = result["id"]
    version = db.execute("SELECT coalesce(max(version),0) FROM rules WHERE id=?", (key,)).fetchone()[0]
    if version != body["version"] or body.get("preview") != digest(result):
        return None
    result.update(version=version + 1, at=now, actor=actor())
    result["created"] = 0
    for hit in result["hits"]:
        item = created(incident(result, hit["d"], hit["actual"]), now, actor())
        result["created"] += db.execute(
            "INSERT OR IGNORE INTO journal VALUES (?,1,?)", (item["id"], json.dumps(item))
        ).rowcount
    db.execute("INSERT INTO rules VALUES (?,?,?)", (key, version + 1, json.dumps(result)))
    return result


def register(app, get_client):
    @app.get("/api/workflow/cases")
    def cases():
        with closing(connect()) as db:
            if request.args.get("id"):
                return jsonify(history=history(db, request.args["id"]))
            rows = db.execute("""SELECT payload FROM journal j WHERE version=(
                SELECT max(version) FROM journal WHERE id=j.id) ORDER BY rowid DESC""")
            return jsonify(rows=[json.loads(row[0]) for row in rows])

    @app.post("/api/workflow/cases")
    def update():
        body = body_json()
        change = dict(
            id=field(body, "id", 80),
            owner=field(body, "owner", 100),
            status=field(body, "status", 24),
            note=field(body, "note", 4000, False),
            reason=field(body, "reason", 500, False),
        )

        def prepare(db):
            existing = history(db, change["id"])
            if existing:
                return existing[0]["alert"]
            return published_alert(get_client(), field(body, "run_id", 64), change["id"])

        return write(body, prepare, lambda db, alert, now: next_entry(db, change, body["version"], alert, now))

    @app.get("/api/workflow/rules")
    def rules():
        with closing(connect()) as db:
            return jsonify(
                rows=[json.loads(row[0]) for row in db.execute("SELECT payload FROM rules ORDER BY rowid DESC")]
            )

    @app.post("/api/workflow/preview")
    def preview():
        result = evaluate(get_client(), body_json())
        return jsonify(dict(result, preview=digest(result)))

    @app.post("/api/workflow/rules")
    def publish():
        body = body_json()
        return write(
            body, lambda db: evaluate(get_client(), body), lambda db, result, now: publish_rule(db, body, result, now)
        )
