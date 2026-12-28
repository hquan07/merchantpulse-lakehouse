"""Đánh giá các quy tắc KPI đã xuất bản cho những ngày vừa đủ dữ liệu, ghi sự cố và gửi cảnh báo.

Chạy trong daily_pipeline_dag sau bước `quality`. Quy tắc đọc từ sổ của dashboard (SQLite, chỉ đọc). Airflow và
dashboard chạy bằng hai người dùng khác nhau nên Airflow không ghi vào sổ đó: mỗi sự cố là một file trong
artifacts/kpi_alerts/, dashboard tự nhập vào danh sách hồ sơ. File ghi cả việc đã gửi tin hay chưa, nên chạy lại không
báo lần hai.
"""
from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from code_etl.shared.business.kpi_rules import METRICS, breaches
from code_etl.shared.ops.alerts import send_alert

ARTIFACTS = Path(__file__).resolve().parents[2] / "artifacts"
# Ngày D chỉ đủ dữ liệu khi D+1 đã nạp. Nhìn lại một tuần để bù những lần task này lỗi
LOOKBACK_DAYS = 7
MAX_LISTED = 20


def published_rules(path: Path) -> list[dict]:
    """Phiên bản mới nhất của từng quy tắc; chưa ai mở dashboard thì chưa có sổ và cũng chưa có quy tắc."""
    if not path.exists():
        return []
    with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=30)) as db:
        latest = "SELECT payload FROM rules r WHERE version = (SELECT max(version) FROM rules WHERE id = r.id)"
        return [json.loads(row[0]) for row in db.execute(latest)]


def complete_days(trino, day: date) -> list[str]:
    return [row[0] for row in trino.query(f"""
        SELECT cast(period_start AS varchar) FROM lakehouse.serving.v_batch_coverage
        WHERE period_type = 'D' AND is_complete
          AND period_start BETWEEN DATE '{day - timedelta(days=LOOKBACK_DAYS)}' AND DATE '{day}' ORDER BY 1""")]


def daily_totals(trino, days: list[str]) -> dict[tuple[str, str], dict[str, str]]:
    listed = ", ".join(f"DATE '{day}'" for day in days)
    rows = trino.query(f"""
        SELECT merchant_id, cast(txn_date AS varchar), cast(sum(revenue) AS varchar), cast(sum(txn_count) AS varchar)
        FROM lakehouse.serving.v_store_sales_daily WHERE txn_date IN ({listed}) GROUP BY 1, 2""")
    return {(merchant, day): {"revenue": revenue, "txn_count": count} for merchant, day, revenue, count in rows}


def write(path: Path, record: dict) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(record, ensure_ascii=False))
    temporary.replace(path)


def run(day: str, trino=None, artifacts: Path = ARTIFACTS) -> int:
    """Trả số sự cố mới. Tin nhắn chỉ có mã merchant, chỉ số và ngưỡng; số thực tế chỉ nằm trong dashboard."""
    rules = published_rules(artifacts / "workflow/cases.sqlite3")
    if not rules:
        print("Chưa có quy tắc KPI nào được xuất bản")
        return 0
    if trino is None:
        from code_etl.ops.validate_batch import Trino

        trino = Trino()
    days = complete_days(trino, date.fromisoformat(day))
    found = breaches(rules, days, daily_totals(trino, days)) if days else []
    folder = artifacts / "kpi_alerts"
    folder.mkdir(exist_ok=True)
    created, unsent = 0, []
    for alert in found:
        path = folder / (alert["incident_id"] + ".json")
        if not path.exists():
            write(path, {"alert": alert, "at": datetime.now(UTC).isoformat(), "notified": False})
            created += 1
        record = json.loads(path.read_text())
        if not record["notified"]:
            unsent.append((path, record))
    if unsent:
        lines = [f"{a['merchant_id']} {METRICS[a['reason']]} ngày {a['data_date']} dưới {a['threshold']} {a['unit']} "
                 f"({a['severity']})" for a in (record["alert"] for _, record in unsent)]
        more = [f"và {len(lines) - MAX_LISTED} sự cố khác"] if len(lines) > MAX_LISTED else []
        sent = send_alert("KPI dưới ngưỡng", count=len(lines), incidents="; ".join(lines[:MAX_LISTED] + more))
        if sent or not os.environ.get("MP_ALERT_WEBHOOK_URL"):
            for path, record in unsent:
                write(path, {**record, "notified": True})
        else:
            # Sự cố đã nằm trong dashboard; để task thử lại phần gửi tin
            raise RuntimeError(f"Chưa gửi được tin cho {len(unsent)} sự cố KPI")
    print(f"{len(rules)} quy tắc, {len(days)} ngày đủ dữ liệu, {len(found)} lần dưới ngưỡng, {created} sự cố mới")
    return created
