"""Kiểm tra độ mới của Gold: mỗi bảng phải có dữ liệu tới đúng ngày mong đợi. Chỉ đọc."""
from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.shared.utils.yaml_loader import load_job_specs

GOLD = "lakehouse.gold"


class StaleDataError(RuntimeError):
    """Gold cũ hơn mức cho phép."""


def yesterday(now: datetime | None = None) -> date:
    """Ngày nghiệp vụ trọn vẹn gần nhất theo giờ VN."""
    return (now or datetime.now(ZoneInfo(BIZ_TZ))).astimezone(ZoneInfo(BIZ_TZ)).date() - timedelta(days=1)


# overwrite_scope của YAML quyết định cột ngày của bảng và bảng chạy chậm mấy ngày so với pipeline
NEWEST_DAY = {
    "daily": ("max(txn_date)", 0),
    "previous_day": ("max(txn_date)", 1),  # đối soát chạy sau một ngày
    "snapshot": ("max(cob_dt)", 0),
    "periods": ("max(CASE WHEN period_type='D' THEN period_start END)", 0),
}


def expected_days(day: date) -> dict[str, tuple[str, date]]:
    """{bảng: (biểu thức ngày mới nhất, ngày phải đạt)} của mọi bảng Gold khi pipeline đã xử lý xong `day`."""
    expected = {}
    for spec in load_job_specs("gold"):
        column, lag = NEWEST_DAY[spec.raw["target"]["overwrite_scope"]]
        expected[spec.table] = (column, day - timedelta(days=lag))
    return expected


def stale_tables(query, day: date) -> dict[str, str]:
    """{bảng: ngày mới nhất hiện có} của các bảng chưa đạt. `query` nhận SQL và trả danh sách dòng."""
    stale = {}
    for table, (column, required) in expected_days(day).items():
        value = query(f"SELECT cast({column} AS varchar) FROM {GOLD}.{table}")[0][0]
        if value is None or date.fromisoformat(value) < required:
            stale[table] = f"{value} (cần {required})"
    return stale


def require_fresh(day: date | str) -> None:
    from code_etl.ops.validate_batch import Trino

    stale = stale_tables(Trino().query, date.fromisoformat(str(day)))
    if stale:
        raise StaleDataError(f"Gold chưa có dữ liệu tới {day}: {stale}")
