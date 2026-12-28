"""Kiểm tra độ mới của Gold: mỗi bảng phải có dữ liệu tới đúng ngày mong đợi. Chỉ đọc."""
from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from code_etl.shared.business.definitions import BIZ_TZ

GOLD = "lakehouse.gold"


class StaleDataError(RuntimeError):
    """Gold cũ hơn mức cho phép."""


def yesterday(now: datetime | None = None) -> date:
    """Ngày nghiệp vụ trọn vẹn gần nhất theo giờ VN."""
    return (now or datetime.now(ZoneInfo(BIZ_TZ))).astimezone(ZoneInfo(BIZ_TZ)).date() - timedelta(days=1)


def expected_days(day: date) -> dict[str, tuple[str, date]]:
    """{bảng: (biểu thức ngày mới nhất, ngày phải đạt)} khi pipeline đã xử lý xong `day`."""
    periods = ("rpt_store_period", "rpt_merchant_period", "rpt_region_period", "rpt_merchant_rank_mcc")
    return {
        "rpt_store_daily": ("max(txn_date)", day),
        "rpt_pos_recon_daily": ("max(txn_date)", day - timedelta(days=1)),  # đối soát chạy sau một ngày
        "mart_merchant_360": ("max(cob_dt)", day),
        **{table: ("max(CASE WHEN period_type='D' THEN period_start END)", day) for table in periods},
    }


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
