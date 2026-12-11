"""Ghi danh mục vào Oracle (REGION, DISTRICT, BRANCH, MCC, MERCHANT_PRODUCT).


Danh mục lấy từ reference.py nên mã tỉnh/chi nhánh/MCC luôn khớp với core.store.
Oracle chỉ giữ trạng thái hiện tại (D20): mỗi lần sinh ngày D, bảng bị ghi đè bằng trạng thái cuối ngày D.
Các hàm *_history thuần, tất định theo (seed, ngày), có thay đổi cố ý giữa kỳ để dim SCD2 có lịch sử.
"""
from __future__ import annotations

import logging
import os
import random
import re
from collections.abc import Iterator
from datetime import date, datetime, timedelta

from data_generator import reference as ref
from data_generator.simulate import VN_TZ

log = logging.getLogger("data_generator")


# Thay đổi cố ý của danh mục (D19), đặt sau ngày cắt dữ liệu (D22)
BRANCH_RENAMES: dict[date, tuple[str, str]] = {
    date(2026, 12, 2): ("HCM01", "Chi nhánh Sài Gòn"),
    date(2026, 12, 8): ("HN02", "Chi nhánh Thăng Long"),
    date(2026, 12, 15): ("DN01", "Chi nhánh Sông Hàn"),
    date(2026, 12, 22): ("CT02", "Chi nhánh Ninh Kiều"),
}
# (mcc_code, tên mới hoặc None, nhóm mới hoặc None)
MCC_CHANGES: dict[date, tuple[str, str | None, str | None]] = {
    date(2026, 12, 3): ("5814", None, "FAST_FOOD"),
    date(2026, 12, 9): ("5999", "Bán lẻ tổng hợp khác", None),
    date(2026, 12, 16): ("7230", None, "BEAUTY"),
    date(2026, 12, 23): ("4121", "Taxi/Giao hàng", None),
}


def _local(day: date, hour: int = 0) -> datetime:
    # cột TIMESTAMP của Oracle không mang múi giờ: quy ước lưu giá trị giờ VN
    return datetime(day.year, day.month, day.day, hour, tzinfo=VN_TZ).replace(tzinfo=None)


def branch_history(start: date, days: int) -> Iterator[tuple]:
    """(branch_code, ngày, branch_name, region_code) cho từng ngày."""
    names = {code: (name, region) for code, name, region in ref.BRANCHES}
    for d_idx in range(days):
        day = start + timedelta(days=d_idx)
        if day in BRANCH_RENAMES:
            code, new_name = BRANCH_RENAMES[day]
            names[code] = (new_name, names[code][1])
        for code in sorted(names):
            yield (code, day, *names[code])


def mcc_history(start: date, days: int) -> Iterator[tuple]:
    """(mcc_code, ngày, mcc_name, mcc_group) cho từng ngày."""
    rows = {m[0]: (m[1], m[2]) for m in ref.MCCS}
    for d_idx in range(days):
        day = start + timedelta(days=d_idx)
        if day in MCC_CHANGES:
            code, name, group = MCC_CHANGES[day]
            rows[code] = (name or rows[code][0], group or rows[code][1])
        for code in sorted(rows):
            yield (code, day, *rows[code])


def product_history(cfg: dict, merchants: list[tuple[str, date]], days: int) -> Iterator[tuple]:
    """(merchant_id, product_code, status, start_date, updated_at, ngày) cho từng ngày."""
    seed, ch = cfg["seed"], cfg["changes"]
    start = date.fromisoformat(cfg["start_date"])
    onboard = dict(merchants)
    pending = [p for mid, opened in sorted(merchants) for p in _products_for(seed, mid, opened, start)]
    state: dict[tuple[str, str], tuple[str, date, datetime]] = {}
    for d_idx in range(days):
        day = start + timedelta(days=d_idx)
        for mid, code, status, began, updated in pending:
            if began == day or (d_idx == 0 and began < day):
                state.setdefault((mid, code), (status, began, updated))
        if d_idx > 0:
            rng = random.Random(f"{seed}:product_change:{day.isoformat()}")
            for key in sorted(state):
                status, began, _ = state[key]
                if status == "ACTIVE" and rng.random() < ch["product_close_rate_per_day"]:
                    state[key] = ("CLOSED", began, _local(day, 2))
                elif status == "CLOSED" and rng.random() < ch["product_reopen_rate_per_day"]:
                    state[key] = ("ACTIVE", day, _local(day, 2))
            for mid in sorted(onboard):
                if onboard[mid] <= day and rng.random() < ch["product_open_rate_per_day"]:
                    missing = [c for c in ref.PRODUCT_CODES if (mid, c) not in state]
                    if missing:
                        state[(mid, rng.choice(missing))] = ("ACTIVE", day, _local(day, 2))
        for mid, code in sorted(state):
            yield (mid, code, *state[(mid, code)], day)


def _products_for(seed: int, merchant_id: str, onboard: date, start: date) -> list[tuple]:
    rng = random.Random(f"{seed}:product:{merchant_id}")
    out = []
    for code, p in (("POS_TERMINAL", 0.35), ("WORKING_CAPITAL_LOAN", 0.12), ("SAVINGS", 0.18)):
        if rng.random() < p:
            # phần lớn đã dùng từ trước kỳ mô phỏng, một ít mới mở trong kỳ
            began = onboard if rng.random() < 0.8 else max(start, onboard)
            out.append((merchant_id, code, "ACTIVE", began, _local(began)))
    return out


def load_oracle(cfg: dict, merchants: list[tuple[str, date]], day: date) -> None:
    """Ghi đè danh mục bằng trạng thái cuối ngày `day` (D20). merchants: (merchant_id, onboard_date) tới ngày đó."""
    start = date.fromisoformat(cfg["start_date"])
    days = (day - start).days + 1
    branches = [(r[0], r[2], r[3]) for r in branch_history(start, days) if r[1] == day]
    mccs = [(r[0], r[2], r[3]) for r in mcc_history(start, days) if r[1] == day]
    products = [r[:5] for r in product_history(cfg, merchants, days) if r[5] == day]
    with oracle_connect() as conn:
        cur = conn.cursor()
        # xóa theo thứ tự khóa ngoại rồi nạp lại trong một transaction
        for t in ("MERCHANT_PRODUCT", "BRANCH", "DISTRICT", "REGION", "MCC"):
            cur.execute(f"DELETE FROM {t}")
        cur.executemany("INSERT INTO REGION VALUES (:1, :2, :3)", ref.REGIONS)
        cur.executemany("INSERT INTO DISTRICT VALUES (:1, :2, :3)", ref.DISTRICTS)
        cur.executemany("INSERT INTO BRANCH (BRANCH_CODE, BRANCH_NAME, REGION_CODE) VALUES (:1, :2, :3)", branches)
        cur.executemany("INSERT INTO MCC (MCC_CODE, MCC_NAME, MCC_GROUP) VALUES (:1, :2, :3)", mccs)
        cur.executemany(
            "INSERT INTO MERCHANT_PRODUCT (MERCHANT_ID, PRODUCT_CODE, STATUS, START_DATE, UPDATED_AT) "
            "VALUES (:1, :2, :3, :4, :5)", products)
        conn.commit()
    log.info("Oracle %s: %d region, %d district, %d branch, %d mcc, %d merchant_product",
             day, len(ref.REGIONS), len(ref.DISTRICTS), len(branches), len(mccs), len(products))


def oracle_connect():
    import oracledb

    return oracledb.connect(
        user=os.environ["ORACLE_USER"],
        password=os.environ["ORACLE_APP_PASSWORD"],
        dsn=f"{os.environ.get('ORACLE_HOST', 'oracle')}:1521/{os.environ.get('ORACLE_SERVICE', 'XEPDB1')}",
    )


def ddl_statements(text: str) -> list[str]:
    """Các câu CREATE trong DDL Oracle (bỏ phần cấu hình PDB chạy bằng SYS lúc khởi tạo volume)."""
    body = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in body.split(";") if s.strip().upper().startswith("CREATE ")]
