"""Ghi file SFTP theo ngày (D2): pos_switch_YYYYMMDD.csv và settlement_YYYYMMDD.csv.

Cấu trúc file: `H|<nguồn>|<yyyymmdd>`, dòng tên cột, các dòng dữ liệu, `T|<số dòng>|<tổng tiền>`.
Trailer là hợp đồng giữa nguồn và Bronze: Bronze từ chối file nếu số dòng/tổng tiền không khớp.

pos_switch: giao dịch POS thành công phía switch của ngày. Cố ý lệch với core ~switch_mismatch_rate:
thiếu dòng (MISSING_IN_SWITCH), dư dòng (MISSING_IN_CORE), sai số tiền (AMOUNT_MISMATCH) —
để bài toán đối soát có đáp án biết trước.
settlement: tiền thực trả merchant theo ngày: gross - fee - hoàn tiền trong ngày = net.
"""
from __future__ import annotations

import os
import random
from collections import defaultdict
from decimal import Decimal

from data_generator.simulate import DayBatch


def _write(path: str, source: str, day_str: str, columns: list[str], rows: list[list], amount_idx: int) -> None:
    total = sum(Decimal(r[amount_idx]) for r in rows)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(f"H|{source}|{day_str}\n")
        f.write(",".join(columns) + "\n")
        for r in rows:
            f.write(",".join(str(v) for v in r) + "\n")
        f.write(f"T|{len(rows)}|{total:.2f}\n")


def write_day(b: DayBatch, cfg: dict, out_dir: str) -> dict[str, int]:
    """Ghi 2 file của ngày b.day; trả về số bản ghi cố ý lệch để đối chiếu khi demo đối soát."""
    os.makedirs(out_dir, exist_ok=True)
    day_str = f"{b.day:%Y%m%d}"
    rng = random.Random(f"{cfg['seed']}:sftp:{b.day.isoformat()}")
    mismatch = cfg["sftp"]["switch_mismatch_rate"]
    injected = {"missing_in_switch": 0, "missing_in_core": 0, "amount_mismatch": 0}

    # --- pos_switch ---
    rows: list[list] = []
    for t in b.txns:
        if t.channel != "POS" or t.txn_type != "PAYMENT" or t.status != "SUCCESS":
            continue
        r = rng.random()
        if r < mismatch / 3:
            injected["missing_in_switch"] += 1
            continue
        amount = t.amount
        if r < 2 * mismatch / 3:
            amount += 1000
            injected["amount_mismatch"] += 1
        rows.append([t.txn_id, t.merchant_id, t.store_id, f"{amount}.00", t.event_time.isoformat(),
                     f"SW{t.txn_id[1:]}"])
        if rng.random() < mismatch / 3:
            injected["missing_in_core"] += 1
            rows.append([f"X{t.txn_id[1:]}", t.merchant_id, t.store_id, f"{t.amount}.00",
                         t.event_time.isoformat(), f"SWX{t.txn_id[1:]}"])
    _write(os.path.join(out_dir, f"pos_switch_{day_str}.csv"), "pos_switch", day_str,
           ["txn_id", "merchant_id", "store_id", "amount", "event_time", "switch_ref"], rows, 3)

    # --- settlement ---
    gross: dict[str, int] = defaultdict(int)
    refund: dict[str, int] = defaultdict(int)
    for t in b.txns:
        if t.status != "SUCCESS":
            continue
        (gross if t.txn_type == "PAYMENT" else refund)[t.merchant_id] += t.amount
    fee_rate = cfg["sftp"]["fee_rate"]
    srows = []
    for mid in sorted(set(gross) | set(refund)):
        g, fee = gross[mid], round(gross[mid] * fee_rate)
        srows.append([mid, b.day.isoformat(), f"{g}.00", f"{fee}.00", f"{g - fee - refund[mid]}.00"])
    _write(os.path.join(out_dir, f"settlement_{day_str}.csv"), "settlement", day_str,
           ["merchant_id", "settle_date", "gross", "fee", "net"], srows, 2)
    return injected
