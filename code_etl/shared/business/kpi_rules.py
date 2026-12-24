"""Quy tắc KPI dùng chung: dashboard xuất bản, pipeline ngày đánh giá. Hai bên phải tạo ra cùng một mã sự cố."""
from __future__ import annotations

import hashlib
import json
from decimal import Decimal

METRICS = {"revenue": "doanh thu", "txn_count": "số giao dịch"}


def digest(data) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def incident(rule: dict, day: str, actual: str) -> dict:
    """Sự cố của một quy tắc trong một ngày. Mã chỉ phụ thuộc quy tắc và ngày, nên mỗi ngày có tối đa một sự cố."""
    return {
        "merchant_id": rule["merchant_id"],
        "data_date": day,
        "incident_id": "kpi-" + digest([rule["id"], day])[:32],
        "severity": rule["severity"],
        "source": "KPI",
        "reason": rule["metric"],
        "actual": actual,
        "threshold": rule["threshold"],
        "unit": rule["unit"],
        "rule_version": rule["version"],
    }


def breaches(rules: list[dict], days: list[str], totals: dict[tuple[str, str], dict[str, str]]) -> list[dict]:
    """Sự cố của mọi quy tắc trong các ngày đã đủ dữ liệu.

    Chỉ xét ngày sau `end` của quy tắc: các ngày trước đó người dùng đã thấy lúc xuất bản. Ngày đủ dữ liệu mà `totals`
    không có dòng nào của merchant nghĩa là cả ngày không bán được gì, nên tính là 0 chứ không bỏ qua.
    """
    found = []
    for rule in rules:
        for day in days:
            actual = totals.get((rule["merchant_id"], day), {}).get(rule["metric"]) or "0"
            if day > rule["end"] and Decimal(actual) < Decimal(rule["threshold"]):
                found.append(incident(rule, day, actual))
    return found
