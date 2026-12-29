"""Validate bounded chart buckets before publishing them alongside CDC totals."""

import json
import re
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from code_etl.shared.business.definitions import BIZ_TZ

ZONE = ZoneInfo(BIZ_TZ)
COUNT_FIELDS = ("transaction_count", "success_count", "failed_count")


def validated_series(raw, minutes, end, summary):
    if raw is None:
        return None
    if not isinstance(raw, str) or len(raw) > 64_000:
        raise ValueError("Series exceeds contract bounds")
    points = json.loads(raw)
    if not isinstance(points, list) or len(points) != minutes:
        raise ValueError("Incomplete bucket coverage")
    start = end - timedelta(minutes=minutes)
    totals = {key: 0 for key in COUNT_FIELDS}
    amount = Decimal("0.00")
    result = []
    for i, point in enumerate(points):
        expected_start = start + timedelta(minutes=i)
        bucket_start = datetime.fromisoformat(point["bucket_start"].replace("Z", "+00:00"))
        bucket_end = datetime.fromisoformat(point["bucket_end"].replace("Z", "+00:00"))
        if bucket_start.tzinfo is None or bucket_end.tzinfo is None:
            raise ValueError("Explicit bucket timezone required")
        if bucket_start != expected_start or bucket_end != expected_start + timedelta(minutes=1):
            raise ValueError("Gap/overlap or out-of-window bucket")
        if any(type(point[key]) is not int or not 0 <= point[key] <= 9_007_199_254_740_991 for key in COUNT_FIELDS):
            raise ValueError("Invalid bucket count")
        if point["success_count"] + point["failed_count"] != point["transaction_count"]:
            raise ValueError("Inconsistent bucket count")
        if not isinstance(point["amount_total"], str) or not re.fullmatch(r"\d+\.\d{2}", point["amount_total"]):
            raise ValueError("Exact decimal string required")
        money = Decimal(point["amount_total"])
        if point["transaction_count"] == 0 and money != 0:
            raise ValueError("Invalid empty bucket")
        amount += money
        for key in COUNT_FIELDS:
            totals[key] += point[key]
        result.append(
            dict(
                bucket_start=bucket_start.astimezone(ZONE).isoformat(),
                bucket_end=bucket_end.astimezone(ZONE).isoformat(),
                amount_total=point["amount_total"],
                **{key: point[key] for key in COUNT_FIELDS},
            )
        )
    if amount != Decimal(summary["amount_total"]) or any(totals[key] != summary[key] for key in COUNT_FIELDS):
        raise ValueError("Series does not reconcile to CDC summary")
    return result
