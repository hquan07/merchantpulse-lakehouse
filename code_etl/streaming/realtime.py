"""Bounded demo aggregation: summary and exact 60-second series from one CDC state."""

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

WINDOWS = (5, 15, 60)
MAX_EVENTS = 500


def utc(value):
    # Spark TimestampType is collected as a naive UTC datetime in the UTC driver.
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (value.replace(tzinfo=UTC) if value.tzinfo is None else value).astimezone(UTC)


def projection_rows(events, as_of, cutover_at, published_at):
    if len(events) > MAX_EVENTS:
        raise ValueError("Demo aggregation exceeds its 500-event memory bound")
    end = utc(as_of)
    result = []
    for minutes in WINDOWS:
        start = end - timedelta(minutes=minutes)
        points = [
            dict(
                bucket_start=(start + timedelta(minutes=i)).isoformat(),
                bucket_end=(start + timedelta(minutes=i + 1)).isoformat(),
                transaction_count=0,
                amount_total=Decimal("0.00"),
                success_count=0,
                failed_count=0,
            )
            for i in range(minutes)
        ]
        latest = None
        for event in events:
            if event["op"] not in ("c", "u") or event["txn_type"] != "PAYMENT":
                continue
            timestamp = utc(event["event_time"])
            if not start <= timestamp < end:
                continue
            amount = event["amount"]
            if isinstance(amount, (float, bool)):
                raise ValueError("Exact decimal money required")
            amount = Decimal(str(amount))
            if not amount.is_finite() or amount <= 0 or amount != amount.quantize(Decimal("0.01")):
                raise ValueError("Invalid amount")
            if event["status"] not in ("SUCCESS", "FAILED"):
                raise ValueError("Invalid payment status")
            point = points[(timestamp - start) // timedelta(minutes=1)]
            point["transaction_count"] += 1
            point["success_count" if event["status"] == "SUCCESS" else "failed_count"] += 1
            point["amount_total"] += amount
            latest = max(latest, timestamp) if latest else timestamp
        total = sum((point["amount_total"] for point in points), Decimal("0.00"))
        for point in points:
            point["amount_total"] = format(point["amount_total"], ".2f")
        result.append(
            dict(
                window_minutes=minutes,
                transaction_count=sum(p["transaction_count"] for p in points),
                amount_total=total,
                success_count=sum(p["success_count"] for p in points),
                failed_count=sum(p["failed_count"] for p in points),
                latest_event_at=latest,
                source_watermark_at=end,
                projection_updated_at=utc(published_at),
                cutover_at=utc(cutover_at),
                series_json=json.dumps(points, separators=(",", ":")),
            )
        )
    return result
