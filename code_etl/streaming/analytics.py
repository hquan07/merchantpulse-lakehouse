"""Non-PII sparse CDC business aggregates for dashboard source selection."""

import json
from datetime import timedelta
from decimal import Decimal

from code_etl.streaming.catalog import validate as validate_catalog
from code_etl.streaming.realtime import MAX_EVENTS, utc

COUNTS = ("txn_count", "failed_txn_count", "refund_count", "pos_txn_count", "qr_txn_count")
MONEY = ("revenue", "refund_amount", "payment_amount")
FIELDS = (*COUNTS, *MONEY)


def empty():
    return {**{k: 0 for k in COUNTS}, **{k: Decimal("0.00") for k in MONEY}}


def contribution(event):
    result = empty()
    amount = event["amount"]
    if isinstance(amount, (float, bool)):
        raise ValueError("Exact decimal money required")
    amount = Decimal(str(amount))
    if not amount.is_finite() or amount <= 0:
        raise ValueError("Invalid amount")
    if event["txn_type"] == "PAYMENT":
        result["payment_amount"] = amount
        if event["status"] == "SUCCESS":
            result["revenue"] = amount
            result["txn_count"] = 1
            if event.get("channel") in ("POS", "QR"):
                result["pos_txn_count" if event["channel"] == "POS" else "qr_txn_count"] = 1
        elif event["status"] == "FAILED":
            result["failed_txn_count"] = 1
        else:
            raise ValueError("Invalid payment status")
    elif event["txn_type"] == "REFUND" and event["status"] == "SUCCESS":
        result["refund_amount"] = amount
        result["refund_count"] = 1
    return result


def add(target, source):
    for key in FIELDS:
        target[key] += source[key]


def encoded(metrics):
    return {**{key: metrics[key] for key in COUNTS}, **{key: format(metrics[key], ".2f") for key in MONEY}}


def analytics_json(events, minutes, as_of, catalog=None):
    if len(events) > MAX_EVENTS:
        raise ValueError("Bounded demo events exceeded")
    end = utc(as_of)
    start = end - timedelta(minutes=minutes)
    groups = {}
    control = empty()
    for event in events:
        if event["op"] not in ("c", "u"):
            continue
        timestamp = utc(event["event_time"])
        if not start <= timestamp < end:
            continue
        values = contribution(event)
        if not any(values.values()):
            continue
        merchant = event.get("merchant_id")
        store = event.get("store_id")
        if not merchant or not store:
            raise ValueError("Merchant/store identity required")
        key = ((timestamp - start) // timedelta(minutes=1), merchant, store)
        if key not in groups:
            groups[key] = empty()
        add(groups[key], values)
        add(control, values)
    buckets = [
        dict(bucket_index=index, merchant_id=merchant, store_id=store, **encoded(metrics))
        for (index, merchant, store), metrics in sorted(groups.items())
    ]
    payload = dict(version=1, control=encoded(control), buckets=buckets)
    if catalog is not None:
        validate_catalog(catalog)
        payload.update(version=2, catalog=catalog)
    return json.dumps(payload, separators=(",", ":"))
