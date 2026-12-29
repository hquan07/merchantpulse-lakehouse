"""Validate projected aggregates and derive scoped CDC business reports, never query Silver."""

import json
import re
from datetime import timedelta
from decimal import Decimal

from code_etl.streaming.analytics import COUNTS, FIELDS, MONEY, add, empty
from code_etl.streaming.catalog import validate as validate_catalog

ID = re.compile(r"[A-Za-z0-9_-]{1,40}", re.ASCII)


def metrics(row):
    result = empty()
    for key in COUNTS:
        value = row[key]
        if type(value) is not int or not 0 <= value <= 500:
            raise ValueError("Invalid aggregate count")
        result[key] = value
    for key in MONEY:
        value = row[key]
        if not isinstance(value, str) or not re.fullmatch(r"\d+\.\d{2}", value):
            raise ValueError("Exact decimal aggregate required")
        result[key] = Decimal(value)
    if result["pos_txn_count"] + result["qr_txn_count"] != result["txn_count"]:
        raise ValueError("Inconsistent channel counts")
    if result["revenue"] > result["payment_amount"]:
        raise ValueError("Inconsistent payment amount")
    return result


def finish(values):
    result = {**{key: values[key] for key in COUNTS}, **{key: format(values[key], ".2f") for key in MONEY}}
    result["net_revenue"] = format(values["revenue"] - values["refund_amount"], ".2f")
    result["avg_ticket"] = format(values["revenue"] / values["txn_count"], "f") if values["txn_count"] else None
    total = values["txn_count"] + values["failed_txn_count"]
    result["success_rate"] = format(Decimal(values["txn_count"]) / total, "f") if total else None
    result["refund_rate"] = format(values["refund_amount"] / values["revenue"], "f") if values["revenue"] else None
    return result


def parse_projection(raw):
    """(decoded projection, its catalog or None); size and version are checked before anything is trusted."""
    if not isinstance(raw, str) or len(raw) > 256_000:
        raise ValueError("Analytics unavailable or too large")
    value = json.loads(raw)
    if value.get("version") not in (1, 2) or not isinstance(value.get("buckets"), list) or len(value["buckets"]) > 500:
        raise ValueError("Invalid analytic projection")
    catalog = value.get("catalog") if value["version"] == 2 else None
    if value["version"] == 2 and catalog is None:
        raise ValueError("Version 2 requires its catalog")
    return value, catalog


def bucket_metrics(buckets, minutes):
    """[((minute, merchant, store), metrics)] with every key valid and used once."""
    points = {}
    for point in buckets:
        key = (point["bucket_index"], point["merchant_id"], point["store_id"])
        if type(key[0]) is not int or not 0 <= key[0] < minutes or key in points:
            raise ValueError("Invalid/duplicate bucket")
        if not ID.fullmatch(key[1]) or not ID.fullmatch(key[2]):
            raise ValueError("Invalid group identity")
        points[key] = metrics(point)
    return list(points.items())


def require_reconciled(points, control, raw_summary):
    """The groups must add up to the control totals, and those to the separately published CDC summary."""
    all_values = empty()
    for _, data in points:
        add(all_values, data)
    if any(all_values[key] != control[key] for key in FIELDS):
        raise ValueError("Sparse groups do not reconcile")
    if (
        control["txn_count"] != raw_summary["success_count"]
        or control["failed_txn_count"] != raw_summary["failed_count"]
        or control["payment_amount"] != Decimal(raw_summary["amount_total"])
    ):
        raise ValueError("Analytics and CDC summary do not reconcile")


def catalog_status(catalog, metadata, merchant_names, store_names):
    if not catalog:
        return "unavailable"
    known = all(merchant in merchant_names and store in store_names for merchant, store in metadata)
    return "available" if known else "partial"


def report(raw, minutes, end, raw_summary, filters):
    value, catalog = parse_projection(raw)
    merchant_names, store_names = validate_catalog(catalog) if catalog is not None else ({}, {})

    def identity(merchant, store=None):
        name = merchant_names.get(merchant, {})
        result = dict(
            merchant_id=merchant, merchant_name=name.get("merchant_name"), catalog_source=name.get("source_kind")
        )
        if store is not None:
            shop = store_names.get(store, {})
            if shop and shop["merchant_id"] != merchant:
                raise ValueError("Store/merchant catalog mismatch")
            result.update(store_id=store, store_name=shop.get("store_name"))
        return result

    control = metrics(value["control"])
    points = bucket_metrics(value["buckets"], minutes)
    require_reconciled(points, control, raw_summary)
    metadata = {(merchant, store) for (_, merchant, store), _ in points}
    total = empty()
    series = [empty() for _ in range(minutes)]
    merchants = {}
    stores = {}
    for (index, merchant, store), data in points:
        if filters.get("merchant_id") and filters["merchant_id"] != merchant:
            continue
        if filters.get("store_id") and filters["store_id"] != store:
            continue
        add(total, data)
        add(series[index], data)
        add(merchants.setdefault(merchant, empty()), data)
        add(stores.setdefault((merchant, store), empty()), data)
    start = end - timedelta(minutes=minutes)
    chart = [
        dict(
            bucket_start=(start + timedelta(minutes=i)).isoformat(),
            bucket_end=(start + timedelta(minutes=i + 1)).isoformat(),
            **finish(data),
        )
        for i, data in enumerate(series)
    ]
    merchant_rows = [dict(identity(key), **finish(data)) for key, data in merchants.items()]
    store_rows = [dict(identity(key[0], key[1]), **finish(data)) for key, data in stores.items()]
    for rows in (merchant_rows, store_rows):
        rows.sort(key=lambda r: (-Decimal(r["revenue"]), r["merchant_id"], r.get("store_id", "")))
    summary = dict(
        finish(total), merchants=len(merchants), store_count=len({store for _, store in stores})
    )
    return dict(
        summary=summary,
        chart=chart,
        merchants=merchant_rows,
        stores=store_rows,
        metadata=[
            identity(m, s)
            for m, s in sorted(metadata | {(row["merchant_id"], row["store_id"]) for row in store_names.values()})
        ],
        catalog=catalog,
        catalog_status=catalog_status(catalog, metadata, merchant_names, store_names),
        filters=filters,
    )
