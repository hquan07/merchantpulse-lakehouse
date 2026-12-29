"""Read-only independent SQL parity for CDC revenue/store/merchant report scopes."""

import argparse
import datetime as dt
import json
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode

from tools.cdc.realtime import verified
from tools.cdc.realtime_service import alive
from tools.cdc.sandbox import save
from tools.dashboard_api import open_api

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--session", type=Path, required=True)
a = p.parse_args()
d = verified(a.session)
assert not alive(d), "Stop the periodic producer gracefully for source parity"
checks = []
for minutes in (5, 15, 60):
    for filters in ({}, {"merchant_id": "P8_MERCHANT"}, {"store_id": "P8_STORE"}):
        params = urlencode(dict(window_minutes=minutes, **filters))
        with open_api("http://127.0.0.1:8090/api/dashboard/realtime/analytics?" + params, timeout=10) as r:
            body = json.load(r)
        assert body["status"] != "unavailable", body
        start = dt.datetime.fromisoformat(body["window_start"]).isoformat()
        end = dt.datetime.fromisoformat(body["window_end"]).isoformat()
        clause = "".join(f" AND {key}='{value}'" for key, value in filters.items())
        source = json.loads(
            d.pg(f"""SELECT row_to_json(t) FROM (SELECT
   coalesce(sum(amount) FILTER(WHERE txn_type='PAYMENT' AND status='SUCCESS'),0)::text revenue,
   coalesce(sum(amount) FILTER(WHERE txn_type='REFUND' AND status='SUCCESS'),0)::text refund_amount,
   count(*) FILTER(WHERE txn_type='PAYMENT' AND status='SUCCESS') txn_count,
   count(*) FILTER(WHERE txn_type='PAYMENT' AND status='FAILED') failed_txn_count,
   count(*) FILTER(WHERE txn_type='REFUND' AND status='SUCCESS') refund_count
   FROM core.payment_txn WHERE event_time>=timestamptz '{start}' AND event_time<timestamptz '{end}' {clause}) t""")
        )
        for key in ("revenue", "refund_amount"):
            assert Decimal(body["summary"][key]) == Decimal(source[key])
        for key in ("txn_count", "failed_txn_count", "refund_count"):
            assert body["summary"][key] == source[key]
        assert Decimal(body["summary"]["net_revenue"]) == Decimal(source["revenue"]) - Decimal(source["refund_amount"])
        for group in ("chart", "merchants", "stores"):
            assert sum((Decimal(row["revenue"]) for row in body[group]), Decimal(0)) == Decimal(source["revenue"])
        checks.append(dict(minutes=minutes, filters=filters, summary=body["summary"]))
save(d.out / "business-analytics-acceptance.json", {"passed": True, "checks": checks})
print("PASS9 sourceSQL/report scopes: revenue, refunds, net, counts and chart/merchant/store totals")
