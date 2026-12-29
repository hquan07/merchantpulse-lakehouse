"""Independent source SQL parity for all real CDC chart windows; source must be stopped."""

import argparse
import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

from tools.cdc.realtime import verified
from tools.cdc.realtime_service import alive
from tools.cdc.sandbox import save
from tools.dashboard_api import open_api

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--session", type=Path, required=True)
a = p.parse_args()
d = verified(a.session)
assert not alive(d), "Stop the periodic producer before source parity; retain its policy/checkpoint"
results = []
for minutes in (5, 15, 60):
    with open_api(f"http://127.0.0.1:8092/api/dashboard/realtime?window_minutes={minutes}", timeout=10) as r:
        body = json.load(r)
    assert body["series_status"] == "available", body
    start = dt.datetime.fromisoformat(body["window_start"]).isoformat()
    end = dt.datetime.fromisoformat(body["window_end"]).isoformat()
    rows = json.loads(
        d.pg(f"""SELECT coalesce(json_agg(t),'[]') FROM (
      SELECT floor(extract(epoch FROM (event_time-timestamptz '{start}'))/60)::int bucket,
      count(*) transaction_count,sum(amount)::text amount_total,
      count(*) FILTER (WHERE status='SUCCESS') success_count,
      count(*) FILTER (WHERE status='FAILED') failed_count
      FROM core.payment_txn WHERE txn_type='PAYMENT'
      AND event_time>=timestamptz '{start}' AND event_time<timestamptz '{end}'
      GROUP BY 1 ORDER BY 1) t""")
    )
    expected = {row["bucket"]: row for row in rows}
    for i, point in enumerate(body["series"]):
        other = expected.get(i, dict(transaction_count=0, success_count=0, failed_count=0, amount_total="0.00"))
        for key in ("transaction_count", "success_count", "failed_count"):
            assert point[key] == other[key], (minutes, i, key, point, other)
        assert Decimal(point["amount_total"]) == Decimal(other["amount_total"])
    assert sum(point["transaction_count"] for point in body["series"]) == body["data"]["transaction_count"]
    assert sum(Decimal(point["amount_total"]) for point in body["series"]) == Decimal(body["data"]["amount_total"])
    results.append(body)
save(d.out / "charts-acceptance.json", {"passed": True, "windows": results, "source_sql_bucket_parity": True})
print("PASS independent source SQL/chart parity for5/15/60 minutes, exact decimal and contiguous buckets")
