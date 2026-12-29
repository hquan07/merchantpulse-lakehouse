"""Bounded P10 runtime acceptance. Only verified isolated session writes."""

import argparse
import json
from pathlib import Path

from dashboard.trino import Trino
from tools.cdc.realtime import generate, publish, verified
from tools.cdc.sandbox import save

p = argparse.ArgumentParser()
p.add_argument("--session", type=Path, required=True)
p.add_argument("--projection-only", action="store_true", help="Stop after mutation parity and projection retry")
a = p.parse_args()
d = verified(a.session)
evidence = {}
# A retry of the original generator run must not emit more rows/events.
before = d.pg("SELECT count(*) FROM core.payment_txn")
r = generate(d, "p10_first", 5)
assert r["retry"] and r["inserted"] == 0 and before == d.pg("SELECT count(*) FROM core.payment_txn")
evidence["generator_retry"] = r
for count in (0, 21, 4):
    try:
        generate(d, "p10_first", count)
    except RuntimeError:
        pass
    else:
        raise AssertionError("Invalid/reconfigured batch accepted")
d.pg("UPDATE p10.session_guard SET paused=true")
try:
    try:
        generate(d, "must_refuse_when_paused", 1)
    except RuntimeError:
        pass
    else:
        raise AssertionError("Pause ignored")
finally:
    d.pg("UPDATE p10.session_guard SET paused=false")
assert before == d.pg("SELECT count(*) FROM core.payment_txn")
evidence["invalid_and_pause_refused"] = True
# All changes below are synthetic CDC mutation fixtures, not generator behavior.
ids = r["ids"]
assert all(x.startswith("P10_") for x in ids)
d.pg(f"""BEGIN;
UPDATE core.payment_txn SET event_time=now() WHERE txn_type='PAYMENT';
UPDATE core.payment_txn SET amount=99.25,status='FAILED' WHERE txn_id='{ids[0]}';
DELETE FROM core.payment_txn WHERE txn_id='{ids[1]}';
INSERT INTO core.payment_txn(txn_id,merchant_id,store_id,channel,txn_type,status,amount,event_time)
 VALUES('P10_LATE','P8_MERCHANT','P8_STORE','QR','PAYMENT','SUCCESS',7.25,now()-interval '1 day');
INSERT INTO core.payment_txn(txn_id,merchant_id,store_id,channel,txn_type,status,amount,event_time,original_txn_id)
 VALUES('P10_REFUND','P8_MERCHANT','P8_STORE','QR','REFUND','SUCCESS',0.50,now(),'{ids[0]}');
COMMIT;""")
evidence["mutations"] = "update amount/status/event-time, delete+tombstone, late PAYMENT, REFUND"
proof = publish(d)
evidence["progress"] = proof
api = Trino("http://127.0.0.1:28085")
rows = api.query(
    "SELECT window_minutes,transaction_count,cast(amount_total AS varchar) amount_total,"
    "success_count,failed_count FROM lakehouse.serving.v_realtime_payment_dashboard ORDER BY window_minutes"
)
if [row["window_minutes"] for row in rows] != [5, 15, 60]:
    raise ValueError("Missing or duplicate projection windows")
for row in rows:
    minutes = row["window_minutes"]
    stamp = proof["observed_at"]
    expected = json.loads(
        d.pg(f"""SELECT row_to_json(t) FROM (SELECT count(*) transaction_count,
      coalesce(sum(amount),0)::text amount_total,count(*) FILTER(WHERE status='SUCCESS') success_count,
      count(*) FILTER(WHERE status='FAILED') failed_count FROM core.payment_txn
      WHERE txn_type='PAYMENT' AND event_time >= timestamptz '{stamp}' - interval '{minutes} minutes'
      AND event_time < timestamptz '{stamp}') t""")
    )
    assert {k: v for k, v in row.items() if k != "window_minutes"} == expected, (row, expected)
evidence["projection_source_parity"] = rows
# Retry the exact same verified publication (fixed as_of) after the previous Iceberg commit.
d.spark("projection-retry", "tools/cdc/realtime_projection_job.py", "/evidence/progress-proof.json")
after = api.query(
    "SELECT window_minutes,transaction_count,cast(amount_total AS varchar) amount_total,"
    "success_count,failed_count FROM lakehouse.serving.v_realtime_payment_dashboard ORDER BY window_minutes"
)
assert rows == after
evidence["projection_retry_idempotent"] = True
if a.projection_only:
    output = d.out / "p10-projection-acceptance.json"
else:
    # Reuse the P9 drills with a separate replay checkpoint.
    d.restart("consumer")
    d.replay()
    evidence["consumer_restart_and_replay"] = True
    output = d.out / "p10-acceptance.json"
save(output, evidence)
print(json.dumps({"passed": True, "evidence": str(output)}))
