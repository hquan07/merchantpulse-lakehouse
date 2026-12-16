"""Publish one atomic non-PII aggregate snapshot from reconciled CDC state.

Operator passes a recent verified progress proof, never an arbitrary fresh heartbeat.
The proof is emitted only by p10_demo after source/CDC/Silver/checkpoint reconciliation.
"""

import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession

from code_etl.streaming.analytics import analytics_json
from code_etl.streaming.catalog import validate as validate_catalog
from code_etl.streaming.contract import boundary, digest
from code_etl.streaming.realtime import MAX_EVENTS, projection_rows

proof = json.loads(Path(sys.argv[1]).read_text())
session = json.loads(Path("/evidence/session.json").read_text())
consumer = json.loads(Path("/evidence/consumer.json").read_text())
cutover_manifest = json.loads(Path("/evidence/cutover.json").read_text())
assert session["project"].startswith("merchantpulse_p9_demo_") and session["initialized"]
assert consumer.get("isolated_test") is True and cutover_manifest["source_baseline"]["rows"] == 0

assert proof["session_token"] == session["token"] and proof["cutover_sha256"] == digest(cutover_manifest)
observed = datetime.fromisoformat(proof["observed_at"])
assert proof["lag"] == 0 and proof["passed"] and (datetime.now(UTC) - observed).total_seconds() < 120
s = SparkSession.builder.appName("P10-serving-projection").getOrCreate()
s.sparkContext.setLogLevel("WARN")
s.conf.set("spark.sql.session.timeZone", "UTC")
state = "lakehouse.bronze_cdc.payment_txn_state"
fact = "lakehouse.silver.fact_payment_txn"
for table, key in ((state, "state_snapshot"), (fact, "silver_snapshot")):
    current = s.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    assert current == proof[key], "Reconciliation proof no longer matches sink"
assert not s.table(state).filter(f"source_lsn < {boundary(cutover_manifest)}").take(1)
# Never publish between state and Silver commits. Compare both directions by source fields.
cols = "txn_id,merchant_id,store_id,channel,txn_type,status,amount,event_time,created_at"
a = s.sql(f"SELECT {cols} FROM {state} WHERE op IN ('c','u')")
b = s.sql(f"SELECT {cols} FROM {fact}")
assert not a.exceptAll(b).take(1) and not b.exceptAll(a).take(1), "state/Silver commit skew"
s.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.realtime")
s.sql("""CREATE TABLE IF NOT EXISTS lakehouse.realtime.payment_dashboard (
  window_minutes INT, transaction_count BIGINT, amount_total DECIMAL(28,2),
  success_count BIGINT, failed_count BIGINT, latest_event_at TIMESTAMP,
  source_watermark_at TIMESTAMP, projection_updated_at TIMESTAMP, cutover_at TIMESTAMP,
  series_json STRING, analytics_json STRING
) USING iceberg""")
if "series_json" not in s.table("lakehouse.realtime.payment_dashboard").columns:
    s.sql("ALTER TABLE lakehouse.realtime.payment_dashboard ADD COLUMN series_json STRING")
if "analytics_json" not in s.table("lakehouse.realtime.payment_dashboard").columns:
    s.sql("ALTER TABLE lakehouse.realtime.payment_dashboard ADD COLUMN analytics_json STRING")
# Bound collection by the largest supported window, not by lifetime event count.
# History remains in Bronze/Silver; no retention, offset or checkpoint is changed.
start = (observed - timedelta(minutes=60)).replace(tzinfo=None).isoformat(sep=" ")
end = observed.replace(tzinfo=None).isoformat(sep=" ")
events = [
    row.asDict()
    for row in s.sql(
        f"SELECT op,txn_type,status,amount,event_time,merchant_id,store_id,channel FROM {state} "
        f"WHERE op IN ('c','u') AND event_time>=TIMESTAMP '{start}' AND event_time<TIMESTAMP '{end}' "
        f"LIMIT {MAX_EVENTS + 1}"
    ).collect()
]
rows = projection_rows(events, observed, proof["cutover_at"], datetime.now(UTC))
catalog = None
if s.catalog.tableExists("lakehouse.realtime.dashboard_catalog"):
    catalogs = s.table("lakehouse.realtime.dashboard_catalog").limit(2).collect()
    assert len(catalogs) == 1 and len(catalogs[0].catalog_json) <= 64_000, "Invalid catalog snapshot"
    catalog = json.loads(catalogs[0].catalog_json)
    validate_catalog(catalog)
for row in rows:
    row["analytics_json"] = analytics_json(events, row["window_minutes"], observed, catalog)
schema = (
    "window_minutes int, transaction_count long, amount_total decimal(28,2), "
    "success_count long, failed_count long, latest_event_at timestamp, "
    "source_watermark_at timestamp, projection_updated_at timestamp, cutover_at timestamp, "
    "series_json string, analytics_json string"
)
s.createDataFrame(rows, schema).createOrReplaceTempView("p10_projection_next")
# One atomic snapshot contains both totals and all 60-second buckets for all windows.
s.sql("INSERT OVERWRITE lakehouse.realtime.payment_dashboard SELECT * FROM p10_projection_next")
if "--fail-after-commit" in sys.argv:
    marker = Path("/evidence/p10-projection-failure-fired")
    if not marker.exists():
        marker.write_text("Injected failure after projection commit, before acknowledgement")
        raise RuntimeError("P10 injected failure after atomic projection commit")
print(
    "P10_PROJECTION "
    + json.dumps([r.asDict() for r in s.table("lakehouse.realtime.payment_dashboard").collect()], default=str),
    flush=True,
)
s.stop()
