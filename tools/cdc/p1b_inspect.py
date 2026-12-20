"""Read-only inspection of the isolated experimental publication and stage times."""

import json
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

s = SparkSession.builder.appName("P1B-prefix-independent-SQL").getOrCreate()
s.sparkContext.setLogLevel("WARN")
s.conf.set("spark.sql.session.timeZone", "UTC")
report = json.loads(Path("/evidence/p1b-acceptance.json").read_text())
receipt = report["publications"][-1]
snapshot = int(receipt["serving_snapshot"])
silver = int(receipt["silver_snapshot"])
observed = datetime.fromisoformat(receipt["prefix_observed_at"]).replace(tzinfo=None).isoformat(sep=" ")
expected = []
for minutes in (5, 15, 60):
    row = (
        s.sql(f"""SELECT count(*) transaction_count,coalesce(sum(amount),0) amount_total,
      count_if(status='SUCCESS') success_count,count_if(status='FAILED') failed_count
      FROM lakehouse.silver.fact_payment_txn VERSION AS OF {silver}
      WHERE txn_type='PAYMENT' AND event_time>=TIMESTAMP '{observed}'-INTERVAL {minutes} MINUTES
      AND event_time<TIMESTAMP '{observed}'""")
        .first()
        .asDict()
    )
    row["window_minutes"] = minutes
    expected.append(row)
actual = [
    row.asDict()
    for row in s.sql(f"""SELECT window_minutes,transaction_count,amount_total,
  success_count,failed_count FROM lakehouse.realtime.payment_dashboard_experimental
  VERSION AS OF {snapshot} ORDER BY window_minutes""").collect()
]
assert actual == expected, "Independent SQL/experimental publication differs"
stages = [
    row.asDict()
    for row in s.sql("""SELECT offset,txn_id,op,source_ts_ms,
  kafka_timestamp,ingest_time FROM lakehouse.bronze_cdc.payment_txn_cdc ORDER BY offset LIMIT 501""").collect()
]
assert len(stages) <= 500
result = dict(passed=True, independent_sql_windows=actual, stages=stages, checked_at=datetime.now(UTC).isoformat())
Path("/evidence/p1b-inspection.json").write_text(json.dumps(result, default=str, indent=2) + "\n")
s.stop()
