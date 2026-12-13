"""Read-only default batch Spark smoke, explicitly with CDC services stopped."""

import json
from pathlib import Path

from pyspark.sql import SparkSession

s = SparkSession.builder.appName("P8-batch-without-streaming").getOrCreate()
s.sparkContext.setLogLevel("WARN")
assert s.range(1000).selectExpr("sum(id)").first()[0] == 499500
stats = (
    s.sql("""SELECT count(*) rows,count(DISTINCT txn_id) ids,sum(amount) amount
                 FROM lakehouse.silver.fact_payment_txn""")
    .first()
    .asDict()
)
assert stats["rows"] == stats["ids"] == 920963, stats
assert str(stats["amount"]) == "339592729000.00", stats
assert (
    s.sql(
        "SELECT snapshot_id FROM lakehouse.silver.fact_payment_txn.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first()[0]
    == 7841741820797502513
)
report = {
    "passed": True,
    "spark_compute": 499500,
    "baseline_silver": stats,
    "scope": "read-only Spark computation and Iceberg read, not full batch/backfill",
}
Path("/evidence/batch-without-streaming.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
print("P8_BATCH_BASELINE " + json.dumps(report, default=str), flush=True)
s.stop()
