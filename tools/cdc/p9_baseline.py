"""Read-only Spark baseline computation and immutable Iceberg snapshot observations."""

import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession

assert not list(Path("/opt/spark/jars").glob("spark-sql-kafka-*.jar"))
s = SparkSession.builder.appName("P9-batch-baseline-read-only").getOrCreate()
s.sparkContext.setLogLevel("WARN")
assert s.range(1000).selectExpr("sum(id)").first()[0] == 499500
stats = (
    s.sql("SELECT count(*) rows,count(DISTINCT txn_id) ids,sum(amount) amount FROM lakehouse.silver.fact_payment_txn")
    .first()
    .asDict()
)
assert stats["rows"] == stats["ids"] == 920963
assert str(stats["amount"]) == "339592729000.00"
snapshots = {}
for row in s.sql("SHOW TABLES IN lakehouse.gold").collect():
    name = row.tableName
    snapshots["gold." + name] = [
        r.asDict()
        for r in s.sql(
            f"SELECT snapshot_id,operation FROM lakehouse.gold.{name}.snapshots ORDER BY committed_at"
        ).collect()
    ]
snapshots["silver.fact_payment_txn"] = [
    r.asDict()
    for r in s.sql(
        "SELECT snapshot_id,operation FROM lakehouse.silver.fact_payment_txn.snapshots ORDER BY committed_at"
    ).collect()
]
assert snapshots["silver.fact_payment_txn"][-1]["snapshot_id"] == 7841741820797502513
report = {
    "passed": True,
    "compute": 499500,
    "silver": stats,
    "snapshots": snapshots,
    "scope": "Read-only batch Spark + retained baseline, no full ETL/backfill",
}
Path(sys.argv[1]).write_text(json.dumps(report, indent=2, default=str) + "\n")
print("P9_BASELINE " + json.dumps(report, default=str), flush=True)
s.stop()
