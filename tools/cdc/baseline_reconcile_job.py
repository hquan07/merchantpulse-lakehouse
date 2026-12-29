"""Read-only Spark comparison of released Silver against the frozen P7 source scope.

Writes only /evidence/reconciliation.json; never backfills historical data or Gold.
"""

import datetime as dt
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.streaming.contract import digest

s = SparkSession.builder.appName("P8-read-only-baseline-reconciliation").getOrCreate()
s.sparkContext.setLogLevel("WARN")
s.conf.set("spark.sql.session.timeZone", BIZ_TZ)
cutover = json.loads(Path("/opt/project/artifacts/p7/cutover.json").read_text())
fact = s.table("lakehouse.silver.fact_payment_txn")
scope = fact.agg(F.min("cob_dt"), F.max("cob_dt")).first()
start, end = scope[0], scope[1] + dt.timedelta(days=1)
cols = """txn_id merchant_id store_id channel txn_type status amount original_txn_id terminal_id
event_time created_at""".split()
source = (
    s.read.format("jdbc")
    .option("url", "jdbc:postgresql://postgres-core:5432/" + os.environ["CORE_DB"])
    .option("user", os.environ["CORE_USER"])
    .option("password", os.environ["CORE_PASSWORD"])
    .option("driver", "org.postgresql.Driver")
    .option("fetchsize", "10000")
    .option(
        "dbtable",
        f"""(SELECT {",".join(cols)} FROM core.payment_txn
            WHERE created_at >= TIMESTAMPTZ '{start} 00:00:00+07'
            AND created_at < TIMESTAMPTZ '{end} 00:00:00+07'
            AND created_at <= TIMESTAMPTZ '{cutover["source_baseline"]["max_created_at"]}') scoped""",
    )
    .load()
)
source = source.withColumn("txn_date", F.to_date("event_time")).withColumn("txn_hour", F.hour("event_time"))
source = source.withColumn("cob_dt", F.to_date("created_at"))
compare = cols + ["txn_date", "txn_hour", "cob_dt"]
source = source.select(*compare)
target = fact.select(*compare)
missing = source.exceptAll(target).count()
unexpected = target.exceptAll(source).count()
stats = fact.agg(F.count("*"), F.countDistinct("txn_id"), F.sum("amount")).first()
report = {
    "passed": missing == unexpected == 0 and stats[0] == stats[1],
    "cutover_sha256": digest(cutover),
    "scope_created_at_local": [str(start), str(end)],
    "source_minus_silver_rows": missing,
    "silver_minus_source_rows": unexpected,
    "silver_rows": stats[0],
    "silver_distinct_txn_id": stats[1],
    "silver_amount": str(stats[2]),
    "source_pre_cutover_rows": cutover["source_baseline"]["rows"],
    "pre_cutover_rows_outside_baseline_scope": cutover["source_baseline"]["rows"] - stats[0],
    "continuity": (
        "Only existing batch ingestion scope reconciled. "
        "Earlier source history stays outside Silver; no historical import."
    ),
    "cdc_boundary": "Only non-snapshot c/u/d with LSN >= sealed lsn_after, topic partition 0 from offset 0.",
    "silver_snapshot": s.sql(
        "SELECT snapshot_id FROM lakehouse.silver.fact_payment_txn.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first()[0],
}
Path("/evidence/reconciliation.json").write_text(json.dumps(report, indent=2) + "\n")
print("P8_RECONCILIATION " + json.dumps(report), flush=True)
assert report["passed"], report
s.stop()
