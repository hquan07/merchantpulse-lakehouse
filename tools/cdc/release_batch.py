"""Actual batch FactMergeJob handoff on the isolated demo's fresh source snapshot.

The operator must drain/stop the stream first. This is intentionally restricted to
the P9 synthetic source, never a batch writer on the retained baseline.
"""

import datetime as dt
import json
from pathlib import Path

from pyspark.sql import SparkSession

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.shared.spark.base_job import JobContext
from code_etl.shared.utils.yaml_loader import load_job_specs
from code_etl.silver.base_job.fact_merge import FactMergeJob
from tools.cdc.sandbox import SOURCE_PASSWORD, SOURCE_USER

assert not list(Path("/opt/spark/jars").glob("spark-sql-kafka-*.jar")), "Use the independent batch image"
s = SparkSession.builder.appName("v020-batch-stream-writer-handoff").getOrCreate()
s.sparkContext.setLogLevel("WARN")
s.conf.set("spark.sql.session.timeZone", BIZ_TZ)
assert s.conf.get("spark.sql.catalog.lakehouse.type") == "rest"
# Orphan inspection lists via Hadoop FS, whereas table writes use S3FileIO.
# Mirror the batch defaults in this port-free fixture's explicit REST/S3 setup.
hadoop = s.sparkContext._jsc.hadoopConfiguration()
for key, value in {
    "fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "fs.s3a.endpoint": "http://minio:9000",
    "fs.s3a.path.style.access": "true",
    "fs.s3a.connection.ssl.enabled": "false",
    "fs.s3a.aws.credentials.provider": "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
}.items():
    hadoop.set(key, value)
source = (
    s.read.format("jdbc")
    .option("url", "jdbc:postgresql://pg:5432/core_db")
    .option("user", SOURCE_USER)
    .option("password", SOURCE_PASSWORD)
    .option("driver", "org.postgresql.Driver")
    .option("dbtable", "core.payment_txn")
    .load()
)
assert source.filter("txn_id NOT LIKE 'P9_%'").count() == 0
s.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
source.createOrReplaceTempView("release_source")
s.sql("""CREATE OR REPLACE TABLE lakehouse.bronze.core_payment_txn USING iceberg AS
 SELECT *,DATE(created_at) cob_dt FROM release_source""")
spec = load_job_specs("silver/fact/fact_payment_txn.yml")[0]
day = source.selectExpr("max(DATE(created_at))").first()[0]
count = FactMergeJob(spec, JobContext(s, day, False, "v020-release-handoff")).run()
expected = source.count()
assert count == expected
fact = s.table("lakehouse.silver.fact_payment_txn")
assert fact.count() == fact.select("txn_id").distinct().count() == expected
source.createOrReplaceTempView("expected_source")
assert (
    s.sql(
        "SELECT txn_id,amount FROM expected_source EXCEPT SELECT txn_id,amount FROM lakehouse.silver.fact_payment_txn"
    ).count()
    == 0
)
assert (
    s.sql(
        "SELECT txn_id,amount FROM lakehouse.silver.fact_payment_txn EXCEPT SELECT txn_id,amount FROM expected_source"
    ).count()
    == 0
)
before = fact.cache()
before.count()
compaction = [
    r.asDict()
    for r in s.sql("""CALL lakehouse.system.rewrite_data_files(
 table => 'silver.fact_payment_txn', options => map('min-input-files','1','rewrite-all','true'))""").collect()
]
assert sum(row["rewritten_data_files_count"] for row in compaction) > 0
after = s.table("lakehouse.silver.fact_payment_txn")
assert before.exceptAll(after).count() == after.exceptAll(before).count() == 0
# Inspection only. Never delete an orphan or expire a snapshot during acceptance.
orphans = [
    r.asDict()
    for r in s.sql("""CALL lakehouse.system.remove_orphan_files(
 table => 'silver.fact_payment_txn', dry_run => true)""").collect()
]
report = {
    "passed": True,
    "batch_class": "FactMergeJob",
    "rows": expected,
    "amount": str(fact.selectExpr("sum(amount)").first()[0]),
    "silver_compaction": compaction,
    "compaction_preserves_all_columns": True,
    "orphan_inspection_only": orphans,
    "at_utc": dt.datetime.now(dt.UTC).isoformat(),
    "scope": "Exclusive stream -> actual batch -> stream handoff",
}
Path("/evidence/batch-handoff.json").write_text(json.dumps(report, indent=2) + "\n")
print("RELEASE_BATCH " + json.dumps(report), flush=True)
s.stop()
