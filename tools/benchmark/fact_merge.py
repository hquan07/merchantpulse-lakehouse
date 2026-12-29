"""Time the Silver fact MERGE of one day into a long history, with and without literal partition days.

Every trial starts from the same Iceberg snapshot and must end with the same table checksum. Runs inside the Spark
image with a throwaway local catalog; nothing else is contacted. See release/v1.0.0/PERFORMANCE.md for the command.
"""

import argparse
import json
import statistics
import tempfile
import time
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from code_etl.ops.create_tables import statements
from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.silver.base_job.fact_merge import SOURCE_VIEW, build_merge_sql

ROOT = Path(__file__).resolve().parents[2]
TABLE = "lakehouse.silver.fact_payment_txn"
KEYS = ["txn_id", "txn_date"]
LAST = date(2026, 11, 30)


def session(warehouse):
    options = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lakehouse.type": "hadoop",
        "spark.sql.catalog.lakehouse.warehouse": warehouse,
        "spark.sql.session.timeZone": BIZ_TZ,
        "spark.sql.shuffle.partitions": "4",  # as docker/spark/conf/spark-defaults.conf
        "spark.ui.enabled": "false",
    }
    builder = SparkSession.builder.master("local[1]").appName("fact-merge-benchmark")
    for key, value in options.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def generated(spark, where, ids, day):
    """Rows with every column of the fact table; unlisted columns are filled from the id."""
    fixed = {"txn_id": ids, "txn_date": day, "amount": "cast(1000 + id % 90000 AS decimal(18,2))",
             "status": "if(id % 33 = 0, 'FAILED', 'SUCCESS')", "txn_type": "if(id % 66 = 0, 'REFUND', 'PAYMENT')",
             "event_time": f"cast({day} AS timestamp)", "created_at": f"cast({day} AS timestamp)", "cob_dt": day}
    columns = [
        f"{fixed.get(f.name) or f'cast(hash(id, {i}) % 5000 AS {f.dataType.simpleString()})'} AS {f.name}"
        for i, f in enumerate(spark.table(TABLE).schema)
    ]
    return spark.sql(f"SELECT {', '.join(columns)} FROM {where}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=334)
    parser.add_argument("--rows_per_day", type=int, default=12000)
    parser.add_argument("--rounds", type=int, default=3)
    a = parser.parse_args()
    with tempfile.TemporaryDirectory() as warehouse:
        spark = session(warehouse)
        spark.sparkContext.setLogLevel("ERROR")
        for statement in statements(ROOT / "ddl/lakehouse/silver/fact_payment_txn.sql"):
            spark.sql(statement)
        total, n = a.days * a.rows_per_day, a.rows_per_day
        day = f"date_sub(DATE '{LAST}', cast(id % {a.days} AS int))"
        history = generated(spark, f"range({total})", "concat('T', id)", day)
        # Sorted input with one open file at a time; otherwise hundreds of Parquet writers exhaust a small driver.
        history.repartitionByRange(12, "txn_date").sortWithinPartitions("txn_date").writeTo(TABLE).option(
            "distribution-mode", "none").option("fanout-enabled", "false").append()
        start = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots").first()[0]
        # One arrival day: new rows today, some for yesterday, a few 10 days late, and 5% repeated keys.
        arrival = (f"CASE WHEN id % 200 = 0 THEN date_sub(DATE '{LAST}', 9) "
                   f"WHEN id % 20 = 0 THEN DATE '{LAST}' ELSE date_add(DATE '{LAST}', 1) END")
        source = generated(spark, f"range({n})", f"if(id % 20 = 0 AND id % 200 <> 0, concat('T', id * {a.days}), "
                           "concat('N', id))", arrival).cache()
        source.createOrReplaceTempView(SOURCE_VIEW)
        source.count()
        days = {"txn_date": sorted(r[0] for r in source.select("txn_date").distinct().collect())}
        variants = {"before": build_merge_sql(TABLE, KEYS), "after": build_merge_sql(TABLE, KEYS, days)}
        times, sums = {name: [] for name in variants}, set()
        for number in range(-1, a.rounds):  # round -1 warms the JVM up and is not reported
            for name in list(variants) if number % 2 else reversed(variants):
                spark.sql(f"CALL lakehouse.system.rollback_to_snapshot('silver.fact_payment_txn', {start})")
                began = time.monotonic()
                spark.sql(variants[name])
                if number >= 0:
                    times[name].append(round(time.monotonic() - began, 2))
                checksum = "cast(sum(cast(xxhash64(*) AS decimal(38,0))) AS string)"
                sums.add(tuple(spark.sql(f"SELECT count(*), sum(amount), {checksum} FROM {TABLE}").first()))
        if len(sums) != 1:
            raise SystemExit(f"Variants produced different tables: {sums}")
        print("RESULT " + json.dumps({
            "history_days": a.days, "history_rows": total, "source_rows": n,
            "partitions_touched": len(days["txn_date"]),
            "seconds": times, "median": {k: round(statistics.median(v), 2) for k, v in times.items()},
            "identical_result": True}))
        spark.stop()


if __name__ == "__main__":
    main()
