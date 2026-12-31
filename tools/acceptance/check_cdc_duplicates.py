"""Exercise the production CDC sink with duplicate payloads in a fresh local Iceberg warehouse."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.streaming.contract import TOPIC
from code_etl.streaming.payment_txn import Sink, setup


def run(spark):
    spark.sql("CREATE NAMESPACE lakehouse.silver")
    ddl = Path("/opt/project/ddl/lakehouse/silver/fact_payment_txn.sql").read_text()
    spark.sql(ddl[ddl.index("CREATE TABLE") :])
    for dim in ("store", "merchant"):
        spark.sql(f"""CREATE TABLE lakehouse.silver.dim_{dim} USING iceberg AS
            SELECT 'fixture' {dim}_id, '5411' mcc_code, 'B1' branch_code, 'P1' province_code, 'D1' district_code,
            DATE '2026-01-01' effective_from, DATE '9999-12-31' effective_to""")
    setup(spark, "bronze_cdc")
    sink = Sink(
        spark,
        dict(
            namespace="bronze_cdc",
            cutover_lsn=3780073808,
            fact="lakehouse.silver.fact_payment_txn",
            dimensions="lakehouse.silver",
            source_db="core_db",
        ),
    )
    event = json.loads(Path("/opt/project/tests/cdc_payment_event.json").read_text())
    stamp = datetime.now(UTC)
    events = spark.createDataFrame(
        [(TOPIC, 0, offset, stamp, json.dumps(event["key"]), json.dumps(event["value"])) for offset in (0, 1)],
        "topic string, partition int, offset long, timestamp timestamp, key string, value string",
    )
    for attempt in range(2):
        sink(events, attempt)
        raw = spark.sql(f"SELECT count(*),count(DISTINCT offset) FROM {sink.bronze}").first()
        state = spark.sql(f"SELECT kafka_offset FROM {sink.state}").collect()
        fact = spark.sql(f"SELECT txn_id,amount FROM {sink.fact}").collect()
        if tuple(raw) != (2, 2) or [tuple(row) for row in state] != [(1,)]:
            raise ValueError("Raw offsets or latest state differ")
        if [tuple(row) for row in fact] != [(event["key"]["payload"]["txn_id"], Decimal("1.00"))]:
            raise ValueError("Duplicate or missing Silver transaction")
        print(
            json.dumps(dict(attempt=attempt, bronze=raw[0], state=len(state), silver=len(fact), amount=str(fact[0][1])))
        )


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    with TemporaryDirectory() as warehouse:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("p0-duplicate")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lakehouse.type", "hadoop")
            .config("spark.sql.catalog.lakehouse.warehouse", Path(warehouse).as_uri())
            .config("spark.sql.session.timeZone", BIZ_TZ)
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        try:
            spark.sparkContext.setLogLevel("WARN")
            run(spark)
        finally:
            spark.stop()
