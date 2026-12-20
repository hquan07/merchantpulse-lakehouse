"""Kafka -> append-only Iceberg Bronze -> ordered CDC state -> Silver fact.

One writer, bounded foreachBatch; commits across tables are recoverable, not atomic.
Keep checkpoint AND state (including deletes) for the lifetime of this query.
"""

import argparse
import fcntl
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from code_etl.streaming.contract import FACT_COLUMNS, TOPIC, boundary, digest, parse_event, validate_targets


def parsed_schema():
    from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType, TimestampType

    fields = {
        c: StringType()
        for c in [
            "op",
            "txn_id",
            "parse_error",
            "merchant_id",
            "store_id",
            "channel",
            "txn_type",
            "status",
            "original_txn_id",
            "terminal_id",
        ]
    }
    fields.update({c: LongType() for c in ["source_lsn", "source_txid", "source_ts_ms", "envelope_ts_ms"]})
    fields.update(amount=DecimalType(18, 2), event_time=TimestampType(), created_at=TimestampType())
    return StructType([StructField(k, v, True) for k, v in fields.items()])


def setup(spark, namespace):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{namespace}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS lakehouse.{namespace}.payment_txn_cdc (
      topic STRING, partition INT, offset BIGINT, kafka_timestamp TIMESTAMP,
      raw_key STRING, raw_value STRING, ingest_time TIMESTAMP,
      op STRING, txn_id STRING, parse_error STRING, merchant_id STRING, store_id STRING,
      channel STRING, txn_type STRING, status STRING, original_txn_id STRING, terminal_id STRING,
      source_lsn BIGINT, source_txid BIGINT, source_ts_ms BIGINT, envelope_ts_ms BIGINT,
      amount DECIMAL(18,2), event_time TIMESTAMP, created_at TIMESTAMP
    ) USING iceberg PARTITIONED BY (days(ingest_time)) TBLPROPERTIES ('format-version'='2')""")
    # Reuse exact released Silver column contract; no new metadata in baseline fact.
    ddl = Path("/opt/project/ddl/lakehouse/silver/fact_payment_txn.sql").read_text()
    fact_ddl = ddl[ddl.index("CREATE TABLE") :].replace(
        "lakehouse.silver.fact_payment_txn", f"lakehouse.{namespace}.payment_txn_state"
    )
    spark.sql(fact_ddl)
    for col, typ in [("op", "STRING"), ("source_lsn", "BIGINT"), ("kafka_offset", "BIGINT")]:
        if col not in spark.table(f"lakehouse.{namespace}.payment_txn_state").columns:
            spark.sql(f"ALTER TABLE lakehouse.{namespace}.payment_txn_state ADD COLUMN {col} {typ}")


def kafka_identity(spark, bootstrap):
    """Bind checkpoint to the actual topic UUID; refuse retention gaps at bootstrap."""
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.setProperty("bootstrap.servers", bootstrap)
    props.setProperty("request.timeout.ms", "15000")
    props.setProperty("default.api.timeout.ms", "30000")
    admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(props)
    try:
        names = jvm.java.util.Collections.singletonList(TOPIC)
        info = admin.describeTopics(names).allTopicNames().get().get(TOPIC)
        if info.partitions().size() != 1:
            raise ValueError("P8 ordering contract requires exactly one partition")
        tp = jvm.org.apache.kafka.common.TopicPartition(TOPIC, 0)
        spec = jvm.org.apache.kafka.clients.admin.OffsetSpec.earliest()
        earliest = admin.listOffsets(jvm.java.util.Collections.singletonMap(tp, spec)).all().get().get(tp).offset()
        return info.topicId().toString(), earliest
    finally:
        admin.close()


class Sink:
    def __init__(self, spark, cfg, failure=None):
        self.spark, self.cfg, self.failure = spark, cfg, failure
        self.bronze = f"lakehouse.{cfg['namespace']}.payment_txn_cdc"
        self.state = f"lakehouse.{cfg['namespace']}.payment_txn_state"
        self.fact = cfg["fact"]

    def fail(self, point):
        # Test-only failpoint is persisted separately and fires once, never resets checkpoints.
        if self.failure and self.failure[0] == point and not self.failure[1].exists():
            self.failure[1].write_text(point)
            raise RuntimeError("P8 injected failure " + point)

    def __call__(self, batch, batch_id):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        started = time.monotonic()
        # foreachBatch receives a session cloned by Spark's streaming engine.
        # Temp views must be registered and queried in that same session.
        s, cfg = batch.sparkSession, self.cfg
        parse = F.udf(lambda k, v: parse_event(k, v, cfg["source_db"]), parsed_schema())
        events = (
            batch.select(
                "topic",
                "partition",
                "offset",
                F.col("timestamp").alias("kafka_timestamp"),
                F.col("key").cast("string").alias("raw_key"),
                F.col("value").cast("string").alias("raw_value"),
            )
            .withColumn("ingest_time", F.current_timestamp())
            .withColumn("p", parse("raw_key", "raw_value"))
            .select("*", "p.*")
            .drop("p")
            .cache()
        )
        try:
            count = events.count()
            if not count:
                return
            assert events.filter((F.col("topic") != TOPIC) | (F.col("partition") != 0)).count() == 0
            events.createOrReplaceTempView("p8_events")
            # INSERT only: no overwrite/update/delete in the raw audit table. Same Kafka input
            # on retry is already committed; single writer lock makes the anti-join safe.
            write_started = time.monotonic()
            s.sql(f"""INSERT INTO {self.bronze} SELECT e.* FROM p8_events e LEFT ANTI JOIN {self.bronze} b
              ON e.topic=b.topic AND e.partition=b.partition AND e.offset=b.offset""")
            bronze_write_ms = int((time.monotonic() - write_started) * 1000)
            bronze_ms = int((time.monotonic() - started) * 1000)
            self.fail("after_bronze")
            errors = events.filter("parse_error IS NOT NULL").count()
            if errors:
                print(json.dumps({"batch_id": batch_id, "parse_errors": errors}), flush=True)
                raise ValueError("Invalid CDC persisted in Bronze; fix contract before retry, never skip offsets")
            valid = events.filter("op <> 'tombstone'")
            # pg_current_wal_lsn is the next WAL insertion position. The first P7
            # INSERT actually has exactly lsn_after; equality MUST be included.
            if valid.filter(F.col("source_lsn") < cfg["cutover_lsn"]).count():
                raise ValueError("CDC precedes sealed no_data LSN; reconcile boundary")
            # Collapse only within a batch. Persisted state also rejects older source LSNs
            # across batches/replays; Kafka offset breaks ties within one WAL position.
            newest = (
                valid.withColumn(
                    "rn",
                    F.row_number().over(Window.partitionBy("txn_id").orderBy(F.desc("source_lsn"), F.desc("offset"))),
                )
                .filter("rn=1")
                .drop("rn")
            )
            newest.createOrReplaceTempView("p8_newest")
            dim = cfg["dimensions"]
            s.sql(f"""SELECT e.txn_id, to_date(e.event_time) txn_date, hour(e.event_time) txn_hour,
              e.merchant_id,e.store_id,e.channel,e.txn_type,e.status,e.amount,e.original_txn_id,e.terminal_id,
              e.event_time,e.created_at,s.mcc_code store_mcc_code,s.branch_code store_branch_code,
              s.province_code store_province_code,s.district_code store_district_code,m.mcc_code merchant_mcc_code,
              to_date(e.created_at) cob_dt,e.op,e.source_lsn,e.offset kafka_offset
              FROM p8_newest e LEFT JOIN {dim}.dim_store s ON e.store_id=s.store_id
                AND to_date(e.event_time)>=s.effective_from AND to_date(e.event_time)<s.effective_to
              LEFT JOIN {dim}.dim_merchant m ON e.merchant_id=m.merchant_id
                AND to_date(e.event_time)>=m.effective_from AND to_date(e.event_time)<m.effective_to
            """).createOrReplaceTempView("p8_changes")
            if s.sql("SELECT txn_id FROM p8_changes GROUP BY txn_id HAVING count(*)>1").take(1):
                raise ValueError("Overlapping SCD2 versions: refuse ambiguous Silver enrichment")
            write_started = time.monotonic()
            s.sql(f"""MERGE INTO {self.state} t USING p8_changes e ON t.txn_id=e.txn_id
              WHEN MATCHED AND (e.source_lsn>t.source_lsn OR
                (e.source_lsn=t.source_lsn AND e.kafka_offset>t.kafka_offset)) THEN UPDATE SET *
              WHEN NOT MATCHED THEN INSERT *""")
            state_write_ms = int((time.monotonic() - write_started) * 1000)
            self.fail("after_state")
            # Read CURRENT state for touched IDs, not incoming payload (stale replay may
            # touch a deleted/newer ID). Deletion markers live in state after fact DELETE.
            s.sql(
                f"SELECT t.* FROM {self.state} t LEFT SEMI JOIN p8_newest e ON t.txn_id=e.txn_id"
            ).createOrReplaceTempView("p8_apply")
            columns = ",".join(FACT_COLUMNS)
            assignments = ",".join(f"t.{c}=e.{c}" for c in FACT_COLUMNS)
            values = ",".join("e." + c for c in FACT_COLUMNS)
            write_started = time.monotonic()
            s.sql(f"""MERGE INTO {self.fact} t USING p8_apply e ON t.txn_id=e.txn_id
              WHEN MATCHED AND e.op='d' THEN DELETE
              WHEN MATCHED AND e.op IN ('c','u') THEN UPDATE SET {assignments}
              WHEN NOT MATCHED AND e.op IN ('c','u') THEN INSERT ({columns}) VALUES ({values})""")
            silver_write_ms = int((time.monotonic() - write_started) * 1000)
            self.fail("after_silver")
            metrics = {
                "timestamp": datetime.now(UTC).isoformat(),
                "service": "spark_cdc",
                "stage": "batch_succeeded",
                "batch_id": batch_id,
                "input_rows": count,
                "parse_errors": 0,
                "bronze_ms": bronze_ms,
                "bronze_write_ms": bronze_write_ms,
                "state_write_ms": state_write_ms,
                "silver_write_ms": silver_write_ms,
                "duration_ms": int((time.monotonic() - started) * 1000),
                "max_source_lag_ms": events.select(F.max(F.unix_millis("ingest_time") - F.col("source_ts_ms"))).first()[
                    0
                ],
            }
            for name, table in [("bronze", self.bronze), ("state", self.state), ("silver", self.fact)]:
                snapshot = s.sql(
                    f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
                ).first()
                metrics[name + "_snapshot"] = snapshot[0] if snapshot else None
            print("P8_BATCH " + json.dumps(metrics), flush=True)
            if cfg.get("experimental_publish"):
                from code_etl.streaming.continuous import publish

                publish(s, cfg, batch_id, metrics)
                self.fail("after_experimental")
                self.fail("after_experimental_cutoff")
        except Exception as exc:
            print("MP_EVENT " + json.dumps(dict(timestamp=datetime.now(UTC).isoformat(), service="spark_cdc",
                  stage="batch_failed", batch_id=batch_id, error_class=type(exc).__name__)), flush=True)
            raise
        finally:
            events.unpersist()


def require_retained_offsets(checkpoint, earliest):
    """Reject a retention gap before any sink setup/write, including saved checkpoints."""
    commits = sorted(int(p.name) for p in (checkpoint / "commits").glob("*") if p.name.isdigit())
    saved = 0
    if commits:
        record = (checkpoint / "offsets" / str(commits[-1])).read_text().splitlines()[-1]
        saved = int(json.loads(record)["cdc.core.payment_txn"]["0"])
    if earliest > saved:
        raise ValueError(f"Kafka retention gap: earliest={earliest}, committed={saved}; restore archive and reconcile")
    return saved


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    cfg = json.loads(Path(args.config).read_text())
    validate_targets(cfg)
    cutover = json.loads(Path(cfg["cutover"]).read_text())
    cfg["cutover_lsn"] = boundary(cutover)
    if cfg.get("experimental_publish"):
        if cfg.get("isolated_test") is not True or cutover["source_baseline"]["rows"] != 0:
            raise ValueError("Experimental publication requires isolated empty-source cutover")
        timestamp = datetime.fromisoformat(cfg["experimental_cutover_at"])
        if timestamp.tzinfo is None:
            raise ValueError("Experimental cutover time requires timezone")
    reconciliation = json.loads(Path(cfg["reconciliation"]).read_text())
    if not reconciliation["passed"] or reconciliation["cutover_sha256"] != digest(cutover):
        raise ValueError("Require reconciliation bound to sealed cutover")
    # Identifiers are a constrained operator contract, never arbitrary interpolated SQL.
    import re

    for key in ("namespace", "fact", "dimensions"):
        if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_.]*", cfg[key]):
            raise ValueError("Invalid identifier " + key)
    checkpoint = Path(cfg["checkpoint"])
    checkpoint.mkdir(parents=True, exist_ok=True)
    # Shared volume, one lock for ALL checkpoints/replay attempts targeting these tables.
    lock = (checkpoint.parent / "payment-txn.writer.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    contract = {k: cfg[k] for k in ("namespace", "fact", "dimensions", "source_db", "cutover_lsn", "bootstrap")}
    contract["cutover_sha256"] = digest(cutover)
    spark = SparkSession.builder.appName("MerchantPulse-P8-payment-txn").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    topic_id, earliest = kafka_identity(spark, cfg["bootstrap"])
    contract["topic_id"] = topic_id
    require_retained_offsets(checkpoint, earliest)
    manifest = checkpoint / "p8-contract.json"
    if manifest.exists():
        if json.loads(manifest.read_text()) != contract:
            raise ValueError("Checkpoint contract changed; preserve state and reconcile")
    else:
        with manifest.open("x") as out:
            json.dump(contract, out, sort_keys=True)
    setup(spark, cfg["namespace"])
    if not cfg.get("isolated_test") and not spark.table("lakehouse.bronze_cdc.payment_txn_state").take(1):
        current = spark.sql(
            "SELECT snapshot_id FROM lakehouse.silver.fact_payment_txn.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).first()[0]
        if current != reconciliation["silver_snapshot"]:
            raise ValueError("Silver changed since initial reconciliation; verify writer ownership and reconcile again")
    failure = None
    if os.environ.get("P8_TEST_FAILPOINT"):
        if not cfg.get("isolated_test"):
            raise ValueError("Failpoints require isolated test config")
        failure = (os.environ["P8_TEST_FAILPOINT"], checkpoint.parent / ("failed-" + os.environ["P8_TEST_FAILPOINT"]))
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["bootstrap"])
        .option("subscribe", TOPIC)
        .option("startingOffsets", json.dumps({TOPIC: {"0": 0}}))
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", cfg.get("max_offsets", 256))
        .load()
    )
    writer = stream.writeStream.foreachBatch(Sink(spark, cfg, failure)).option("checkpointLocation", str(checkpoint))
    query = (
        writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="30 seconds")
    ).start()
    last_batch = None
    while query.isActive:
        query.awaitTermination(10)
        progress = query.lastProgress
        if progress and progress["batchId"] != last_batch:
            print("P8_PROGRESS " + json.dumps(progress), flush=True)
            last_batch = progress["batchId"]
            print(
                "P8_CHECKPOINT_BYTES " + str(sum(p.stat().st_size for p in checkpoint.rglob("*") if p.is_file())),
                flush=True,
            )
    query.awaitTermination()  # Also propagate an immediate startup failure before the loop ran.
    if query.lastProgress:
        print("P8_PROGRESS " + json.dumps(query.lastProgress), flush=True)
    print("P8_CHECKPOINT_BYTES " + str(sum(p.stat().st_size for p in checkpoint.rglob("*") if p.is_file())), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
