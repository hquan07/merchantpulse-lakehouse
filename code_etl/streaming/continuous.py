"""Experimental bounded publication at a reproducible Kafka prefix.

Only for an empty-source isolated session. Invoked by the existing single Spark
writer after Silver commits. It never asserts the source is caught up to now.
"""

import json
import os
from datetime import UTC, datetime
from pathlib import Path

from code_etl.streaming.contract import TOPIC, boundary, digest, parse_event
from code_etl.streaming.realtime import MAX_EVENTS, projection_rows

SOURCE_COLUMNS = (
    "txn_id merchant_id store_id channel txn_type status amount original_txn_id terminal_id event_time created_at"
).split()


def canonical(row):
    result = {name: row.get(name) for name in SOURCE_COLUMNS}
    for name in ("event_time", "created_at"):
        value = result[name]
        if value is not None:
            if isinstance(value, str):
                value = datetime.fromisoformat(value.replace("Z", "+00:00"))
            result[name] = (value.replace(tzinfo=UTC) if value.tzinfo is None else value).astimezone(UTC)
    return result


def replay(records, end_offset, cutover, source_db):
    """Reparse raw source envelopes, reject gaps, and reconstruct the finite prefix."""
    if type(end_offset) is not int or not 0 < end_offset <= MAX_EVENTS or len(records) != end_offset:
        raise ValueError("Require complete bounded prefix (1..500 offsets)")
    latest = {}
    for position, row in enumerate(sorted(records, key=lambda row: row["offset"])):
        if row["topic"] != TOPIC or row["partition"] != 0 or row["offset"] != position:
            raise ValueError("Topic/partition changed or prefix has gap/duplicate")
        event = parse_event(row["raw_key"], row["raw_value"], source_db)
        if event["parse_error"]:
            raise ValueError("Invalid source envelope in prefix")
        if event["op"] == "tombstone":
            continue
        if event["source_lsn"] < cutover:
            raise ValueError("Source precedes cutover")
        previous = latest.get(event["txn_id"])
        version = (event["source_lsn"], position)
        if previous is None or version > previous[0]:
            latest[event["txn_id"]] = (version, event)
    return {key: value[1] for key, value in latest.items() if value[1]["op"] != "d"}


def batch_cutoff(cfg, batch_id, cutover):
    """Retain the first cutoff across a retry of the same checkpoint batch."""
    path = Path(cfg["checkpoint"]) / f"p1b-cutoff-{batch_id}.json"
    identity = dict(batch_id=batch_id, cutover_sha256=digest(cutover))
    if path.exists():
        record = json.loads(path.read_text())
        if any(record[key] != value for key, value in identity.items()):
            raise ValueError("Experimental cutoff identity changed")
        return datetime.fromisoformat(record["observed_at"])
    observed = datetime.now(UTC)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w") as handle:
        json.dump(dict(identity, observed_at=observed.isoformat()), handle)
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)
    return observed


def publish(spark, cfg, batch_id, metrics):
    if cfg.get("isolated_test") is not True:
        raise ValueError("Experimental publisher requires isolated test")
    cutover = json.loads(Path(cfg["cutover"]).read_text())
    if cutover["source_baseline"]["rows"] != 0:
        raise ValueError("Experimental publisher requires empty cutover")
    observed = batch_cutoff(cfg, batch_id, cutover)
    old_timezone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        _publish(spark, cfg, batch_id, metrics, cutover, observed)
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_timezone)


def _publish(s, cfg, batch_id, metrics, cutover, observed):
    started = datetime.now(UTC)
    bronze = f"lakehouse.{cfg['namespace']}.payment_txn_cdc"
    fact = cfg["fact"]
    bronze_snapshot = int(metrics["bronze_snapshot"])
    silver_snapshot = int(metrics["silver_snapshot"])
    records = [
        row.asDict()
        for row in s.sql(
            f"SELECT topic,partition,offset,raw_key,raw_value FROM {bronze} "
            f"VERSION AS OF {bronze_snapshot} ORDER BY offset LIMIT {MAX_EVENTS + 1}"
        ).collect()
    ]
    if not records:
        raise ValueError("No source prefix")
    end = max(row["offset"] for row in records) + 1
    expected = replay(records, end, boundary(cutover), cfg["source_db"])
    actual = [
        row.asDict()
        for row in s.sql(
            f"SELECT {','.join(SOURCE_COLUMNS)} FROM {fact} VERSION AS OF {silver_snapshot} LIMIT {MAX_EVENTS + 1}"
        ).collect()
    ]
    if len(actual) != len(expected) or {row["txn_id"]: canonical(row) for row in actual} != {
        key: canonical(row) for key, row in expected.items()
    }:
        raise ValueError("Raw source prefix/Silver snapshot mismatch; publication blocked")
    # Full bounded recomputation is the correctness reference for future incremental aggregation.
    rows = projection_rows(list(expected.values()), observed, cfg["experimental_cutover_at"], datetime.now(UTC))
    s.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.realtime")
    table = "lakehouse.realtime.payment_dashboard_experimental"
    s.sql(f"""CREATE TABLE IF NOT EXISTS {table} (
      window_minutes INT, transaction_count BIGINT, amount_total DECIMAL(28,2),
      success_count BIGINT, failed_count BIGINT, latest_event_at TIMESTAMP,
      source_watermark_at TIMESTAMP, projection_updated_at TIMESTAMP, cutover_at TIMESTAMP,
      series_json STRING, prefix_end_offset BIGINT, bronze_snapshot BIGINT, silver_snapshot BIGINT,
      batch_id BIGINT
    ) USING iceberg""")
    for row in rows:
        row.update(
            prefix_end_offset=end, bronze_snapshot=bronze_snapshot, silver_snapshot=silver_snapshot, batch_id=batch_id
        )
    schema = (
        "window_minutes int,transaction_count long,amount_total decimal(28,2),success_count long,"
        "failed_count long,latest_event_at timestamp,source_watermark_at timestamp,"
        "projection_updated_at timestamp,cutover_at timestamp,series_json string,"
        "prefix_end_offset long,bronze_snapshot long,silver_snapshot long,batch_id long"
    )
    s.createDataFrame(rows, schema).createOrReplaceTempView("p1b_projection")
    s.sql(f"INSERT OVERWRITE {table} SELECT * FROM p1b_projection")
    snapshot = s.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    receipt = dict(
        schema_version=1,
        experimental=True,
        passed=True,
        topic=TOPIC,
        partition=0,
        prefix_end_offset=end,
        batch_id=batch_id,
        bronze_snapshot=bronze_snapshot,
        silver_snapshot=silver_snapshot,
        serving_snapshot=snapshot,
        prefix_observed_at=observed.isoformat(),
        serving_committed_at=datetime.now(UTC).isoformat(),
        prefix_rows=len(expected),
        windows=[
            {
                key: row[key]
                for key in ("window_minutes", "transaction_count", "amount_total", "success_count", "failed_count")
            }
            for row in rows
        ],
        publication_ms=round((datetime.now(UTC) - started).total_seconds() * 1000),
        source_caught_up_to_wall_clock=False,
    )
    print("P1B_PUBLICATION " + json.dumps(receipt, default=str), flush=True)
