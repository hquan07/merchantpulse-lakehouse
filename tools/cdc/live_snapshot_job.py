"""Publish verified MVCC snapshots in the dedicated single-partition Spark sandbox."""

import fcntl
import json
import time
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from code_etl.streaming.analytics import analytics_json
from code_etl.streaming.continuous import SOURCE_COLUMNS, replay
from code_etl.streaming.contract import TOPIC, boundary, digest
from code_etl.streaming.rolling import advance
from tools.cdc.realtime_service import atomic
from tools.cdc.sandbox import canonical_row

ROOT = Path("/evidence")
CHECKPOINT = Path("/var/lib/merchantpulse/checkpoints/p9-main")
TABLE = "lakehouse.realtime.p1b_verified"
BRONZE = "lakehouse.bronze_cdc.payment_txn_cdc"
SILVER = "lakehouse.silver.fact_payment_txn"


def read(path):
    return json.loads(path.read_text())


def snapshot(spark, table):
    spark.catalog.refreshTable(table)
    row = spark.sql(
        f"SELECT snapshot_id, committed_at FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first()
    return (row.snapshot_id, row.committed_at.replace(tzinfo=UTC).isoformat()) if row else (None, None)


def checkpoint():
    commits = [int(p.name) for p in (CHECKPOINT / "commits").glob("*") if p.name.isdigit()]
    if not commits:
        return None
    offsets = (CHECKPOINT / "offsets" / str(max(commits))).read_text().splitlines()[-1]
    partitions = json.loads(offsets)[TOPIC]
    if set(partitions) != {"0"}:
        raise ValueError("Unexpected partition layout")
    return partitions["0"]


def publish(s, candidates, prior, cutover, contract):
    end = checkpoint()
    if not end:
        return None
    if end > 500 or end < prior.get("end", 0):
        raise ValueError("Invalid bounded checkpoint")
    bronze, bronze_at = snapshot(s, BRONZE)
    silver, silver_at = snapshot(s, SILVER)
    if not bronze or not silver:
        return None
    raw = [
        r.asDict()
        for r in s.sql(
            f"SELECT topic,partition,offset,raw_key,raw_value,kafka_timestamp FROM {BRONZE} "
            f"VERSION AS OF {bronze} ORDER BY offset LIMIT 501"
        ).collect()
    ]
    if len(raw) != end:
        return None
    expected = replay(raw, end, boundary(cutover), "core_db")
    fact = [
        r.asDict()
        for r in s.sql(f"SELECT {','.join(SOURCE_COLUMNS)} FROM {SILVER} VERSION AS OF {silver} LIMIT 501").collect()
    ]
    control = {key: canonical_row(row) for key, row in expected.items()}
    if len(fact) != len(control) or control != {r["txn_id"]: canonical_row(r) for r in fact}:
        return None
    source = next(
        (
            item
            for item in reversed(candidates)
            if len(item["rows"]) == len(control) and {r["txn_id"]: r for r in item["rows"]} == control
        ),
        None,
    )
    if source is None:
        return None
    if checkpoint() != end:
        return None
    cutoff = datetime.fromisoformat(source["cutoff"]).astimezone(UTC)
    state, rows = advance(prior.get("state"), expected, cutoff, contract["cutover_at"], datetime.now(UTC))
    for row in rows:
        row.update(
            analytics_json=analytics_json(list(expected.values()), row["window_minutes"], cutoff),
            prefix_end=end,
            bronze_snapshot=bronze,
            silver_snapshot=silver,
            source_snapshot=source["snapshot"],
        )
    s.createDataFrame(rows, s.table(TABLE).schema).createOrReplaceTempView("verified_rows")
    s.sql(f"INSERT OVERWRITE {TABLE} SELECT * FROM verified_rows")
    serving, committed_at = snapshot(s, TABLE)
    receipt = dict(
        end=end,
        cutoff=cutoff.isoformat(),
        source_snapshot=source["snapshot"],
        bronze=bronze,
        silver=silver,
        serving=serving,
        bronze_at=bronze_at,
        silver_at=silver_at,
        kafka_at=max(r["kafka_timestamp"] for r in raw).replace(tzinfo=UTC).isoformat(),
        serving_at=committed_at,
        source_count=len(control),
        windows=[
            {
                k: str(row[k])
                for k in ("window_minutes", "transaction_count", "amount_total", "success_count", "failed_count")
            }
            for row in rows
        ],
    )
    print("P1B_VERIFIED " + json.dumps(receipt), flush=True)
    atomic(ROOT / "live-receipt.json", receipt)
    return dict(state=state, end=end, identity=prior["identity"], last=source["cutoff"])


def main():
    session = read(ROOT / "session.json")
    cfg = read(ROOT / "consumer.json")
    cutover = read(ROOT / "cutover.json")
    contract = read(ROOT / "p10-contract.json")
    if (
        not session["project"].startswith("merchantpulse_p9_demo_p1blive")
        or not session["initialized"]
        or cfg.get("isolated_test") is not True
        or cutover["source_baseline"]["rows"] != 0
        or cfg["checkpoint"] != str(CHECKPOINT)
    ):
        raise ValueError("Dedicated isolated session required")
    guard = (ROOT / "p10-publisher.lock").open("a")
    fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
    deadline = time.monotonic() + 120
    while not all((CHECKPOINT / name).is_file() for name in ("metadata", "p8-contract.json")):
        if (ROOT / "live-stop").exists():
            return
        if time.monotonic() >= deadline:
            raise TimeoutError("Consumer checkpoint not ready after 120 seconds")
        time.sleep(2)
    identity = dict(query=read(CHECKPOINT / "metadata")["id"], cutover=digest(cutover))
    if read(CHECKPOINT / "p8-contract.json")["cutover_sha256"] != identity["cutover"]:
        raise ValueError("Checkpoint cutover changed")
    path = CHECKPOINT / "rolling.json"
    prior = read(path) if path.exists() else dict(identity=identity)
    if prior["identity"] != identity:
        raise ValueError("Checkpoint identity changed")
    s = SparkSession.builder.appName("P1B-verified").getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    s.conf.set("spark.sql.session.timeZone", "UTC")
    s.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.realtime")
    s.sql(f"""CREATE TABLE IF NOT EXISTS {TABLE} (
      window_minutes INT,transaction_count BIGINT,amount_total DECIMAL(28,2),success_count BIGINT,
      failed_count BIGINT,latest_event_at TIMESTAMP,source_watermark_at TIMESTAMP,
      projection_updated_at TIMESTAMP,cutover_at TIMESTAMP,series_json STRING,analytics_json STRING,
      prefix_end BIGINT,bronze_snapshot BIGINT,silver_snapshot BIGINT,source_snapshot STRING) USING iceberg""")
    pending = []
    while not (ROOT / "live-stop").exists():
        if (ROOT / "live-source.json").exists():
            source = read(ROOT / "live-source.json")
            last = pending[-1]["cutoff"] if pending else prior.get("last")
            if last is None or datetime.fromisoformat(source["cutoff"]) > datetime.fromisoformat(last):
                pending.append(source)
                if len(pending) > 64:
                    raise ValueError("Source snapshots outpaced verified publication")
            if pending:
                result = publish(s, pending, prior, cutover, contract)
                if result:
                    prior = result
                    atomic(path, prior)
                    pending = [
                        item
                        for item in pending
                        if datetime.fromisoformat(item["cutoff"]) > datetime.fromisoformat(prior["state"]["cutoff"])
                    ]
                else:
                    print("P1B_WAIT source or committed prefix not yet reconciled", flush=True)
        time.sleep(3)
    s.stop()


if __name__ == "__main__":
    main()
