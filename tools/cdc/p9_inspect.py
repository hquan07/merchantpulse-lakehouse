"""Read-only isolated Spark inspection: commits, raw hashes, fact and durable offsets."""

import json
from pathlib import Path

from pyspark.sql import SparkSession

s = SparkSession.builder.appName("P9-trace-read-only").getOrCreate()
s.sparkContext.setLogLevel("WARN")
s.conf.set("spark.sql.session.timeZone", "UTC")
assert s.conf.get("spark.sql.catalog.lakehouse.type") == "rest"


def rows(sql):
    return [r.asDict(recursive=True) for r in s.sql(sql).collect()]


checkpoint = Path("/var/lib/merchantpulse/checkpoints/p9-main")
commits = sorted(int(p.name) for p in (checkpoint / "commits").glob("*") if p.name.isdigit())
end = None
if commits:
    offset = (checkpoint / "offsets" / str(commits[-1])).read_text().splitlines()[-1]
    end = json.loads(offset)["cdc.core.payment_txn"]["0"]
report = {
    "silver": rows("SELECT * FROM lakehouse.silver.fact_payment_txn ORDER BY txn_id"),
    "bronze": rows(
        "SELECT offset,op,txn_id,source_lsn,amount,parse_error,sha2(raw_key,256) key_sha256,"
        "sha2(raw_value,256) value_sha256 FROM lakehouse.bronze_cdc.payment_txn_cdc ORDER BY offset"
    ),
    "snapshots": {},
    "checkpoint": {
        "query_id": json.loads((checkpoint / "metadata").read_text())["id"]
        if (checkpoint / "metadata").exists()
        else None,
        "committed_batches": commits,
        "end_offset": end,
        "logical_bytes": sum(p.stat().st_size for p in checkpoint.rglob("*") if p.is_file()),
    },
}
for table in ("bronze_cdc.payment_txn_cdc", "bronze_cdc.payment_txn_state", "silver.fact_payment_txn"):
    report["snapshots"][table] = rows(
        f"SELECT snapshot_id,committed_at,operation,summary FROM lakehouse.{table}.snapshots ORDER BY committed_at"
    )
assert all(r["operation"] == "append" for r in report["snapshots"]["bronze_cdc.payment_txn_cdc"])
assert len({r["offset"] for r in report["bronze"]}) == len(report["bronze"])
assert all(r["parse_error"] is None for r in report["bronze"])
assert all(r["store_mcc_code"] == "5411" for r in report["silver"])
Path("/evidence/sink.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
print("P9_SINK " + json.dumps(report, default=str), flush=True)
s.stop()
