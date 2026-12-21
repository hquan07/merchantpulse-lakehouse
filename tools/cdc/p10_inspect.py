"""Read-only Spark audit with bounded collections; historical rows remain stored."""

import json
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

request = json.loads(Path("/evidence/periodic-audit-request.json").read_text())
begin, end = request["begin"], request["end"]
assert type(begin) is int and type(end) is int and 0 <= end - begin <= 500
start = datetime.fromisoformat(request["start"]).replace(tzinfo=None).isoformat(sep=" ")
s = SparkSession.builder.appName("P10-bounded-progress-audit").getOrCreate()
s.sparkContext.setLogLevel("WARN")
s.conf.set("spark.sql.session.timeZone", "UTC")
bronze = "lakehouse.bronze_cdc.payment_txn_cdc"
fact = "lakehouse.silver.fact_payment_txn"


def rows(query):
    return [row.asDict(recursive=True) for row in s.sql(query).collect()]


delta = s.table(bronze).filter(f"offset>={begin} AND offset<{end}")
ids = [row.txn_id for row in delta.select("txn_id").distinct().limit(501).collect() if row.txn_id]
assert len(ids) <= 500
checkpoint = Path("/var/lib/merchantpulse/checkpoints/p9-main")
commits = [int(path.name) for path in (checkpoint / "commits").iterdir() if path.name.isdigit()]
assert commits
offset = json.loads((checkpoint / "offsets" / str(max(commits))).read_text().splitlines()[-1])["cdc.core.payment_txn"][
    "0"
]
stats = s.sql(f"SELECT count(*) n,count(distinct offset) offsets,count(parse_error) poison FROM {bronze}").first()
report = dict(
    checkpoint={"query_id": json.loads((checkpoint / "metadata").read_text())["id"], "end_offset": offset},
    bronze_count=stats.n,
    bronze_offsets=stats.offsets,
    poison_count=stats.poison,
    bronze=rows(
        f"SELECT offset,sha2(raw_key,256) key_sha256,sha2(raw_value,256) value_sha256 "
        f"FROM {bronze} WHERE offset>={begin} AND offset<{end} ORDER BY offset LIMIT 501"
    ),
    delta_ids=ids,
    changed_silver=[row.asDict() for row in s.table(fact).filter(col("txn_id").isin(ids)).limit(501).collect()],
    recent_silver=rows(f"SELECT * FROM {fact} WHERE event_time>=TIMESTAMP '{start}' LIMIT 501"),
    silver_count=s.table(fact).count(),
    snapshots={},
)
for table in ("bronze_cdc.payment_txn_state", "silver.fact_payment_txn"):
    report["snapshots"][table] = rows(
        f"SELECT snapshot_id FROM lakehouse.{table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    )
Path("/evidence/periodic-audit.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
print("P10_PROGRESS " + json.dumps({key: report[key] for key in ("checkpoint", "silver_count", "bronze_count")}))
s.stop()
