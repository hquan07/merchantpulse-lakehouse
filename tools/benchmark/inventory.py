"""SELECT-only snapshot retention inventory. No file deletion or expiration."""

import json
from datetime import UTC, datetime

from dashboard.trino import Trino
from tools.insights.readiness import TABLES, snapshots

READERS = """SELECT count(*) other_visible_queries FROM system.runtime.queries
WHERE state IN ('RUNNING','QUEUED','PLANNING','STARTING') AND query NOT LIKE '%other_visible_queries%'"""


def inventory(client):
    before = snapshots(client)
    report = dict(
        checked_at=datetime.now(UTC).isoformat(),
        retention_days=7,
        retain_latest=3,
        action="report_only",
        readers_begin=client.query(READERS)[0],
        tables={},
    )
    for name in TABLES:
        schema, table = name.split(".")
        prefix = f'lakehouse.{schema}."{table}'
        (row,) = client.query(f"""WITH versions AS (
           SELECT committed_at,row_number() OVER(ORDER BY committed_at DESC) rn
           FROM {prefix}$snapshots")
           SELECT count(*) versions,max(date_diff('hour',committed_at,current_timestamp)) oldest_hours,
           count_if(rn>3 AND committed_at<current_timestamp-INTERVAL '7' DAY) outside_window,
           (SELECT count(*) FROM {prefix}$files") live_files,
           (SELECT sum(file_size_in_bytes) FROM {prefix}$files") live_bytes,
           (SELECT count(*) FROM {prefix}$partitions") partitions
           FROM versions""")
        report["tables"][name] = dict(row, current_snapshot=before[name][0]["snapshot_id"])
    report["readers_end"] = client.query(READERS)[0]
    if snapshots(client) != before:
        raise RuntimeError("Inventory changed")
    return report


if __name__ == "__main__":
    print(json.dumps(inventory(Trino(user="ml_readiness_observer")), indent=2))
