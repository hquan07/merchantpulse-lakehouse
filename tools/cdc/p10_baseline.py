"""Read-only before/after baseline fingerprints. No runtime mutation."""

import json
import subprocess
import sys
from pathlib import Path

from dashboard.trino import Trino


def capture():
    sql = "BEGIN READ ONLY;\n"
    for table in ("merchant", "store", "account", "payment_txn"):
        sql += (
            f"SELECT json_build_object('table','{table}','rows',count(*),'hash_sum',"
            f"sum(('x'||substr(md5(row_to_json(t)::text),1,16))::bit(64)::bigint::numeric)::text) "
            f"FROM core.{table} t;\n"
        )
    sql += "COMMIT;"
    cmd = [
        "docker",
        "exec",
        "-i",
        "merchantpulse_lakehouse-postgres-core-1",
        "sh",
        "-c",
        'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
    ]
    result = subprocess.run(cmd, input=sql, text=True, capture_output=True, check=True)
    source = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    trino = Trino(user="p10_baseline_observer")
    snapshots = {}
    for schema in ("gold", "silver"):
        for row in trino.query(
            "SELECT table_name FROM lakehouse.information_schema.tables "
            f"WHERE table_schema='{schema}' ORDER BY table_name"
        ):
            name = row["table_name"]
            snapshots[f"{schema}.{name}"] = trino.query(
                "SELECT cast(snapshot_id AS varchar) snapshot_id,operation "
                f'FROM lakehouse.{schema}."{name}$snapshots" ORDER BY committed_at,snapshot_id'
            )
    return {"source": source, "snapshots": snapshots}


if __name__ == "__main__":
    result = capture()
    Path(sys.argv[1]).write_text(json.dumps(result, indent=2) + "\n")
    if len(sys.argv) > 2:
        assert result == json.loads(Path(sys.argv[2]).read_text()), "Baseline fingerprints changed"
    print(
        json.dumps(
            {
                "source_tables": len(result["source"]),
                "snapshot_tables": len(result["snapshots"]),
                "matched": len(sys.argv) > 2,
            }
        )
    )
