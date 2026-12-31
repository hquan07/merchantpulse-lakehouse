"""Read-only observations of the isolated acceptance source snapshots."""

import datetime
import json
import subprocess
import sys
from pathlib import Path

from isolated_stack import ROOT, SESSION, require_session

require_session()
OUT = ROOT / "evidence"
PREFIX = SESSION["project"] + "-"


def run(args):
    r = subprocess.run(args, text=True, capture_output=True, timeout=90)
    if r.returncode:
        raise RuntimeError(r.stderr)
    return r.stdout.strip()


def pg(service, sql, db=None):
    command = (
        'PGOPTIONS="-c default_transaction_read_only=on" psql -X -qAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d '
        + (db or '"$POSTGRES_DB"')
    )
    r = subprocess.run(
        ["docker", "exec", "-i", PREFIX + service + "-1", "sh", "-c", command],
        input=sql,
        text=True,
        capture_output=True,
        timeout=90,
    )
    if r.returncode:
        raise RuntimeError(r.stderr)
    return r.stdout.strip()


report = {
    "observed_at": datetime.datetime.now(datetime.UTC).isoformat(),
    "scope": "isolated P6 stack initialized from clean candidate; read-only source snapshot",
}
report["memory"] = Path("/proc/meminfo").read_text()
report["disk"] = run(["df", "-h", str(ROOT)])
report["containers"] = json.loads(
    run(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            "label=com.docker.compose.project=" + SESSION["project"],
            "--format",
            "{{json .}}",
        ]
    )
    .join(["[", "]"])
    .replace("}\n{", "},{")
)
report["source_totals"] = json.loads(
    pg(
        "postgres-core",
        """
SELECT json_build_object('count',count(*),'amount',sum(amount)::text,
 'min_txn_date',min((event_time AT TIME ZONE 'Asia/Ho_Chi_Minh')::date),
 'max_txn_date',max((event_time AT TIME ZONE 'Asia/Ho_Chi_Minh')::date),
 'min_created_at',min(created_at),'max_created_at',max(created_at)) FROM core.payment_txn;
""",
    )
)
report["source_daily"] = json.loads(
    pg(
        "postgres-core",
        """
SELECT json_agg(t ORDER BY txn_date) FROM (
SELECT (event_time AT TIME ZONE 'Asia/Ho_Chi_Minh')::date txn_date,count(*) all_count,sum(amount)::text all_amount,
 count(*) FILTER(WHERE txn_type='PAYMENT' AND status='SUCCESS') txn_count,
 count(*) FILTER(WHERE txn_type='PAYMENT' AND status='FAILED') failed_txn_count,
 count(*) FILTER(WHERE txn_type='REFUND' AND status='SUCCESS') refund_count,
 coalesce(sum(amount) FILTER(WHERE txn_type='PAYMENT' AND status='SUCCESS'),0)::text revenue,
 coalesce(sum(amount) FILTER(WHERE txn_type='REFUND' AND status='SUCCESS'),0)::text refund_amount
 FROM core.payment_txn WHERE (event_time AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
 BETWEEN DATE '2026-10-01' AND DATE '2026-11-30'
 GROUP BY 1) t;
""",
    )
)
report["active_dagruns"] = json.loads(
    pg(
        "postgres",
        (
            "SELECT coalesce(json_agg(t),'[]') FROM (SELECT dag_id,run_id,state FROM dag_run WHERE state IN "
            "('running','queued')) t;"
        ),
        "airflow",
    )
)
report["unpaused_dags"] = json.loads(
    pg("postgres", "SELECT coalesce(json_agg(dag_id),'[]') FROM dag WHERE NOT is_paused AND NOT is_stale;", "airflow")
)
report["source_flags"] = json.loads(
    pg(
        "postgres",
        (
            "SELECT json_agg(t) FROM (SELECT schema_name,table_name,status,min(cob_dt) min_day,max(cob_dt) "
            "max_day,count(*) n FROM ops.flag_job_etl WHERE schema_name='source' GROUP BY 1,2,3 ORDER BY 1,2,3) "
            "t;"
        ),
        "ops",
    )
)
report["sftp_sha256"] = run(
    ["docker", "exec", PREFIX + "sftp-1", "sh", "-c", r'find /home -type f -name "*.csv" -exec sha256sum {} \; | sort']
)
report["sftp_file_count"] = len(report["sftp_sha256"].splitlines())
name = sys.argv[1] if len(sys.argv) > 1 else "runtime_before.json"
(OUT / name).write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
print(
    json.dumps(
        {
            k: report[k]
            for k in ["observed_at", "scope", "source_totals", "active_dagruns", "unpaused_dags", "sftp_file_count"]
        },
        ensure_ascii=False,
    )
)
