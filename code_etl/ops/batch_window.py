"""Bounded backfill using short sequential Spark applications; never mutate sources."""

from __future__ import annotations

import argparse
import os
import sys
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

from code_etl.shared.business.definitions import HISTORY_START_DATE
from code_etl.shared.ops import flags
from code_etl.shared.utils.dates import date_range
from code_etl.shared.utils.yaml_loader import load_job_specs, topo_sort

MAX_WINDOW_DAYS = 7


def bounded_days(start, end):
    if not 1 <= (end - start).days + 1 <= MAX_WINDOW_DAYS:
        raise ValueError("Backfill window must contain 1–7 days; expand in reviewed chunks")
    return date_range(start, end)


def run_window(start, end, snapshot, bootstrap=False, run_id="manual-batch-window"):
    os.environ["ETL_RUN_ID"] = run_id
    return main(
        [
            "--start",
            start,
            "--end",
            end,
            "--snapshot",
            snapshot,
            "--bootstrap",
            str(int(str(bootstrap).lower() in ("1", "true"))),
        ]
    )


def main(argv=None):
    p = argparse.ArgumentParser(__doc__)
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--end", required=True, type=date.fromisoformat)
    p.add_argument("--snapshot", required=True, type=date.fromisoformat)
    p.add_argument(
        "--bootstrap", type=int, choices=[0, 1], default=0, help="Read current Oracle snapshot and load all dims first"
    )
    a = p.parse_args(argv)
    days = bounded_days(a.start, a.end)
    boundary = max(a.start - timedelta(days=1), date.fromisoformat(HISTORY_START_DATE))
    if a.end > a.snapshot:
        raise ValueError("End date cannot exceed dimension snapshot")
    # Preflight the ENTIRE range before writing anything.
    for d in [boundary, *days]:
        for src in ["core", "switch"]:
            flags.require_source(src, d, current=False)
    if a.bootstrap:
        flags.require_source("mdm", a.snapshot, current=True)
        from data_generator.oracle_loader import oracle_connect

        with oracle_connect() as probe:
            with probe.cursor() as q:
                q.execute("SELECT 1 FROM dual")
                q.fetchone()
    for spec in load_job_specs("silver/dim"):
        status = flags.latest_statuses("bronze" if a.bootstrap else "silver", a.snapshot)
        needed = spec.source_tables[0].split(".")[1] if a.bootstrap else spec.table
        # Oracle snapshots are loaded by bootstrap; core snapshots must already exist.
        if a.bootstrap and needed.startswith("mdm_"):
            continue
        if status.get(needed) != "S":
            raise RuntimeError(f"Missing successful prerequisite {needed} at {a.snapshot}")
    # Advisory lock also protects CLI users. Airflow additionally uses spark_pool.
    from code_etl.shared.ops.ops_db import connect

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "airflow/plugins"))
    from sftp_fetch import fetch_range_to_landing

    with closing(connect()) as lock:
        with lock.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(hashtext('merchantpulse_batch_window'))")
            if not cur.fetchone()[0]:
                raise RuntimeError("Another batch window is active")
        from code_etl.ops.validate_batch import Trino

        tr = Trino()
        # Preserve the as-of watermark of existing week/month partitions on an older backfill.
        restore_dates = sorted(
            {
                date.fromisoformat(row[0])
                for row in tr.query(
                    f"SELECT DISTINCT cast(period_end AS varchar) FROM lakehouse.gold.rpt_merchant_period "
                    f"WHERE period_start<=DATE '{a.end}' AND period_end>=DATE '{boundary}' "
                    f"AND period_end>DATE '{a.end}'"
                )
            }
        )
        if any(d > a.snapshot for d in restore_dates):
            raise ValueError("Existing Gold is newer than the selected dimension snapshot")
        import logging

        logging.getLogger("batch_window").info("Preserving Gold watermarks: %s", restore_dates)
        mart_latest = tr.query("SELECT cast(max(cob_dt) AS varchar) FROM lakehouse.gold.mart_merchant_360")[0][0]
        fetch_range_to_landing(str(boundary), str(a.end))
        import subprocess

        env = dict(os.environ)
        env["ETL_RUN_ID"] = os.environ.get("ETL_RUN_ID", "manual-batch-window")

        def execute(configs, d):
            command = [
                "/opt/spark/bin/spark-submit",
                "--master",
                "spark://spark-master:7077",
                "--driver-memory",
                "512m",
                "--conf",
                "spark.ui.enabled=false",
                "--conf",
                "spark.sql.codegen.cache.maxEntries=16",
                str(Path(__file__).resolve().parents[1] / "run_job.py"),
                "--configs",
                configs,
                "--cob_dt",
                str(d),
                "--write_flags",
            ]
            import logging

            proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
            try:
                for line in proc.stdout:
                    logging.getLogger("batch_window").info(line.rstrip())
                result = proc.wait()
                if result:
                    raise subprocess.CalledProcessError(result, command)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()

        if a.bootstrap:
            execute("bronze/mdm", a.snapshot)
            execute("silver/dim", a.snapshot)
        execute("bronze/core/payment_txn.yml,bronze/switch", boundary)
        execute("silver/fact/fact_payment_txn.yml,silver/fact/fact_settlement.yml", boundary)
        for d in days:
            execute("bronze/core/payment_txn.yml,bronze/switch", d)
            execute("silver/fact", d)
            for spec in topo_sort(load_job_specs("gold/report")):
                execute(spec.config, d)
        for d in restore_dates:
            for spec in topo_sort(load_job_specs("gold/report")):
                execute(spec.config, d)
        if a.end == a.snapshot or mart_latest == str(a.snapshot):
            execute("gold/mart", a.snapshot)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
