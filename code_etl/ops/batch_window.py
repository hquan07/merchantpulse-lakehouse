"""Bounded backfill using short sequential Spark applications; never mutate sources."""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

from code_etl.shared.business.definitions import HISTORY_START_DATE
from code_etl.shared.ops import flags, ops_db
from code_etl.shared.utils.dates import date_range
from code_etl.shared.utils.yaml_loader import load_job_specs, topo_sort

MAX_WINDOW_DAYS = 7
log = logging.getLogger("batch_window")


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


def require_inputs(days, boundary, snapshot, bootstrap):
    """Preflight the ENTIRE range before writing anything."""
    for d in [boundary, *days]:
        for src in ["core", "switch"]:
            flags.require_source(src, d, current=False)
    if bootstrap:
        flags.require_source("mdm", snapshot, current=True)
        from data_generator.oracle_loader import oracle_connect

        with oracle_connect() as probe:
            with probe.cursor() as q:
                q.execute("SELECT 1 FROM dual")
                q.fetchone()
    status = flags.latest_statuses("bronze" if bootstrap else "silver", snapshot)
    for spec in load_job_specs("silver/dim"):
        needed = spec.source_tables[0].split(".")[1] if bootstrap else spec.table
        # Oracle snapshots are loaded by bootstrap; core snapshots must already exist.
        if bootstrap and needed.startswith("mdm_"):
            continue
        if status.get(needed) != "S":
            raise RuntimeError(f"Missing successful prerequisite {needed} at {snapshot}")


def later_watermarks(trino, boundary, end, snapshot):
    """Period ends already published after `end`; an older backfill must restore them when it is done."""
    dates = sorted(
        {
            date.fromisoformat(row[0])
            for row in trino.query(
                f"SELECT DISTINCT cast(period_end AS varchar) FROM lakehouse.gold.rpt_merchant_period "
                f"WHERE period_start<=DATE '{end}' AND period_end>=DATE '{boundary}' "
                f"AND period_end>DATE '{end}'"
            )
        }
    )
    if any(d > snapshot for d in dates):
        raise ValueError("Existing Gold is newer than the selected dimension snapshot")
    log.info("Preserving Gold watermarks: %s", dates)
    return dates


def spark_job(configs, day):
    """Run the given YAML jobs of one day in their own spark-submit; stop it if this process is stopped."""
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
        str(day),
        "--write_flags",
    ]
    env = {**os.environ, "ETL_RUN_ID": os.environ.get("ETL_RUN_ID", "manual-batch-window")}
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
    try:
        for line in proc.stdout:
            log.info(line.rstrip())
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


def gold_reports(day):
    for spec in topo_sort(load_job_specs("gold/report")):
        spark_job(spec.config, day)


def load_window(days, boundary, snapshot, bootstrap, restore_dates, mart_latest):
    if bootstrap:
        spark_job("bronze/mdm", snapshot)
        spark_job("silver/dim", snapshot)
    spark_job("bronze/core/payment_txn.yml,bronze/switch", boundary)
    spark_job("silver/fact/fact_payment_txn.yml,silver/fact/fact_settlement.yml", boundary)
    for d in days:
        spark_job("bronze/core/payment_txn.yml,bronze/switch", d)
        spark_job("silver/fact", d)
        gold_reports(d)
    for d in restore_dates:
        gold_reports(d)
    if days[-1] == snapshot or mart_latest == str(snapshot):
        spark_job("gold/mart", snapshot)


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
    require_inputs(days, boundary, a.snapshot, a.bootstrap)
    # Advisory lock also protects CLI users. Airflow additionally uses spark_pool.
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "airflow/plugins"))
    from sftp_fetch import fetch_range_to_landing

    with ops_db.batch_lock():
        from code_etl.ops.validate_batch import Trino

        trino = Trino()
        restore_dates = later_watermarks(trino, boundary, a.end, a.snapshot)
        mart_latest = trino.query("SELECT cast(max(cob_dt) AS varchar) FROM lakehouse.gold.mart_merchant_360")[0][0]
        fetch_range_to_landing(str(boundary), str(a.end))
        load_window(days, boundary, a.snapshot, a.bootstrap, restore_dates, mart_latest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
