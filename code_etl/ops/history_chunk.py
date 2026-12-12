"""Replay a bounded history chunk from existing sources without simulating source days."""
from __future__ import annotations

import argparse
import os
from contextlib import closing
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
import sys

from code_etl.bronze.base_job.ingestion_jdbc import IngestionJdbcJob
from code_etl.ops.batch_window import bounded_days
from code_etl.run_job import job_class
from code_etl.shared.ops import flags, ops_db
from code_etl.shared.spark.base_job import JobContext
from code_etl.shared.spark.quality import require_unique
from code_etl.shared.spark.spark_session import get_spark
from code_etl.shared.utils.yaml_loader import load_job_spec

ONE_DAY = timedelta(days=1)
LOCK_SQL = "SELECT pg_try_advisory_lock(hashtext('merchantpulse_batch_window'))"


def replay(start, end, snapshot, *, cutoff_tail=False):
    """Load normal days plus an optional read-only tail for the last seeded event day."""
    from code_etl.shared.business.definitions import HISTORY_START_DATE

    days = bounded_days(start, end)
    if start < date.fromisoformat(HISTORY_START_DATE):
        raise ValueError("Replay starts before the seeded history")
    for day in days:
        for source in ("core", "switch"):
            flags.require_source(source, day, current=False)
    if end > snapshot:
        raise ValueError("Historical chunk cannot go beyond the dimension snapshot")
    if cutoff_tail:
        if end != snapshot:
            raise ValueError("Cutoff tail is only available for a chunk ending at the sealed snapshot")
        for source in flags.SOURCES:
            flags.require_source(source, snapshot, current=True)
        # Only an immutable seed with a known cutoff qualifies. Do not infer a seal from max(created_at).
        import yaml
        config_path = Path(__file__).resolve().parents[2] / "data_generator/config.yml"
        cfg = yaml.safe_load(config_path.read_text())
        if snapshot != date.fromisoformat(cfg["cutoff_date"]):
            raise ValueError("Requested cutoff is not the generator's seeded cutoff")
    dims = flags.latest_statuses("silver", snapshot)
    for table in ("dim_merchant", "dim_store"):
        if dims.get(table) != "S":
            raise ValueError(f"{table} missing at snapshot {snapshot}")
    # D-1 POS needs both days. A later window can refresh the preceding day's reconciliation.
    previous = start - ONE_DAY
    pos_start = start if (
        previous >= date.fromisoformat(HISTORY_START_DATE)
        and flags.latest_statuses("bronze", previous).get("core_payment_txn") == "S"
        and flags.latest_statuses("bronze", previous).get("switch_pos") == "S"
    ) else start + ONE_DAY

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "airflow/plugins"))
    from sftp_fetch import fetch_range_to_landing
    fetch_range_to_landing(str(start), str(end))

    spark = get_spark("p4-history-chunk")
    spark.sparkContext.setLogLevel("WARN")
    run_id = os.environ.get("ETL_RUN_ID", "manual-p4-history")
    payment_end = end + ONE_DAY if cutoff_tail else end

    def build_job(config, first, last, *, sql_suffix=""):
        spec = load_job_spec(config)
        params = {**spec.raw.get("params", {}), "cob_dt_start": str(first),
                  "cob_dt_prev_start": str(first - ONE_DAY)}
        raw = {**spec.raw, "params": params, "sql": spec.raw["sql"] + sql_suffix}
        return job_class(spec.type)(replace(spec, raw=raw), JobContext(spark, last, False, run_id))

    def run(config, first, last, *, sql_suffix=""):
        job = build_job(config, first, last, sql_suffix=sql_suffix)
        spec = job.spec
        scope = [first + timedelta(days=i) for i in range((min(last, end) - first).days + 1)]
        for day in scope:
            flags.write_flag("history_chunk", spec.schema, spec.table, day, "R", run_id)
        if isinstance(job, IngestionJdbcJob):
            from pyspark.sql import functions as F

            frame = job._read_jdbc("postgres_core").withColumn("cob_dt", F.to_date("created_at"))
            frame = frame.withColumn("_source", F.lit("postgres_core")).withColumn(
                "_ingested_at", F.current_timestamp()
            ).cache()
            try:
                require_unique(frame, ["txn_id"], job.target)
                frame.writeTo(job.target).overwrite(F.col("cob_dt").between(first, last))
            finally:
                frame.unpersist()
        else:
            job.run()
        for day in scope:
            flags.write_flag("history_chunk", spec.schema, spec.table, day, "S", run_id)
        print("DONE", spec.table_id, first, last, flush=True)

    try:
        if cutoff_tail:
            flags.write_flag("history_chunk", "ops", "sealed_cutoff_tail", snapshot, "R", run_id)
        tail_filter = ""
        if cutoff_tail:
            tail_filter = f" AND event_time < ('{payment_end}'::timestamp AT TIME ZONE '{{{{ biz_tz }}}}')"
        run("bronze/core/payment_txn.yml", start, payment_end, sql_suffix=tail_filter)

        from code_etl.bronze.base_job.ingestion_file import IngestionFileJob
        for config in ("bronze/switch/pos.yml", "bronze/switch/settlement.yml"):
            spec = load_job_spec(config)
            for day in days:
                flags.write_flag("history_chunk", spec.schema, spec.table, day, "R", run_id)
            job = IngestionFileJob(spec, JobContext(spark, end, False, run_id))
            job.run_range(days)
            for day in days:
                flags.write_flag("history_chunk", spec.schema, spec.table, day, "S", run_id)
            print("DONE", spec.table_id, start, end, flush=True)

        run("silver/fact/fact_payment_txn.yml", start, payment_end)
        run("silver/fact/fact_settlement.yml", start, end)
        if pos_start <= payment_end:
            from pyspark.sql import functions as F

            first_event = pos_start - ONE_DAY
            days_processed = [pos_start + timedelta(days=i) for i in range((payment_end - pos_start).days + 1)]
            for config in ("silver/fact/fact_pos_recon.yml", "gold/report/rpt_pos_recon_daily.yml"):
                job = build_job(config, pos_start, payment_end)
                for day in days_processed:
                    flags.write_flag("history_chunk", job.spec.schema, job.spec.table, day, "R", run_id)
                job.read_sql().writeTo(job.target).overwrite(F.col("txn_date").between(
                    first_event, payment_end - ONE_DAY
                ))
                for day in days_processed:
                    flags.write_flag("history_chunk", job.spec.schema, job.spec.table, day, "S", run_id)
                print("DONE", job.spec.table_id, first_event, payment_end - ONE_DAY, flush=True)
        spec = load_job_spec("gold/report/rpt_store_daily.yml")
        first_event_day = start if pos_start > start else previous
        lookback = (end - first_event_day).days
        spec = replace(spec, raw={**spec.raw, "params": {"lookback_days": lookback}})
        job_class(spec.type)(spec, JobContext(spark, end, False, run_id)).run()
        print("DONE", spec.table_id, first_event_day, end, flush=True)
        if cutoff_tail:
            flags.write_flag("history_chunk", "ops", "sealed_cutoff_tail", snapshot, "S", run_id)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(__doc__)
    for arg in ("start", "end", "snapshot"):
        parser.add_argument(f"--{arg}", type=date.fromisoformat, required=True)
    parser.add_argument("--cutoff-tail", action="store_true")
    args = parser.parse_args()
    with closing(ops_db.connect()) as conn, conn.cursor() as cur:
        cur.execute(LOCK_SQL)
        if not cur.fetchone()[0]:
            raise RuntimeError("Another batch window is active")
        replay(args.start, args.end, args.snapshot, cutoff_tail=args.cutoff_tail)


if __name__ == "__main__":
    main()
