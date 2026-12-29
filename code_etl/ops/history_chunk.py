"""Replay a bounded history chunk from existing sources without simulating source days."""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import replace
from datetime import date, timedelta
from functools import partial
from pathlib import Path

from code_etl.ops.batch_window import bounded_days
from code_etl.run_job import job_class
from code_etl.shared.business.definitions import HISTORY_START_DATE
from code_etl.shared.ops import flags, ops_db
from code_etl.shared.spark.base_job import JobContext
from code_etl.shared.spark.quality import require_unique
from code_etl.shared.spark.spark_session import get_spark
from code_etl.shared.utils.dates import date_range
from code_etl.shared.utils.seed import seed_cutoff
from code_etl.shared.utils.yaml_loader import load_job_spec

ONE_DAY = timedelta(days=1)
PAYMENTS = "bronze/core/payment_txn.yml"
SWITCH_FILES = ("bronze/switch/pos.yml", "bronze/switch/settlement.yml")
POS_RECON = ("silver/fact/fact_pos_recon.yml", "gold/report/rpt_pos_recon_daily.yml")


def require_sealed_cutoff(end, snapshot):
    """Only an immutable seed with a known cutoff qualifies. Do not infer a seal from max(created_at)."""
    if end != snapshot:
        raise ValueError("Cutoff tail is only available for a chunk ending at the sealed snapshot")
    for source in flags.SOURCES:
        flags.require_source(source, snapshot, current=True)
    if snapshot != seed_cutoff():
        raise ValueError("Requested cutoff is not the generator's seeded cutoff")


def require_inputs(days, snapshot, cutoff_tail):
    if days[0] < date.fromisoformat(HISTORY_START_DATE):
        raise ValueError("Replay starts before the seeded history")
    for day in days:
        for source in ("core", "switch"):
            flags.require_source(source, day, current=False)
    if days[-1] > snapshot:
        raise ValueError("Historical chunk cannot go beyond the dimension snapshot")
    if cutoff_tail:
        require_sealed_cutoff(days[-1], snapshot)
    dims = flags.latest_statuses("silver", snapshot)
    for table in ("dim_merchant", "dim_store"):
        if dims.get(table) != "S":
            raise ValueError(f"{table} missing at snapshot {snapshot}")


def first_pos_run(start):
    """D-1 POS needs both days. A later window can refresh the preceding day's reconciliation."""
    previous = start - ONE_DAY
    if previous < date.fromisoformat(HISTORY_START_DATE):
        return start + ONE_DAY
    loaded = flags.latest_statuses("bronze", previous)
    both = loaded.get("core_payment_txn") == "S" and loaded.get("switch_pos") == "S"
    return start if both else start + ONE_DAY


class Chunk:
    """Runs whole-range jobs in one Spark session, flagging every covered day before and after."""

    def __init__(self, spark, run_id):
        self.spark, self.run_id = spark, run_id

    def flag(self, schema, table, days, status):
        for day in days:
            flags.write_flag("history_chunk", schema, table, day, status, self.run_id)

    def flagged(self, spec, days, action, covers=None):
        """`covers` is the (first, last) day of data to report when it differs from the flagged days."""
        first, last = covers or (days[0], days[-1])
        self.flag(spec.schema, spec.table, days, "R")
        action()
        self.flag(spec.schema, spec.table, days, "S")
        print("DONE", spec.table_id, first, last, flush=True)

    def job(self, config, first, last, *, sql_suffix=""):
        """The YAML job of day `last`, widened to start at `first`."""
        spec = load_job_spec(config)
        params = {**spec.raw.get("params", {}), "cob_dt_start": str(first), "cob_dt_prev_start": str(first - ONE_DAY)}
        raw = {**spec.raw, "params": params, "sql": spec.raw["sql"] + sql_suffix}
        return job_class(spec.type)(replace(spec, raw=raw), JobContext(self.spark, last, False, self.run_id))

    def payments(self, start, last, days, tail_filter):
        from pyspark.sql import functions as F

        job = self.job(PAYMENTS, start, last, sql_suffix=tail_filter)

        def load():
            frame = (
                job._read_jdbc("postgres_core")
                .withColumn("cob_dt", F.to_date("created_at"))
                .withColumn("_source", F.lit("postgres_core"))
                .withColumn("_ingested_at", F.current_timestamp())
                .cache()
            )
            try:
                require_unique(frame, ["txn_id"], job.target)
                frame.writeTo(job.target).overwrite(F.col("cob_dt").between(start, last))
            finally:
                frame.unpersist()

        self.flagged(job.spec, days, load, covers=(start, last))

    def switch_files(self, days):
        from code_etl.bronze.base_job.ingestion_file import IngestionFileJob

        for config in SWITCH_FILES:
            spec = load_job_spec(config)
            job = IngestionFileJob(spec, JobContext(self.spark, days[-1], False, self.run_id))
            self.flagged(spec, days, partial(job.run_range, days))

    def facts(self, start, last, days):
        job = self.job("silver/fact/fact_payment_txn.yml", start, last)
        self.flagged(job.spec, days, job.run, covers=(start, last))
        job = self.job("silver/fact/fact_settlement.yml", start, days[-1])
        self.flagged(job.spec, days, job.run)

    def pos_reconciliation(self, first, last):
        if first > last:
            return
        for config in POS_RECON:
            job = self.job(config, first, last)  # cob_dt_prev_start widens the replaced scope to the whole chunk
            self.flagged(job.spec, date_range(first, last), job.run, covers=(first - ONE_DAY, last - ONE_DAY))

    def daily_report(self, first_event_day, end):
        spec = load_job_spec("gold/report/rpt_store_daily.yml")
        spec = replace(spec, raw={**spec.raw, "params": {"lookback_days": (end - first_event_day).days}})
        job_class(spec.type)(spec, JobContext(self.spark, end, False, self.run_id)).run()
        print("DONE", spec.table_id, first_event_day, end, flush=True)


def replay(start, end, snapshot, *, cutoff_tail=False):
    """Load normal days plus an optional read-only tail for the last seeded event day."""
    days = bounded_days(start, end)
    require_inputs(days, snapshot, cutoff_tail)
    pos_start = first_pos_run(start)

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "airflow/plugins"))
    from sftp_fetch import fetch_range_to_landing

    fetch_range_to_landing(str(start), str(end))

    spark = get_spark("p4-history-chunk")
    spark.sparkContext.setLogLevel("WARN")
    chunk = Chunk(spark, os.environ.get("ETL_RUN_ID", "manual-p4-history"))
    last, tail_filter = end, ""
    try:
        if cutoff_tail:
            last = end + ONE_DAY
            tail_filter = f" AND event_time < ('{last}'::timestamp AT TIME ZONE '{{{{ biz_tz }}}}')"
            chunk.flag("ops", "sealed_cutoff_tail", [snapshot], "R")
        chunk.payments(start, last, days, tail_filter)
        chunk.switch_files(days)
        chunk.facts(start, last, days)
        chunk.pos_reconciliation(pos_start, last)
        chunk.daily_report(start if pos_start > start else start - ONE_DAY, end)
        if cutoff_tail:
            chunk.flag("ops", "sealed_cutoff_tail", [snapshot], "S")
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(__doc__)
    for arg in ("start", "end", "snapshot"):
        parser.add_argument(f"--{arg}", type=date.fromisoformat, required=True)
    parser.add_argument("--cutoff-tail", action="store_true")
    args = parser.parse_args()
    with ops_db.batch_lock():
        replay(args.start, args.end, args.snapshot, cutoff_tail=args.cutoff_tail)


if __name__ == "__main__":
    main()
