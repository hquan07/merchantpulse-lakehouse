"""Refresh report partitions after a historical chunk, using already-loaded daily Gold."""

import argparse
import os
from dataclasses import replace
from datetime import date

from code_etl.ops.batch_window import bounded_days
from code_etl.run_job import job_class
from code_etl.shared.ops import flags, ops_db
from code_etl.shared.spark.base_job import JobContext
from code_etl.shared.spark.spark_session import get_spark
from code_etl.shared.utils.yaml_loader import JobSpec, load_job_spec, load_job_specs, topo_sort


def period_reports() -> list[JobSpec]:
    """Mọi báo cáo theo kỳ, bảng nguồn đứng trước bảng đọc nó."""
    return [s for s in topo_sort(load_job_specs("gold/report")) if s.raw["target"]["overwrite_scope"] == "periods"]


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--mart", action="store_true")
    args = parser.parse_args()
    days = bounded_days(args.start, args.end)
    for day in days:
        if flags.latest_statuses("silver", day).get("fact_payment_txn") != "S":
            raise ValueError(f"Payment replay is incomplete for {day}")
    if args.mart:
        flags.require_source("mdm", args.end, current=True)
    lookback = (args.end - args.start).days
    if args.start.isocalendar()[:2] != args.end.isocalendar()[:2]:
        raise ValueError("Refresh each ISO week separately")
    with ops_db.batch_lock():
        spark = get_spark("p4-period-refresh")
        spark.sparkContext.setLogLevel("WARN")
        ctx = JobContext(spark, args.end, False, os.environ.get("ETL_RUN_ID", "p4-period-refresh"))
        try:
            for spec in period_reports():
                cfg = {**spec.raw, "params": {**spec.raw.get("params", {}), "lookback_days": lookback}}
                job_class(spec.type)(replace(spec, raw=cfg), ctx).run()
            if args.mart:
                spec = load_job_spec("gold/mart/mart_merchant_360.yml")
                job_class(spec.type)(spec, ctx).run()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
