"""Read-only I0 profiling. Run with python -m tools.insights.readiness --output PATH."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from dashboard.trino import Trino

# Features, evaluation and the extraction row budget were sized for this window. Older days stay out of the run.
WINDOW_DAYS = 61
BOUNDS = """SELECT cast(min(g.txn_date) AS varchar) oldest,cast(max(g.txn_date) AS varchar) newest,
      cast(max(c.period_start) FILTER (WHERE c.is_complete) AS varchar) complete
      FROM (SELECT DISTINCT txn_date FROM lakehouse.gold.rpt_store_daily) g
      LEFT JOIN lakehouse.serving.v_batch_coverage c ON c.period_type='D' AND c.period_start=g.txn_date"""


def queries(start, end):
    span = f"BETWEEN DATE '{start}' AND DATE '{end}'"
    return {
        "daily": f"""SELECT cast(txn_date AS varchar) data_date,count(*) store_rows,
      count(distinct merchant_id) merchants,count(distinct merchant_mcc_code) mcc,
      sum(txn_count) successful_payments,sum(failed_txn_count) failed_payments,
      cast(sum(revenue) AS varchar) revenue,cast(sum(refund_amount) AS varchar) refund_amount
      FROM lakehouse.gold.rpt_store_daily WHERE txn_date {span} GROUP BY txn_date ORDER BY txn_date""",
        "population": """SELECT count(*) versions,count(distinct merchant_id) merchants,
      count(distinct mcc_code) mcc,min(cast(onboard_date AS varchar)) first_onboard
      FROM lakehouse.silver.dim_merchant""",
        "density": f"""WITH d AS (SELECT merchant_id,txn_date,sum(txn_count) n
      FROM lakehouse.gold.rpt_store_daily WHERE txn_date {span} GROUP BY 1,2), m AS (
      SELECT merchant_id,count(*) observed_days,count_if(n>0) active_days FROM d GROUP BY 1)
      SELECT count(*) observed_merchants,min(active_days) min_active_days,
      approx_percentile(active_days,0.5) median_active_days,max(active_days) max_active_days,
      count_if(active_days>=28) merchants_28_active_days FROM m""",
        "coverage": f"""SELECT cast(period_start AS varchar) data_date,is_complete,
      loaded_ingestion_days,required_ingestion_days FROM lakehouse.serving.v_batch_coverage
      WHERE period_type='D' AND period_start {span} ORDER BY period_start""",
        "duplicates": f"""SELECT count(*) duplicate_keys FROM (
      SELECT txn_date,store_id FROM lakehouse.gold.rpt_store_daily
      WHERE txn_date {span} GROUP BY 1,2 HAVING count(*)>1)""",
        "reconciliation": f"""WITH g AS (SELECT txn_date,sum(txn_count) successful_payments,
      sum(failed_txn_count) failed_payments,sum(revenue) revenue,sum(refund_amount) refund_amount
      FROM lakehouse.gold.rpt_store_daily WHERE txn_date {span} GROUP BY 1), s AS (
      SELECT txn_date,count_if(txn_type='PAYMENT' AND status='SUCCESS') successful_payments,
      count_if(txn_type='PAYMENT' AND status='FAILED') failed_payments,
      coalesce(sum(CASE WHEN txn_type='PAYMENT' AND status='SUCCESS' THEN amount END),0) revenue,
      coalesce(sum(CASE WHEN txn_type='REFUND' AND status='SUCCESS' THEN amount END),0) refund_amount
      FROM lakehouse.silver.fact_payment_txn
      WHERE txn_date {span} GROUP BY 1)
      SELECT count(*) mismatched_days FROM g FULL JOIN s ON g.txn_date=s.txn_date
      WHERE g.txn_date IS NULL OR s.txn_date IS NULL OR
      g.successful_payments<>s.successful_payments OR g.failed_payments<>s.failed_payments
      OR g.revenue<>s.revenue OR g.refund_amount<>s.refund_amount""",
        "merchant_history": """SELECT count_if(effective_from>onboard_date) truncated_versions,
      count_if(is_current) current_versions FROM lakehouse.silver.dim_merchant""",
    }


TABLES = (
    "gold.rpt_store_daily",
    "gold.mart_merchant_360",
    "gold.rpt_pos_recon_daily",
    "silver.fact_payment_txn",
    "silver.dim_merchant",
    "silver.fact_pos_recon",
    "gold.rpt_store_period",
    "gold.rpt_merchant_period",
    "gold.rpt_merchant_rank_mcc",
    "gold.rpt_region_period",
)


def snapshots(client):
    result = {}
    for name in TABLES:
        schema, table = name.split(".")
        result[name] = client.query(
            f"SELECT cast(snapshot_id AS varchar) snapshot_id,cast(committed_at AS varchar) committed_at "
            f'FROM lakehouse.{schema}."{table}$snapshots" ORDER BY committed_at DESC LIMIT 1'
        )
    return result


def code_revision():
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        paths = sorted(Path("tools/insights").glob("*.py"))
        return "source-sha256:" + hashlib.sha256(b"".join(p.read_bytes() for p in paths)).hexdigest()


def window(bounds, requested=None):
    """The last days of the run. By default they end on the newest day whose late payments have arrived."""
    if not bounds["complete"]:
        raise ValueError("No complete day in Gold")
    oldest, newest = date.fromisoformat(bounds["oldest"]), date.fromisoformat(bounds["newest"])
    end = date.fromisoformat(requested or bounds["complete"])
    if not oldest <= end <= newest:
        raise ValueError(f"Requested end is outside the loaded days {oldest}..{newest}")
    return max(oldest, end - timedelta(days=WINDOW_DAYS - 1)), end, newest


def profile(client, requested_end=None):
    before = snapshots(client)
    start, end, newest = window(client.query(BOUNDS)[0], requested_end)
    data = {name: client.query(sql) for name, sql in queries(start, end).items()}
    after = snapshots(client)
    days = [r["data_date"] for r in data["daily"]]
    coverage = {r["data_date"]: r["is_complete"] for r in data["coverage"]}
    gates = {
        "stable_snapshots": before == after,
        "daily_coverage": bool(days) and all(coverage.get(day, False) for day in days),
        "continuous_calendar": bool(days)
        and len(days) == (date.fromisoformat(days[-1]) - date.fromisoformat(days[0])).days + 1,
        "unique_store_day": data["duplicates"][0]["duplicate_keys"] == 0,
        "silver_gold_parity": data["reconciliation"][0]["mismatched_days"] == 0,
        # Late payments arrive one day later, so only the newest day may still be waiting for them.
        "only_newest_day_pending": requested_end is not None or (newest - end).days <= 1,
    }
    memory = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.split(":")[0] in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
            key, value = line.split(":")
            memory[key] = value.strip()
    disk = shutil.disk_usage(".")
    return dict(
        schema_version=1,
        captured_at=datetime.now(UTC).isoformat(),
        evaluation_mode="reconstructed_history",
        source_snapshots=before,
        requested_end=requested_end,
        newest_day=str(newest),
        gates=gates,
        ready=all(gates.values()),
        data=data,
        resources=dict(logical_cpus=os.cpu_count(), memory=memory, disk_free_bytes=disk.free),
        limits=dict(threads=2, worker_memory_mib=1024, concurrent_jobs=1),
        git_revision=code_revision(),
        limitations=[
            "Batch coverage view checks ingestion-day presence, not an upstream completeness manifest.",
            "Historical knowledge-time reconstruction is not established.",
            "Synthetic data has no independently verified fraud labels.",
        ],
    )


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--end", help="last day of the run, YYYY-MM-DD; default: the newest complete day")
    args = parser.parse_args()
    report = profile(Trino(user="ml_readiness_observer"), args.end)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(dict(ready=report["ready"], gates=report["gates"], days=len(report["data"]["daily"]))))
    return 0 if report["ready"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
