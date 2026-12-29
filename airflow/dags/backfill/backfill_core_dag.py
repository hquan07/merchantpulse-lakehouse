"""Backfill Bronze — Postgres core: bảng giao dịch (master không backfill, đã có ở cob_dt ngày cắt)."""
from __future__ import annotations

from airflow.sdk import TaskGroup

from backfill import LAST_BRONZE_DAY, backfill_dag, backfill_table
from etl_flag import load_job_specs_in_dir

DAG_ID = "backfill_core_dag"
SPECS = [s for s in load_job_specs_in_dir("bronze/core") if s.raw["load"]["strategy"] == "incremental"]

with backfill_dag(DAG_ID, "Backfill Bronze — giao dịch từ Postgres core", end=LAST_BRONZE_DAY, layer="bronze") as dag:
    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            backfill_table(spec, DAG_ID)
