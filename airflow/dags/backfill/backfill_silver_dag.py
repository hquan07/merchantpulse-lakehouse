"""Backfill Silver: các bảng fact, chờ cờ Bronze của bảng giao dịch cùng ngày.

Không chờ cờ dim: dim chỉ có một cob_dt là ngày cắt.
"""
from __future__ import annotations

from airflow.sdk import TaskGroup

from backfill import CUTOFF, backfill_dag, backfill_table
from etl_flag import load_job_specs_in_dir, make_source_sensors

DAG_ID = "backfill_silver_dag"
SPECS = load_job_specs_in_dir("silver/fact")

with backfill_dag(DAG_ID, "Backfill Silver — fact giao dịch, settlement, đối soát POS",
                  end=CUTOFF, layer="silver") as dag:
    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            make_source_sensors(spec, skip_dims=True) >> backfill_table(spec, DAG_ID)
