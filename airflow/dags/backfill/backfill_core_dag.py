"""Backfill Bronze — Postgres core: bảng giao dịch (master không backfill, đã có ở cob_dt ngày cắt)."""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.utils.task_group import TaskGroup

from common import DEFAULT_ARGS
from etl_flag import load_job_specs_in_dir, make_flag_task
from spark_task import make_spark_task

DAG_ID = "backfill_core_dag"
SPECS = [s for s in load_job_specs_in_dir("bronze/core") if s.raw["load"]["strategy"] == "incremental"]

with DAG(
    dag_id=DAG_ID,
    description="Backfill Bronze — giao dịch từ Postgres core",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 21, tz="Asia/Ho_Chi_Minh"),
    end_date=pendulum.datetime(2026, 11, 29, tz="Asia/Ho_Chi_Minh"),
    catchup=True,
    max_active_runs=2,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["backfill", "bronze"],
) as dag:
    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            (make_flag_task("start_flag", spec, status="R", job_name=DAG_ID)
             >> make_spark_task("spark", configs=spec.config)
             >> make_flag_task("end_flag", spec, status="S", job_name=DAG_ID))
