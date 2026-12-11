"""Backfill Silver: các bảng fact, chờ cờ Bronze của bảng giao dịch cùng ngày.

Không chờ cờ dim: dim chỉ có một cob_dt là ngày cắt.
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.utils.task_group import TaskGroup

from common import DEFAULT_ARGS
from etl_flag import load_job_specs_in_dir, make_flag_sensor, make_flag_task
from spark_task import make_spark_task

DAG_ID = "backfill_silver_dag"
SPECS = load_job_specs_in_dir("silver/fact")

with DAG(
    dag_id=DAG_ID,
    description="Backfill Silver — fact giao dịch, settlement, đối soát POS",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 21, tz="Asia/Ho_Chi_Minh"),
    end_date=pendulum.datetime(2026, 11, 30, tz="Asia/Ho_Chi_Minh"),
    catchup=True,
    max_active_runs=2,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["backfill", "silver"],
) as dag:
    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            sensors = [make_flag_sensor(t) for t in spec.source_tables if not t.startswith("silver.dim_")]
            (sensors
             >> make_flag_task("start_flag", spec, status="R", job_name=DAG_ID)
             >> make_spark_task("spark", configs=spec.config)
             >> make_flag_task("end_flag", spec, status="S", job_name=DAG_ID))
