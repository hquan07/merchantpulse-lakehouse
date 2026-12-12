"""Backfill Gold: các bảng báo cáo, chờ cờ fact Silver cùng ngày. Không chờ cờ dim.

Merchant 360 là snapshot nên không backfill từng ngày; chạy một lần cho ngày cắt bằng gold_mart_merchant_360_dag.
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.utils.task_group import TaskGroup

from common import DEFAULT_ARGS
from etl_flag import load_job_specs_in_dir, make_flag_sensor, make_flag_task
from spark_task import make_spark_task

DAG_ID = "backfill_gold_dag"
SPECS = load_job_specs_in_dir("gold/report")

with DAG(
    dag_id=DAG_ID,
    description="Backfill Gold — báo cáo giao dịch",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 21, tz="Asia/Ho_Chi_Minh"),
    end_date=pendulum.datetime(2026, 11, 30, tz="Asia/Ho_Chi_Minh"),
    catchup=True,
    max_active_runs=2,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["backfill", "gold"],
) as dag:
    groups = {}
    for spec in SPECS:
        with TaskGroup(group_id=spec.table) as groups[spec.table_id]:
            sensors = [make_flag_sensor(t) for t in spec.source_tables if t.startswith("silver.fact_")]
            (sensors
             >> make_flag_task("start_flag", spec, status="R", job_name=DAG_ID)
             >> make_spark_task("spark", configs=spec.config)
             >> make_flag_task("end_flag", spec, status="S", job_name=DAG_ID))
    # báo cáo đọc báo cáo khác (khai trong source.tables của YAML) thì chạy sau nó
    for spec in SPECS:
        for table_id in spec.source_tables:
            if table_id in groups:
                groups[table_id] >> groups[spec.table_id]
