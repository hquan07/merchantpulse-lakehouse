"""Backfill Bronze — Switch: tải file của ngày về landing rồi nạp pos, settlement."""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from common import COB_DT, DEFAULT_ARGS
from etl_flag import load_job_specs_in_dir, make_flag_task
from sftp_fetch import fetch_to_landing
from spark_task import make_spark_task

DAG_ID = "backfill_switch_dag"
SPECS = load_job_specs_in_dir("bronze/switch")

with DAG(
    dag_id=DAG_ID,
    description="Backfill Bronze — file đối soát của Switch",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 21, tz="Asia/Ho_Chi_Minh"),
    end_date=pendulum.datetime(2026, 11, 29, tz="Asia/Ho_Chi_Minh"),
    catchup=True,
    max_active_runs=2,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["backfill", "bronze"],
) as dag:
    fetch = PythonOperator(task_id="fetch_to_landing", python_callable=fetch_to_landing,
                           op_kwargs={"cob_dt": COB_DT, "timeout_s": 60})
    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            start = make_flag_task("start_flag", spec, status="R", job_name=DAG_ID)
            (start
             >> make_spark_task("spark", configs=spec.config)
             >> make_flag_task("end_flag", spec, status="S", job_name=DAG_ID))
        fetch >> start
