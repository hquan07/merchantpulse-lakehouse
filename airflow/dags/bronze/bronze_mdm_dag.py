"""Bronze — MDM (danh mục dùng chung, Oracle): region, district, branch, mcc, merchant_product."""
from __future__ import annotations

from airflow import DAG
from airflow.utils.task_group import TaskGroup

from common import DEFAULT_ARGS, START_DATE
from etl_flag import load_job_specs_in_dir, make_flag_task
from spark_task import make_spark_task

DAG_ID = "bronze_mdm_dag"
SPECS = load_job_specs_in_dir("bronze/mdm")

with DAG(
    dag_id=DAG_ID,
    description="Bronze ingestion — danh mục dùng chung (MDM)",
    # Lịch daily tạm tắt (trigger tay): schedule="0 1 * * *"
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=2,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["bronze", "mdm"],
) as dag:
    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            (make_flag_task("start_flag", spec, status="R", job_name=DAG_ID)
             >> make_spark_task("ingest", configs=spec.config)
             >> make_flag_task("end_flag", spec, status="S", job_name=DAG_ID))
