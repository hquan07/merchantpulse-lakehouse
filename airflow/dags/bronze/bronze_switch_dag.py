"""Bronze — Switch (chuyển mạch thanh toán, file qua SFTP): pos, settlement.

Chờ file → tải về landing bất biến → mỗi bảng một TaskGroup độc lập.

Thiếu file quá timeout thì sensor fail rõ ràng; không bao giờ ghi Bronze rỗng.
"""
from __future__ import annotations

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.utils.task_group import TaskGroup

from common import COB_DT, COB_DT_COMPACT, DEFAULT_ARGS, SENSOR_ARGS, START_DATE
from etl_flag import load_job_specs_in_dir, make_flag_task
from sftp_fetch import FILE_TYPES, fetch_to_landing
from spark_task import make_spark_task

DAG_ID = "bronze_switch_dag"
SPECS = load_job_specs_in_dir("bronze/switch")

with DAG(
    dag_id=DAG_ID,
    description="Bronze ingestion — file đối soát của Switch",
    # Lịch daily tạm tắt (trigger tay): schedule="0 1 * * *"
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=2,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["bronze", "switch"],
) as dag:
    with TaskGroup(group_id="wait_files") as wait_files:
        for file_type in FILE_TYPES:
            SFTPSensor(
                task_id=f"wait_{file_type}",
                sftp_conn_id="sftp_default",
                path=f"/upload/{file_type}_{COB_DT_COMPACT}.csv",
                **SENSOR_ARGS,
            )

    fetch = PythonOperator(
        task_id="fetch_to_landing",
        python_callable=fetch_to_landing,
        op_kwargs={"cob_dt": COB_DT, "timeout_s": 60},
    )
    wait_files >> fetch

    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            start = make_flag_task("start_flag", spec, status="R", job_name=DAG_ID)
            (start
             >> make_spark_task("ingest", configs=spec.config)
             >> make_flag_task("end_flag", spec, status="S", job_name=DAG_ID))
        fetch >> start
