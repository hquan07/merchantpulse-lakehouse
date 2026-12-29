"""Backfill Bronze — Switch: tải file của ngày về landing rồi nạp pos, settlement."""
from __future__ import annotations

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import TaskGroup

from backfill import LAST_BRONZE_DAY, backfill_dag, backfill_table
from common import COB_DT
from etl_flag import load_job_specs_in_dir
from sftp_fetch import fetch_to_landing

DAG_ID = "backfill_switch_dag"
SPECS = load_job_specs_in_dir("bronze/switch")

with backfill_dag(DAG_ID, "Backfill Bronze — file đối soát của Switch", end=LAST_BRONZE_DAY, layer="bronze") as dag:
    fetch = PythonOperator(task_id="fetch_to_landing", python_callable=fetch_to_landing,
                           op_kwargs={"cob_dt": COB_DT, "timeout_s": 60})
    for spec in SPECS:
        with TaskGroup(group_id=spec.table):
            start = backfill_table(spec, DAG_ID)
        fetch >> start
