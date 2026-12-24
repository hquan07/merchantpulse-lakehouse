"""Airflow DAG ops — bảo trì Iceberg hằng tuần (Chủ nhật 05:00), sau khi pipeline đêm đã xong."""
from __future__ import annotations

from airflow.sdk import DAG

from common import DEFAULT_ARGS, START_DATE
from spark_task import make_spark_submit

with DAG(
    dag_id="ops_iceberg_maintenance_dag",
    description="Gộp file nhỏ, gộp manifest, hết hạn snapshot, dọn file mồ côi",
    schedule="0 5 * * 0",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["ops"],
) as dag:
    make_spark_submit("maintenance", "code_etl/ops/iceberg_maintenance.py", [])
