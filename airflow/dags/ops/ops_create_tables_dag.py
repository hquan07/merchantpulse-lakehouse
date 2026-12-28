"""Tạo namespace/bảng Iceberg từ ddl/lakehouse (idempotent). Chạy tay sau khi dựng stack hoặc thêm DDL."""
from __future__ import annotations

from airflow.sdk import DAG

from common import DEFAULT_ARGS, START_DATE
from spark_task import make_spark_submit

with DAG(
    dag_id="ops_create_tables_dag",
    description="Chạy mọi file ddl/lakehouse/**.sql (CREATE ... IF NOT EXISTS)",
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["ops"],
) as dag:
    make_spark_submit("create_tables", "code_etl/ops/create_tables.py", [])
