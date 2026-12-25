"""Airflow DAG Gold — đưa giao dịch cũ bị CDC sửa hoặc xóa vào Gold, 30 phút một lần.

Chỉ bật khi đang chạy CDC. Ngày mới vẫn do daily_pipeline_dag tạo; job tự bỏ lượt khi pipeline ngày đang chạy dở.
"""
from __future__ import annotations

from airflow.sdk import DAG

from common import DEFAULT_ARGS, START_DATE
from spark_task import make_spark_submit

with DAG(
    dag_id="gold_refresh_changes_dag",
    description="Tính lại Gold cho các ngày có giao dịch bị CDC sửa, xóa hoặc dời ngày",
    schedule="*/30 * * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["gold", "cdc"],
) as dag:
    make_spark_submit("refresh_changed_gold", "code_etl/ops/refresh_changed_gold.py", [])
