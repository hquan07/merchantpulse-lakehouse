"""Kiểm tra độ mới độc lập với pipeline: vẫn báo động khi daily_pipeline_dag bị tắt, kẹt hoặc chưa từng chạy."""
from __future__ import annotations

import os
from datetime import timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from common import DEFAULT_ARGS, START_DATE


def check() -> None:
    from code_etl.ops.freshness import require_fresh, yesterday

    lag = int(os.environ.get("MP_FRESHNESS_MAX_LAG_DAYS") or 0)
    if lag < 0:
        raise ValueError("MP_FRESHNESS_MAX_LAG_DAYS phải >= 0")
    require_fresh(yesterday() - timedelta(days=lag))


with DAG(
    dag_id="data_freshness_dag",
    description="Cảnh báo khi Gold cũ hơn ngày hôm qua",
    schedule="0 8 * * *",  # pipeline bắt đầu 01:00
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "execution_timeout": timedelta(minutes=10)},
    tags=["ops", "freshness"],
) as dag:
    PythonOperator(task_id="check", python_callable=check)
