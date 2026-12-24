"""Finite post-Gold ML jobs. No model runs or network requests at DAG parse time."""

from __future__ import annotations

import os
import subprocess
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

from failure import alert_task_failure

GOLD_DATASETS = [
    Dataset("merchantpulse://gold/" + table)
    for table in ("rpt_store_daily", "rpt_pos_recon_daily", "mart_merchant_360")
]


def stage_job(stage):
    project = os.getenv("MERCHANTPULSE_PROJECT", "/opt/project")
    python = os.getenv("INSIGHTS_PYTHON", "/opt/insights-venv/bin/python")
    root = os.getenv("INSIGHTS_OUTPUT", "/opt/project/.insights-local/pipeline/current")
    subprocess.run(
        [python, "-m", "tools.insights.pipeline", "--stage", stage, "--root", root],
        cwd=project,
        check=True,
        timeout=1200,
        env=dict(os.environ, OMP_NUM_THREADS="2", OPENBLAS_NUM_THREADS="2"),
    )


with DAG(
    "merchant_insights_dag",
    start_date=pendulum.datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=GOLD_DATASETS,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    dagrun_timeout=timedelta(minutes=60),
    default_args=dict(retries=1, retry_delay=timedelta(seconds=30), on_failure_callback=alert_task_failure),
    tags=["ml", "insights", "post-gold"],
) as dag:
    previous = None
    for stage in ("readiness", "features", "train", "evaluate", "score", "publish", "verify"):
        task = PythonOperator(
            task_id=stage,
            python_callable=stage_job,
            op_kwargs=dict(stage=stage),
            execution_timeout=timedelta(minutes=20),
        )
        if previous:
            previous >> task
        previous = task
