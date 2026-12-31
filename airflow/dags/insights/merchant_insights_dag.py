"""Finite post-Gold ML jobs. No model runs or network requests at DAG parse time."""

from __future__ import annotations

import os
import subprocess
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Asset

from code_etl.shared.business.definitions import BIZ_TZ
from failure import alert_task_failure

GOLD_ASSETS = [
    Asset("merchantpulse://gold/" + table)
    for table in ("rpt_store_daily", "rpt_pos_recon_daily", "mart_merchant_360")
]


def stage_job(stage):
    """Defaults fit the stack's own scheduler; tools/insights/airflow_launcher.py overrides them for its container."""
    project = os.getenv("MERCHANTPULSE_PROJECT", "/opt/project")
    python = os.getenv("INSIGHTS_PYTHON", project + "/.insights-local/airflow-venv/bin/python")
    root = os.getenv("INSIGHTS_OUTPUT", project + "/artifacts/insights")
    if not os.path.exists(python):
        raise FileNotFoundError(f"{python} is missing; run tools/insights/run_airflow.sh once to install it")
    subprocess.run(
        [python, "-m", "tools.insights.pipeline", "--stage", stage, "--root", root],
        cwd=project,
        check=True,
        timeout=1200,
        env={
            "DASHBOARD_TRINO_URL": "http://trino:8080",
            "INSIGHTS_PYTHON": python,
            "INSIGHTS_LOCK_PATH": root + "/publish.lock",
            **os.environ,
            "OMP_NUM_THREADS": "2",
            "OPENBLAS_NUM_THREADS": "2",
        },
    )


with DAG(
    "merchant_insights_dag",
    start_date=pendulum.datetime(2026, 10, 1, tz=BIZ_TZ),
    schedule=GOLD_ASSETS,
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
