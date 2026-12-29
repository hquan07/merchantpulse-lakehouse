"""Manual bounded P4 batch window and read-only reconciliation gate."""

from datetime import timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param

from backfill import CUTOFF, LAST_BRONZE_DAY
from code_etl.ops.batch_window import run_window
from code_etl.ops.validate_batch import install_serving_views, run_validation
from common import DEFAULT_ARGS, START_DATE

with DAG(
    "batch_window_dag",
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["batch", "backfill", "quality"],
    params={
        "start": Param(LAST_BRONZE_DAY.isoformat(), type="string", format="date"),
        "end": Param(CUTOFF.isoformat(), type="string", format="date"),
        "snapshot": Param(CUTOFF.isoformat(), type="string", format="date"),
        "bootstrap": Param(False, type="boolean"),
        "previous": Param("", type="string"),
    },
) as dag:
    batch = PythonOperator(
        task_id="batch",
        python_callable=run_window,
        pool="spark_pool",
        execution_timeout=timedelta(hours=4),
        op_kwargs={
            "start": "{{ params.start }}",
            "end": "{{ params.end }}",
            "snapshot": "{{ params.snapshot }}",
            "bootstrap": "{{ '1' if params.bootstrap else '0' }}",
            "run_id": "{{ run_id }}",
        },
    )
    quality = PythonOperator(
        task_id="quality",
        python_callable=run_validation,
        execution_timeout=timedelta(minutes=30),
        show_return_value_in_logs=False,
        do_xcom_push=False,
        op_kwargs={
            "start": "{{ params.start }}",
            "end": "{{ params.end }}",
            "snapshot": "{{ params.snapshot }}",
            "previous": "{{ params.previous }}",
            "output": "/opt/project/artifacts/p4/{{ run_id | replace(':','_') }}/quality.json",
        },
    )
    serving = PythonOperator(task_id="serving", python_callable=install_serving_views)
    batch >> serving >> quality
