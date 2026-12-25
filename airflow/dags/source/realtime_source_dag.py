"""Manual, initially paused P10 source DAG. Never creates CDC or Gold writers."""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from failure import alert_task_failure


def create_batch(run_id, count):
    import os
    from contextlib import closing

    from data_generator.cli import _connect
    from data_generator.realtime import generate

    with closing(_connect()) as conn:
        return generate(conn, run_id, int(count), os.environ.get("P10_SESSION_TOKEN"))


with DAG(
    dag_id="realtime_source_dag",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=10), "on_failure_callback": alert_task_failure},
    dagrun_timeout=timedelta(minutes=2),
    tags=["source", "isolated-p10"],
) as dag:
    PythonOperator(
        task_id="create_batch",
        python_callable=create_batch,
        execution_timeout=timedelta(seconds=30),
        op_kwargs={"run_id": "{{ run_id }}", "count": "{{ dag_run.conf['count'] }}"},
    )
