"""Pipeline hằng ngày trong MỘT DAG: nguồn → Bronze → Silver → Gold → kiểm tra chất lượng → độ mới.

Ngày xử lý do nguồn quyết định, không do đồng hồ: `plan_day` chạy tiếp ngày còn dở, hoặc lấy ngày kế tiếp của nguồn.
Nguồn đang chậm hơn hôm qua thì run thành công tự gọi run tiếp theo, nên pipeline bắt kịp từng ngày một, đúng thứ tự.
Bảng và phụ thuộc lấy từ YAML, giống các DAG lẻ; các DAG lẻ vẫn dùng để chạy lại từng bảng.
"""
from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup

from code_etl.shared.utils.yaml_loader import load_job_specs, topo_sort
from common import DEFAULT_ARGS, START_DATE
from failure import alert_run_timeout, table_failure
from sftp_fetch import fetch_to_landing
from source_day import simulate_day
from table_dag import add_table_tasks

DAG_ID = "daily_pipeline_dag"
DAY = "{{ ti.xcom_pull(task_ids='plan_day') }}"
SPECS = topo_sort(load_job_specs("bronze,silver,gold"))


def plan_day(requested: str, run_id: str) -> str | None:
    """Trả ngày cần chạy; None làm ShortCircuit bỏ qua phần còn lại vì dữ liệu đã bắt kịp."""
    from code_etl.ops.daily_plan import PIPELINE, plan
    from code_etl.ops.freshness import yesterday
    from code_etl.shared.ops import flags

    day = plan(yesterday(), requested or None)
    if day is None:
        print("Nguồn và Gold đã tới ngày hôm qua, không có gì để chạy")
        return None
    flags.write_flag(DAG_ID, *PIPELINE, day, "R", run_id)
    return day.isoformat()


def quality(day: str, run_id: str) -> None:
    from code_etl.ops.validate_batch import install_serving_views, run_validation

    install_serving_views()
    run_validation(day, day, day, output=f"/opt/project/artifacts/daily/{day}/{run_id.replace(':', '_')}.json")


def freshness(day: str) -> None:
    from code_etl.ops.freshness import require_fresh

    require_fresh(day)


def finish(day: str, run_id: str) -> bool:
    """Đánh dấu ngày đã xong; True nếu còn ngày phải bắt kịp."""
    from datetime import date

    from code_etl.ops.daily_plan import PIPELINE
    from code_etl.ops.freshness import yesterday
    from code_etl.shared.ops import flags

    flags.write_flag(DAG_ID, *PIPELINE, day, "S", run_id)
    return date.fromisoformat(day) < yesterday()


with DAG(
    dag_id=DAG_ID,
    description="Pipeline hằng ngày: nguồn → Bronze → Silver → Gold → chất lượng",
    schedule="0 1 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,  # nguồn chỉ đứng ở một ngày, nên hai run song song sẽ giẫm lên nhau
    max_active_tasks=2,
    dagrun_timeout=timedelta(hours=6),
    on_failure_callback=alert_run_timeout,
    default_args={**DEFAULT_ARGS, "execution_timeout": timedelta(hours=1)},
    tags=["daily", "orchestration"],
    params={
        "cob_dt": Param(None, type=["null", "string"], format="date", title="Ngày dữ liệu",
                        description="Bỏ trống để chạy tiếp ngày còn dở hoặc ngày kế tiếp của nguồn."),
    },
) as dag:
    on_failure = table_failure("ops", "daily_pipeline", DAY)
    planned = ShortCircuitOperator(
        task_id="plan_day", python_callable=plan_day,
        op_kwargs={"requested": "{{ params.cob_dt or '' }}", "run_id": "{{ run_id }}"},
    )
    source = PythonOperator(
        task_id="source", python_callable=simulate_day, on_failure_callback=on_failure,
        op_kwargs={"sim_date": DAY, "run_id": "{{ run_id }}", "skip_if_ready": True},
    )
    fetch = PythonOperator(
        task_id="fetch_switch_files", python_callable=fetch_to_landing, on_failure_callback=on_failure,
        op_kwargs={"cob_dt": DAY, "timeout_s": 60},
    )
    planned >> source >> fetch

    groups: dict[str, TaskGroup] = {}
    layers = {}
    for layer in ("bronze", "silver", "gold"):
        with TaskGroup(group_id=layer) as layers[layer]:
            for spec in (s for s in SPECS if s.schema == layer):
                with TaskGroup(group_id=spec.table) as groups[spec.table_id]:
                    add_table_tasks(spec, DAG_ID, cob_dt=DAY)
    for spec in SPECS:
        if spec.schema == "bronze":
            (fetch if spec.type == "ingestion_file" else source) >> groups[spec.table_id]
        for table_id in spec.source_tables:
            groups[table_id] >> groups[spec.table_id]

    checked = PythonOperator(
        task_id="quality", python_callable=quality, on_failure_callback=on_failure,
        op_kwargs={"day": DAY, "run_id": "{{ run_id }}"},
    )
    fresh = PythonOperator(
        task_id="freshness", python_callable=freshness, on_failure_callback=on_failure, op_kwargs={"day": DAY},
    )
    finished = ShortCircuitOperator(
        task_id="finish", python_callable=finish, on_failure_callback=on_failure,
        op_kwargs={"day": DAY, "run_id": "{{ run_id }}"},
    )
    next_day = TriggerDagRunOperator(task_id="next_day", trigger_dag_id=DAG_ID)
    list(layers.values()) >> checked >> fresh >> finished >> next_day
