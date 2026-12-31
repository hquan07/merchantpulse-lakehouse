"""Pipeline hằng ngày trong MỘT DAG: nguồn → Bronze → Silver → Gold → kiểm tra chất lượng → độ mới.

Ngày xử lý do nguồn quyết định, không do đồng hồ: `plan_day` chạy tiếp ngày còn dở, hoặc lấy ngày kế tiếp của nguồn.
Nguồn đang chậm hơn hôm qua thì run thành công tự gọi run tiếp theo, nên pipeline bắt kịp từng ngày một, đúng thứ tự.
Bảng và phụ thuộc lấy từ YAML, giống các DAG lẻ. Khác ở chỗ nhiều bảng chạy chung một phiên Spark
(`spark_groups`) để khỏi trả giá khởi động cho từng bảng; các DAG lẻ vẫn dùng để chạy lại từng bảng.
"""
from __future__ import annotations

from datetime import timedelta

from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Param

from code_etl.shared.utils.yaml_loader import JobSpec, load_job_specs, topo_sort
from common import DEFAULT_ARGS, START_DATE
from failure import alert_run_timeout, table_failure
from sftp_fetch import fetch_to_landing
from source_day import simulate_day
from spark_task import make_spark_group
from table_dag import insight_assets

DAG_ID = "daily_pipeline_dag"
DAY = "{{ ti.xcom_pull(task_ids='plan_day') }}"


def spark_groups(specs: list[JobSpec]) -> dict[str, list[JobSpec]]:
    """Chia bảng thành các nhóm chạy chung một Spark: mỗi tầng một nhóm, cộng nhóm `switch`.

    `switch` gồm file đối soát và mọi bảng phụ thuộc nó, để thiếu file Switch không chặn doanh thu của ngày.
    """
    groups: dict[str, list[JobSpec]] = {"bronze": [], "silver": [], "gold": [], "switch": []}
    behind_switch: set[str] = set()
    for spec in topo_sort(specs):
        if spec.type == "ingestion_file" or behind_switch.intersection(spec.source_tables):
            behind_switch.add(spec.table_id)
        groups["switch" if spec.table_id in behind_switch else spec.schema].append(spec)
    return groups


GROUPS = spark_groups(load_job_specs("bronze,silver,gold"))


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


def kpi_alerts(day: str) -> None:
    from code_etl.ops.kpi_alerts import run

    run(day)


def freshness(day: str) -> None:
    from code_etl.ops.freshness import require_fresh

    require_fresh(day)


def gold_settled(day: str) -> None:
    """Báo cho merchant_insights_dag. Còn ngày phải bắt kịp thì bỏ qua, vì run kế tiếp sắp ghi tiếp Gold."""
    from datetime import date

    from airflow.sdk.exceptions import AirflowSkipException

    from code_etl.ops.freshness import yesterday

    if date.fromisoformat(day) < yesterday():
        raise AirflowSkipException("Còn ngày phải bắt kịp")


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

    # Mỗi nhóm là một spark-submit; khởi động Spark tốn nhiều thời gian hơn tính một bảng nhỏ
    sparks = {name: make_spark_group(f"spark_{name}", specs, DAG_ID, DAY) for name, specs in GROUPS.items()}
    owner = {spec.table_id: name for name, specs in GROUPS.items() for spec in specs}
    for name, specs in GROUPS.items():
        (fetch if name == "switch" else source) >> sparks[name]
        for upstream in {owner[table] for spec in specs for table in spec.source_tables} - {name}:
            sparks[upstream] >> sparks[name]

    checked = PythonOperator(
        task_id="quality", python_callable=quality, on_failure_callback=on_failure,
        op_kwargs={"day": DAY, "run_id": "{{ run_id }}"},
    )
    # Nhánh riêng: gửi tin KPI lỗi thì có cảnh báo vận hành, nhưng ngày dữ liệu vẫn hoàn tất
    checked >> PythonOperator(task_id="kpi_alerts", python_callable=kpi_alerts, op_kwargs={"day": DAY})
    fresh = PythonOperator(
        task_id="freshness", python_callable=freshness, on_failure_callback=on_failure, op_kwargs={"day": DAY},
    )
    finished = ShortCircuitOperator(
        task_id="finish", python_callable=finish, on_failure_callback=on_failure,
        op_kwargs={"day": DAY, "run_id": "{{ run_id }}"},
    )
    next_day = TriggerDagRunOperator(task_id="next_day", trigger_dag_id=DAG_ID)
    list(sparks.values()) >> checked >> fresh >> finished >> next_day
    # Insights đọc nhiều bảng Gold cùng lúc và dừng nếu có bảng đổi giữa chừng, nên chỉ báo khi cả ngày đã xong
    fresh >> PythonOperator(
        task_id="gold_settled", python_callable=gold_settled, op_kwargs={"day": DAY},
        outlets=insight_assets([spec for specs in GROUPS.values() for spec in specs]),
    )
