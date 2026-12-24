"""Dựng Airflow DAG cho MỘT bảng Silver/Gold từ MỘT YAML (D9).

check_source (một sensor cờ cho mỗi bảng trong source.tables) → start_flag → spark → end_flag.
Chỉ đọc YAML lúc parse, không chạm DB.
"""
from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.utils.task_group import TaskGroup

from code_etl.shared.utils.yaml_loader import JobSpec, load_job_spec
from common import COB_DT, DEFAULT_ARGS, START_DATE
from etl_flag import make_flag_task, make_source_sensors
from spark_task import make_spark_task

# Bảng Gold mà merchant_insights_dag chờ qua Dataset
INSIGHT_INPUTS = ("gold.rpt_store_daily", "gold.rpt_pos_recon_daily", "gold.mart_merchant_360")


def insight_datasets(specs: list[JobSpec]) -> list[Dataset]:
    return [Dataset("merchantpulse://gold/" + s.table) for s in specs if s.table_id in INSIGHT_INPUTS]


def add_table_tasks(spec: JobSpec, dag_id: str, *, cob_dt: str = COB_DT, **spark_options):
    """Chuỗi start_flag → spark → end_flag của một bảng trong DAG đang mở; trả task đầu tiên."""
    start = make_flag_task("start_flag", spec, status="R", job_name=dag_id, cob_dt=cob_dt)
    end = make_flag_task("end_flag", spec, status="S", job_name=dag_id, cob_dt=cob_dt)
    end.outlets = insight_datasets([spec])
    start >> make_spark_task(f"spark_{spec.table}", configs=spec.config, cob_dt=cob_dt, **spark_options) >> end
    return start


def build_table_dag(config: str, schedule: str, *, depends_on_past: bool = False, sla: timedelta | None = None,
                    spark_conf: dict | None = None) -> DAG:
    """Dựng DAG cho một bảng; mỗi file DAG Silver/Gold chỉ gọi hàm này (18 file không lặp code).

    Tham số:
        config: đường dẫn YAML tính từ code_etl/, vd "silver/dim/dim_store.yml". YAML là nơi DUY NHẤT khai báo
            phụ thuộc (source.tables), nên thêm nguồn mới là sửa YAML, không sửa DAG.
        schedule: cron theo giờ VN (START_DATE đã gắn múi giờ này).
        depends_on_past: True cho SCD2, vì dim chỉ chạy tiến (ForwardOnlyError); ngày trước lỗi thì ngày sau phải đợi.
        sla: hạn hoàn thành của task Spark, trễ thì Airflow cảnh báo.
        spark_conf: ghi đè/bổ sung SPARK_CONF mặc định cho riêng bảng nặng.

    Kết quả phải gán vào biến cấp module (`dag = build_table_dag(...)`) để Airflow tìm thấy khi quét file.
    """
    spec = load_job_spec(config)
    dag_id = f"{spec.schema}_{spec.table}_dag"
    with DAG(
        dag_id=dag_id,
        description=spec.description,
        schedule=schedule,
        start_date=START_DATE,
        catchup=False,  # lịch sử nạp bằng backfill hoặc history load (D14)
        max_active_runs=2,
        default_args=DEFAULT_ARGS,
        tags=[spec.schema, spec.type],
    ) as dag:
        with TaskGroup(group_id="check_source") as check_source:
            make_source_sensors(spec)
        check_source >> add_table_tasks(spec, dag_id, depends_on_past=depends_on_past, conf=spark_conf, sla=sla)
    return dag
