"""History load — nạp nhanh giao dịch từ đầu năm tới ngày liền trước cửa sổ backfill (D14).

Mỗi BẢNG một spark-submit chạy CẢ dải ngày trong một SparkSession (`run_job --end_dt --write_flags`),
thay vì ~29 spark-submit mỗi ngày như backfill catchup. Các bảng cùng tầng gom trong một TaskGroup nên lưới
run cho thấy ngay bảng nào xong, bảng nào lỗi. Dải ngày sau đó (HISTORY_END + 1 → ngày cắt) do
`backfill_{core,switch,silver,gold}_dag` nạp để thực hành catchup.

    wait_dim_cutoff → bronze_core → fetch_switch_files → bronze_switch → silver_fact → gold_report
                                                        (mỗi nhóm: một task con cho mỗi bảng)

Thứ tự giữa các bảng trong một nhóm lấy từ `source.tables` của YAML (vd rpt_merchant_rank_mcc chờ
rpt_merchant_period). Bảng không phụ thuộc nhau không có cạnh nối; pool `spark_pool` (1 slot) xếp chúng chạy lần lượt.

Điều kiện đầu vào: nguồn đã seed tới ngày cắt (cờ `source.*` mọi ngày), dim Silver đã nạp ở ngày cắt
(fact join dim as-was nên cần dim trước). Master (merchant, store, mdm_*) KHÔNG nạp ở đây vì nguồn chỉ giữ
trạng thái hiện tại (D20). Merchant 360 chạy riêng một lần ở ngày cắt.

Mọi tầng idempotent: task bảng fail thì Clear đúng task đó (kèm downstream) rồi chạy lại cả dải của bảng, kết quả
không đổi. Retry tự động tắt vì mỗi lần thử lại phải chạy lại cả dải ngày.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from code_etl.shared.ops import flags
from common import DEFAULT_ARGS, SENSOR_ARGS, START_DATE
from etl_flag import OPS_CONN_ID, FlagSensor, load_job_specs_in_dir
from sftp_fetch import fetch_range_to_landing
from spark_task import make_spark_submit

DAG_ID = "history_load_dag"

# Khớp start_date của generator và ngày liền trước start_date của các DAG backfill catchup
HISTORY_START = pendulum.date(2026, 1, 1)
HISTORY_END = pendulum.date(2026, 11, 20)
# Ngày cắt: dim Silver chỉ có version ở ngày này (D22)
CUTOFF_DATE = pendulum.date(2026, 11, 30)

# Cả dải ngày trong một task: cho phép chạy lâu, nhưng không treo vô hạn
RANGE_TIMEOUT = timedelta(hours=12)

DIM_PREFIX = "silver.dim_"


def range_task(task_id: str, configs: str):
    """spark-submit run_job.py cho cả dải ngày; cờ do job tự ghi (job_name='history_load')."""
    task = make_spark_submit(
        task_id,
        "code_etl/run_job.py",
        ["--configs", configs, "--cob_dt", HISTORY_START.to_date_string(),
         "--end_dt", HISTORY_END.to_date_string(), "--write_flags"],
    )
    task.retries = 0
    task.execution_timeout = RANGE_TIMEOUT
    return task


def table_group(group_id: str, directory: str, tables: set[str] | None = None) -> TaskGroup:
    """TaskGroup của một tầng: mỗi YAML trong `directory` là một task con tên <bảng>.

    `tables` giới hạn các bảng được nạp (None = cả thư mục). Cạnh giữa các task con lấy từ `source.tables`.
    """
    with TaskGroup(group_id=group_id) as group:
        specs = [s for s in load_job_specs_in_dir(directory) if tables is None or s.table in tables]
        tasks = {spec.table_id: range_task(spec.table, spec.config) for spec in specs}
        for spec in specs:
            for source in spec.source_tables:
                if source in tasks:
                    tasks[source] >> tasks[spec.table_id]
    return group


with DAG(
    dag_id=DAG_ID,
    description=f"History load {HISTORY_START} → {HISTORY_END}: mỗi bảng một spark-submit cho cả dải ngày",
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["backfill", "history_load"],
) as dag:
    dims = sorted({t for spec in load_job_specs_in_dir("silver/fact")
                   for t in spec.source_tables if t.startswith(DIM_PREFIX)})
    wait_dims = [
        FlagSensor(
            task_id=f"wait_{dim.replace('.', '_')}_cutoff",
            conn_id=OPS_CONN_ID,
            sql=flags.SENSOR_SQL,
            parameters={"schema": dim.split(".")[0], "table": dim.split(".")[1],
                        "cob_dt": CUTOFF_DATE.to_date_string()},
            **SENSOR_ARGS,
        )
        for dim in dims
    ]

    # Chỉ giao dịch: master của Bronze core không nạp lùi được (D20)
    bronze_core = table_group("bronze_core", "bronze/core", {"core_payment_txn"})
    fetch_switch_files = PythonOperator(
        task_id="fetch_switch_files",
        python_callable=fetch_range_to_landing,
        op_kwargs={"start_dt": HISTORY_START.to_date_string(), "end_dt": HISTORY_END.to_date_string()},
        execution_timeout=RANGE_TIMEOUT,
        retries=0,
    )
    bronze_switch = table_group("bronze_switch", "bronze/switch")
    silver_fact = table_group("silver_fact", "silver/fact")
    gold_report = table_group("gold_report", "gold/report")

    wait_dims >> bronze_core >> fetch_switch_files >> bronze_switch >> silver_fact >> gold_report
