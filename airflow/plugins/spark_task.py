"""Task spark-submit dùng chung cho mọi DAG.

Bí mật (mật khẩu DB, salt PII, khóa MinIO) KHÔNG đi qua application_args hay env_vars: cả hai hiện
trên UI Airflow. spark-submit chạy ngay trong container scheduler nên driver kế thừa biến môi trường
của container; env_vars chỉ thêm run_id.
"""
from __future__ import annotations

from datetime import timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from code_etl.shared.utils.yaml_loader import JobSpec, load_job_spec
from common import COB_DT, PROJECT
from failure import table_failure, tables_failure

# Cấu hình mặc định cho mọi job. Số nhỏ là cố ý: laptop 16GB, worker chỉ 1800m và pool chỉ 1 slot
# (ngân sách RAM ở đầu docker-compose.yml), nên một job không được chiếm quá ~1,8GB.
# spark.ui.enabled=false vì mỗi spark-submit là một JVM ngắn, mở UI chỉ tốn
# cổng và RAM. Bảng nặng ghi đè qua tham số `conf` của build_table_dag.
SPARK_CONF = {
    "spark.driver.memory": "512m",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "1",
    "spark.ui.enabled": "false",
}

def make_spark_submit(task_id: str, application: str, application_args: list[str], *,
                      depends_on_past: bool = False, conf: dict | None = None,
                      sla: timedelta | None = None, **kwargs) -> SparkSubmitOperator:
    """Bọc SparkSubmitOperator với các mặc định của dự án, để DAG không lặp lại cấu hình.

    - pool="spark_pool" (1 slot): chỉ một spark-submit chạy cùng lúc, tránh hết RAM; các task khác xếp hàng.
    - depends_on_past: bật cho SCD2 vì dim chỉ chạy tiến.
    - ETL_RUN_ID: để job ghi cùng run_id vào cờ, truy vết được từ Airflow sang bảng ops.flag_job_etl.
    """
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{PROJECT}/{application}",
        application_args=application_args,
        conn_id="spark_default",
        conf={**SPARK_CONF, **(conf or {})},
        env_vars={"ETL_RUN_ID": "{{ run_id }}"},
        pool="spark_pool",
        depends_on_past=depends_on_past,
        sla=sla,
        verbose=False,
        **kwargs,
    )


def make_spark_task(task_id: str, configs: str, cob_dt: str = COB_DT, **kwargs) -> SparkSubmitOperator:
    """spark-submit run_job.py cho một YAML; lỗi hẳn thì ghi cờ F cho bảng của YAML đó."""
    spec = load_job_spec(configs)
    args = ["--configs", configs, "--cob_dt", cob_dt]
    return make_spark_submit(task_id, "code_etl/run_job.py", args,
                             on_failure_callback=table_failure(spec.schema, spec.table, cob_dt), **kwargs)


def make_spark_group(task_id: str, specs: list[JobSpec], dag_id: str, cob_dt: str = COB_DT,
                     **kwargs) -> SparkSubmitOperator:
    """Nhiều bảng trong MỘT spark-submit: chỉ trả giá khởi động Spark một lần.

    run_job tự sắp thứ tự theo `source.tables` và ghi cờ R/S cho từng bảng ngay khi bảng đó xong. Thử lại thì làm lại
    cả nhóm; mọi job ghi đè hoặc MERGE theo khóa nên bảng đã xong không đổi kết quả.
    """
    args = ["--configs", ",".join(spec.config for spec in specs), "--cob_dt", cob_dt, "--write_flags", dag_id]
    return make_spark_submit(task_id, "code_etl/run_job.py", args,
                             on_failure_callback=tables_failure([(s.schema, s.table) for s in specs], cob_dt),
                             **kwargs)
