"""Task spark-submit dùng chung cho mọi DAG.

Bí mật (mật khẩu DB, salt PII, khóa MinIO) KHÔNG đi qua application_args hay env_vars: cả hai hiện
trên UI Airflow. spark-submit chạy ngay trong container scheduler nên driver kế thừa biến môi trường
của container; env_vars chỉ thêm run_id.
"""
from __future__ import annotations

from datetime import timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from common import COB_DT, PROJECT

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
                      sla: timedelta | None = None) -> SparkSubmitOperator:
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
    )


def make_spark_task(task_id: str, configs: str, **kwargs) -> SparkSubmitOperator:
    """spark-submit run_job.py cho một YAML."""
    args = ["--configs", configs, "--cob_dt", COB_DT]
    return make_spark_submit(task_id, "code_etl/run_job.py", args, **kwargs)
