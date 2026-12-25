"""Task ghi cờ và sensor chờ cờ trên ops.flag_job_etl.

Chỉ đọc file YAML lúc parse DAG, không chạm DB ở top-level.
"""

from __future__ import annotations

from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.standard.operators.python import PythonOperator

from code_etl.shared.ops import flags
from code_etl.shared.utils.yaml_loader import JobSpec, load_job_specs
from common import _COB_DT_EXPR, COB_DT, SENSOR_ARGS

OPS_CONN_ID = "ops_pg"


class FlagSensor(SqlSensor):
    """SqlSensor bản gốc không render `parameters`; cần render để truyền cob_dt dạng tham số."""

    template_fields = (*SqlSensor.template_fields, "parameters")


def load_job_specs_in_dir(directory: str) -> list[JobSpec]:
    """Mọi YAML trong một thư mục con của code_etl (vd 'bronze/core'): thêm bảng = thêm YAML."""
    return load_job_specs(directory)


def make_flag_task(task_id: str, spec: JobSpec, status: str, job_name: str, cob_dt: str = COB_DT) -> PythonOperator:
    """Task ghi một cờ cho bảng của spec: status 'R' trước spark-submit, 'S' sau khi xong.

    cob_dt và run_id là template Jinja, Airflow render lúc task chạy (không phải lúc parse DAG).
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=flags.write_flag,
        op_kwargs={
            "job_name": job_name,
            "schema": spec.schema,
            "table": spec.table,
            "cob_dt": cob_dt,
            "status": status,
            "run_id": "{{ run_id }}",
        },
    )


def make_flag_sensor(table_id: str, offset: int = 0) -> FlagSensor:
    """Chờ cờ MỚI NHẤT của <schema>.<table> đúng cob_dt là 'S'; gặp 'F' (bảng nguồn lỗi hẳn) thì dừng ngay."""
    schema, table = table_id.split(".")
    cob = COB_DT if offset == 0 else ("{{ macros.ds_add(" + _COB_DT_EXPR + f", {offset})" + " }}")
    return FlagSensor(
        task_id=f"wait_{schema}_{table}" + (f"_minus{abs(offset)}" if offset < 0 else ""),
        conn_id=OPS_CONN_ID,
        sql=flags.SENSOR_SQL,
        success=lambda status: status == "S",
        failure=lambda status: status == "F",
        parameters={"schema": schema, "table": table, "cob_dt": cob},
        **SENSOR_ARGS,
    )


def make_source_sensors(spec, skip_dims=False):
    return [
        make_flag_sensor(table, offset)
        for table in spec.source_tables
        if not (skip_dims and table.startswith("silver.dim_"))
        for offset in spec.raw.get("source", {}).get("date_offsets", {}).get(table, [0])
    ]
