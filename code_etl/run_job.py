"""Entrypoint DUY NHẤT cho spark-submit: chạy một hoặc nhiều YAML trong MỘT SparkSession.

    spark-submit /opt/project/code_etl/run_job.py --configs bronze/core/store.yml --cob_dt 2026-11-19

--configs nhận YAML, thư mục, hoặc danh sách cách nhau bằng dấu phẩy. --end_dt lặp từng ngày tăng dần
trong cùng SparkSession (history load). Thứ tự job suy ra từ `source.tables`.
DAG của một bảng tự ghi cờ. Lần chạy gộp nhiều bảng (history load, daily_pipeline_dag) thì job ghi:
`--write_flags [tên job]`.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from datetime import date

from code_etl.shared.ops import flags
from code_etl.shared.utils.dates import date_range
from code_etl.shared.utils.logger import event, get_logger
from code_etl.shared.utils.yaml_loader import JobSpec, load_job_specs, topo_sort

log = get_logger("run_job")

HISTORY_JOB_NAME = "history_load"


def job_class(job_type: str):
    """Ánh xạ `job.type` trong YAML sang class xử lý; đây là điểm duy nhất biết có những loại job nào.

    Import muộn (trong hàm) để chỉ nạp module của loại job thật sự dùng: job Bronze không cần kéo
    code SCD2, và unit test import run_job.py được mà không cần Spark.
    """
    if job_type == "ingestion_jdbc":
        from code_etl.bronze.base_job.ingestion_jdbc import IngestionJdbcJob as C
    elif job_type == "ingestion_file":
        from code_etl.bronze.base_job.ingestion_file import IngestionFileJob as C
    elif job_type == "scd_type1":
        from code_etl.silver.base_job.scd_type1 import ScdType1Job as C
    elif job_type == "scd_type2":
        from code_etl.silver.base_job.scd_type2 import ScdType2Job as C
    elif job_type == "fact_merge":
        from code_etl.silver.base_job.fact_merge import FactMergeJob as C
    elif job_type == "fact_insert":
        from code_etl.silver.base_job.fact_insert import FactInsertJob as C
    elif job_type == "gold_sql":
        from code_etl.gold.base_job.gold_job import GoldSqlJob as C
    else:
        raise ValueError(f"job.type chưa có base job: {job_type}")
    return C


def run_one(spec: JobSpec, ctx, flag_job: str | None) -> None:
    """Chạy một job cho một ngày. Cờ R trước, S sau khi job thành công; job lỗi thì dừng ở R.

    Chỉ ghi cờ khi có flag_job (tên ghi vào cột job_name). DAG của một bảng có task start_flag/end_flag riêng,
    nếu ghi ở đây nữa thì mỗi lần chạy có hai cặp cờ.
    """
    started = time.monotonic()
    context = dict(job=spec.name, run_id=ctx.run_id, cob_dt=str(ctx.cob_dt))
    log.info("=== %s (%s) cob_dt=%s run_id=%s ===", spec.name, spec.type, ctx.cob_dt, ctx.run_id)
    event(log, "spark_batch", "job_started", **context)
    try:
        if flag_job:
            flags.write_flag(flag_job, spec.schema, spec.table, ctx.cob_dt, "R", ctx.run_id)
        job = job_class(spec.type)(spec, ctx)
        written = job.run()
        if flag_job:
            flags.write_flag(flag_job, spec.schema, spec.table, ctx.cob_dt, "S", ctx.run_id)
    except Exception as exc:
        event(log, "spark_batch", "job_failed", error_class=type(exc).__name__,
              duration_ms=round((time.monotonic()-started)*1000), **context)
        raise
    elapsed = time.monotonic() - started
    log.info("=== %s xong: %d dòng, %.1fs ===", spec.name, written, elapsed)
    event(log, "spark_batch", "job_succeeded", rows=written, duration_ms=round(elapsed*1000), **context)


def run(specs: list[JobSpec], days: list[date], *, rebuild: bool = False, flag_job: str | None = None) -> None:
    """Chạy mọi job trong specs cho từng ngày trong days, dùng CHUNG một SparkSession.

    Vòng ngoài là ngày, vòng trong là job: ngày D phải xong cả dải job (đã sắp theo phụ thuộc) rồi mới sang
    D+1, vì SCD2 chỉ chạy tiến và fact của ngày D+1 đọc dim đã cập nhật tới D+1. Dùng chung session để khỏi
    trả giá khởi động JVM (~40s) cho mỗi ngày, đó là lý do history load nhanh hơn backfill qua Airflow.
    """
    from code_etl.shared.spark.base_job import JobContext
    from code_etl.shared.spark.spark_session import get_spark

    run_id = os.environ.get("ETL_RUN_ID") or f"manual-{uuid.uuid4().hex[:8]}"
    ordered = topo_sort(specs)
    spark = None
    try:
        spark = get_spark(f"{ordered[0].name}:{days[0]}")
        for day in days:
            for spec in ordered:
                run_one(spec, JobContext(spark, day, rebuild, run_id), flag_job)
    finally:
        if spark:
            spark.stop()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Chạy job batch theo YAML")
    p.add_argument("--configs", required=True, help="YAML / thư mục, cách nhau bằng dấu phẩy")
    p.add_argument("--cob_dt", required=True, type=date.fromisoformat, help="ngày xử lý YYYY-MM-DD")
    p.add_argument("--end_dt", type=date.fromisoformat, help="lặp từ cob_dt tới ngày này")
    p.add_argument("--rebuild", action="store_true", help="SCD2: xóa dim và phát lại Bronze")
    p.add_argument("--write_flags", nargs="?", const=HISTORY_JOB_NAME, metavar="JOB_NAME",
                   help="tự ghi cờ R/S cho từng bảng; mặc định dưới tên history_load")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Đọc tham số dòng lệnh → nạp YAML → chạy từ cob_dt tới end_dt (mặc định chỉ một ngày)."""
    a = parse_args(argv)
    days = date_range(a.cob_dt, a.end_dt or a.cob_dt)
    run(load_job_specs(a.configs), days, rebuild=a.rebuild, flag_job=a.write_flags)
    return 0


if __name__ == "__main__":
    sys.exit(main())
