"""Lớp cha của mọi job: giữ ngữ cảnh chạy (Spark, cob_dt) và render SQL của YAML.

Mỗi loại job (`job.type` trong YAML) là một lớp con, chỉ cần cài đặt `run()`:

    class MyJob(BaseJob):
        def run(self) -> int:
            df = self.read_sql()        # chạy khối `sql` của YAML (đã render biến ngày, macro)
            ...                         # ghi df vào self.target
            return so_dong_da_ghi

`cob_dt` là tham số thời gian DUY NHẤT; mọi biến ngày trong SQL (`cob_dt_next`, `cob_dt_prev`...) đều dẫn
xuất từ nó trong `shared/utils/dates.py`, nên không job nào tự tính ngày riêng.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from code_etl.shared.spark.iceberg_utils import fq
from code_etl.shared.utils.dates import date_params
from code_etl.shared.utils.logger import get_logger
from code_etl.shared.utils.sql_renderer import render_sql
from code_etl.shared.utils.yaml_loader import JobSpec


class EmptySourceError(Exception):
    """Nguồn của job rỗng tại cob_dt (Bronze chưa nạp ngày đó).

    Dim không được chạy tiếp khi nguồn rỗng: job sẽ "thành công", ghi cờ S cho một ngày chưa có dữ liệu,
    và DAG sau đọc dim cũ mà không ai biết.
    """


@dataclass
class JobContext:
    """Những gì một lần chạy cần biết; run_job.py tạo ra và truyền cho từng job.

    spark:   SparkSession dùng chung cho mọi job trong cùng một spark-submit.
    cob_dt:  ngày dữ liệu đang xử lý (không phải ngày giao dịch, D10).
    rebuild: chỉ SCD2 dùng: xóa dim rồi phát lại Bronze từ đầu (`--rebuild`).
    run_id:  mã lần chạy (run_id của Airflow hoặc `manual-xxxx`), ghi vào bảng cờ để truy vết.
    """

    spark: SparkSession
    cob_dt: date
    rebuild: bool
    run_id: str


class BaseJob:
    """Lớp cha của mọi base job. Lớp con chỉ cài đặt `run()` và trả số dòng đã ghi."""

    def __init__(self, spec: JobSpec, ctx: JobContext):
        self.spec = spec                    # YAML đã được yaml_loader kiểm tra
        self.ctx = ctx
        self.spark = ctx.spark
        self.log = get_logger(spec.name)    # log mang tên job, dễ lọc trong log Airflow
        self.target = fq(spec.table_id)     # bảng đích đầy đủ: lakehouse.<schema>.<table>

    @property
    def config(self) -> dict:
        """Nội dung YAML dạng dict: `self.config["scd"]["tracked_columns"]`, `self.config["sql"]`..."""
        return self.spec.raw

    def params(self, cob_dt: date | None = None) -> dict[str, Any]:
        """Biến dùng được trong SQL: biến ngày dẫn xuất từ cob_dt + khối `params` riêng của YAML.

        Ví dụ cob_dt = 2026-12-01 và YAML có `params: {lookback_days: 1}` cho ra
        {cob_dt: 2026-12-01, cob_dt_next: 2026-12-02, cob_dt_prev: 2026-11-30, cob_dt_compact: 20261201,
         lookback_days: 1}.
        """
        return {**date_params(cob_dt or self.ctx.cob_dt), **(self.config.get("params") or {})}

    def render(self, sql: str, cob_dt: date | None = None) -> str:
        """Thay `{{ biến }}` và `{{ macro(cột) }}` trong chuỗi SQL. Truyền cob_dt khi job lặp nhiều ngày."""
        return render_sql(sql, self.params(cob_dt))

    def read_sql(self, cob_dt: date | None = None) -> DataFrame:
        """Render rồi chạy khối `sql` của YAML bằng Spark SQL (dùng cho Silver/Gold, nguồn đã ở lakehouse)."""
        return self.spark.sql(self.render(self.config["sql"], cob_dt))

    def run(self) -> int:  # pragma: no cover - lớp con cài đặt
        """Chạy job cho ctx.cob_dt, trả số dòng đã ghi (run_job.py in ra log)."""
        raise NotImplementedError
