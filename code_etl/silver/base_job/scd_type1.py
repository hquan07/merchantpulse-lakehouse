"""Silver SCD1: ghi đè thuộc tính theo business key, KHÔNG giữ lịch sử (dim_region, dim_district).

Luồng:
    1. Chuẩn bị nguồn: chạy `sql` của YAML, thêm row_hash (băm mọi cột không phải khóa) và _updated_at.
    2. MERGE theo business_key:
         - key có trong dim và row_hash khác → UPDATE ghi đè toàn bộ dòng
         - key chưa có                       → INSERT
         - key có, row_hash bằng             → không làm gì (nên chạy lại cùng cob_dt không đổi gì)

Dòng bị xóa ở nguồn KHÔNG bị xóa ở đây: danh mục không xóa cứng, muốn ngừng dùng thì đổi status.
"""
from __future__ import annotations

import sys
from code_etl.shared.spark.quality import require_unique, DataQualityError

from pyspark.sql import DataFrame

from code_etl.shared.spark.base_job import BaseJob, EmptySourceError
from code_etl.shared.spark.iceberg_utils import row_hash_expr

SOURCE_VIEW = "scd1_src"


def build_merge_sql(target: str, keys: list[str]) -> str:
    """MERGE SCD1. `UPDATE SET *` / `INSERT *` ghép cột theo TÊN, nên nguồn phải có đủ cột như bảng đích."""
    on_keys = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    return f"""
MERGE INTO {target} t
USING {SOURCE_VIEW} s
ON {on_keys}
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


class ScdType1Job(BaseJob):
    def run(self) -> int:
        keys: list[str] = self.config["business_key"]

        # Bước 1: nguồn đã chuẩn bị
        source = self._prepare_source(keys).cache()
        n_source = source.count()
        if n_source == 0:
            raise EmptySourceError(f"{self.target}: nguồn rỗng tại cob_dt={self.ctx.cob_dt}")
        require_unique(source, keys, self.target)
        source.createOrReplaceTempView(SOURCE_VIEW)

        # Bước 2: MERGE
        self.spark.sql(build_merge_sql(self.target, keys))
        source.unpersist()

        n_table = self.spark.table(self.target).count()
        self.log.info("SCD1 %s: %d dòng nguồn, bảng có %d dòng", self.target, n_source, n_table)
        return n_source

    def _prepare_source(self, keys: list[str]) -> DataFrame:
        """Nguồn + row_hash của mọi cột không phải khóa (đổi cột nào cũng ghi đè) + thời điểm cập nhật."""
        source = self.read_sql()
        attributes = [c for c in source.columns if c not in keys]
        return source.selectExpr(
            "*",
            f"{row_hash_expr(attributes)} AS row_hash",
            "current_timestamp() AS _updated_at",
        )


def main(argv: list[str] | None = None) -> int:
    """Chạy riêng lẻ khi học: python -m code_etl.silver.base_job.scd_type1 --configs silver/dim/dim_region.yml ..."""
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    sys.exit(main())
