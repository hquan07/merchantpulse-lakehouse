"""Silver fact: MERGE theo khóa nghiệp vụ (fact_payment_txn, fact_settlement, fact_pos_recon).

Luồng:
    1. Chạy `sql` của YAML (thường: đọc Bronze của cob_dt, join dim SCD2 point-in-time).
    2. MERGE vào fact theo `target.merge_keys`:
         - khóa đã có → UPDATE (chạy lại cùng ngày không nhân đôi)
         - khóa mới   → INSERT

Vì sao MERGE mà không ghi đè theo cob_dt: giao dịch của ngày D có thể tới nguồn ở cob_dt D+1, nên một
ngày giao dịch được ghi bởi nhiều cob_dt. Fact partition theo ngày giao dịch; ghi đè theo cob_dt sẽ xóa nhầm
phần đã nạp từ cob_dt khác. `merge_keys` gồm cả cột partition (txn_date) để Iceberg chỉ quét partition liên quan.

Join dim SCD2 point-in-time (viết trong SQL của YAML):
    txn_date >= d.effective_from AND txn_date < d.effective_to
"""

from __future__ import annotations

import sys
from datetime import date

from code_etl.shared.spark.base_job import BaseJob
from code_etl.shared.spark.quality import require_unique

SOURCE_VIEW = "fact_src"


def build_merge_sql(target: str, merge_keys: list[str], days: dict[str, list[date]] | None = None) -> str:
    """MERGE fact. `UPDATE SET *` / `INSERT *` ghép cột theo TÊN: SQL của YAML phải trả đủ cột của bảng.

    `days` là {khóa kiểu ngày: mọi giá trị có trong nguồn}. Viết thành hằng số để Iceberg bỏ qua partition khác ngay lúc
    lập kế hoạch. Không đổi kết quả: dòng khớp luôn có ngày nằm trong nguồn.
    """
    on_keys = " AND ".join(f"t.{k} = s.{k}" for k in merge_keys)
    for key, values in (days or {}).items():
        on_keys += f" AND t.{key} IN (" + ", ".join(f"DATE '{day}'" for day in values) + ")"
    return f"""
MERGE INTO {target} t
USING {SOURCE_VIEW} s
ON {on_keys}
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


class FactMergeJob(BaseJob):
    def run(self) -> int:
        merge_keys: list[str] = self.config["target"]["merge_keys"]

        # Bước 1: nguồn (cache để count() và MERGE không tính SQL hai lần)
        source = self.read_sql().cache()
        n_source = source.count()
        require_unique(source, merge_keys, self.target)
        source.createOrReplaceTempView(SOURCE_VIEW)

        # Bước 2: MERGE
        types = dict(source.dtypes)
        days = {key: sorted(row[0] for row in source.select(key).distinct().collect())
                for key in merge_keys if types[key] == "date"} if n_source else {}
        self.spark.sql(build_merge_sql(self.target, merge_keys, days))
        source.unpersist()

        self.log.info("Fact %s: merge %d dòng nguồn (cob_dt=%s)", self.target, n_source, self.ctx.cob_dt)
        return n_source


def main(argv: list[str] | None = None) -> int:
    """Chạy riêng lẻ khi học: python -m code_etl.silver.base_job.fact_merge --configs silver/fact/... ..."""
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    sys.exit(main())
