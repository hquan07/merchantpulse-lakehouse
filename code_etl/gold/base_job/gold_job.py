"""Gold bằng SQL: chạy `sql` của YAML rồi ghi đè đúng các partition có trong kết quả.

Luồng:
    1. Render và chạy `sql` (chỉ đọc Silver/Gold, không đọc Bronze).
    2. `overwritePartitions()`: partition nào có dòng trong kết quả thì bị thay trọn; partition khác giữ nguyên.

Ví dụ rpt_store_daily partition theo txn_date, lookback_days = 1, cob_dt = 2026-12-02: kết quả có các dòng
txn_date 2026-12-01 và 2026-12-02 → chỉ hai partition đó bị tính lại, các ngày cũ hơn không bị đụng.

Idempotent: chạy lại cùng cob_dt tính lại trọn các partition đó từ Silver/Gold, cho kết quả giống hệt.
SQL đã render KHÔNG được ghi log: job có macro PII xử lý dữ liệu nhạy cảm (D5).
"""
from __future__ import annotations

import sys

from code_etl.shared.spark.base_job import BaseJob


class GoldSqlJob(BaseJob):
    def run(self) -> int:
        # Bước 1: tính kết quả (cache để count() và lệnh ghi không tính SQL hai lần)
        result = self.read_sql().cache()
        n_rows = result.count()

        # Bước 2: ghi đè các partition có trong kết quả
        result.writeTo(self.target).overwritePartitions()
        result.unpersist()

        self.log.info("Gold %s: ghi đè partition, %d dòng (cob_dt=%s)", self.target, n_rows, self.ctx.cob_dt)
        return n_rows


def main(argv: list[str] | None = None) -> int:
    """Chạy riêng lẻ khi học: python -m code_etl.gold.base_job.gold_job --configs gold/report/... ..."""
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    sys.exit(main())
