"""Silver fact: INSERT OVERWRITE — ghi đè trọn các partition có trong kết quả (fact_pos_recon).

Luồng:
    1. Chạy `sql` của YAML: phải trả về TOÀN BỘ dòng của mỗi partition nó chạm tới.
    2. `overwritePartitions()`: partition nào có dòng trong kết quả thì bị thay trọn; partition khác giữ nguyên.

Khi nào dùng thay cho fact_merge (D24): mỗi run tính lại trọn một (vài) partition từ dữ liệu đã đủ, ví dụ
fact_pos_recon: run cob_dt tính toàn bộ đối soát của txn_date = cob_dt - 1. Ghi đè thì dòng không còn trong
kết quả (nguồn sửa lại) cũng biến mất; MERGE chỉ thêm/sửa nên dòng cũ sẽ ở lại.

Khi nào KHÔNG dùng: một partition được nhiều cob_dt ghi dần (fact_payment_txn: giao dịch ngày D tới ở cob_dt
D và D+1). Ghi đè partition txn_date = D bằng phần nạp ở cob_dt D+1 sẽ xóa mất phần nạp ở cob_dt D.

Kết quả rỗng thì không partition nào bị thay (Iceberg không biết partition nào cần xóa): dữ liệu cũ của
partition đó còn nguyên. Job ghi cảnh báo để người vận hành thấy.
"""
from __future__ import annotations

import sys

from code_etl.shared.spark.base_job import BaseJob


class FactInsertJob(BaseJob):
    def run(self) -> int:
        # Bước 1: tính kết quả (cache để count() và lệnh ghi không tính SQL hai lần)
        result = self.read_sql().cache()
        n_rows = result.count()

        # Bước 2: ghi đè các partition có trong kết quả
        if n_rows == 0:
            self.log.warning("Fact %s: kết quả rỗng, không partition nào bị ghi đè (cob_dt=%s)",
                             self.target, self.ctx.cob_dt)
        else:
            result.writeTo(self.target).overwritePartitions()
        result.unpersist()

        self.log.info("Fact %s: ghi đè partition, %d dòng (cob_dt=%s)", self.target, n_rows, self.ctx.cob_dt)
        return n_rows


def main(argv: list[str] | None = None) -> int:
    """Chạy riêng lẻ khi học: python -m code_etl.silver.base_job.fact_insert --configs silver/fact/... ..."""
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    sys.exit(main())
