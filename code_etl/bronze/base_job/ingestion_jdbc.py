"""Bronze từ JDBC (Postgres core, Oracle): chạy `sql` của YAML ngay ở DB nguồn, ghi as-is + cột kiểm soát.

Luồng:
    1. Kiểm nguồn đã có dữ liệu của cob_dt (cờ `source.*`, D20) — chặn cả khi chạy tay.
    2. Render `sql` rồi đọc qua JDBC (tùy chọn chia nhiều luồng đọc bằng `jdbc_partition`).
    3. Đổi tên cột về chữ thường (Oracle trả chữ HOA), thêm cob_dt, _ingested_at, _source.
    4. Ghi đè phần cob_dt của bảng Bronze → chạy lại cho kết quả giống hệt, kể cả khi nguồn rỗng.

Bảng incremental (payment_txn) lọc theo created_at, KHÔNG theo ngày giao dịch, để bản ghi vào nguồn
trễ vẫn được kéo vào ngày nó thực sự xuất hiện. Thông tin kết nối chỉ đọc từ biến môi trường.
"""
from __future__ import annotations

import os
import sys

from pyspark.sql import DataFrame

from code_etl.shared.ops import flags
from code_etl.shared.spark.base_job import BaseJob
from code_etl.shared.spark.iceberg_utils import overwrite_cob_dt

# Số dòng mỗi lần driver JDBC kéo về; mặc định của driver Oracle chỉ 10 nên đọc rất chậm
JDBC_FETCH_SIZE = "10000"


def connection_options(system: str) -> dict[str, str]:
    """Tùy chọn kết nối JDBC theo `source.system` của YAML. Mật khẩu đọc từ biến môi trường của container."""
    if system == "postgres_core":
        return {
            "url": f"jdbc:postgresql://{os.environ['CORE_HOST']}:5432/{os.environ['CORE_DB']}",
            "user": os.environ["CORE_READER_USER"],
            "password": os.environ["CORE_READER_PASSWORD"],
            "driver": "org.postgresql.Driver",
        }
    if system == "oracle":
        return {
            "url": f"jdbc:oracle:thin:@//{os.environ['ORACLE_HOST']}:1521/{os.environ['ORACLE_SERVICE']}",
            "user": os.environ["ORACLE_USER"],
            "password": os.environ["ORACLE_APP_PASSWORD"],
            "driver": "oracle.jdbc.OracleDriver",
        }
    raise ValueError(f"source.system không hỗ trợ: {system}")


class IngestionJdbcJob(BaseJob):
    def run(self) -> int:
        from pyspark.sql import functions as F

        system = self.config["source"]["system"]
        strategy = self.config["load"]["strategy"]

        # Bước 1 (D20): bảng full_snapshot chỉ nạp được khi nguồn ĐANG đứng đúng cob_dt (nguồn ghi đè mỗi ngày);
        # bảng incremental chỉ cần nguồn đã sinh xong ngày cob_dt.
        flags.require_source(flags.SYSTEM_TO_SOURCE[system], self.ctx.cob_dt, current=strategy == "full_snapshot")

        # Bước 2: đọc nguồn
        self.log.info("Đọc %s (%s) → %s", system, strategy, self.target)
        df = self._read_jdbc(system)

        # Bước 3: chuẩn hóa tên cột + cột kiểm soát
        df = df.toDF(*[c.lower() for c in df.columns])
        df = (
            df.withColumn("cob_dt", F.lit(self.ctx.cob_dt))            # ngày dữ liệu của lần nạp
            .withColumn("_ingested_at", F.current_timestamp())         # thời điểm nạp, để truy vết
            .withColumn("_source", F.lit(system))                      # hệ thống nguồn
        )

        # Bước 4: ghi đè phần cob_dt
        n_rows = overwrite_cob_dt(df, self.target, self.ctx.cob_dt)
        self.log.info("Đã ghi %d dòng vào %s cob_dt=%s", n_rows, self.target, self.ctx.cob_dt)
        return n_rows

    def _read_jdbc(self, system: str) -> DataFrame:
        """Đọc kết quả `sql` của YAML qua JDBC. SQL chạy ở DB nguồn nên viết theo cú pháp của DB đó."""
        query = self.render(self.config["sql"]).strip().rstrip(";")  # Oracle JDBC không chấp nhận dấu ;
        options = {**connection_options(system), "fetchsize": JDBC_FETCH_SIZE}

        partition = self.config["source"].get("jdbc_partition")
        if partition:
            # Chia nhiều luồng đọc theo khoảng giá trị của một cột số/ngày. Spark không cho dùng `query`
            # cùng partitionColumn, nên bọc câu SQL thành subquery trong `dbtable`.
            options.update(
                dbtable=f"({query}) q",
                partitionColumn=partition["partition_column"],
                lowerBound=self.render(str(partition["lower_bound"])),
                upperBound=self.render(str(partition["upper_bound"])),
                numPartitions=str(partition["num_partitions"]),
            )
        else:
            options["query"] = query

        return self.spark.read.format("jdbc").options(**options).load()


def main(argv: list[str] | None = None) -> int:
    """Chạy riêng lẻ khi học: python -m code_etl.bronze.base_job.ingestion_jdbc --configs bronze/core/store.yml ..."""
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    sys.exit(main())
