"""Bronze từ file SFTP đã được Airflow chép về landing (D2): s3a://landing/sftp/<loại>/dt=<cob_dt>/.

Hợp đồng file (ví dụ pos_switch_20261201.csv):
    H|pos_switch|20261201                       ← header: mã nguồn | ngày dữ liệu
    txn_id,merchant_id,store_id,amount,...      ← dòng tên cột
    T0000001,M000001,S000001,150000.00,...      ← dữ liệu
    T|1234|987654321.00                         ← trailer: số dòng dữ liệu | tổng cột tiền

Luồng:
    1. Đọc mọi dòng của file (thiếu file → FileNotFoundError).
    2. Kiểm header: đúng 1 header + 1 trailer, mã nguồn và ngày header = cob_dt.
    3. Tách dòng dữ liệu thành cột theo `source.columns` của YAML (ép kiểu ngay, tiền là decimal(18,2)).
    4. Kiểm trailer: số dòng và tổng tiền thực tế phải khớp trailer.
    5. Chỉ khi mọi bước kiểm đều đạt mới ghi đè phần cob_dt của bảng Bronze.
Vi phạm hợp đồng → SftpContractError, KHÔNG ghi Bronze (tránh nạp file cụt rồi đối soát sai).
"""
from __future__ import annotations

import sys
from decimal import Decimal

from pyspark.sql import DataFrame

from code_etl.shared.spark.base_job import BaseJob
from code_etl.shared.spark.iceberg_utils import overwrite_cob_dt

HEADER_PREFIX = "H|"
TRAILER_PREFIX = "T|"


class SftpContractError(Exception):
    """File SFTP vi phạm hợp đồng header/trailer."""


class IngestionFileJob(BaseJob):
    def run(self) -> int:
        from pyspark.sql import functions as F

        source = self.config["source"]
        path = self.render(source["path"])

        # Bước 1: đọc mọi dòng (mỗi dòng là một chuỗi trong cột `value`)
        lines = self._read_lines(path)

        # Bước 2: header
        self._check_header(lines, path, expected_source=source["source_code"])

        # Bước 3: dữ liệu → bảng có kiểu
        df = self._parse_body(lines, source["columns"])
        df = (
            df.withColumn("cob_dt", F.lit(self.ctx.cob_dt))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source", F.lit("sftp"))
        ).cache()

        from code_etl.shared.spark.quality import require_unique
        require_unique(df, self.config['business_key'], self.target)
        # Bước 4: trailer
        t_count, t_sum = self._check_trailer(lines, df, path, sum_column=source.get("sum_column"))

        # Bước 5: ghi
        n_rows = overwrite_cob_dt(df, self.target, self.ctx.cob_dt)
        lines.unpersist()
        self.log.info("Đã ghi %d dòng vào %s (trailer khớp: %s dòng, tổng %s)", n_rows, self.target, t_count, t_sum)
        return n_rows

    def run_range(self, days) -> int:
        """Validate each landing file independently before one bounded partition commit."""
        from pyspark.sql import functions as F

        from code_etl.shared.spark.quality import require_unique

        source = self.config["source"]
        columns = source["columns"]
        paths = [self.render(source["path"], day) for day in days]
        lines = (
            self.spark.read.text(paths)
            .withColumn("_source_file", F.input_file_name())
            .withColumn("cob_dt", F.to_date(F.regexp_extract("_source_file", r"/dt=([^/]+)/", 1)))
        ).cache()
        data = None
        try:
            column_line = ",".join(c["name"] for c in columns)
            value = F.col("value")
            header = value.startswith(HEADER_PREFIX)
            trailer = value.startswith(TRAILER_PREFIX)
            column_header = value == column_line
            file_checks = lines.groupBy("cob_dt", "_source_file").agg(
                F.count(F.when(header, 1)).alias("header_count"),
                F.max(F.when(header, value)).alias("header"),
                F.count(F.when(trailer, 1)).alias("trailer_count"),
                F.max(F.when(trailer, value)).alias("trailer"),
                F.count(F.when(column_header, 1)).alias("column_count"),
            ).collect()
            expected = {}
            for row in file_checks:
                day = row.cob_dt
                if (
                    day not in days or day in expected
                    or (row.header_count, row.trailer_count, row.column_count) != (1, 1, 1)
                    or row.header != f"H|{source['source_code']}|{day:%Y%m%d}"
                ):
                    raise SftpContractError(f"{self.target}: invalid file envelope for {day}")
                try:
                    _, count, amount = row.trailer.split("|")
                    expected[day] = (int(count), Decimal(amount))
                except (ValueError, ArithmeticError) as exc:
                    raise SftpContractError(f"{self.target}: invalid trailer for {day}") from exc
            if set(expected) != set(days):
                raise SftpContractError(f"{self.target}: missing daily landing files")

            body = lines.filter(~header & ~trailer & ~column_header)
            parts = F.split(value, ",", -1)
            typed = [parts.getItem(i).cast(c["type"]).alias(c["name"]) for i, c in enumerate(columns)]
            data = body.select(
                *typed, "_source_file", "cob_dt", F.size(parts).alias("_field_count")
            ).cache()
            invalid = F.col("_field_count") != len(columns)
            for column in columns:
                field = F.col(column["name"])
                invalid = invalid | field.isNull()
                if column["type"] == "string":
                    invalid = invalid | (F.length(field) == 0)
            if data.filter(invalid).limit(1).count():
                raise SftpContractError(f"{self.target}: malformed daily file body")
            require_unique(data, ["cob_dt", *self.config["business_key"]], self.target)
            sum_column = source.get("sum_column")
            amount = F.sum(sum_column) if sum_column else F.lit(None)
            actual = {
                row.cob_dt: (row.row_count, row.amount)
                for row in data.groupBy("cob_dt").agg(
                    F.count("*").alias("row_count"), amount.alias("amount")
                ).collect()
            }
            for day, (count, total) in expected.items():
                got_count, got_total = actual.get(day, (0, Decimal(0)))
                if got_count != count or (sum_column and got_total != total):
                    raise SftpContractError(f"{self.target}: trailer mismatch for {day}")

            (
                data.drop("_field_count")
                .withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_source", F.lit("sftp"))
                .writeTo(self.target)
                .overwrite(F.col("cob_dt").between(days[0], days[-1]))
            )
            return sum(count for count, _ in expected.values())
        finally:
            if data is not None:
                data.unpersist()
            lines.unpersist()

    def _read_lines(self, path: str) -> DataFrame:
        """Đọc file dạng text: cột `value` là nội dung dòng, `_source_file` là tên file (để truy vết)."""
        from pyspark.sql import functions as F

        try:
            lines = self.spark.read.text(path).withColumn("_source_file", F.input_file_name()).cache()
            lines.count()  # ép Spark đọc ngay để lỗi thiếu file lộ tại đây, không phải ở bước sau
        except Exception as exc:  # AnalysisException khi đường dẫn không khớp file nào
            raise FileNotFoundError(
                f"Thiếu file SFTP cho cob_dt={self.ctx.cob_dt}: {path} (task fetch chưa chạy hoặc nguồn chưa giao file)"
            ) from exc
        return lines

    def _check_header(self, lines: DataFrame, path: str, expected_source: str) -> None:
        """Header `H|<mã nguồn>|<yyyymmdd>`: phải đúng nguồn và đúng ngày cob_dt."""
        from pyspark.sql import functions as F

        headers = lines.filter(F.col("value").startswith(HEADER_PREFIX)).collect()
        trailers = lines.filter(F.col("value").startswith(TRAILER_PREFIX)).collect()
        if len(headers) != 1 or len(trailers) != 1:
            raise SftpContractError(f"{path}: cần đúng 1 header và 1 trailer, thấy {len(headers)}/{len(trailers)}")

        _, h_source, h_date = headers[0]["value"].split("|")
        expected_date = self.params()["cob_dt_compact"]
        if h_source != expected_source or h_date != expected_date:
            raise SftpContractError(f"{path}: header {h_source}/{h_date}, kỳ vọng {expected_source}/{expected_date}")

    @staticmethod
    def _parse_body(lines: DataFrame, columns: list[dict]) -> DataFrame:
        """Bỏ header, trailer, dòng tên cột; tách phần còn lại theo dấu phẩy và ép kiểu theo YAML."""
        from pyspark.sql import functions as F

        column_line = ",".join(c["name"] for c in columns)
        body = lines.filter(
            ~F.col("value").startswith(HEADER_PREFIX)
            & ~F.col("value").startswith(TRAILER_PREFIX)
            & (F.col("value") != column_line)
        )
        if lines.filter(F.col('value') == column_line).count() != 1:
            raise SftpContractError('Expected exactly one CSV column header')
        parts = F.split(F.col("value"), ",", -1)
        invalid = F.size(parts) != len(columns)
        for i, c in enumerate(columns):
            invalid = invalid | (F.length(parts.getItem(i)) == 0) | parts.getItem(i).cast(c['type']).isNull()
        if body.filter(invalid).limit(1).count():
            raise SftpContractError('Malformed CSV row, missing field or invalid typed value')
        return body.select(
            *[parts.getItem(i).cast(c["type"]).alias(c["name"]) for i, c in enumerate(columns)],
            F.col("_source_file"),
        )

    @staticmethod
    def _check_trailer(lines: DataFrame, df: DataFrame, path: str, sum_column: str | None) -> tuple[str, str]:
        """Trailer `T|<số dòng>|<tổng>`: so với số dòng và tổng cột tiền thực tế. Trả (số dòng, tổng) của trailer."""
        from pyspark.sql import functions as F

        trailer = lines.filter(F.col("value").startswith(TRAILER_PREFIX)).first()["value"]
        _, t_count, t_sum = trailer.split("|")

        n_rows = df.count()
        # Decimal để so tiền chính xác tuyệt đối (không qua float); file không có cột tiền thì chỉ so số dòng
        got_sum = Decimal(str(df.agg(F.sum(sum_column)).first()[0] or 0)) if sum_column else Decimal(t_sum)
        if n_rows != int(t_count) or got_sum != Decimal(t_sum):
            raise SftpContractError(
                f"{path}: trailer báo {t_count} dòng / tổng {t_sum}, thực tế {n_rows} dòng / tổng {got_sum}"
            )
        return t_count, t_sum


def main(argv: list[str] | None = None) -> int:
    """Chạy riêng lẻ khi học: python -m code_etl.bronze.base_job.ingestion_file --configs bronze/switch/pos.yml ..."""
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    sys.exit(main())
