"""Bảo trì Iceberg: gộp file nhỏ, gộp manifest, hết hạn snapshot, dọn file mồ côi (D4).

    spark-submit /opt/project/code_etl/ops/iceberg_maintenance.py [--tables silver.dim_store,...]

Danh sách bảng lấy bằng SHOW TABLES nên bảng mới tự được bảo trì. In số file dữ liệu trước và sau.
An toàn: snapshot giữ tối thiểu 7 ngày để còn time travel; file mồ côi chỉ xóa khi cũ hơn 3 ngày để
không xóa nhầm file của một lần ghi đang dở.
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from code_etl.shared.business import definitions
from code_etl.shared.spark.iceberg_utils import fq
from code_etl.shared.spark.spark_session import get_spark
from code_etl.shared.utils.logger import get_logger

log = get_logger("iceberg_maintenance")

NAMESPACES = ("bronze", "silver", "gold")
MIN_EXPIRE_DAYS = 7
MIN_ORPHAN_DAYS = 3
MIN_RETAIN_LAST = 5


def cutoff(days: int, now: datetime) -> str:
    return (now - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")


def list_tables(spark) -> list[str]:
    return sorted(
        f"{ns}.{row['tableName']}"
        for ns in NAMESPACES
        for row in spark.sql(f"SHOW TABLES IN {definitions.CATALOG}.{ns}").collect()
    )


def file_stats(spark, table_id: str) -> tuple[int, int]:
    """(số file dữ liệu, kích thước trung bình theo KB) của snapshot hiện hành."""
    row = spark.sql(
        f"SELECT count(*) AS n, coalesce(avg(file_size_in_bytes), 0) AS size FROM {fq(table_id)}.files"
    ).first()
    return int(row["n"]), int(row["size"] / 1024)


def maintain(spark, table_id: str, *, expire_before: str, orphan_before: str, retain_last: int,
             min_input_files: int) -> None:
    catalog = definitions.CATALOG
    before = file_stats(spark, table_id)
    spark.sql(
        f"CALL {catalog}.system.rewrite_data_files(table => '{table_id}', "
        f"options => map('min-input-files', '{min_input_files}'))"
    ).collect()
    spark.sql(f"CALL {catalog}.system.rewrite_manifests('{table_id}')").collect()
    spark.sql(
        f"CALL {catalog}.system.expire_snapshots(table => '{table_id}', "
        f"older_than => TIMESTAMP '{expire_before}', retain_last => {retain_last})"
    ).collect()
    orphans = spark.sql(
        f"CALL {catalog}.system.remove_orphan_files(table => '{table_id}', "
        f"older_than => TIMESTAMP '{orphan_before}')"
    ).count()
    after = file_stats(spark, table_id)
    log.info("%-32s files %4d -> %4d | KB trung bình %6d -> %6d | file mồ côi đã xóa %d",
             table_id, before[0], after[0], before[1], after[1], orphans)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bảo trì bảng Iceberg")
    p.add_argument("--tables", help="danh sách <schema>.<bảng> cách nhau bằng dấu phẩy; mặc định mọi bảng")
    p.add_argument("--expire_days", type=int, default=MIN_EXPIRE_DAYS)
    p.add_argument("--orphan_days", type=int, default=MIN_ORPHAN_DAYS)
    p.add_argument("--retain_last", type=int, default=MIN_RETAIN_LAST)
    p.add_argument("--min_input_files", type=int, default=2, help="số file tối thiểu trong một nhóm để gộp")
    a = p.parse_args(argv)
    if a.expire_days < MIN_EXPIRE_DAYS or a.orphan_days < MIN_ORPHAN_DAYS or a.retain_last < MIN_RETAIN_LAST:
        p.error(f"D4: expire_days >= {MIN_EXPIRE_DAYS}, orphan_days >= {MIN_ORPHAN_DAYS}, "
                f"retain_last >= {MIN_RETAIN_LAST}")
    return a


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    now = datetime.now(ZoneInfo(definitions.BIZ_TZ))
    spark = None
    try:
        spark = get_spark("ops_iceberg_maintenance")
        tables = [t.strip() for t in a.tables.split(",")] if a.tables else list_tables(spark)
        for table_id in tables:
            maintain(spark, table_id, expire_before=cutoff(a.expire_days, now),
                     orphan_before=cutoff(a.orphan_days, now), retain_last=a.retain_last,
                     min_input_files=a.min_input_files)
        log.info("Bảo trì xong %d bảng", len(tables))
    finally:
        if spark:
            spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
