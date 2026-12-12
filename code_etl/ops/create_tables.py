"""Tạo namespace/bảng Iceberg từ ddl/lakehouse/**/*.sql (CREATE ... IF NOT EXISTS, chạy lặp được).

    spark-submit /opt/project/code_etl/ops/create_tables.py [--ddl_dir /opt/project/ddl/lakehouse]

Tách câu lệnh bằng dấu `;` sau khi bỏ comment `--`, nên không để `;` trong chuỗi ký tự ở DDL.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

from code_etl.shared.utils.logger import get_logger

log = get_logger("create_tables")

DEFAULT_DIR = Path(__file__).resolve().parents[2] / "ddl" / "lakehouse"
LAYER_ORDER = ("bronze", "silver", "gold")


def statements(path: Path) -> list[str]:
    text = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
    return [s.strip() for s in text.split(";") if s.strip()]


def ddl_files(root: Path) -> list[Path]:
    files = [f for layer in LAYER_ORDER for f in sorted((root / layer).glob("*.sql"))]
    if not files:
        raise FileNotFoundError(f"Không thấy file DDL nào dưới {root}")
    return files


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--ddl_dir", default=str(DEFAULT_DIR))
    root = Path(p.parse_args(argv).ddl_dir)
    files = ddl_files(root)
    # import muộn: test đơn vị dùng lại statements() mà không cần pyspark
    from code_etl.shared.spark.spark_session import get_spark

    spark = None
    try:
        spark = get_spark("ops_create_tables")
        for f in files:
            for stmt in statements(f):
                spark.sql(stmt)
            log.info("Đã chạy %s", f.relative_to(root).as_posix())
        log.info("Hoàn tất %d file DDL", len(files))
    finally:
        if spark:
            spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
