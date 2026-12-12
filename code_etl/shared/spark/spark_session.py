"""Tạo SparkSession cho batch. Cấu hình catalog/S3/tài nguyên nằm ở docker/spark/conf/spark-defaults.conf.

Chỉ đặt thêm ở đây những thứ phụ thuộc runtime: tên app và danh sách khóa cần che trong Spark UI.
"""
from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    from code_etl.shared.business.pii import register_owner_key
    spark = (
        SparkSession.builder.appName(app_name)
        # Che giá trị nhạy cảm trong tab Environment / log của Spark UI
        .config("spark.redaction.regex", "(?i)secret|password|token|pii_hash_salt")
        .config("spark.sql.redaction.string.regex", "(?i)pii_hash_salt|password=[^&\\s]+")
        .getOrCreate()
    )
    register_owner_key(spark)
    return spark
