"""Finite Spark append to the dedicated ML result table. Run via spark-submit."""

from __future__ import annotations

import argparse
import os
import re
from pathlib import Path


def main():
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import to_date

    from code_etl.shared.business.definitions import BIZ_TZ

    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--rows", type=int, required=True)
    args = parser.parse_args()
    if not re.fullmatch("[a-f0-9]{24}", args.run_id):
        raise ValueError("Invalid ML run ID")
    builder = SparkSession.builder.appName("MerchantPulse-ML-publish")
    configs = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lakehouse.type": "rest",
        "spark.sql.catalog.lakehouse.uri": os.getenv("INSIGHTS_ICEBERG_URI", "http://127.0.0.1:8181/catalog"),
        "spark.sql.catalog.lakehouse.warehouse": "lakehouse",
        "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.lakehouse.s3.endpoint": os.getenv("INSIGHTS_S3_ENDPOINT", "http://127.0.0.1:19000"),
        "spark.sql.catalog.lakehouse.s3.path-style-access": "true",
        "spark.sql.catalog.lakehouse.s3.region": "us-east-1",
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.session.timeZone": BIZ_TZ,
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
    }
    for key, value in configs.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        schema = (
            "run_id string,kind string,merchant_id string,data_date string,"
            "mcc_code string,severity string,payload string"
        )
        frame = spark.read.schema(schema).json(str(args.input)).withColumn("data_date", to_date("data_date"))
        if frame.count() != args.rows or frame.filter(f"run_id<>'{args.run_id}' OR data_date IS NULL").take(1):
            raise ValueError("Invalid ML staging data")
        # Only an unpublished run is replaced. The append itself commits one atomic Iceberg snapshot.
        spark.sql(f"DELETE FROM lakehouse.ml.insight_results WHERE run_id='{args.run_id}'")
        frame.repartition(2).writeTo("lakehouse.ml.insight_results").append()
        actual = spark.table("lakehouse.ml.insight_results").filter(f"run_id='{args.run_id}'").count()
        if actual != args.rows:
            raise ValueError("ML append count mismatch")
        print(f"ML_BULK_PUBLISH rows={actual} run_id={args.run_id}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
