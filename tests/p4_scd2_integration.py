"""Exercise the real JDBC/Bronze/SCD2/PIT/Gold jobs against a disposable source."""

import os
import uuid
from contextlib import closing
from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import psycopg2

from code_etl.ops.create_tables import statements
from code_etl.run_job import job_class
from code_etl.shared.spark.base_job import JobContext
from code_etl.shared.spark.spark_session import get_spark
from code_etl.shared.utils.yaml_loader import load_job_spec

JOB_CONFIGS = (
    "bronze/core/merchant.yml",
    "bronze/core/store.yml",
    "bronze/core/payment_txn.yml",
    "silver/dim/dim_merchant.yml",
    "silver/dim/dim_store.yml",
    "silver/fact/fact_payment_txn.yml",
    "gold/report/rpt_store_daily.yml",
)


def main():
    source = os.environ["P4_FIXTURE_SOURCE"]
    if not source.startswith("mp-p4-fixture-"):
        raise ValueError("A disposable P4 source container is required")
    root = Path(__file__).resolve().parents[1]
    namespace = f"lakehouse.p4_pit_{uuid.uuid4().hex[:10]}"
    specs = [load_job_spec(config) for config in JOB_CONFIGS]
    spark = get_spark("p4-source-scd2-integration")
    spark.sparkContext.setLogLevel("WARN")

    def isolated(sql):
        for layer in ("bronze", "silver", "gold"):
            sql = sql.replace(f"lakehouse.{layer}.", f"{namespace}.")
        return sql

    d1 = date(2026, 11, 30)
    d2 = date(2026, 12, 1)

    def run_jobs(day):
        for spec in specs:
            raw = {**spec.raw, "sql": isolated(spec.raw["sql"])}
            if "scd" in raw:
                bronze = raw["scd"]["bronze_table"].split(".")[-1]
                raw["scd"] = {**raw["scd"], "bronze_table": f"{namespace}.{bronze}"}
            job = job_class(spec.type)(
                replace(spec, raw=raw),
                JobContext(spark, day, False, "p4-pit-fixture"),
            )
            job.target = f"{namespace}.{spec.table}"
            job.run()

    try:
        spark.sql(f"CREATE NAMESPACE {namespace}")
        for spec in specs:
            path = root / "ddl/lakehouse" / spec.schema / f"{spec.table}.sql"
            for statement in statements(path):
                if not statement.startswith("CREATE NAMESPACE"):
                    spark.sql(isolated(statement))

        # Only source readiness flags are supplied by the fixture. All ETL and writes use real jobs.
        env = {"CORE_HOST": source, "CORE_READER_USER": "postgres", "CORE_DB": "postgres", "CORE_READER_PASSWORD": ""}
        with (
            closing(psycopg2.connect(host=source, user="postgres", dbname="postgres")) as conn,
            patch.dict(os.environ, env),
            patch("code_etl.shared.ops.flags.require_source"),
        ):
            with conn, conn.cursor() as cursor:
                cursor.execute((root / "ddl/source/postgres_core/01_core.sql").read_text())
                cursor.execute("""
                    INSERT INTO core.merchant VALUES
                    ('M','Merchant','Example Owner','0901234567',NULL,'5812','OLD','ACTIVE',
                     '2026-01-01','2026-11-30 12:00:00+07');
                    INSERT INTO core.store VALUES
                    ('S','M','Store',NULL,'D','P','5812','OLD','ACTIVE',
                     '2026-01-01','2026-11-30 12:00:00+07');
                    INSERT INTO core.payment_txn VALUES
                    ('early','M','S','QR','PAYMENT','SUCCESS',100,'VND',NULL,NULL,
                     '2026-11-30 10:00:00+07','2026-11-30 10:00:00+07');
                """)
            run_jobs(d1)
            with conn, conn.cursor() as cursor:
                cursor.execute("""
                    UPDATE core.merchant SET mcc_code='5411',branch_code='NEW',
                        updated_at='2026-12-01 00:00:00+07' WHERE merchant_id='M';
                    UPDATE core.store SET mcc_code='5411',branch_code='NEW',
                        updated_at='2026-12-01 00:00:00+07' WHERE store_id='S';
                    INSERT INTO core.payment_txn VALUES
                    ('late','M','S','QR','PAYMENT','SUCCESS',50,'VND',NULL,NULL,
                     '2026-11-30 23:58:00+07','2026-12-01 00:03:00+07'),
                    ('new','M','S','QR','PAYMENT','SUCCESS',200,'VND',NULL,NULL,
                     '2026-12-01 10:00:00+07','2026-12-01 10:00:00+07');
                """)
            for _ in range(2):
                run_jobs(d2)
                facts = spark.sql(f"""
                    SELECT txn_id,merchant_mcc_code,store_mcc_code,store_branch_code
                    FROM {namespace}.fact_payment_txn ORDER BY txn_id
                """).collect()
                assert [tuple(r) for r in facts] == [
                    ("early", "5812", "5812", "OLD"),
                    ("late", "5812", "5812", "OLD"),
                    ("new", "5411", "5411", "NEW"),
                ]
                gold = spark.sql(f"""
                    SELECT txn_date,branch_code,merchant_mcc_code,revenue
                    FROM {namespace}.rpt_store_daily ORDER BY txn_date
                """).collect()
                assert [tuple(r) for r in gold] == [
                    (d1, "OLD", "5812", Decimal("150")),
                    (d2, "NEW", "5411", Decimal("200")),
                ]
                for dim in ("dim_merchant", "dim_store"):
                    versions = spark.sql(f"""
                        SELECT mcc_code,branch_code,effective_from,effective_to,is_current
                        FROM {namespace}.{dim} ORDER BY effective_from
                    """).collect()
                    assert [tuple(r) for r in versions] == [
                        ("5812", "OLD", date(2026, 1, 1), d2, False),
                        ("5411", "NEW", d2, date(9999, 12, 31), True),
                    ]
        print("PASS JDBC source snapshot change -> Bronze -> merchant/store SCD2 -> PIT fact -> Gold")
        print(
            "PASS Late previous-day payment retained old MCC/branch; second-day replay left two versions and "
            "three facts"
        )
        print(f"FIXTURE_NAMESPACE {namespace}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
