"""Run the real Silver/Gold jobs on a local Iceberg catalog; no services are contacted.

Needs Java 11/17 and the Iceberg runtime: the merchant-spark image has both, elsewhere set MP_ICEBERG_JAR.
MP_REQUIRE_SPARK=1 turns a missing runtime into a failure, so CI can never skip these tests silently.
"""

import os
import shutil
import tempfile
import unittest
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from code_etl.shared.utils.yaml_loader import load_job_spec

ROOT = Path(__file__).resolve().parents[1]
IMAGE_JAR = Path("/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.4.3.jar")
JAR = Path(os.environ.get("MP_ICEBERG_JAR") or IMAGE_JAR)
PERIOD_REPORTS = ("rpt_store_period", "rpt_merchant_period", "rpt_region_period", "rpt_merchant_rank_mcc")
spark = None
warehouse = None


def setUpModule():
    global spark, warehouse
    if not JAR.is_file():
        if os.environ.get("MP_REQUIRE_SPARK") == "1":
            raise RuntimeError(f"Iceberg runtime not found: {JAR}")
        raise unittest.SkipTest("Iceberg runtime is only in the Spark image; set MP_ICEBERG_JAR to run elsewhere")
    from pyspark.sql import SparkSession

    warehouse = tempfile.mkdtemp(prefix="mp-spark-test-")
    builder = SparkSession.builder.master("local[2]").appName("mp-data-tests")
    for key, value in {
        "spark.jars": "" if JAR == IMAGE_JAR else str(JAR),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lakehouse.type": "hadoop",
        "spark.sql.catalog.lakehouse.warehouse": warehouse,
        "spark.sql.session.timeZone": "Asia/Ho_Chi_Minh",
        "spark.sql.shuffle.partitions": "1",
        "spark.ui.enabled": "false",
        # Tiny fixtures: skip optimizations that only pay off on large data.
        "spark.sql.codegen.wholeStage": "false",
        "spark.sql.adaptive.enabled": "false",
        "spark.driver.extraJavaOptions": "-XX:TieredStopAtLevel=1 -Duser.timezone=Asia/Ho_Chi_Minh",
    }.items():
        if value:
            builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")


def tearDownModule():
    if spark:
        spark.stop()
    if warehouse:
        shutil.rmtree(warehouse, ignore_errors=True)


def build(config, day, *, rebuild=False, **params):
    from code_etl.run_job import job_class
    from code_etl.shared.spark.base_job import JobContext

    spec = load_job_spec(config)
    if params:
        spec = replace(spec, raw={**spec.raw, "params": {**spec.raw.get("params", {}), **params}})
    return job_class(spec.type)(spec, JobContext(spark, day, rebuild, "test"))


def run(config, day, **options):
    return build(config, day, **options).run()


def insert(table, rows):
    """Append dict rows; columns that are not given stay NULL."""
    schema = spark.table(f"lakehouse.{table}").schema
    data = [tuple(row.get(field.name) for field in schema) for row in rows]
    spark.createDataFrame(data, schema).writeTo(f"lakehouse.{table}").append()


def rows(sql):
    return [tuple(row) for row in spark.sql(sql).collect()]


def ts(text):
    return spark.sql(f"SELECT TIMESTAMP '{text}'").first()[0]


class SparkCase(unittest.TestCase):
    tables = ()

    def setUp(self):
        from code_etl.ops.create_tables import statements

        for table in self.tables:
            spark.sql(f"DROP TABLE IF EXISTS lakehouse.{table}")
            for statement in statements(ROOT / "ddl/lakehouse" / f"{table.replace('.', '/')}.sql"):
                spark.sql(statement)


class MerchantRank(SparkCase):
    tables = ("gold.rpt_merchant_period", "gold.rpt_merchant_rank_mcc", "silver.fact_payment_txn", "silver.dim_mcc")

    def test_previous_rank_is_blank_after_an_mcc_change(self):
        day = date(2026, 12, 2)

        def period(merchant, mcc, start, revenue, cob):
            return {
                "period_type": "D", "period_start": start, "period_end": start, "merchant_id": merchant,
                "mcc_code": mcc, "revenue": Decimal(revenue), "cob_dt": cob,
            }  # fmt: skip

        previous = date(2026, 12, 1)
        insert(
            "gold.rpt_merchant_period",
            [
                period("A", "5411", previous, 300, day),
                period("B", "5411", previous, 200, day),
                period("MOVED", "5411", previous, 100, day),
                period("C", "5812", previous, 50, day),
                period("A", "5411", day, 100, day),
                period("B", "5411", day, 200, day),
                period("MOVED", "5812", day, 900, day),
                period("C", "5812", day, 50, day),
            ],
        )
        run("gold/report/rpt_merchant_rank_mcc.yml", day)
        actual = rows(
            "SELECT merchant_id, rank, prev_rank, rank_change FROM lakehouse.gold.rpt_merchant_rank_mcc "
            f"WHERE period_type='D' AND period_start=DATE '{day}' ORDER BY 1"
        )
        self.assertEqual(actual, [("A", 2, 1, -1), ("B", 1, 2, 1), ("C", 2, 1, -1), ("MOVED", 1, None, None)])


class StoreDimension(SparkCase):
    tables = ("bronze.core_store", "silver.dim_store")
    config = "silver/dim/dim_store.yml"
    d1, d2, d3 = date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2)

    def snapshot(self, day, merchant="M1", name="Old", address="A1"):
        insert(
            "bronze.core_store",
            [
                {
                    "store_id": "S1", "merchant_id": merchant, "store_name": name, "address": address,
                    "mcc_code": "5411", "branch_code": "B1", "status": "ACTIVE", "open_date": date(2026, 1, 1),
                    "cob_dt": day,
                }
            ],
        )  # fmt: skip

    def versions(self):
        return rows(
            "SELECT merchant_id, store_name, effective_from, is_current "
            "FROM lakehouse.silver.dim_store ORDER BY effective_from"
        )

    def test_rename_updates_the_current_version_in_place(self):
        self.snapshot(self.d1)
        run(self.config, self.d1)
        self.snapshot(self.d2, name="New")
        run(self.config, self.d2)
        run(self.config, self.d2)
        self.assertEqual(self.versions(), [("M1", "New", date(2026, 1, 1), True)])

    def test_owner_change_opens_a_version(self):
        self.snapshot(self.d1)
        run(self.config, self.d1)
        self.snapshot(self.d2, merchant="M2", name="New")
        run(self.config, self.d2)
        run(self.config, self.d2)
        self.assertEqual(
            self.versions(), [("M1", "Old", date(2026, 1, 1), False), ("M2", "New", self.d2, True)]
        )

    def test_rerunning_an_older_day_keeps_the_newer_name(self):
        self.snapshot(self.d1)
        run(self.config, self.d1)
        self.snapshot(self.d2, name="New")
        run(self.config, self.d2)
        run(self.config, self.d1)
        self.assertEqual(self.versions(), [("M1", "New", date(2026, 1, 1), True)])

    def test_rows_hashed_before_the_fix_do_not_get_false_versions(self):
        from code_etl.shared.spark.iceberg_utils import row_hash_expr

        self.snapshot(self.d1)
        run(self.config, self.d1)
        legacy = ["address", "district_code", "province_code", "mcc_code", "branch_code", "status"]
        spark.sql(f"UPDATE lakehouse.silver.dim_store SET row_hash = {row_hash_expr(legacy)}")
        run(self.config, self.d1)
        self.snapshot(self.d2)
        run(self.config, self.d2)
        self.assertEqual(self.versions(), [("M1", "Old", date(2026, 1, 1), True)])

    def test_rebuild_replays_names_and_owners(self):
        self.snapshot(self.d1)
        self.snapshot(self.d2, name="New")
        self.snapshot(self.d3, merchant="M2", name="Newest")
        run(self.config, self.d3, rebuild=True)
        self.assertEqual(
            self.versions(), [("M1", "New", date(2026, 1, 1), False), ("M2", "Newest", self.d3, True)]
        )


class PosReconciliation(SparkCase):
    tables = (
        "bronze.core_payment_txn", "bronze.switch_pos", "silver.fact_payment_txn", "silver.fact_pos_recon",
        "gold.rpt_pos_recon_daily",
    )  # fmt: skip
    d1, d2, d3 = date(2026, 11, 29), date(2026, 11, 30), date(2026, 12, 1)

    def switch(self, txn, event, cob, amount=100):
        insert(
            "bronze.switch_pos",
            [{"txn_id": txn, "merchant_id": "M1", "store_id": "S1", "amount": Decimal(amount),
              "event_time": ts(event), "cob_dt": cob}],
        )  # fmt: skip

    def core(self, txn, event, cob, amount=100):
        row = {
            "txn_id": txn, "merchant_id": "M1", "store_id": "S1", "channel": "POS", "txn_type": "PAYMENT",
            "status": "SUCCESS", "amount": Decimal(amount), "event_time": ts(event), "created_at": ts(event),
            "cob_dt": cob,
        }  # fmt: skip
        insert("bronze.core_payment_txn", [row])
        insert("silver.fact_payment_txn", [{**row, "txn_date": date.fromisoformat(event[:10])}])

    def reconcile(self, day, **params):
        run("silver/fact/fact_pos_recon.yml", day, **params)
        run("gold/report/rpt_pos_recon_daily.yml", day, **params)

    def detail(self):
        return rows("SELECT txn_id, txn_date, recon_status FROM lakehouse.silver.fact_pos_recon ORDER BY 1,2")

    def summary(self):
        return rows(
            "SELECT txn_date, recon_status, txn_count FROM lakehouse.gold.rpt_pos_recon_daily ORDER BY 1,2"
        )

    def test_rerun_with_an_after_midnight_switch_row_does_not_duplicate(self):
        self.core("DAY", "2026-11-29 10:00:00", self.d1)
        self.switch("DAY", "2026-11-29 10:00:00", self.d1)
        self.switch("MIDNIGHT", "2026-11-30 00:05:00", self.d1)
        self.core("MIDNIGHT", "2026-11-30 00:05:00", self.d2)
        self.reconcile(self.d2)
        self.reconcile(self.d2)
        self.assertEqual(self.detail(), [("DAY", self.d1, "MATCHED")])
        # The after-midnight payment belongs to the next reconciliation day and is not lost.
        self.reconcile(self.d3)
        self.reconcile(self.d3)
        self.assertEqual(self.detail(), [("DAY", self.d1, "MATCHED"), ("MIDNIGHT", self.d2, "MATCHED")])
        self.assertEqual(self.summary(), [(self.d1, "MATCHED", 1), (self.d2, "MATCHED", 1)])

    def test_row_repeated_in_the_next_switch_file_is_reconciled_once(self):
        self.core("MIDNIGHT", "2026-11-30 00:05:00", self.d2)
        self.switch("MIDNIGHT", "2026-11-30 00:05:00", self.d1)
        self.switch("MIDNIGHT", "2026-11-30 00:05:00", self.d2)
        self.reconcile(self.d3)
        self.assertEqual(self.detail(), [("MIDNIGHT", self.d2, "MATCHED")])

    def test_late_core_payment_repairs_its_own_day_only(self):
        late = date(2026, 11, 26)
        self.switch("LATE", "2026-11-26 10:00:00", late)
        self.reconcile(late + timedelta(days=1))
        self.assertEqual(self.detail(), [("LATE", late, "MISSING_IN_CORE")])
        self.core("LATE", "2026-11-26 10:00:00", self.d3)
        self.core("DAY", "2026-11-30 10:00:00", self.d2)
        self.switch("DAY", "2026-11-30 10:00:00", self.d2)
        self.reconcile(self.d3)
        self.reconcile(self.d3)
        self.assertEqual(self.detail(), [("DAY", self.d2, "MATCHED"), ("LATE", late, "MATCHED")])
        self.assertEqual(self.summary(), [(late, "MATCHED", 1), (self.d2, "MATCHED", 1)])

    def test_history_range_replaces_every_day_once(self):
        for day in (self.d1, self.d2):
            self.core(f"T{day}", f"{day} 10:00:00", day)
            self.switch(f"T{day}", f"{day} 10:00:00", day)
        for _ in range(2):
            self.reconcile(self.d3, cob_dt_prev_start=str(self.d1))
        self.assertEqual(self.summary(), [(self.d1, "MATCHED", 1), (self.d2, "MATCHED", 1)])


class OverwriteGuard(SparkCase):
    tables = ("silver.fact_pos_recon", "bronze.core_payment_txn")

    def test_rows_outside_the_replaced_scope_are_refused(self):
        from code_etl.shared.spark.quality import DataQualityError

        job = build("silver/fact/fact_pos_recon.yml", date(2026, 12, 1))
        stray = spark.table(job.target).schema
        source = spark.createDataFrame([("X", date(2026, 12, 5), "M", "S", None, None, "MATCHED", None)], stray)
        job.read_sql = lambda *_: source
        with self.assertRaises(DataQualityError):
            job.run()
        self.assertEqual(spark.table(job.target).count(), 0)


if __name__ == "__main__":
    unittest.main()
