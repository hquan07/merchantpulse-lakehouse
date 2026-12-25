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
from unittest.mock import patch

from code_etl.shared.utils.yaml_loader import load_job_spec

ROOT = Path(__file__).resolve().parents[1]
IMAGE_JAR = Path("/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.7.2.jar")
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


class FactMerge(SparkCase):
    tables = ("bronze.core_payment_txn", "silver.dim_store", "silver.dim_merchant", "silver.fact_payment_txn")
    config = "silver/fact/fact_payment_txn.yml"

    def payment(self, txn, event, cob, amount=100):
        return {
            "txn_id": txn, "event_time": ts(event), "created_at": ts(event), "merchant_id": "M1", "store_id": "S1",
            "txn_type": "PAYMENT", "status": "SUCCESS", "amount": Decimal(amount), "cob_dt": cob,
        }  # fmt: skip

    def test_merge_keeps_late_and_repeated_rows_and_leaves_other_days_alone(self):
        for number in range(1, 6):
            day = date(2026, 12, number)
            insert("bronze.core_payment_txn", [self.payment(f"T{number}", f"{day} 10:00:00", day)])
            run(self.config, day)
        late = date(2026, 12, 6)
        insert(
            "bronze.core_payment_txn",
            [
                self.payment("NEW", "2026-12-06 09:00:00", late),
                self.payment("LATE", "2026-12-02 09:00:00", late),
                self.payment("T3", "2026-12-03 10:00:00", late, amount=250),  # corrected amount
            ],
        )
        files = {row[0] for row in rows("SELECT file_path FROM lakehouse.silver.fact_payment_txn.files")}
        run(self.config, late)
        expected = [
            (txn, date(2026, 12, day), Decimal(amount))
            for txn, day, amount in (("LATE", 2, 100), ("NEW", 6, 100), ("T1", 1, 100), ("T2", 2, 100), ("T3", 3, 250),
                                     ("T4", 4, 100), ("T5", 5, 100))
        ]
        query = "SELECT txn_id, txn_date, amount FROM lakehouse.silver.fact_payment_txn ORDER BY txn_id"
        self.assertEqual(rows(query), expected)
        after = {row[0] for row in rows("SELECT file_path FROM lakehouse.silver.fact_payment_txn.files")}
        untouched = {path for path in files if any(f"txn_date_day=2026-12-0{n}" in path for n in (1, 4, 5))}
        self.assertEqual(len(untouched), 3)
        self.assertLessEqual(untouched, after)  # days without arrivals keep their files
        run(self.config, late)
        self.assertEqual(rows(query), expected)

    def test_merge_reads_only_the_days_in_the_source(self):
        from code_etl.silver.base_job.fact_merge import build_merge_sql

        sql = build_merge_sql("t", ["txn_id", "txn_date"], {"txn_date": [date(2026, 12, 2), date(2026, 12, 6)]})
        self.assertIn("t.txn_date IN (DATE '2026-12-02', DATE '2026-12-06')", sql)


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


class LateTransactions(SparkCase):
    tables = (
        "silver.fact_payment_txn", "gold.rpt_store_daily", "silver.dim_region", "silver.dim_district",
        "silver.dim_branch", "silver.dim_mcc", *(f"gold.{table}" for table in PERIOD_REPORTS),
    )  # fmt: skip
    cob = date(2026, 12, 9)
    late_day = date(2026, 11, 25)

    def fact(self, txn, day, amount, cob=None):
        return {
            "txn_id": txn, "txn_date": day, "txn_hour": 9, "merchant_id": "M1", "store_id": "S1", "channel": "QR",
            "txn_type": "PAYMENT", "status": "SUCCESS", "amount": Decimal(amount), "store_mcc_code": "5411",
            "merchant_mcc_code": "5411", "store_branch_code": "B1", "store_province_code": "P1",
            "store_district_code": "D1", "cob_dt": cob or day,
        }  # fmt: skip

    def publish(self, day, **params):
        for table in ("rpt_store_daily", *PERIOD_REPORTS):
            run(f"gold/report/{table}.yml", day, **params)

    def revenue(self, table, where):
        return rows(f"SELECT revenue FROM lakehouse.gold.{table} WHERE {where}")[0][0]

    def setUp(self):
        """One fixture for the class: every test only reads it or repeats the same run."""

    @classmethod
    def setUpClass(cls):
        self = cls()
        SparkCase.setUp(self)
        first = date(2026, 11, 23)
        days = [first + timedelta(days=i) for i in range((cls.cob - first).days + 1)]
        insert("silver.fact_payment_txn", [self.fact(f"T{day}", day, 100) for day in days])
        insert("silver.dim_region", [{"region_code": "P1", "region_name": "Province"}])
        # Publish every period once, then receive one payment that is fourteen days late.
        self.publish(cls.cob - timedelta(days=1), lookback_days=15)
        insert("silver.fact_payment_txn", [self.fact("LATE", cls.late_day, 5000, cls.cob)])
        self.publish(cls.cob)

    def test_late_day_is_recalculated_and_other_days_are_untouched(self):
        self.assertEqual(self.revenue("rpt_store_daily", f"txn_date=DATE '{self.late_day}'"), Decimal("5100.00"))
        self.assertEqual(
            rows(f"SELECT txn_date FROM lakehouse.gold.rpt_store_daily WHERE cob_dt=DATE '{self.cob}' ORDER BY 1"),
            [(self.late_day,), (self.cob - timedelta(days=1),), (self.cob,)],
        )

    def test_every_affected_period_matches_the_daily_detail(self):
        for table in PERIOD_REPORTS[:2]:
            for kind, start, expected in (
                ("D", self.late_day, 5100), ("W", date(2026, 11, 23), 5700), ("M", date(2026, 11, 1), 5800),
            ):  # fmt: skip
                with self.subTest(table=table, kind=kind):
                    where = f"period_type='{kind}' AND period_start=DATE '{start}'"
                    self.assertEqual(self.revenue(table, where), Decimal(expected))
        self.assertEqual(
            self.revenue(
                "rpt_region_period", "geo_level='PROVINCE' AND period_type='M' AND period_start=DATE '2026-11-01'"
            ),
            Decimal(5800),
        )

    def test_following_periods_compare_with_the_corrected_revenue(self):
        for table in ("rpt_store_period", "rpt_merchant_period", "rpt_region_period"):
            for kind, start, expected in (
                ("D", self.late_day + timedelta(days=1), 5100), ("W", date(2026, 11, 30), 5700),
                ("M", date(2026, 12, 1), 5800),
            ):  # fmt: skip
                with self.subTest(table=table, kind=kind):
                    actual = rows(
                        f"SELECT DISTINCT prev_period_revenue FROM lakehouse.gold.{table} "
                        f"WHERE period_type='{kind}' AND period_start=DATE '{start}'"
                    )
                    self.assertEqual(actual, [(Decimal(expected),)])

    def test_rank_rows_match_merchant_periods_and_reruns_are_stable(self):
        def snapshot():
            return {
                table: rows(f"SELECT * FROM lakehouse.gold.{table} ORDER BY 1,2,3,4,5")
                for table in ("rpt_store_daily", *PERIOD_REPORTS)
            }

        columns = "period_type, period_start, merchant_id, revenue"
        self.assertEqual(
            rows(f"SELECT {columns} FROM lakehouse.gold.rpt_merchant_rank_mcc ORDER BY 1,2,3"),
            rows(f"SELECT {columns} FROM lakehouse.gold.rpt_merchant_period ORDER BY 1,2,3"),
        )
        before = snapshot()
        self.publish(self.cob)
        self.assertEqual(snapshot(), before)


class ChangedGold(SparkCase):
    """CDC edits old rows in Silver after Gold was published; Gold must follow, and only where it must."""

    REPORTS = ("rpt_store_daily", *PERIOD_REPORTS)
    tables = (
        "silver.fact_payment_txn", "silver.fact_settlement", "silver.dim_region", "silver.dim_district",
        "silver.dim_branch", "silver.dim_mcc", "silver.dim_merchant", "silver.dim_store", "silver.dim_account",
        "silver.dim_merchant_product", "gold.mart_merchant_360", *(f"gold.{table}" for table in REPORTS),
    )  # fmt: skip
    first, last = date(2026, 11, 23), date(2026, 12, 9)
    fact = LateTransactions.fact

    def setUp(self):
        from code_etl.ops import refresh_changed_gold
        from code_etl.shared.business.pii import register_owner_key

        super().setUp()
        salt = patch.dict(os.environ, PII_HASH_SALT="test-salt")
        salt.start()
        self.addCleanup(salt.stop)
        register_owner_key(spark)
        self.module = refresh_changed_gold
        self.state = []
        days = [self.first + timedelta(days=i) for i in range((self.last - self.first).days + 1)]
        insert("silver.fact_payment_txn", [self.fact(f"T{day}", day, 100) for day in days])
        insert("silver.dim_region", [{"region_code": "P1", "region_name": "Province"}])
        insert("silver.dim_merchant", [{"merchant_id": "M1", "merchant_name": "M", "mcc_code": "5411",
                                        "branch_code": "B1", "status": "ACTIVE", "is_current": True}])  # fmt: skip
        for table in self.REPORTS:
            run(f"gold/report/{table}.yml", self.last, lookback_days=(self.last - self.first).days)
        run("gold/mart/mart_merchant_360.yml", self.last)
        self.assertEqual(self.refresh(), [])  # the first run finds nothing to repair and sets the watermark

    def refresh(self):
        return self.module.refresh(
            spark, self.last, "test", self.module.read_state(self.state), lambda *row: self.state.append(row)
        )

    def cdc(self, sql):
        spark.sql(sql.replace("FACT", "lakehouse.silver.fact_payment_txn"))

    def gold(self, *skip):
        tables = [f"gold.{table}" for table in self.REPORTS] + ["gold.mart_merchant_360"]
        return {
            table: sorted(
                (tuple(row) for row in spark.table(f"lakehouse.{table}").drop(*skip).collect()), key=repr
            )
            for table in tables
        }

    def assert_same_as_full_rebuild(self):
        repaired = self.gold("cob_dt", "_updated_at")
        for table in self.REPORTS:
            run(f"gold/report/{table}.yml", self.last, lookback_days=(self.last - self.first).days)
        run("gold/mart/mart_merchant_360.yml", self.last)
        self.assertEqual(repaired, self.gold("cob_dt", "_updated_at"))

    def test_update_delete_and_moved_day_reach_gold(self):
        updated, deleted, source, target = (date(2026, 11, d) for d in (24, 26, 28, 29))
        self.cdc(f"UPDATE FACT SET amount = 700 WHERE txn_id = 'T{updated}'")
        self.cdc(f"DELETE FROM FACT WHERE txn_id = 'T{deleted}'")
        self.cdc(f"UPDATE FACT SET txn_date = DATE '{target}' WHERE txn_id = 'T{source}'")
        self.assertEqual(self.refresh(), [updated, deleted, source, target])
        self.assertEqual(
            rows("SELECT txn_date, revenue FROM lakehouse.gold.rpt_store_daily "
                 "WHERE txn_date BETWEEN DATE '2026-11-24' AND DATE '2026-11-29' ORDER BY 1"),
            [(updated, Decimal(700)), (date(2026, 11, 25), Decimal(100)), (date(2026, 11, 27), Decimal(100)),
             (target, Decimal(200))],
        )  # fmt: skip
        self.assert_same_as_full_rebuild()

    def test_nothing_is_rewritten_when_silver_did_not_change(self):
        def snapshots():
            return rows("SELECT count(*) FROM lakehouse.gold.rpt_store_daily.snapshots")

        self.cdc("UPDATE FACT SET amount = 700 WHERE txn_id = 'T2026-11-24'")
        self.refresh()
        before = snapshots()
        self.assertEqual(self.refresh(), [])
        # Rewriting files without changing rows is not a change either.
        spark.sql("CALL lakehouse.system.rewrite_data_files(table => 'silver.fact_payment_txn', "
                  "options => map('rewrite-all', 'true'))").collect()
        self.assertEqual(self.refresh(), [])
        self.assertEqual(snapshots(), before)

    def test_interrupted_refresh_is_finished_by_the_next_run(self):
        day = date(2026, 11, 24)
        self.cdc(f"UPDATE FACT SET amount = 700 WHERE txn_id = 'T{day}'")
        original = self.module.build

        def broken(config, *args):
            if "store_period" in config:
                raise RuntimeError("stopped")
            return original(config, *args)

        with patch.object(self.module, "build", broken), self.assertRaisesRegex(RuntimeError, "stopped"):
            self.refresh()
        self.assertEqual(self.state[-1][2], "R")
        self.assertEqual(self.refresh(), [day])
        self.assert_same_as_full_rebuild()

    def test_lost_watermark_falls_back_to_comparing_every_day(self):
        day = date(2026, 11, 26)
        self.cdc(f"DELETE FROM FACT WHERE txn_id = 'T{day}'")
        self.state[:] = [(1, [], "S")]  # a snapshot that maintenance has expired
        self.assertEqual(self.refresh(), [day])
        self.assert_same_as_full_rebuild()

    def test_days_gold_never_published_are_left_to_the_batch(self):
        """Tomorrow is not finished; the day before the history starts only holds its last hour."""
        insert("silver.fact_payment_txn", [self.fact("NEW", self.last + timedelta(days=1), 100),
                                           self.fact("EDGE", self.first - timedelta(days=1), 100)])  # fmt: skip
        self.assertEqual(self.refresh(), [])
        self.state.clear()  # without a watermark every day is compared
        self.assertEqual(self.refresh(), [])
        self.assertEqual(
            rows("SELECT min(txn_date), max(txn_date) FROM lakehouse.gold.rpt_store_daily"), [(self.first, self.last)]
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


class ColumnarRead(SparkCase):
    def test_reading_many_batches_with_generated_code(self):
        """Spark 3.5.4+ frees each batch after use; Iceberg below 1.7.2 reads it again and crashes the JVM."""
        spark.sql("DROP TABLE IF EXISTS lakehouse.bronze.many_batches")
        spark.sql(
            "CREATE TABLE lakehouse.bronze.many_batches USING iceberg AS SELECT id, CAST(id AS STRING) AS name, "
            "IF(id % 3 = 0, NULL, CAST(id AS DECIMAL(18, 2))) AS amount FROM range(0, 60000, 1, 1)"
        )
        spark.conf.set("spark.sql.codegen.wholeStage", "true")
        try:
            table = spark.table("lakehouse.bronze.many_batches").cache()
            row = table.selectExpr("count(name)", "sum(CAST(name AS BIGINT) - id)", "sum(amount)").first()
        finally:
            spark.conf.set("spark.sql.codegen.wholeStage", "false")
        self.assertEqual(tuple(row), (60000, 0, sum(i for i in range(60000) if i % 3)))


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
