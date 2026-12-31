"""Tests for cdc."""

import copy
import datetime as dt
import hashlib
import json
import os
import subprocess
import tempfile
import time
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from code_etl.streaming.analytics import analytics_json
from code_etl.streaming.catalog import validate
from code_etl.streaming.contract import boundary, parse_event, validate_targets
from code_etl.streaming.realtime import projection_rows
from dashboard.analytics import report
from dashboard.app import app
from dashboard.auth import local_client
from dashboard.producer import producer_status
from data_generator.realtime import generate, sample, select_pairs
from tools.cdc import connector
from tools.cdc.catalog import EXPORT_SQL, master_sql, validate_snapshot
from tools.cdc.merchants import fixture_ids, operator_mode, source_fixture_sql
from tools.cdc.realtime import AIRFLOW_IMAGE

ROOT = Path(__file__).resolve().parents[1]


class P7Contracts(unittest.TestCase):
    def render(self, *files, profile="batch"):
        args = ["docker", "compose", "--env-file", str(ROOT / "docker/.env.example")]
        for f in files:
            args += ["-f", str(f)]
        args += ["--profile", "lakehouse", "--profile", profile, "config", "--format", "json"]
        return json.loads(subprocess.check_output(args, text=True, cwd=ROOT))

    def test_trino_survives_a_full_year(self):
        """With 334 days loaded, Trino was killed at its 1800 MiB limit or ran out of heap, then stayed down."""
        trino = self.render(ROOT / "docker/docker-compose.yml")["services"]["trino"]
        jvm = (ROOT / "docker/trino/etc/jvm.config").read_text().split()
        heap = next(int(line[4:-1]) for line in jvm if line.startswith("-Xmx") and line.endswith("m"))
        self.assertGreaterEqual(heap, 1024)
        # Threads, buffers and metadata took up to 940 MiB beside the heap, with the arena setting.
        self.assertGreaterEqual(int(trino["mem_limit"]) // 1024**2 - heap, 1300)
        self.assertEqual(trino["environment"]["MALLOC_ARENA_MAX"], "2")
        self.assertIn("query.min-expire-age=1m", (ROOT / "docker/trino/etc/config.properties").read_text().split())
        # Restart after a crash, but not alone at boot while the catalog and storage are still down.
        self.assertEqual(trino["restart"], "on-failure")

    @staticmethod
    def drop_account_changes(config):
        """Settings that later releases changed on purpose, each covered by its own test."""
        added_volumes = {"/etc/sftp.d/10-host-keys.sh", "/host-keys", "/known-hosts", "/setup.sh"}
        added_volumes |= {"/opt/sftp-known-hosts", "/artifacts"}
        config["services"]["mc"].pop("entrypoint")
        config["services"]["airflow-init"].pop("command")
        config["services"]["sftp-data-init"].pop("command")
        for name in ("trino", "airflow-init"):
            config["services"][name].pop("depends_on")
        # Airflow 3 renamed its processes and settings; test_airflow_3_settings covers them.
        for name in ("airflow-webserver", "airflow-scheduler"):
            for field in ("command", "depends_on", "healthcheck", "hostname"):
                config["services"][name].pop(field, None)
        for service in config["services"].values():
            service["volumes"] = [v for v in service.get("volumes", []) if v["target"] not in added_volumes]
            service["environment"] = {
                key: value
                for key, value in service.get("environment", {}).items()
                if not key.startswith(("AWS_", "MINIO_", "TRINO_S3_", "CATALOG_JDBC_USER", "CATALOG_JDBC_PASSWORD",
                                       "CORE_READER_", "SFTP_KNOWN_HOSTS", "MP_"))
                and not key.startswith("AIRFLOW__")
                and key not in ("WAREHOUSE", "LANDING")
            }

    @staticmethod
    def unpin_images(config):
        """Release hardening adds immutable digests, without changing image tags or service behavior."""
        for service in config["services"].values():
            # Host ports moved to loopback after v0.1.0; numbers and targets stay the same.
            for port in service.get("ports", []):
                port.pop("host_ip", None)
            if "image" in service:
                service["image"] = service["image"].split("@sha256:")[0].removesuffix("-v0.2.0")
                if service["image"] == "merchant-sftp:0.2.0":
                    service["image"] = "merchant-sftp:alpine"
            args = service.get("build", {}).get("args", {})
            if "BASE_IMAGE" in args:
                args["BASE_IMAGE"] = args["BASE_IMAGE"].split("@sha256:")[0]
            # Spark moved from 3.5.0 to 3.5.10; the Airflow tag names it so driver and cluster never mix versions.
            for place, key in ((service, "image"), (args, "SPARK_IMAGE")):
                if key in place:
                    place[key] = place[key].replace("-spark3.5.10", "").replace("3.5.10", "3.5.0")
                    place[key] = place[key].replace("merchant-airflow:3.4.1", "merchant-airflow:2.10.0")

    def test_batch_services_match_release(self):
        baseline = subprocess.check_output(["git", "show", "v0.1.0:docker/docker-compose.yml"], cwd=ROOT, text=True)
        # Same parent so all bind/build paths resolve identically.
        with tempfile.NamedTemporaryFile(mode="w", dir=ROOT / "docker", suffix=".yml") as f:
            f.write(baseline)
            f.flush()
            before = self.render(f.name)
            after = self.render(ROOT / "docker/docker-compose.yml")
        # After v0.1.0 every service got its own account, SFTP a pinned host key and Airflow alert settings.
        # test_security covers those; resources, commands, images and data volumes must still match.
        # The catalog server itself was replaced; test_catalog covers it.
        for name in ("postgres-accounts", "catalog-migrate", "catalog-setup", "iceberg-rest", "airflow-dag-processor"):
            del after["services"][name]
        del before["services"]["iceberg-rest"]
        for config in (before, after):
            self.drop_account_changes(config)
            self.unpin_images(config)
        # A full year of data outgrew Trino's v0.1.0 limit; test_trino_survives_a_full_year covers the new values.
        for config in (before, after):
            for field in ("mem_limit", "restart"):
                config["services"]["trino"].pop(field, None)
            config["services"]["trino"]["environment"].pop("MALLOC_ARENA_MAX", None)
        # Only the source's explicitly required logical replication settings change.
        old_source = before["services"].pop("postgres-core")
        new_source = after["services"].pop("postgres-core")
        for field in ("command", "image", "profiles"):
            old_source.pop(field)
            new_source.pop(field)
        self.assertEqual(old_source, new_source)
        self.assertEqual(before["services"], after["services"])
        self.assertFalse({"kafka-cdc", "connect-cdc", "kafka-cdc-init"} & after["services"].keys())

    def test_airflow_3_settings(self):
        services = self.render(ROOT / "docker/docker-compose.yml")["services"]
        parts = ["airflow-init", "airflow-webserver", "airflow-scheduler", "airflow-dag-processor"]
        self.assertEqual([services[name]["command"][-1] for name in parts[1:]],
                         ["api-server", "scheduler", "dag-processor"])
        environments = [services[name]["environment"] for name in parts]
        for key in ("AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS", "AIRFLOW__API_AUTH__JWT_SECRET",
                    "AIRFLOW__CORE__EXECUTION_API_SERVER_URL", "AIRFLOW__CORE__AUTH_MANAGER"):
            self.assertEqual(len({environment[key] for environment in environments}), 1, key)
        # Without this a run scheduled on day D would process day D instead of D-1.
        self.assertEqual(environments[0]["AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS"], "true")
        self.assertGreaterEqual(len(environments[0]["AIRFLOW__API_AUTH__JWT_SECRET"]), 64)
        self.assertFalse([key for key in environments[0] if key.startswith("AIRFLOW__WEBSERVER__")])

    def test_source_trial_uses_the_airflow_image_of_the_stack(self):
        services = self.render(ROOT / "docker/docker-compose.yml")["services"]
        self.assertEqual(AIRFLOW_IMAGE, services["airflow-scheduler"]["image"])

    def test_every_published_port_binds_loopback(self):
        config = self.render(ROOT / "docker/docker-compose.yml", profile="*")
        published = {
            f"{name}:{port['target']}": port.get("host_ip")
            for name, service in config["services"].items()
            for port in service.get("ports", [])
        }
        self.assertGreaterEqual(len(published), 15)
        self.assertEqual({k: v for k, v in published.items() if v != "127.0.0.1"}, {})

    def test_streaming_is_small_pinned_and_durable(self):
        conf = self.render(ROOT / "docker/docker-compose.yml", profile="streaming")
        for name in ["kafka-cdc", "connect-cdc", "postgres-core"]:
            self.assertIn("@sha256:", conf["services"][name]["image"])
            self.assertIn("healthcheck", conf["services"][name])
        self.assertIn("wal_level=logical", conf["services"]["postgres-core"]["command"])
        broker = conf["services"]["kafka-cdc"]
        self.assertEqual(broker["environment"]["KAFKA_AUTO_CREATE_TOPICS_ENABLE"], "false")
        self.assertEqual(broker["environment"]["KAFKA_PROCESS_ROLES"], "broker,controller")
        self.assertEqual(broker["volumes"][0]["type"], "volume")
        for name in ["kafka-cdc", "connect-cdc"]:
            self.assertEqual(conf["services"][name]["ports"][0]["host_ip"], "127.0.0.1")

    def test_connector_scope_and_snapshot(self):
        conf = json.loads((ROOT / "docker/streaming/payment-txn.json").read_text())["config"]
        self.assertEqual(conf["snapshot.mode"], "no_data")
        self.assertEqual(conf["table.include.list"], r"core\.payment_txn")
        self.assertEqual(conf["publication.autocreate.mode"], "disabled")
        self.assertEqual(conf["slot.drop.on.stop"], "false")
        self.assertTrue(conf["database.password"].startswith("${file:"))

    def test_no_cutover_without_writer_freeze(self):
        with patch.object(connector, "api") as api:
            with self.assertRaises(SystemExit):
                connector.cutover(False)
            api.assert_not_called()

    def test_no_probe_before_sealed_cutover(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(connector, "STATE", Path(d)),
            patch.object(connector, "pg") as pg,
        ):
            with self.assertRaises(SystemExit):
                connector.probe("P7_test")
            pg.assert_not_called()

    def test_no_silent_reinitialization(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(connector, "STATE", Path(d)),
            patch.object(connector, "api") as api,
        ):
            (Path(d) / "cutover_pending.json").write_text("{}")
            with self.assertRaises(SystemExit):
                connector.cutover(True)
            api.assert_not_called()

    def test_stale_offsets_refuse_new_cutover(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(connector, "STATE", Path(d)),
            patch.object(connector, "api", return_value=[]),
            patch.object(connector, "pg", return_value="0"),
            patch.object(connector, "offsets", side_effect=[connector.TOPIC + ":0:0", "mp_connect_offsets:0:9"]),
            patch.object(connector, "snapshot") as snapshot,
        ):
            with self.assertRaises(SystemExit):
                connector.cutover(True)
            snapshot.assert_not_called()

    def test_worker_refuses_lost_offsets(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(connector, "STATE", Path(d)),
            patch.object(connector, "offsets", return_value="mp_connect_offsets:0:0"),
            patch.object(connector, "dc") as dc,
            patch("sys.argv", ["connector.py", "worker"]),
        ):
            (Path(d) / "cutover.json").write_text("{}")
            with self.assertRaises(SystemExit):
                connector.main()
            dc.assert_not_called()

    def test_worker_refuses_missing_slot(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(connector, "STATE", Path(d)),
            patch.object(connector, "offsets", return_value="mp_connect_offsets:0:9"),
            patch.object(connector, "slot", return_value=[]),
            patch.object(connector, "dc") as dc,
            patch("sys.argv", ["connector.py", "worker"]),
        ):
            (Path(d) / "cutover.json").write_text("{}")
            with self.assertRaises(SystemExit):
                connector.main()
            dc.assert_not_called()

    def test_probe_rejects_sql_injection(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(connector, "STATE", Path(d)),
            patch.object(connector, "pg") as pg,
        ):
            (Path(d) / "cutover.json").write_text("{}")
            with self.assertRaises(SystemExit):
                connector.probe("P7_x'); SELECT 1;--")
            pg.assert_not_called()


ROOT = Path(__file__).resolve().parents[1]


class P8Contracts(unittest.TestCase):
    def setUp(self):
        self.fixture = json.loads((ROOT / "tests/cdc_payment_event.json").read_text())

    def parse(self, value=None, key=None):
        return parse_event(
            json.dumps(key or self.fixture["key"]), json.dumps(value or self.fixture["value"]), "core_db"
        )

    def test_actual_p7_decimal_and_utc_timestamp(self):
        row = self.parse()
        self.assertIsNone(row["parse_error"])
        self.assertEqual(str(row["amount"]), "1.00")
        self.assertEqual(row["event_time"].tzinfo, dt.UTC)
        self.assertEqual(row["source_lsn"], 3780073808)

    def test_update_does_not_require_full_before_image(self):
        v = copy.deepcopy(self.fixture["value"])
        v["payload"].update(op="u", before={"txn_id": "P7_20261213_live"})
        self.assertIsNone(self.parse(v)["parse_error"])

    def test_delete_requires_only_replica_identity_key(self):
        v = copy.deepcopy(self.fixture["value"])
        v["payload"].update(op="d", before={"txn_id": "P7_20261213_live"}, after=None)
        row = self.parse(v)
        self.assertIsNone(row["parse_error"])
        self.assertEqual(row["op"], "d")

    def test_tombstone_is_preserved_without_source_position(self):
        row = parse_event(json.dumps(self.fixture["key"]), None, "core_db")
        self.assertEqual(row["op"], "tombstone")
        self.assertIsNone(row["parse_error"])

    def test_schema_drift_and_wrong_source_fail_closed(self):
        for mutate in [
            lambda v: v["payload"]["source"].update(db="wrong"),
            lambda v: v["payload"].update(op="r"),
            lambda v: v["payload"].update(op="t"),
            lambda v: v["payload"]["source"].update(snapshot="true"),
            lambda v: v["payload"]["after"].update(amount="not base64"),
            lambda v: v["payload"]["after"].update(currency="USD"),
            lambda v: v["payload"]["after"].update(txn_id="wrong"),
        ]:
            v = copy.deepcopy(self.fixture["value"])
            mutate(v)
            self.assertIsNotNone(self.parse(v)["parse_error"])

    def test_decimal_scale_drift_is_not_silently_decoded(self):
        v = copy.deepcopy(self.fixture["value"])
        after = next(f for f in v["schema"]["fields"] if f["field"] == "after")
        next(f for f in after["fields"] if f["field"] == "amount")["parameters"]["scale"] = "3"
        self.assertIsNotNone(self.parse(v)["parse_error"])

    def test_bad_json_is_an_auditable_error(self):
        self.assertIsNotNone(parse_event("bad", "bad", "core_db")["parse_error"])

    def test_invalid_nested_types_are_auditable_instead_of_udf_exceptions(self):
        for col, value in [("event_time", None), ("created_at", 123), ("merchant_id", 123)]:
            v = copy.deepcopy(self.fixture["value"])
            v["payload"]["after"][col] = value
            self.assertIsNotNone(self.parse(v)["parse_error"])

    def test_sealed_boundary(self):
        cutover = {
            "strategy": "no_data",
            "source_baseline": {"rows": 1},
            "lsn_after": "0/E14F5950",
            "topic_before": "cdc.core.payment_txn:0:0",
            "topic_after": "cdc.core.payment_txn:0:0",
        }
        self.assertEqual(boundary(cutover), 3780073808)
        cutover["topic_after"] = "cdc.core.payment_txn:0:1"
        with self.assertRaises(ValueError):
            boundary(cutover)

    def test_gold_and_batch_bronze_cannot_be_sink_targets(self):
        cfg = json.loads((ROOT / "docker/streaming/consumer.json").read_text())
        validate_targets(cfg)
        for field, value in [
            ("fact", "lakehouse.gold.rpt_store_daily"),
            ("namespace", "bronze"),
            ("dimensions", "lakehouse.gold"),
        ]:
            bad = dict(cfg)
            bad[field] = value
            with self.assertRaises(ValueError):
                validate_targets(bad)

    def test_stream_services_absent_from_batch_profile(self):
        args = [
            "docker",
            "compose",
            "--env-file",
            str(ROOT / "docker/.env.example"),
            "-f",
            str(ROOT / "docker/docker-compose.yml"),
            "--profile",
            "lakehouse",
            "--profile",
            "batch",
            "config",
            "--format",
            "json",
        ]
        cfg = json.loads(subprocess.check_output(args, text=True))
        self.assertFalse({"payment-txn-stream", "kafka-cdc", "connect-cdc"} & cfg["services"].keys())


class CdcBusinessAnalytics(unittest.TestCase):
    def setUp(self):
        self.end = datetime.now(UTC) - timedelta(seconds=1)

        def event(merchant, store, amount, status="SUCCESS", kind="PAYMENT", channel="QR", op="c", seconds=-1):
            return dict(
                merchant_id=merchant,
                store_id=store,
                amount=Decimal(amount),
                status=status,
                txn_type=kind,
                channel=channel,
                op=op,
                event_time=self.end + timedelta(seconds=seconds),
            )

        self.events = [
            event("A", "S1", "10.25"),
            event("A", "S1", "3.25", "FAILED"),
            event("B", "S2", "4.25", channel="POS"),
            event("A", "S1", "2.25", kind="REFUND"),
            event("A", "S1", "99.00", op="d"),
            event("A", "S1", "50.00", seconds=-3600),
        ]
        self.row = projection_rows(self.events, self.end, self.end - timedelta(hours=1), self.end)[0]
        self.row["analytics_json"] = analytics_json(self.events, 5, self.end)
        self.raw = dict(
            success_count=self.row["success_count"],
            failed_count=self.row["failed_count"],
            amount_total=self.row["amount_total"],
        )

    def get(self, filters=None):
        return report(self.row["analytics_json"], 5, self.end, self.raw, filters or {})

    def test_success_payment_revenue_failed_amount_excluded_and_refund_subtracted(self):
        data = self.get()
        summary = data["summary"]
        self.assertEqual(summary["revenue"], "14.50")
        self.assertEqual(summary["net_revenue"], "12.25")
        self.assertEqual(summary["payment_amount"], "17.75")
        self.assertEqual(summary["txn_count"], 2)
        self.assertEqual(summary["failed_txn_count"], 1)
        self.assertEqual(summary["pos_txn_count"], 1)
        self.assertEqual(summary["qr_txn_count"], 1)
        self.assertEqual(summary["avg_ticket"], "7.25")
        self.assertEqual(sum(Decimal(p["revenue"]) for p in data["chart"]), Decimal("14.50"))

    def test_merchant_and_store_filters_share_same_scoped_summary_series_and_rows(self):
        data = self.get({"merchant_id": "A"})
        self.assertEqual(data["summary"]["revenue"], "10.25")
        self.assertEqual(data["summary"]["net_revenue"], "8.00")
        self.assertEqual(data["summary"]["merchants"], 1)
        self.assertEqual([r["merchant_id"] for r in data["merchants"]], ["A"])
        self.assertEqual(sum(p["txn_count"] for p in data["chart"]), 1)
        self.assertEqual(self.get({"store_id": "S2"})["summary"]["revenue"], "4.25")
        self.assertEqual(len(data["metadata"]), 2)

    def test_unknown_merchant_is_verified_empty_with_null_ratios(self):
        data = self.get({"merchant_id": "MISSING"})
        self.assertEqual(data["summary"]["revenue"], "0.00")
        self.assertIsNone(data["summary"]["success_rate"])
        self.assertIsNone(data["summary"]["avg_ticket"])
        self.assertEqual(data["merchants"], [])

    def test_corrupted_group_control_cannot_be_used(self):
        raw = json.loads(self.row["analytics_json"])
        raw["buckets"][0]["revenue"] = "0.00"
        with self.assertRaises(ValueError):
            report(json.dumps(raw), 5, self.end, self.raw, {})

    def test_exact_large_money_survives_grouping(self):
        self.events[0]["amount"] = Decimal("9007199254740993.25")
        raw = projection_rows(self.events, self.end, self.end - timedelta(hours=1), self.end)[0]
        body = report(
            analytics_json(self.events, 5, self.end),
            5,
            self.end,
            dict(
                success_count=raw["success_count"], failed_count=raw["failed_count"], amount_total=raw["amount_total"]
            ),
            {},
        )
        self.assertEqual(body["summary"]["revenue"], "9007199254740997.50")

    def test_endpoint_is_one_bounded_projection_query_and_rejects_sql_filters(self):
        client = local_client(app)
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]) as query,
        ):
            response = client.get("/api/dashboard/realtime/analytics?window_minutes=5&merchant_id=A")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["summary"]["revenue"], "10.25")
        self.assertEqual(query.call_count, 1)
        self.assertIn("analytics_json", query.call_args.args[0])
        self.assertNotIn("silver", query.call_args.args[0])
        for suffix in ["window_minutes=90", "merchant_id=x%27OR1=1", "merchant_id=A&merchant_id=B", "sql=SELECT"]:
            self.assertEqual(client.get("/api/dashboard/realtime/analytics?" + suffix).status_code, 400)

    def test_missing_analytics_never_turns_into_zero_revenue(self):
        self.row["analytics_json"] = None
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]),
        ):
            body = local_client(app).get("/api/dashboard/realtime/analytics?window_minutes=5").get_json()
        self.assertEqual(body["status"], "unavailable")
        self.assertIsNone(body["summary"])


class ProducerStatus(unittest.TestCase):
    def test_unconfigured_source_has_no_assumed_running_status(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertIsNone(producer_status())

    def status(self, phase="waiting", mode="running", alive=True, **extra):
        state = dict(phase=phase, count=5, interval=60, hourly_limit=300, continuous=True, **extra)
        with (
            patch.dict("os.environ", {"DASHBOARD_CDC_STATE_FILE": "/isolated/periodic-state.json"}),
            patch("dashboard.producer.load", side_effect=[state, {"mode": mode}, {"pid": 123}]),
            patch(
                "pathlib.Path.read_text",
                return_value="python\0-m\0tools.cdc.realtime_service\0run\0--session\0/isolated/session.json\0"
                if alive
                else "other",
            ),
        ):
            return producer_status()

    def test_expired_or_dead_worker_is_stopped_even_if_control_says_running(self):
        for result in (self.status(phase="runtime_limit"), self.status(alive=False)):
            self.assertEqual(result["status"], "stopped")
            self.assertNotIn("pid", result)
            self.assertNotIn("job", result)

    def test_pause_fault_cap_and_running_are_distinct(self):
        self.assertEqual(self.status(mode="paused")["status"], "paused")
        self.assertEqual(self.status(phase="faulted")["status"], "faulted")
        self.assertEqual(self.status(auto_pause_reason="hourly_rate_limit")["status"], "rate_limited")
        self.assertEqual(self.status()["status"], "running")

    def test_missing_state_is_unknown(self):
        with patch.dict("os.environ", {"DASHBOARD_CDC_STATE_FILE": "/missing/state.json"}):
            self.assertEqual(producer_status()["status"], "unknown")


def snapshot():
    return [
        dict(
            merchant_id=f"M{i:06d}",
            merchant_name=f"Cửa hàng gốc {i}",
            mcc_code="5411",
            branch_code="B01",
            onboard_date="2026-01-01",
            stores=[
                dict(
                    store_id=f"S{i:05d}{j}",
                    merchant_id=f"M{i:06d}",
                    store_name=f"Cửa hàng {i}/{j}",
                    mcc_code="5411",
                    branch_code="B01",
                    province_code="HCM",
                    district_code="D01",
                    open_date="2026-01-01",
                )
                for j in (1, 2)
            ],
        )
        for i in range(1, 6)
    ]


def catalog():
    rows = snapshot()
    return dict(
        catalog_id="a" * 64,
        captured_at=datetime.now(UTC).isoformat(),
        merchants=[
            dict(merchant_id=m["merchant_id"], merchant_name=m["merchant_name"], source_kind="baseline_copy")
            for m in rows
        ],
        stores=[
            dict(
                store_id=s["store_id"],
                merchant_id=s["merchant_id"],
                store_name=s["store_name"],
                source_kind="baseline_copy",
            )
            for m in rows
            for s in m["stores"]
        ],
    )


class OriginalCatalog(unittest.TestCase):
    def test_export_is_read_only_and_never_selects_contact_or_payments(self):
        self.assertIn("REPEATABLE READ READ ONLY", EXPORT_SQL)
        self.assertIn("LIMIT 5", EXPORT_SQL)
        self.assertIn("LIMIT 2", EXPORT_SQL)
        for value in (
            "owner_name",
            "owner_phone",
            "address",
            "tax_code",
            "account",
            "payment_txn",
            "UPDATE ",
            "INSERT ",
        ):
            self.assertNotIn(value.lower(), EXPORT_SQL.lower())

    def test_source_snapshot_keeps_ids_names_parents_and_rejects_pii(self):
        self.assertEqual(validate_snapshot(snapshot()), snapshot())
        bad = snapshot()
        bad[0]["owner_phone"] = "secret"
        with self.assertRaises(ValueError):
            validate_snapshot(bad)
        bad = snapshot()
        bad[0]["stores"][0]["merchant_id"] = "M999999"
        with self.assertRaises(ValueError):
            validate_snapshot(bad)

    def test_master_import_is_additive_quoted_and_never_switches_or_rewrites_payments(self):
        rows = snapshot()
        rows[0]["merchant_name"] = "Shop O'Name"
        sql = master_sql(dict(catalog_id="a" * 64, merchants=rows))
        self.assertIn("Shop O''Name", sql)
        self.assertIn("M000001", sql)
        self.assertIn("ON CONFLICT(merchant_id) DO NOTHING", sql)
        self.assertIn("ON CONFLICT(store_id) DO NOTHING", sql)
        self.assertNotIn("payment_txn", sql)
        self.assertNotIn("UPDATE ", sql)
        self.assertNotIn("DELETE ", sql)

    def test_public_catalog_rejects_duplicate_keys_pii_and_wrong_store_parent(self):
        original = catalog()
        self.assertEqual(len(validate(original)[0]), 5)
        for mutation in ("pii", "duplicate", "parent"):
            value = copy.deepcopy(original)
            if mutation == "pii":
                value["merchants"][0]["owner_name"] = "secret"
            elif mutation == "duplicate":
                value["merchants"].append(value["merchants"][0])
            else:
                value["stores"][0]["merchant_id"] = "MISSING"
            with self.assertRaises(ValueError):
                validate(value)

    def make_report(self, names):
        end = datetime.now(UTC)
        events = [
            dict(
                merchant_id=f"M{i:06d}",
                store_id=f"S{i:05d}1",
                amount=Decimal("10.25"),
                txn_type="PAYMENT",
                status="SUCCESS",
                channel="QR",
                op="c",
                event_time=end,
            )
            for i in (1, 2)
        ]
        from datetime import timedelta

        end += timedelta(seconds=1)
        raw = projection_rows(events, end, end - timedelta(days=1), end)[0]
        return report(
            analytics_json(events, 5, end, names),
            5,
            end,
            dict(
                success_count=raw["success_count"], failed_count=raw["failed_count"], amount_total=raw["amount_total"]
            ),
            {},
        )

    def test_names_never_replace_or_coalesce_ids_and_totals_are_unchanged(self):
        names = catalog()
        names["merchants"][1]["merchant_name"] = names["merchants"][0]["merchant_name"]
        data = self.make_report(names)
        self.assertEqual(data["summary"]["revenue"], "20.50")
        self.assertEqual(data["summary"]["merchants"], 2)
        self.assertEqual({m["merchant_id"] for m in data["merchants"]}, {"M000001", "M000002"})
        self.assertEqual(data["merchants"][0]["merchant_name"], "Cửa hàng gốc 1")
        self.assertEqual(len(data["metadata"]), 10)
        self.assertNotIn("owner_phone", json.dumps(data))

    def test_missing_catalog_has_null_names_and_keeps_raw_ids(self):
        data = self.make_report(None)
        self.assertEqual(data["catalog_status"], "unavailable")
        self.assertIsNone(data["merchants"][0]["merchant_name"])
        self.assertEqual(data["merchants"][0]["merchant_id"], "M000001")

    def test_known_store_cannot_be_attributed_to_another_merchant(self):
        names = catalog()
        names["stores"][0]["merchant_id"] = "M000002"
        with self.assertRaisesRegex(ValueError, "Store/merchant"):
            self.make_report(names)


class GeneratorBounds(unittest.TestCase):
    def test_round_robin_covers_merchants_then_both_stores_without_adding_load(self):
        pool = [(f"S{m}_{s}", f"M{m}") for m in range(5) for s in range(2)]
        first = select_pairs(pool, 189, 5)
        second = select_pairs(list(reversed(pool)), 194, 5)
        self.assertEqual(len(first), 5)
        self.assertEqual({m for _, m in first}, {f"M{i}" for i in range(5)})
        self.assertEqual(set(first + second), set(pool))
        self.assertEqual(first, select_pairs(pool, 189, 5))

    def test_single_pair_still_supported_and_oversized_pool_refused(self):
        self.assertEqual(select_pairs([("S", "M")], 100, 3), [("S", "M")] * 3)
        for pool in ([], [(str(i), "M") for i in range(41)]):
            with self.assertRaises(ValueError):
                select_pairs(pool, 0, 5)

    def test_samples_vary_exact_money_status_and_channel_but_are_repeatable(self):
        rows = [sample(f"run_{i}", j) for i in range(10) for j in range(5)]
        self.assertEqual(rows, [sample(f"run_{i}", j) for i in range(10) for j in range(5)])
        self.assertGreater(len({row[0] for row in rows}), 40)
        self.assertEqual({row[1] for row in rows}, {"SUCCESS", "FAILED"})
        self.assertEqual({row[2] for row in rows}, {"POS", "QR"})
        for amount, _, _ in rows:
            self.assertTrue(10000 <= amount <= 500000)
            self.assertEqual(amount, amount.quantize(Decimal("0.01")))

    def test_invalid_input_never_opens_transaction(self):
        for count in (0, 21, True, "5"):
            with self.assertRaises(ValueError):
                generate(None, "run", count, "token")
        with self.assertRaises(ValueError):
            generate(None, "", 1, "token")


@unittest.skipUnless(os.getenv("P10_TEST_DATABASE") == "isolated", "requires verified P10 test container")
class GeneratorPostgres(unittest.TestCase):
    def setUp(self):
        from data_generator.cli import _connect

        self.conn = _connect()
        self.token = os.environ["P10_SESSION_TOKEN"]

    def tearDown(self):
        self.conn.close()

    def sql(self, query):
        with self.conn:
            with self.conn.cursor() as cur:
                cur.execute(query)
                return cur.fetchall() if cur.description else None

    def test_atomic_rollback_and_retry(self):
        run_id = "atomic_failure_" + str(time.time_ns())
        blocked = "P10_" + hashlib.sha256(f"{self.token}:{run_id}:1".encode()).hexdigest()[:32]
        before = self.sql("SELECT count(*) FROM core.payment_txn")[0][0]
        self.sql(f"ALTER TABLE core.payment_txn ADD CONSTRAINT p10_atomic_test CHECK(txn_id <> '{blocked}')")
        try:
            from psycopg2.errors import CheckViolation

            with self.assertRaises(CheckViolation):
                generate(self.conn, run_id, 3, self.token)
            self.assertEqual(before, self.sql("SELECT count(*) FROM core.payment_txn")[0][0])
            self.assertEqual(
                0,
                self.sql(f"SELECT count(*) FROM p10.generator_runs WHERE run_id='{run_id}'")[0][0],
            )
        finally:
            self.sql("ALTER TABLE core.payment_txn DROP CONSTRAINT p10_atomic_test")
        first = generate(self.conn, run_id, 3, self.token)
        retry = generate(self.conn, run_id, 3, self.token)
        self.assertEqual(first["ids"], retry["ids"])
        self.assertEqual(retry["inserted"], 0)
        with self.assertRaises(ValueError):
            generate(self.conn, run_id, 4, self.token)
        with self.assertRaises(ValueError):
            generate(self.conn, "rate_refusal", 1, self.token)

    def test_wrong_token_and_budget_fail_closed(self):
        with self.assertRaises(ValueError):
            generate(self.conn, "wrong_token", 1, "wrong")
        budget = self.sql("SELECT budget FROM p10.session_guard")[0][0]
        self.sql("UPDATE p10.session_guard SET budget=0")
        try:
            with self.assertRaises(ValueError):
                generate(self.conn, "budget_refusal", 1, self.token)
        finally:
            self.sql(f"UPDATE p10.session_guard SET budget={budget}")


class MerchantFixtures(unittest.TestCase):
    def test_interrupted_offline_expansion_retains_original_operator_mode(self):
        self.assertEqual(operator_mode("paused", None), "paused")
        for phase in ("prepared", "drained", "needs_reconciliation", "reconciled"):
            self.assertEqual(operator_mode("stopped", dict(phase=phase, prior_mode="paused")), "paused")
        for journal in (None, {}, dict(phase="unknown", prior_mode="running")):
            with self.assertRaises(ValueError):
                operator_mode("stopped", journal)

    def test_five_merchants_each_have_two_valid_stores(self):
        merchants, pairs = fixture_ids()
        self.assertEqual(len(set(merchants)), 5)
        self.assertEqual(len({store for store, _ in pairs}), 10)
        for merchant in merchants:
            self.assertEqual(sum(owner == merchant for _, owner in pairs), 2)
        self.assertIn(("P8_STORE", "P8_MERCHANT"), pairs)
        self.assertTrue(all(len(value) <= 20 for value in merchants))
        self.assertTrue(all(len(store) <= 20 for store, _ in pairs))

    def test_sql_only_adds_new_master_keys_and_is_idempotent(self):
        sql = source_fixture_sql().upper()
        self.assertEqual(sql.count("INSERT INTO CORE.MERCHANT"), 4)
        self.assertEqual(sql.count("INSERT INTO CORE.STORE"), 9)
        self.assertEqual(sql.count("DO NOTHING"), 13)
        for forbidden in ("DELETE ", "TRUNCATE ", "UPDATE ", "PAYMENT_TXN", "REPLICATION", "PUBLICATION"):
            self.assertNotIn(forbidden, sql)


class RealtimeSeries(unittest.TestCase):
    def setUp(self):
        self.end = datetime(2026, 12, 16, 3, 0, 30, tzinfo=UTC)

    def event(self, seconds, amount="1.25", status="SUCCESS", **extra):
        return dict(
            op="c",
            txn_type="PAYMENT",
            status=status,
            amount=Decimal(amount),
            event_time=self.end + timedelta(seconds=seconds),
            **extra,
        )

    def rows(self, events):
        return projection_rows(events, self.end, self.end - timedelta(hours=1), self.end)

    def test_complete_zero_buckets_and_empty_summary(self):
        for row in self.rows([]):
            points = json.loads(row["series_json"])
            self.assertEqual(len(points), row["window_minutes"])
            self.assertEqual(row["transaction_count"], 0)
            self.assertTrue(all(p["amount_total"] == "0.00" for p in points))

    def test_inclusive_start_exclusive_end_and_exact_large_money(self):
        events = [
            self.event(-300, "9007199254740993.25"),
            self.event(-1, "2.25", "FAILED"),
            self.event(0),
            self.event(-301),
        ]
        row = self.rows(events)[0]
        points = json.loads(row["series_json"])
        self.assertEqual(row["transaction_count"], 2)
        self.assertEqual(row["amount_total"], Decimal("9007199254740995.50"))
        self.assertEqual(points[0]["amount_total"], "9007199254740993.25")
        self.assertEqual(points[-1]["failed_count"], 1)
        self.assertEqual(sum(Decimal(p["amount_total"]) for p in points), row["amount_total"])

    def test_refund_delete_late_and_rebuild_are_consistent(self):
        refund = self.event(-2)
        refund["txn_type"] = "REFUND"
        deleted = self.event(-3)
        deleted["op"] = "d"
        events = [self.event(-600), self.event(-1), refund, deleted]
        rows = self.rows(events)
        self.assertEqual([r["transaction_count"] for r in rows], [1, 2, 2])
        self.assertEqual(rows, self.rows(events))
        events[1]["amount"] = Decimal("9.25")
        events[1]["op"] = "u"
        self.assertEqual(self.rows(events)[0]["amount_total"], Decimal("9.25"))

    def test_driver_memory_bound(self):
        with self.assertRaises(ValueError):
            self.rows([self.event(-1)] * 501)


if __name__ == "__main__":
    unittest.main()
