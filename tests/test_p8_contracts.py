"""P8 envelope, cutover and default batch isolation contracts (no daemon needed)."""

import copy
import datetime as dt
import json
import subprocess
import unittest
from pathlib import Path

from code_etl.streaming.contract import boundary, parse_event, validate_targets

ROOT = Path(__file__).resolve().parents[1]


class P8Contracts(unittest.TestCase):
    def setUp(self):
        self.fixture = json.loads((ROOT / "tests/fixtures/p7_payment.json").read_text())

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
        cfg = json.loads((ROOT / "docker/streaming/p8.json").read_text())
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


if __name__ == "__main__":
    unittest.main()
