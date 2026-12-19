"""Original IDs/names are copied through strict allowlists, never fabricated mappings."""

import copy
import json
import unittest
from datetime import UTC, datetime
from decimal import Decimal

from code_etl.streaming.analytics import analytics_json
from code_etl.streaming.catalog import validate
from code_etl.streaming.realtime import projection_rows
from dashboard.analytics import report
from tools.cdc.p10_catalog import EXPORT_SQL, master_sql, validate_snapshot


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
