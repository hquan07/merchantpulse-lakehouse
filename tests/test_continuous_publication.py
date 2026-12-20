"""The active-source experiment must reconcile a complete, reproducible prefix."""

import base64
import copy
import json
import tempfile
import unittest
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from code_etl.streaming.continuous import batch_cutoff, canonical, replay
from code_etl.streaming.contract import TOPIC
from code_etl.streaming.realtime import projection_rows

FIXTURE = Path(__file__).parent / "fixtures/p7_payment.json"


def record(offset, lsn, *, op="c", amount=12345, status="SUCCESS", timestamp=None):
    fixture = json.loads(FIXTURE.read_text())
    value = fixture["value"]
    value["payload"]["source"].update(lsn=lsn)
    value["payload"]["op"] = op
    after = value["payload"]["after"]
    after.update(amount=base64.b64encode(amount.to_bytes(8, "big", signed=True)).decode(), status=status)
    if timestamp:
        after["event_time"] = timestamp
    if op == "d":
        value["payload"].update(before=after, after=None)
    return dict(
        topic=TOPIC,
        partition=0,
        offset=offset,
        raw_key=json.dumps(fixture["key"]),
        raw_value=None if op == "tombstone" else json.dumps(value),
    )


class PrefixTests(unittest.TestCase):
    def test_batch_retry_reuses_cutoff_and_refuses_changed_identity(self):
        with tempfile.TemporaryDirectory() as folder:
            cfg = dict(checkpoint=folder)
            first = batch_cutoff(cfg, 5, {"sealed": "source"})
            self.assertEqual(first, batch_cutoff(cfg, 5, {"sealed": "source"}))
            with self.assertRaises(ValueError):
                batch_cutoff(cfg, 5, {"sealed": "other"})

    def test_missing_duplicate_partition_and_oversized_prefix_are_blocked(self):
        row = record(0, 100)
        for records, end in (([row], 2), ([row, row], 2), ([row], 501)):
            with self.assertRaises(ValueError):
                replay(records, end, 100, "core_db")
        for field, value in (("offset", 1), ("partition", 1), ("topic", "another")):
            with self.assertRaises(ValueError):
                replay([dict(row, **{field: value})], 1, 100, "core_db")

    def test_boundary_equality_and_latest_lsn_override_old_arrival(self):
        events = [record(0, 100), record(1, 110, op="u", amount=999), record(2, 105, amount=100)]
        result = replay(events, 3, 100, "core_db")
        self.assertEqual(next(iter(result.values()))["amount"], Decimal("9.99"))
        with self.assertRaises(ValueError):
            replay(events, 3, 101, "core_db")

    def test_update_status_amount_window_delete_and_tombstone(self):
        now = datetime(2026, 12, 20, 10, tzinfo=UTC)
        rows = [record(0, 100, timestamp="2026-12-20T09:59:00Z")]
        initial = replay(rows, 1, 100, "core_db")
        self.assertEqual(projection_rows(list(initial.values()), now, now, now)[0]["transaction_count"], 1)
        rows.append(record(1, 110, op="u", amount=999, status="FAILED", timestamp="2026-12-20T09:48:00Z"))
        state = replay(rows, 2, 100, "core_db")
        windows = projection_rows(list(state.values()), now, now, now)
        self.assertEqual([w["transaction_count"] for w in windows], [0, 1, 1])
        self.assertEqual(windows[1]["amount_total"], Decimal("9.99"))
        self.assertEqual(windows[1]["failed_count"], 1)
        rows.extend([record(2, 120, op="d"), record(3, 0, op="tombstone")])
        self.assertEqual(replay(rows, 4, 100, "core_db"), {})

    def test_invalid_envelope_blocks_and_replay_does_not_mutate_input(self):
        rows = [record(0, 100)]
        original = copy.deepcopy(rows)
        self.assertEqual(replay(rows, 1, 100, "core_db"), replay(rows, 1, 100, "core_db"))
        self.assertEqual(rows, original)
        rows[0]["raw_value"] = "{}"
        with self.assertRaises(ValueError):
            replay(rows, 1, 100, "core_db")

    def test_naive_spark_timestamp_equals_aware_source(self):
        a = canonical(dict(event_time=datetime(2026, 12, 20, 10, tzinfo=UTC).replace(tzinfo=None)))
        b = canonical(dict(event_time="2026-12-20T10:00:00Z"))
        self.assertEqual(a, b)


class RollingTests(unittest.TestCase):
    def test_corrections_expiration_and_durable_retry(self):
        from datetime import timedelta

        from code_etl.streaming.rolling import advance

        cutoff = datetime(2026, 12, 20, 10, tzinfo=UTC)
        payment = dict(
            txn_type="PAYMENT", op="c", amount="123.45", status="SUCCESS", event_time=cutoff - timedelta(minutes=2)
        )
        current = {"a": payment, "b": payment}
        state, rows = advance(None, current, cutoff, cutoff, cutoff)
        self.assertEqual(rows[0]["amount_total"], Decimal("246.90"))
        current = {
            "b": dict(payment, op="u", amount="1.01", status="FAILED", event_time=cutoff - timedelta(minutes=10))
        }
        state, rows = advance(json.loads(json.dumps(state)), current, cutoff, cutoff, cutoff)
        self.assertEqual([r["failed_count"] for r in rows], [0, 1, 1])
        self.assertEqual([r["amount_total"] for r in rows], [0, Decimal("1.01"), Decimal("1.01")])
        self.assertEqual(advance(state, current, cutoff, cutoff, cutoff), (state, rows))
        _, expired = advance(state, current, cutoff + timedelta(hours=1), cutoff, cutoff)
        self.assertEqual([r["transaction_count"] for r in expired], [0, 0, 0])
        with self.assertRaises(ValueError):
            advance(state, current, cutoff - timedelta(seconds=1), cutoff, cutoff)
        state["windows"]["15"]["amount_total"] = "500.00"
        with self.assertRaisesRegex(ValueError, "disagreement"):
            advance(state, current, cutoff, cutoff, cutoff)
