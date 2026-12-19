"""Pure bounds plus opt-in real PostgreSQL atomicity tests for the isolated source."""

import hashlib
import os
import time
import unittest
from decimal import Decimal

from data_generator.realtime import generate, sample, select_pairs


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


if __name__ == "__main__":
    unittest.main(verbosity=2)
