"""Master expansion is additive and keeps the original isolated fixture identities."""

import unittest

from tools.cdc.p10_merchants import fixture_ids, operator_mode, source_fixture_sql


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
