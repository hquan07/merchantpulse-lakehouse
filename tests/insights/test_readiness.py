import unittest

from tools.insights.readiness import profile


class ProfileClient:
    def __init__(self, mismatches=0):
        self.mismatches = mismatches

    def query(self, sql):
        if "$snapshots" in sql:
            return [dict(snapshot_id="1", committed_at="2026-12-12")]
        if "mismatched_days" in sql:
            return [dict(mismatched_days=self.mismatches)]
        if "duplicate_keys" in sql:
            return [dict(duplicate_keys=0)]
        if "required_ingestion_days" in sql:
            return [dict(data_date="2026-11-30", is_complete=True)]
        if "store_rows" in sql:
            return [dict(data_date="2026-11-30")]
        return [{}]


class ReadinessTests(unittest.TestCase):
    def test_gate_fails_on_parity_mismatch(self):
        report = profile(ProfileClient(mismatches=1))
        self.assertFalse(report["ready"])
        self.assertFalse(report["gates"]["silver_gold_parity"])

    def test_matching_data_passes(self):
        self.assertTrue(profile(ProfileClient())["ready"])


if __name__ == "__main__":
    unittest.main()
