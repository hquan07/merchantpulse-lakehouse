import unittest

from tools.insights.incidents import group_incidents


class IncidentTests(unittest.TestCase):
    def test_consecutive_days_group_and_gap_splits(self):
        def signal(day):
            return dict(merchant_id="M1", reason="REVENUE_DROP", data_date=day, severity="medium", score=4)

        rows = [signal("2026-11-01"), signal("2026-11-02"), signal("2026-11-04")]
        first = group_incidents(rows)
        self.assertEqual(len(first), 2)
        self.assertEqual(first[0]["duration_days"], 2)
        self.assertEqual(first[0]["first_date"], "2026-11-01")
        self.assertEqual(first, group_incidents(list(reversed(rows))))
        self.assertEqual(first[0]["incident_id"], group_incidents(rows + [signal("2026-11-05")])[0]["incident_id"])


if __name__ == "__main__":
    unittest.main()
