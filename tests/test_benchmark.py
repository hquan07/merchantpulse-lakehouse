"""Tests for benchmark."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from dashboard import queries
from dashboard.cache import ResultCache
from tools.benchmark import scale
from tools.benchmark.serving import summary


class BenchmarkTests(unittest.TestCase):
    def test_previous_result_and_headroom_required(self):
        with (
            TemporaryDirectory() as tmp,
            patch.object(scale, "available", return_value=8 * scale.GIB),
            patch.object(scale.shutil, "disk_usage", return_value=SimpleNamespace(free=158 * scale.GIB)),
        ):
            root = Path(tmp)
            scale.check(1, root)
            with self.assertRaises(FileNotFoundError):
                scale.check(10, root)
            previous = root / "spark-1m.json"
            for ok, peak in [(False, 1), (True, 3)]:
                previous.write_text(json.dumps(dict(rows=1_000_000, passed=ok, peak_bytes=peak * scale.GIB)))
                with self.assertRaises(ValueError):
                    scale.check(10, root)
            previous.write_text(json.dumps(dict(rows=1_000_000, passed=True, peak_bytes=2 * scale.GIB)))
            scale.check(10, root)
            with patch.object(scale, "available", return_value=4 * scale.GIB), self.assertRaises(ValueError):
                scale.check(10, root)
            (root / "spark-10m.json").write_text(
                json.dumps(dict(rows=10_000_000, passed=True, peak_bytes=2 * scale.GIB))
            )
            with self.assertRaisesRegex(ValueError, "headroom"):
                scale.check(50, root)

    def test_tail_statistics_only_for_sufficient_samples(self):
        self.assertNotIn("p99_ms", summary([2, 1, 5], 3))
        data = summary(list(range(100, 0, -1)), 2)
        self.assertEqual((data["p50_ms"], data["p95_ms"], data["p99_ms"], data["per_second"]), (50, 95, 99, 50))

    def test_export_only_changes_pagination(self):
        for tab in queries.TABS:
            params = queries.parse(tab, {"start": "2026-11-01", "end": "2026-11-30", "page": "2"})
            original = queries._build(tab, params)["rows"]
            larger = queries._build(tab, params, page_size=500)["rows"]
            self.assertIn("OFFSET 25 ROWS FETCH NEXT 25 ROWS ONLY", original)
            self.assertEqual(original.replace("25 ROWS", "500 ROWS"), larger)

    def test_nested_hit_copy_and_token_isolation(self):
        cache = ResultCache()
        original = [{"nested": [1, None]}]
        cache.get_or_load(("snapshot-a", "q"), 60, lambda: original)
        hit = cache.get_or_load(("snapshot-a", "q"), 60, self.fail)
        hit[0]["nested"].append(3)
        self.assertEqual(cache.get_or_load(("snapshot-a", "q"), 60, self.fail), [{"nested": [1, None]}])
        self.assertEqual(cache.get_or_load(("snapshot-b", "q"), 60, lambda: []), [])


if __name__ == "__main__":
    unittest.main()
