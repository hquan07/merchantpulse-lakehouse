"""Preserve and compare successful bounded-window evidence before extending history."""

import json

from isolated_stack import CLONE, ROOT, require_session

require_session()

names = ["manual__p6_window_first", "manual__p6_window_rerun", "manual__p6_old_window"]
reports = {}
for name in names:
    p = CLONE / "artifacts/p4" / name / "quality.json"
    d = json.loads(p.read_text())
    assert d["passed"], name
    (ROOT / "evidence" / f"{name}.json").write_bytes(p.read_bytes())
    reports[name] = d
first = reports[names[0]]
assert all(d["fingerprints"] == first["fingerprints"] for d in reports.values())
assert all(d["source_core_totals"] == first["source_core_totals"] for d in reports.values())
assert all(
    all(first["source_file_sha256"].get(k) == v for k, v in d["source_file_sha256"].items()) for d in reports.values()
)
out = {
    "passed": True,
    "reports": {
        n: {"passed": d["passed"], "checks": len(d["checks"]), "fingerprints": len(d["fingerprints"])}
        for n, d in reports.items()
    },
    "same_business_fingerprints_after_retry_and_older_backfill": True,
    "same_full_source_core_count_sum": True,
    "same_source_file_hashes_for_shared_inputs": True,
    "old_window_note": (
        "82 in-window checks; the three previous-report comparisons are verified here against the preserved "
        "first-window report"
    ),
}
(ROOT / "evidence/windows_summary.json").write_text(json.dumps(out, indent=2) + "\n")
print(json.dumps(out, indent=2))
