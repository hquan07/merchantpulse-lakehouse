# MerchantPulse insights

Implementation branch `feature/dashboard-ml-dl`, based on `8b01ccc`.
Existing frontend changes are preserved. No push or merge is performed.

## I0 and I1

Run from the repository root with Python 3.11. Docker and local Trino must be reachable.

```bash
.venv/bin/python -m tools.insights.readiness --output tools/insights/evidence/i0-readiness.json
.venv/bin/python -m tools.insights.features --readiness tools/insights/evidence/i0-readiness.json --output .insights-local/features
.venv/bin/python -m unittest discover -s tests/insights -v
```

I0 checks stable Iceberg snapshots, daily ingestion coverage, store/day uniqueness and
independent Silver/Gold payment, failure, revenue and refund reconciliation within the
Gold date range. Silver also contains a boundary day on 2026-09-30 outside that range.
The coverage view proves ingestion-day presence. It does not provide an independent
upstream completeness manifest. Historical evaluation uses reconstructed history.

I1 exports non-PII merchant/day aggregates from pinned Gold and SCD2 snapshots into a
local temporary directory. A calendar includes onboarded merchants with a dimension
version valid on each day. Only covered days allow zero filling. Missing days remain
null. Ratios preserve numerator/denominator definitions, including refund rates above
one. Prior rolling and weekday reference features exclude the scoring date. No current
Merchant 360 attributes are used to reconstruct prior dates.

Outputs are stored under a fingerprint directory and finalized by atomic rename after
parity and snapshot checks. Retries validate the existing checksum. Existing artifacts
are immutable. New snapshots create new revisions. No lakehouse/source writes occur.

Runtime I1 produced 164,790 merchant/day rows, including 62,391 eligible, 25,517 low-volume
and 76,882 insufficient-history rows. Counts reconcile to 880,503 successful payments
and VND 325,184,120,000 revenue. Elapsed time was 33.41 seconds and peak RSS 486.4 MiB.
The 1 GiB worker budget and two-thread cap are initial operational limits.

Feature artifacts remain local under ignored `.insights-local/`. Evidence manifests are
tracked under `tools/insights/evidence/`. These files contain no raw transaction or PII.
Merchant IDs are join keys and are excluded from model vectors.
