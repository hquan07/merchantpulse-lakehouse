# MerchantPulse insights implementation

Branch `feature/dashboard-ml-dl` starts from `8b01ccc`. User changes to
`frontend/next-env.d.ts` and untracked `frontend/AGENTS.md` are preserved.

## Delivered scope

I0 profiling, I1 causal features, baseline alerts, Isolation Forest evaluation and
K-Means assignments run against existing lakehouse data. Initial I4 integration
publishes separate ML tables, SELECT-only serving views, Flask endpoints and Next.js
Alert Center with merchant drill-down. This is a partial delivery of the I0–I6 plan.

Outstanding work includes POS reconciliation alerts, broader anomaly fixtures and
sample review, incident persistence/deduplication, complete cluster profile and peer
comparison UI, full scatter controls, Airflow orchestration, I5 forecasts and I6 DL.
Heatmap has not been implemented. No automatic schedule has been enabled.

## Runtime results

| Measure | Verified result |
|---|---|
| Gold coverage | 61 days, October 1 through November 30, 2026 |
| Dimension population | 2,776 merchants, 12 MCCs |
| Merchants with daily records | 2,164 |
| Successful payments | 880,503 |
| Revenue | VND 325,184,120,000 |
| Feature rows | 164,790 |
| Eligible merchant/day rows | 59,713 |
| Insufficient history / low volume / inactive | 57,226 / 5,106 / 42,745 |
| Feature runtime / peak RSS | 31.69 seconds / 485.7 MiB |
| Alert candidates | 5,328 daily signals across November |
| Merchants with alert candidates | 1,513 distinct across November |
| Segment assignments | 1,865 merchants on November 30 |
| K-Means | k=4, silhouette 0.2613, minimum cluster size 51 |
| Seed stability | Adjusted Rand index 0.9981 |
| Active run | `85dce2161dbbdfdd5f08eb79` |

I0 verifies stable source snapshots, daily ingestion coverage, unique store/day keys
and independent Silver/Gold revenue, refund, successful and failed payment totals.
Silver additionally contains the boundary day September 30, outside the Gold window.
The coverage view establishes ingestion-day presence. An independent upstream
completeness manifest is unavailable. Evaluations use reconstructed history.

Features are built from pinned Gold daily and SCD2 snapshots. Calendar rows are zero
filled only on covered days for merchants already onboarded with a valid dimension
version. Missing remains null. CLOSED/SUSPENDED dates are excluded from model scope.
Prior rolling and weekday references exclude the scoring day. IDs remain join keys
and never enter model vectors. Refund amount rates can exceed one. Model training
and artifact loading occur offline.

Isolation Forest uses 100 trees, maximum sample size 256 and seed 42. The scaler fits
only training rows through October 31. Validation covers November 1–21 and holdout
covers November 24–30. Separate feature-level spike fixture seeds use 40 injected
samples and 200 unlabeled controls. Precision@20 is 1.00 for baseline and 0.85 for
Isolation Forest on both splits. This evidence supports serving the rule baseline.
It does not establish fraud detection accuracy or real-world false-positive rates.
K-Means evaluates k=3..6 with silhouette, cluster size and stability checks. Median/IQR
profiles and a comparison against rule size bands remain in evaluation evidence.

## Run commands

Run from the repository root with Python 3.11. Trino must be reachable on loopback
8085. The feature exporter uses the existing Trino Docker CLI. It never writes to
source, Bronze, Silver, Gold or CDC state.

```bash
.venv/bin/python -m tools.insights.readiness --output tools/insights/evidence/i0-readiness.json
.venv/bin/python -m tools.insights.features --readiness tools/insights/evidence/i0-readiness.json --output .insights-local/features
python3.11 -m venv /tmp/merchantpulse-ml311
/tmp/merchantpulse-ml311/bin/python -m pip install -r tools/insights/requirements.lock
OMP_NUM_THREADS=2 OPENBLAS_NUM_THREADS=2 /tmp/merchantpulse-ml311/bin/python -m tools.insights.models --features .insights-local/features/d2a49934ba544b6f32d7b7f72f324930de34d9711c233a45f3acd7e356ae0e73 --output .insights-local/models/run-v2
.venv/bin/python -m tools.insights.publish --models .insights-local/models/run-v2 --features .insights-local/features/d2a49934ba544b6f32d7b7f72f324930de34d9711c233a45f3acd7e356ae0e73
.venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 8096
```

Feature retries validate an existing checksum. The model command requires a new output
directory. The example model directory already exists after this implementation.
Choose a new run directory for a new experiment and pass that directory to publish.
The feature fingerprint changes when source snapshots or feature version change.
Training dates are currently fixed to this 61-day demo window.

Start the frontend from `frontend/` with `API_INTERNAL_URL=http://127.0.0.1:8096 npm run dev -- --port 8097`.
The validated production preview uses the same origin with `npm run start -- --port 8097`.
The Flask process is a local development server. It is not configured for public hosting.

## Publication, API and rollback

Local outputs live in ignored `.insights-local/`. Tracked evidence contains aggregate
reports and checksums. The publisher creates `lakehouse.ml.insight_results`,
`insight_runs` and `insight_activations`, plus two views under `lakehouse.serving`.
Staging remains hidden until a run manifest is published. An activation selects the
current run. Interrupted insertion can retry its unpublished run without duplicates.
An interrupted activation can retry after the manifest exists. Published result count
is verified on retry. The local publisher lock permits one writer at a time.

API requests pin published run IDs and allow bounded date/MCC/merchant/severity/page
filters. Reads have an eight-second per-query timeout and 50-row pages. Source snapshot
changes, including dimensions, mark results stale. Historical data retains its date.
The dashboard principal can SELECT the two serving views and is denied ML backing
and Silver tables. Browser code receives no model artifacts or credentials.

Rollback appends the previous published run ID and `current_timestamp` to
`lakehouse.ml.insight_activations`. Roll forward appends the desired current run ID.
The runtime probe tested both and restored the current v2 run. Historical manifests
and results remain available for pinned requests. No source or checkpoint reset is
part of model rollback.

## Validation and limits

```bash
.venv/bin/python -m unittest discover -s tests/insights -v
.venv/bin/python -m unittest discover -s tests -p 'test_dashboard*.py'
.venv/bin/python -m tools.insights.verify_runtime
# Explicit optional rollback probe changes only ML activation records.
.venv/bin/python -m tools.insights.verify_runtime --rollback-probe
cd frontend
npm run test:unit
npm run typecheck
npm run lint
node tests/insights-live.mjs
```

Fourteen insights unit tests and 26 existing dashboard tests pass. Existing frontend
unit tests pass (28 tests), along with typecheck, ESLint and production build.
Browser checks use the real API, 1440px desktop and 390px mobile viewports, 50-row
pagination and Merchant 360 drill-down. They detect no page errors or page overflow.
Five relevant source snapshots and the November batch summary match the earlier
baseline after publication. This is not a complete fresh acceptance run of every
batch/CDC recovery scenario.

The UI count represents merchants with candidates across the full November snapshot.
It does not count confirmed incidents. K-Means scatter shows only the current page.
No fraud labels, churn target, DL model, prediction interval or forecasting accuracy
claim is supplied. All evidence is from synthetic data.
