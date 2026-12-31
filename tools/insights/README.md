# MerchantPulse insights

The I0–I6 implementation uses the existing 61-day synthetic batch window, October 1
through November 30, 2026. It serves rule-based alerts, POS exceptions, merchant
segments and accepted seven-day forecasts. Isolation Forest and a Dense Autoencoder
are evaluated offline. The serving baseline remains selected because the experiments
have not demonstrated a consistent advantage.

## Implementation and evidence

| Phase | Delivered behavior | Evidence |
|---|---|---|
| I0 | Schema/coverage/density/resource profiling, contiguous calendar, Silver/Gold reconciliation and ten source snapshot checks | `evidence/i0-complete.json` |
| I1 | Versioned merchant/day features, causal prior windows, numerator/denominator handling, missing/zero/inactive states and immutable fingerprints | `features.py`, `evidence/features-complete.json` |
| I2 | Revenue/count/failed/refund/activity signals, POS evidence, stable consecutive-day incident IDs, controlled scenarios and independent SQL sample audit | `incidents.py`, `evidence/evaluation-complete.json`, `evidence/alert-review-complete.json` |
| I3 | K-Means grid, silhouette/size/seed checks, raw median/IQR profiles, assignments, cluster peers and revenue percentile | `models.py`, published segment payloads |
| I4 | Published-run views, bounded API, Alert Center, heatmap, cluster charts, sorting/downloads and Merchant 360 comparison | `evidence/completion-browser.json`, `evidence/completion-runtime.json` |
| I5 | Seasonal naïve/ETS comparison, chronological validation, locked candidate selection, final holdout, per-horizon MAE/WAPE and seven-day projections | `forecast.py`, `evidence/evaluation-complete.json` |
| I6 | CPU Autoencoder, train-only scaler, temporal validation early stopping, two seeds, shared baseline/ML/DL fixtures, checksums and measured resources | `autoencoder.py`, `evidence/evaluation-complete.json` |

Feature version `merchant_daily_v3` retains 164,790 merchant/day rows. Of these,
59,713 are eligible, 5,106 low volume, 42,745 inactive and 57,226 insufficient history.
Totals reconcile to 880,503 successful payments and VND 325,184,120,000 revenue.
CLOSED/SUSPENDED merchant dates remain in the reconciliation data and are excluded
from behavioral scoring. POS reconciliation exceptions retain their own eligibility.

The alert source contains 5,761 daily signals, including 433 POS exceptions. Grouping
consecutive days produces 5,008 incidents. Raw daily evidence remains separately
available through the anomalies endpoint. Alert IDs are deterministic for merchant,
signal, first date and policy version. A late-data revision rebuilds the full feature
window and creates a new published run, preserving previous results.

K-Means evaluates k=3..6 and seeds 42/43. Profiles describe original observed values,
excluding nulls while retaining real zeros. Feature support counts are saved. Peers
are members of the assigned behavior cluster at the published snapshot. Filtering a
page never retrains or reassigns clusters. Cluster scores describe structure, not
predictive accuracy or creditworthiness.

## Model decisions

Anomaly train/validation/holdout dates are derived from the source window. For this
window training ends October 31, validation ends November 21 and final holdout spans
November 24–30. The scaler is fit only on training data. Merchant IDs and PII are
excluded from all model vectors. Null flags preserve the distinction between missing
ratios and numerical zero in the anomaly vector.

The controlled evaluation has seven feature-level scenarios covering revenue decrease
and increase, transaction decrease and increase, failed-rate/refund spikes and activity
gaps. Each scenario uses 100 controls, 30 injected cases and a top-20 review budget.
Validation and holdout use different seeds. Reports include volume strata and alerts
on synthetic controls. These perturb aggregate features and do not establish fraud
precision or replay raw payments. Twenty real-data alert samples are checked against
independent pinned Gold aggregation SQL. This is an automated evidence review, without
human fraud labels.

The Dense Autoencoder has architecture 9 → 16 → 4 → 16 → 9. It uses Adam, chronological
validation loss, patience 8, at most 80 epochs and seeds 42/43. Shared fixture scores and
seed stability do not support promoting it. Its artifacts and results are retained.
The worker measured approximately 566–576 MiB peak RSS after scope-limited loading.

Forecasting compares a weekly seasonal naïve baseline with damped-trend additive ETS.
Three temporal validation origins select ETS only after at least a 5% validation MAE
improvement. Final holdout results are reported separately. MCC forecasts additionally
require full coverage, at least 3,000 successful historical payments, validation gain
and no holdout regression against seasonal naïve. The system revenue holdout WAPE was
approximately 1.86% for ETS versus 2.81% for seasonal naïve. Transaction-count WAPE was
approximately 0.59% versus 1.29%. Results apply to this synthetic window.

HistGradientBoosting is gated out with only 47 lagged daily samples against the initial
100-sample threshold. LSTM/N-BEATS are deferred under the plan's data-eligibility gate.
Prediction intervals are omitted because interval calibration has not been established.

## Run the pipeline

Run from the repository root, on the machine that runs the stack. MinIO, the catalog and Trino must be
running. The Airflow container only has to exist: the launcher takes its image and storage account from there.

```bash
tools/insights/run_airflow.sh
```

It publishes to the lakehouse of that stack and activates the new run on the dashboard. `INSIGHTS_P6_SESSION`
points it at a sealed isolated stack instead, `INSIGHTS_AIRFLOW_IMAGE` at another image.

**Each run uses the newest 61 days**, the window the features, evaluation and memory limits were sized for.
A longer history in the lakehouse does not change the result.

**The window ends on the newest complete day.** Late payments arrive one day later, so the newest loaded day is
normally still waiting for them and is left out. If more than that one day is incomplete, `readiness` stops.

To recompute a past window, name its last day. Newer data in the lakehouse is then noted instead of blocking:

```bash
tools/insights/run_airflow.sh --end 2026-11-30
```

The first run installs the pinned ML packages into `.insights-local/airflow-venv`, using the Python of the
Airflow image. The host only needs Python 3.11 to start the launcher.

The launcher creates an isolated metadata database and logs, caps the container at two
CPUs and 1,536 MiB and executes two finite DAG runs for acceptance. It does not start
or modify another scheduler. The container joins the stack's Compose network, because the
catalog hands out the storage address `minio:9000`, which only resolves there.

Storage credentials reach the container as environment variables. The launcher does not
print them, put them on a command line or write them to a file. A read-only passwd mapping
makes the host UID usable by Java/Spark without changing image users or host ownership.

Airflow runs `readiness → features → train → evaluate → score → publish → verify`.
All stages are finite. The DAG allows one active run and one active task with bounded
retries. The seven tasks were executed successfully twice. Repeating the same input
and implementation reuses immutable artifacts and the same published run.

## Run after every nightly load

`merchant_insights_dag` runs in the stack's own Airflow and stays paused until you turn it on. Run
`run_airflow.sh` once first, which installs the ML packages, then:

```bash
docker compose --env-file docker/.env -f docker/docker-compose.yml exec airflow-scheduler \
  airflow dags unpause merchant_insights_dag
```

`daily_pipeline_dag` signals the three Gold assets in its `gold_settled` task, after the day passed its checks and
only when no further day is waiting. Signalling earlier would let Insights read tables that are still changing.
Outputs go to `artifacts/insights`.

Turning it on moves the dashboard to the newest window every night. Leave it off to keep a chosen window.

Checked on 2026-12-31 on a copy of the full-year stack: a persistent scheduler reacted to the three asset events and
finished all seven tasks in 105 seconds. The scheduler container peaked at 1,320 of its 2,000 MiB. The events were
emitted by hand. A whole night, from the 01:00 load to the new run, has not been observed.

## Storage, publication and recovery

The launcher writes to the ignored `.insights-local/`, the scheduled DAG to `artifacts/insights`. `paths.json` in
each output folder identifies the current feature and model directories. A verified run deletes the features of
older inputs, about 240 MB each; models and published results stay. Training, evaluation and scoring have
separate artifacts and checksums. Readiness and final verification pin all seven Gold
tables plus relevant Silver inputs. No source, Bronze, Silver, Gold, CDC offset, slot
or checkpoint writes are part of these jobs.

Results use dedicated `lakehouse.ml.insight_results`, `insight_runs` and
`insight_activations` tables. A finite Spark job writes the result rows in one atomic
Iceberg append after removing only that unpublished run's previous staging rows.
Counts and source snapshots are checked before the run manifest and activation are
committed. Partial results remain invisible through serving views. A lock in each output
folder prevents concurrent writers to it. Do not start the launcher while the scheduled DAG runs. Retry after a manifest/activation
interruption verifies existing counts and completes the activation without reinserting
scores. Model rollback changes only the active published run ID.

A SQL-VALUES bulk publisher exhausted Trino's 1 GiB JVM heap during acceptance. Trino
was restarted without resetting volumes or source data. The publisher was replaced by
the Spark batch writer and successful acceptance was rerun. Only the much smaller run
manifest and activation metadata are written through Trino SQL.

The SELECT-only API reads `v_insights_runs` and `v_insights_results`, pins a published
run per response and exposes freshness, model version and publication time. Queries
have an eight-second timeout, 50-row pages, an allowlisted sort order and two-second
cache/single-flight coordination. The heatmap is bounded to 12 merchants × 14 days.
Direct dashboard reads of ML backing tables and Silver remain denied.

After source changes, old runs become stale, including when dimensions change.
Scoring a new fingerprint recomputes rolling-window dependencies and publishes a new
revision. Historical runs, models and published results remain available for audit and rollback.

## Dashboard and verification

```bash
.venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 8096
cd frontend
API_INTERNAL_URL=http://127.0.0.1:8096 npm run dev -- --port 8097
```

Production preview at port 8097 uses a build made with the same API origin. Dashboard
features include Overview review count, translated severity/reasons, dated incidents,
merchant history with anomaly markers, bounded heatmap, cluster size/revenue charts,
median/IQR tables, cluster peers, scatter zoom/export, server sorting, page CSV exports
and seven-day forecast charts with origin and holdout comparisons. Existing chart
zoom, CSV/SVG/PNG downloads and filter collapse remain available. Default forecast
selection is system revenue. The snapshot date stays explicit for historical data.

The Alert Center exposes visible navigation for Cảnh báo, Phân nhóm, Dự báo and
Đánh giá model. Direct links use `/insights?view=evaluation` (or `alerts`, `segments`,
`forecasts`) and survive reload/back navigation. The model evaluation view reads
`/api/insights/evaluation?run_id=…` from the same published manifest as the other
insights, without loading local artifacts or retraining models. Its scope is the
whole run and is independent of merchant/MCC filters.

Evaluation charts compare baseline, Isolation Forest and Autoencoder macro-average
Precision@20 on validation/holdout and per-scenario Precision@20 or Recall@20.
Both Autoencoder seeds have validation reconstruction MSE curves, epoch counts and
best checkpoint loss. Top-20 seed Jaccard, architecture, chronological split counts
and serving status accompany the charts. These are controlled feature-level fixture
results on synthetic data, not fraud accuracy estimates. A legacy published run
without evaluation fields shows an explicit empty state. The default published
Autoencoder remains an offline experiment and the baseline continues serving.

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_insights.py' -v
.insights-local/venv/bin/python -m unittest discover -s tests -p 'test_insights_models.py' -v
.venv/bin/python -m unittest discover -s tests -p 'test_dashboard*.py'
.venv/bin/python -m tools.insights.verify_runtime --rollback-probe
cd frontend
npm run test:unit
npm run typecheck
npm run lint
node tests/insights-live.mjs
node tests/insights-complete-live.mjs
node tests/insights-model-live.mjs
```

The lightweight test environment deliberately skips the ML test module. Its tests run
separately under the isolated ML dependencies. Unit tests, isolated Airflow/Spark
integration, real API/ACL/rollback checks and browser tests are reported separately.
See `evidence/completion-runtime.json`, `evidence/completion-browser.json` and
`evidence/airflow-complete.json`. This is a single-host synthetic demo without a
production SLA, verified fraud labels or knowledge-time historical reconstruction.

## Dashboard analysis improvements

Business dashboards now expose chart metric controls independently of KPI help,
previous-period comparison (equal-length preceding dates, gated by coverage), refund
trends, scope-wide merchant leaders, regional growth and POS exception-only bars.
Overview previews ten rows and links to the full report. Merchant 360 keeps six
primary metrics and collapses supporting metrics. Shared chart downloads use a menu;
axes show units and categorical leader charts use horizontal bars.

The Insights cohort endpoint returns at most 5,000 published segment assignments
and refuses an oversized cohort. Heatmaps prioritize merchants with signal days in
the final 14 snapshot days. Alert trends count distinct merchants per day/severity
(a merchant may appear under multiple severities). Incident investigation opens a
native dialog with merchant history and personal status, owner and notes. Model
training details are collapsed; forecasts mark their origin and overlay future
observations from serving daily data when those dates become available. Source
changes still mark the old run stale.

Watchlists and incident handling are browser-local personal features, not a shared
team workflow. The global personal workspace and saved-filter UI were removed to
keep report headers compact. The Insights review count is integrated into the
Overview attention panel. No server-side case write API or shared user
identity is introduced. Clearing browser storage removes these personal entries.
A read-only API/Trino/CDC status endpoint remains available to operators.

Business CSV export reads up to 50,000 filtered rows, checks the Gold freshness token
before/after, and fails instead of delivering a partial file if data changes or the
120-second budget expires. Insight exports pin every page to one published run.
Tests: `node frontend/tests/dashboard-upgrade-live.mjs` from an environment where
Playwright dependencies resolve (normally run from frontend as `node tests/dashboard-upgrade-live.mjs`).
