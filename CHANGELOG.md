# Changelog

## Unreleased — data model

- [docs/data_model.md](docs/data_model.md) shows how the tables relate, from the three source systems to Gold: ERDs, keys, history and the reasons for the design.
- The mentor review deck has a data model slide after the architecture and a source ERD as appendix G.

## Unreleased — clone and setup

- [docs/how_to_run.md](docs/how_to_run.md) is now the one installation guide, from `git clone` to an open dashboard. It uses the loading tools that passed acceptance. Daily operation moved to [docs/operations.md](docs/operations.md), and the DAG-by-DAG walkthrough to [docs/runbooks/dag_by_dag.md](docs/runbooks/dag_by_dag.md).
- Files are named after what they do instead of the phase that added them. [release/README.md](release/README.md) maps old names to new ones and says which milestones are tagged. No table, container, volume or Compose project was renamed.
- Security: isolated acceptance stacks generate their own Airflow JWT secret. They used the published sample value before.
- Tests check every relative link and heading in the documents, every sample secret, and that no document contains a personal path.
- Evidence files moved from `tools/cdc` and `frontend` to `release`. Seven superseded Insights records and four internal notes left the repository. The local path in one v0.1.0 evidence file was shortened and its checksum updated.

## Unreleased — Insights on the current stack

`tools/insights/run_airflow.sh` works again. It had stopped when Airflow 3.4 and Lakekeeper arrived, and when the lakehouse grew to a full year.

- The launcher takes its image and storage account from the stack's own Airflow container and joins its Compose network, so it needs no port, image or credential settings.
- Each run uses the newest 61 complete days. A full year exceeded the extraction limit, and the newest day, which waits for its late payments, used to block every run on a stack that loads nightly. `--end` recomputes a past window.
- `merchant_insights_dag` runs in the stack's own scheduler. `daily_pipeline_dag` now signals Insights once, after the day passed its checks, instead of while later tables were still being written. The DAG stays paused by default.
- The CDC source trial (`tools.cdc.realtime airflow`) uses the current Airflow image, and its repeated batch is a real retry again.
- The ML packages are installed with the Python of the Airflow image, in `.insights-local/airflow-venv`. `INSIGHTS_ENVIRONMENT`, `INSIGHTS_S3_ENDPOINT` for the launcher and its fixed ports are gone.

## Unreleased — full year of data

Loading all 334 days exposed limits that 61 days did not. Recreate Trino to apply them: `docker compose up -d trino`.

- Trino gets a 1024 MiB heap in a 2560 MiB container, forgets finished queries after a minute and restarts after a crash. The old 1800 MiB limit stopped it during reconciliation and dashboard use. See the [measurements](release/v1.0.0/STATUS.md).
- The nightly key check counts large tables in parts. Same totals, about 25 seconds longer, and its memory no longer grows with the data.
- Monitoring now follows `daily_pipeline_dag` and every other scheduled DAG. A normal open day no longer raises `BatchCoverageIncomplete`, and `MONITOR_CDC_ENABLED=0` turns off the CDC checks on a stack without CDC.
- Monitoring passed a 24-hour run on the full-year stack. See the [results and limits](release/v1.0.0/STATUS.md#giám-sát-24-giờ).
- A busy dashboard no longer makes monitoring alerts end and start again. API probes wait 8 seconds instead of 3, alerts outlast a missed probe by two minutes, and a failed slow probe retries at the next scrape. `SourceProbeFailed` waits 2 minutes instead of 30 seconds, so shorter outages no longer raise it.
- **`./start.sh` requires a login.** Create the first account with `.venv/bin/python -m dashboard.auth add NAME --role operator`. `MP_DASHBOARD_LOGIN=0`, or running Flask directly, opens the dashboard without a login for browsers on the same machine only.
- The dashboard period filter lists the whole year. It used to stop at the newest 200 periods.
- `./start.sh batch` and `./start.sh all` now start the Airflow scheduler and DAG processor too. Before, the nightly pipeline stayed off after a reboot until they were started by hand. A run missed while the machine was off starts right away. The batch group now needs about 15.7 GiB of available memory from a full stop, up from 13.1.

## Unreleased — upgrades

**Existing installations need two new variables and one-time steps; see [upgrade steps](docs/operations.md#nâng-cấp-từ-bản-trước).** Table contents do not change.

- Airflow 3.4.1 replaces 2.10.0. The Airflow image no longer contains packages with known vulnerabilities, and CI now blocks new ones.
- Spark 3.5.10 with Iceberg 1.7.2. The two move together: newer Spark crashes on older Iceberg.
- Lakekeeper replaces the sample Iceberg REST server. Tables are registered in place; views are recreated from their current definition.
- `tools/backup.py` makes encrypted off-machine backups and restores them into an empty stack.
- `gold_refresh_changes_dag` carries CDC corrections of past days into Gold. Paused by default.
- The daily pipeline checks the published KPI thresholds, sends one message and opens dashboard cases.

## Unreleased — performance

- `daily_pipeline_dag` runs in four Spark sessions instead of twenty-nine, and the fact MERGE names its partition days. Same table contents; see the [measurements](release/v1.0.0/PERFORMANCE.md).

## Unreleased — v1.0 completion

Report corrections. Gold computed before these fixes must be recomputed for the affected days.

- The MCC ranking compares with the previous period inside the same industry. A merchant that changed industry has no previous rank.
- `dim_store` updates a renamed store in place and opens a new version when its merchant changes.
- Payments that arrive days late trigger a recompute of exactly the transaction days they belong to, in Silver and in the dependent Gold reports.
- Rerunning `fact_pos_recon` no longer duplicates rows.
- Reports without dates use the newest month in Gold instead of November 2026.

Operation.

- `daily_pipeline_dag` runs one data day from source to reconciliation and freshness, resumes an unfinished day, then moves to the next one. Tasks retry twice, a final failure sends an alert and writes the `F` flag.
- `data_freshness_dag` alerts at 08:00 when Gold is behind.
- GitHub Actions runs ruff, Python and Spark data tests, DAG imports, pip-audit and the full frontend checks on every pull request.

Security. **Existing installations need new variables in `docker/.env`; see [upgrade steps](docs/operations.md#nâng-cấp-từ-bản-trước).**

- All published ports bind to 127.0.0.1. Flask 3.1.3 and Werkzeug 3.1.9.
- The dashboard has accounts with viewer and operator roles. Case history records the signed-in user.
- Trino denies by default and grants access per role. User names are not authenticated yet.
- Airflow, the Iceberg catalog, ETL and Trino each use their own Postgres or MinIO account. SFTP clients verify a pinned host key.

Repository.

- Released under the [MIT license](LICENSE).
- Rewrote the README with a project overview and demo guide, then reorganised it into 15 parts with curated docs (#26, #27).
- Merged 35 Python test modules into 11 and moved the CDC fixtures into `tests/` (#28, #29).
- Added a read-only Kafka UI for CDC demos (#30).

## Unreleased — Final demo

- Added scoped local stop and restart commands, isolated batch-to-Insights acceptance, CDC startup checks and the [F1–F8 presentation kit](release/v1.0.0/final/README.md).

## Unreleased — V1 acceptance

- Added read-only daily reconciliation, API and browser failure checks, [candidate evidence and the mentor demo](release/v1.0.0/README.md). The separate experimental CDC path remains opt-in.

## Unreleased — D2

- Added [shared local case history and versioned KPI previews](frontend/ALERT_WORKFLOW.md) without changing analytics tables.

## Unreleased — P2-C

- Reduced CSV pagination queries and redundant cache copies. Added [bounded Spark and dashboard benchmarks](release/v0.8.0/BENCHMARK.md).

## Unreleased — P2-A

- Added the [Insights publication gate and lineage drill](release/v0.6.0/DATA_QUALITY.md), versioned payment contract and KPI verification queries.

## Unreleased — sandbox experiments

- Added [P1-B active-source verification](release/v0.5.0/STREAMING.md) with rolling payment windows, checkpoint retries and local API/browser measurements.

## Unreleased — v0.3.0 candidate

- Integrated the Next.js dashboard with the Flask API, interactive reports, merchant comparison, regional drill-down, chart exports and snapshot-aware caching.
- Added isolated P10 payment analytics for Overview, Sales and Merchants. The 5/15/60-minute projections remain separate from batch Gold.
- Added merchant alerts, peer groups, seven-day forecasts and offline model evaluation. Investigation notes remain local to the browser.
- Added [isolated acceptance checks](release/v0.3.0/INTEGRATION.md) for payment duplicates, idle CDC windows, dataset scheduling and repeated Insights publication.
- Added a [dashboard freshness center and route-local saved filters](frontend/FILTERS_AND_FRESHNESS.md), URL-bound CDC pagination and Insights scope, with read-only validation against retained data.
- Added an [optional P1-A monitoring profile](tools/monitoring/README.md), provisioned Prometheus/Grafana dashboards, local alerts and read-only pipeline probes.

See the [candidate scope and outstanding acceptance checks](release/v0.3.0/README.md). No release tag has been assigned to this candidate.

## v0.2.0 — 2026-12-13

Optional PostgreSQL payment CDC via Debezium/Kafka into append-only Iceberg CDC Bronze,
ordered state and Silver, with P9 start/stop/trace/replay/reset operations. Batch and
read-only dashboard remain independently usable; Gold/dashboard still follow batch.

Digest-pinned upstream images, checked JARs, Python constraints and separate release
image aliases make the build inputs explicit. Recovery tools preserve all eight
quiescent volumes and restore into fresh namespaces, rejecting missing slots, lost
Kafka ranges and changed data contracts. Writer handoff and maintenance are manual.

Manual acceptance: eight cold-built custom images, a fresh batch bootstrap/window
with 86 quality checks, 53 unit/contract tests, 213 baseline dashboard API/SQL checks,
and a 2,048-row daemon workload. Two fresh restores recover 2,051 rows including
unconsumed backlog, with lag 0; v0.1.0 and baseline fingerprints/snapshots are preserved.
See [release notes, commands and limits](release/v0.2.0/README.md).

Scope is a local single-host/RF1 demo with one Silver writer and frozen-point recovery.
No full new 61-day backfill rerun, production SLA, HA, Gold CDC refresh, CI/CD or ML/DL.

## v0.1.0 — 2026-12-12

First local batch baseline: isolated Docker Compose sources and Iceberg lakehouse, P3/P4 bounded
batch/retry/history reconciliation and P5 read-only Trino/Flask dashboard with five business tabs.
Spark worker RAM is allocated for two 1g executors; batch execution remains sequential.

P6 passed from a clean checkout and fresh volumes for 1 October–30 November 2026: 61 event days,
920,894 transactions, source amount 339,567,408,000.00 VND. Sealed/replay reconciliation, dashboard
213 SQL checks and real-browser/HTTP/read-only behavior passed. Manual reproduction instructions
and checksummed evidence are in [release/v0.1.0](release/v0.1.0/README.md).

Not accepted in this baseline: all 334 days, master snapshots before 30 November, authenticated/TLS
hosting or concurrent streaming. No CI/CD or CDC is implemented. Tag existence does not authorize CDC.
