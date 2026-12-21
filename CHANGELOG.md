# Changelog

## Unreleased — Final demo

- Added scoped local stop and restart commands, isolated batch-to-Insights acceptance, CDC startup checks and the [F1–F8 presentation kit](release/v1.0.0/final/README.md).

## Unreleased — V1 acceptance

- Added read-only daily reconciliation, API and browser failure checks, [candidate evidence and the mentor demo](release/v1.0.0/README.md). The separate experimental CDC path remains opt-in.

## Unreleased — D2

- Added [shared local case history and versioned KPI previews](frontend/D2.md) without changing analytics tables.

## Unreleased — P2-C

- Reduced CSV pagination queries and redundant cache copies. Added [bounded Spark and dashboard benchmarks](release/v0.8.0/P2-C.md).

## Unreleased — P2-A

- Added the [Insights publication gate and lineage drill](release/v0.6.0/P2-A.md), versioned payment contract and KPI verification queries.

## Unreleased — sandbox experiments

- Added [P1-B active-source verification](release/v0.5.0/P1-B.md) with rolling payment windows, checkpoint retries and local API/browser measurements.

## Unreleased — v0.3.0 candidate

- Integrated the Next.js dashboard with the Flask API, interactive reports, merchant comparison, regional drill-down, chart exports and snapshot-aware caching.
- Added isolated P10 payment analytics for Overview, Sales and Merchants. The 5/15/60-minute projections remain separate from batch Gold.
- Added merchant alerts, peer groups, seven-day forecasts and offline model evaluation. Investigation notes remain local to the browser.
- Added [isolated acceptance checks](release/v0.3.0/P0-04.md) for payment duplicates, idle CDC windows, dataset scheduling and repeated Insights publication.
- Added a [dashboard freshness center and route-local saved filters](frontend/D1.md), URL-bound CDC pagination and Insights scope, with read-only validation against retained data.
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
