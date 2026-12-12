# Changelog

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
