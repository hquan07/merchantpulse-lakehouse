# P6 acceptance record — 12 December 2026

## Scope and provenance

Full cold acceptance used clean commit `b81d15cd7c1c32c1b2bebb719b0429ace94042c7`, including the P3/P4/P5
dependency chain and final RAM configuration. No development config, source files, metadata or volumes
were copied into it. Spark and batch images were rebuilt without cache; separate env, image tags,
loopback ports and 7 volumes belonged to `mp_p6_clean_20261212`. The prior development stack/data and
pre-existing local document edits were preserved. The accepted stack was stopped and volumes retained.

The final release packaging adds documentation, selected evidence, manual reproduction helpers and
helper isolation tests. Business ETL/DAG/SQL/dashboard, Spark configuration and Docker build recipes
remain identical to the cold-tested commit; Compose differs only in a documentation comment. Final
candidate checks must verify that equivalence, a clean remote clone, unit/syntax/Compose checks and
read-only SQL parity against the retained accepted data. This is not a second full cold backfill.
The release attaches that final validation separately, with candidate/tree/tag provenance.

## Results

| Gate | Observed result | Evidence |
|---|---|---|
| Fresh startup | 11 healthy services, four one-shots exit 0; 7 isolated volumes | `readiness.json`, `isolation_summary.json` |
| Contracts / syntax | 6 batch + 5 dashboard tests; 85 Python files | `p4_unit_tests.txt`, `dashboard_unit.txt`, `python_syntax.json` |
| Spark/Iceberg regression | SCD2/PIT, retry, empty overwrite, malformed SFTP, salt-plan exclusion, D/W/M passed | `spark_regressions.txt` |
| Daily/retry/older window | 86 / 89 / 82 checks + 3 independent previous-report comparisons; 29 fingerprints unchanged | `windows_summary.json` |
| Orchestration | 5 DagRuns, 22 successful tasks, first attempt; DAGs paused, spark_pool=1 | `final_airflow.json` |
| History and sealed month | 9 <=7-day chunks + 10 weekly refreshes; 24 checks passed | `history_steps.jsonl`, `sealed_november.json` |
| Cross-month/cutoff replay | 2 replay chunks + 6 refreshes; 25 checks; 10 Silver/Gold fingerprints unchanged | `sealed_november_retry.json` |
| Dashboard SQL | 213 checks against real Trino; count/sum, weighted KPI, filters, D/W/M, POS, profile, coverage, ACL | `dashboard_sql_parity.json` |
| Real browser | Five tabs, KPI/filter, freshness, pagination/CSV, empty/error, incomplete comparison | `browser_summary.json`, `overview.png` |
| HTTP/read-only | 200 empty / 503 error / 405 POST / 400 invalid filter; EXPLAIN INSERT denied | `dashboard_http_acl.json` |
| CSV export | Page 2: 9 rows / 4 columns | `csv_check.json` |
| Data preservation | Source count/sum, daily totals, flags and 668 CSV hashes unchanged | `p6_source_preservation.json` |
| Resource/log checks | No cgroup oom_kill; peak sample 8.45 GiB; 53 task logs without generated secrets | `resource_summary.json`, `task_log_secret_scan.json` |

Confirmed Gold has 61 event days: **2026-10-01..2026-11-30**, matching source **920,894 transactions /
339,567,408,000.00 VND** within that scope. This does not assert successful source transactions all equal
revenue; business aggregates use status/type predicates. Source seed has 334 days and 3,976,919 rows;
Gold was not accepted for the other 273 days. Master history before cutoff is not reconstructable from
one snapshot. All claims above are for synthetic local data, not production data or authenticated hosting.

## Evidence handling

Paths in old logs identify the actual acceptance machine and are historical only. New instructions are
repository-relative and generated sessions select their own paths/ports. The committed selection contains
no runtime env, source CSV, database dump, raw credentials or volume. `SHA256SUMS` covers selected evidence;
run `sha256sum -c SHA256SUMS` from `evidence/`. Trailing spaces in the selected Spark transcript were normalized; the original log remains in the local audit archive. `gates.json` records pre-packaging release blockers and is
preserved unchanged; final publication is established by the release PR/tag and attached validation record.
