# Streaming release acceptance — 13 December 2026

> Record of tag `v0.2.0`. Commands and paths use the names of that tag; see the [current names](../README.md#tên-cũ-và-tên-mới).

**Manual gates passed for the local single-host demo.** Test code ends at
`ba0799cd1e10136e980e0aa2dcb5fcf4acc6ea74`; the independent cold batch run used
`72c074be7095869c7bbb70c888b20e079813d701`. Later changes normalize the trace
verifier and configure the isolated maintenance inspector; batch ETL is unchanged.
Publication follows Gitflow after acceptance. Main/tag/PR refs identify the actual
release commits; no tag is created before the release is merged into main.

## Evidence and results

| Gate | Observed result |
| --- | --- |
| Dependency pinning | Twelve upstream image refs locked by digest; eight custom output tags include v0.2.0 and keep baseline aliases separate. Six batch and four Kafka JARs verify SHA256. Airflow/Spark/generator Python constraints pin accepted versions. |
| Cold build | Spark, stream, Airflow, generator, MinIO, mc, SFTP and Trino built with `--no-cache`, using unique acceptance tags. Airflow and fresh dashboard venv pass pip check. Image IDs are recorded in evidence. OS package repositories are not a bit-for-bit snapshot. |
| Default profile | Fifteen batch services, no Kafka/Connect/consumer and no dependency on them. Streaming remains optional. |
| Fresh batch bootstrap | New source/catalog/object volumes, credentials, network and loopback ports. 11 healthy services and four successful one-shots. Seed: 3,976,919 transactions / 1,457,648,385,000.00 VND and 668 SFTP files. |
| Fresh batch integration | `ops_create_tables_dag`, `bronze_core_dag`, and batch window 29–30 November passed; **86 quality checks**, serving and four actual dashboard HTTP endpoints passed. Source totals/daily metrics/flags and every SFTP checksum preserved; DAGs paused after completion. |
| Retained batch baseline | Cold Spark has no Kafka source JAR and computes 499500; reads 920,963 unique Silver IDs / 339,592,729,000.00 VND. Cold Trino plus fresh dashboard venv pass **213 API/SQL parity checks** and four actual HTTP endpoints. Source fingerprint, source slot LSN and complete Silver/seven Gold snapshot histories preserved. |
| Daemon load | **2,048 transactions**, 16 bursts of 128, 15-second interval, 225.09 seconds between first/last producer samples; committed progress first drained in **244.69 seconds** from the first sample. Final lag 0, raw hashes/source fields/Silver equal; no duplicate IDs/offsets or parse errors. This is a bounded fixture, not an SLA. |
| Writer handoff | Drain/stop stream → actual FactMergeJob and payment YAML using the Kafka-free cold batch image → resume same stream/checkpoint and ingest one more transaction. 2,048 → 2,049 IDs; query ID preserved. No concurrent Silver writer. |
| Maintenance | Actual Silver compaction rewrote one file and preserved all columns; independent trace/source reconciliation passed. Orphan inspection was dry-run only. No snapshot/orphan/tombstone expiry. |
| Coordinated backup | Eight quiescent volumes archived together with checksums/configuration and runtime contract hashes. Recovery point deliberately includes **two unconsumed Kafka events**: source/broker end 2,051, checkpoint 2,049. |
| Kafka retention-loss injection | DeleteRecords advanced the actual log start to 2,051; consumer refused saved offset 2,049 before sink setup. This simulates retention loss without waiting 72 hours. |
| First restore | Restore all eight archives to a fresh labelled namespace; 2,051 source/Kafka/Bronze/Silver records matched, lag 0, original query ID preserved. |
| Slot-loss injection and second restore | Drop slot only on the sacrificial restored project; resume refused to recreate it. Restore the same complete recovery set to another fresh project; **2,051 rows / 3,419.63 VND**, all source fingerprints/raw hashes matched, lag 0. |
| WAL | Bounded sampling captured reserved/active slots and the deliberate missing-slot state. Example restored slot: retained 49,456 bytes, safe WAL 1,079,600,984 bytes. These are samples, not outage peaks. |
| Reset | Current runtime rejected baseline-name confirmation before mutation; eight test volumes preserved. Earlier P9 evidence includes actual guarded reset of eight test volumes and baseline preservation. |
| Static/unit/security | **53 tests**: P4 6, dashboard 5, P6 6, P7 10, P8 11, P9 9, recovery 6. 116 Python files parse, scoped Ruff and diff checks pass. Gitleaks tracked-tree/history scans found zero leaks. No new CI workflow. |

Evidence summary and checksums are in `evidence/`. Raw reports/logs, manifests,
archives and row-level traces remain under ignored `artifacts/release/` and
`artifacts/p9/` in the acceptance checkout
(`merchantpulse-v020-remediation-20261213`). Fresh batch evidence is retained separately in
`v020-batch3-session-20261213/evidence/`. Both folders exist only on the acceptance machine.
No generated source data, checkpoint, archive, volume or credential is committed.

The original v0.1.0 annotated object remains `d49f946cacba72b4cce21504c4b43f8df3764053`,
commit `35e5baf013f492b9deb35af3df784d2b5c2b453f`, tree
`7104bda54cb6cba1f2a4226506ff7a8a1aa3bd2f`. Its release files are unchanged.
Retained source has 3,976,921 rows including two P7 probes; the source slot's restart
and confirmed LSN remain `0/E14FA9F0`. All test/baseline services are stopped after
acceptance, with volumes, failed recovery environments and archives retained.

## Manual commands

Build/start commands and the backup/maintenance horizon are in OPERATIONS.md.
The following are operator-invoked tools, not CI/CD or scheduled services:

```bash
python3.11 -m unittest tests.test_operations tests.test_cdc -v
.venv/bin/python -m unittest discover -s tests -p test_dashboard.py -v
python3.11 -m tools.cdc.p9_demo init --project merchantpulse_p9_demo_NEW --images IMAGE_OVERRIDES.json
python3.11 -m tools.cdc.p9_demo start
python3.11 -m tools.cdc.release_drill workload --session artifacts/p9/demo/session.json
# After a verifier fix, retain all emitted rows and use workload-check, never reload/reset.
python3.11 -m tools.cdc.release_drill workload-check --session artifacts/p9/demo/session.json
python3.11 -m tools.cdc.release_drill handoff --session artifacts/p9/demo/session.json --batch-image YOUR_COLD_BATCH_IMAGE
python3.11 -m tools.cdc.release_drill recovery --session artifacts/p9/demo/session.json
python3.11 -m tools.cdc.p9_demo wal
```

The destructive recovery command is restricted to the labelled isolated P9 test
namespace; it preserves the failed instances and restores into fresh namespaces.
Use `tools/acceptance/p6.py` with a new session/project for fresh batch acceptance.
The window bootstrap/reproduction is documented in v0.1.0; v0.2.0 startup uses
`up -d`, then the explicit `wait_ready.py` gate for successful one-shots.

Failures found and corrected are retained in raw logs: duplicated loopback binding
in the acceptance helper; missing PySpark distribution metadata for pip check;
money display-scale comparison in trace; missing Hadoop s3 scheme for the fixture's
orphan inspector; permissions on an ephemeral Trino observer tmpfs. No failed-state
reset or offset edit was used to produce a pass.

## Boundaries

One broker/RF1, one Silver writer, manual monitoring and quiescent backup. Recovery
covers the frozen point and its backlog; later unbacked writes are excluded. Both
fresh restores ran on the same host; actual host/disk loss and off-host retention
are not tested. The daemon load does not establish sustained production capacity
or heavy concurrent batch throughput. Commits remain independent across Bronze,
state, Silver and checkpoint; retry safety does not imply cross-table atomicity.

The new cold batch run covers a two-day window; the original 61-day baseline was
verified read-only, not rebuilt again in full. The difference between 920,894 event-
date baseline transactions and 920,963 Silver IDs is 69 late September arrivals.
3,055,956 pre-cutover source rows remain outside the released ingestion scope.
Gold/serving/dashboard remain batch. No full-history/master reconstruction, ML/DL,
CI/CD, HA or automatic destructive maintenance is added.
