# Streaming operations and recovery contract

Scope: local single-host MerchantPulse streaming demo, PostgreSQL payment transactions
through Debezium/Kafka into CDC Bronze/state/Silver. Batch and Gold/dashboard remain
independent. No HA, automated alerts, full-history import, ML or CI/CD is included.
Version publication and measured acceptance are recorded separately in ACCEPTANCE.md.
For full batch startup use `up -d` then `tools/acceptance/wait_ready.py` on the generated
P6 session. Compose `up --wait` may return nonzero for an initialization service that
has already completed with exit 0; the explicit readiness gate checks all eleven
healthy services and all four successful one-shots. Preserve the original startup log.

## Build and independent startup

All upstream images are digest pinned in Dockerfiles/Compose and
`docker/images.lock.json`; Python constraints retain the accepted dependency set.
Six batch JARs and four Kafka JARs have mandatory SHA256 checks. Custom images are
local build outputs with version tags; record their immutable image IDs with each
acceptance/backup. These are version/checksum locks, not bit-for-bit OS package snapshots.

From a clean committed clone, build Spark before Airflow/streaming:

```bash
docker build --no-cache -t merchant-spark:3.5.0-py311-v0.2.0 docker/spark
docker build --no-cache -t merchant-airflow:2.10.0-py311-v0.2.0 docker/airflow
docker build --no-cache -t merchant-stream:3.5.0-kafka3.4.1-iceberg1.4.3-v0.2.0 docker/streaming
docker compose --env-file docker/.env -f docker/docker-compose.yml build --no-cache minio mc sftp trino data-generator
```

For simultaneous acceptance on the same daemon, use unique output tags and
`--build-arg SPARK_IMAGE=YOUR_SPARK_TAG` for Airflow/streaming. Do not overwrite
images used by a retained baseline. P9 `init --images FILE.json` accepts only
spark/minio/mc overrides for isolated builds. `tools/acceptance/p6.py init` generates
independent batch image tags, loopback ports and credentials as documented for v0.1.0.

Keep `COMPOSE_PROFILES=lakehouse,batch`. Default batch startup has no dependency on
Kafka, Connect or a stream. For a new batch installation follow
`release/v0.1.0/README.md`; for a retained baseline use the explicit read-only service
resume list in `tools/cdc/README.md`. Never bootstrap/seed an existing installation.

For streaming demo start/stop/replay/reset follow `tools/cdc/README.md`. Resume uses
the same source slot, Kafka topic UUID, Connect offsets, state and Spark checkpoint.
A retention gap before either the initial offset or last committed checkpoint is
rejected before sink setup. Never choose latest, edit a checkpoint, recreate a slot,
or delete a marker/state table to make a failed query green.

## Writer handoff and monitoring

One writer owns `silver.fact_payment_txn` at a time. Before batch -> stream, pause
scheduled/manual fact jobs, verify none active, compare source/Silver and the sealed
cutover, then start the retained consumer. Before stream -> batch, freeze relevant
source writers, trace until committed offset equals broker end, stop consumer and
verify it has exited; run batch against a current, reconciled Bronze input. Never
replay stale batch Bronze over CDC updates, date moves or delete markers. After batch
finishes, reconcile all IDs/source fields and resume the same checkpoint. The batch
job does not share the stream's POSIX lock: scheduling exclusion is mandatory.

The manual release handoff drill executes the actual batch FactMergeJob/YAML on a
fresh source snapshot in an isolated catalog, using the batch image with no Kafka
JARs, then resumes streaming and verifies a new event and preserved query ID.

During every demo run, inspect `p9_demo status`, `p9_demo wal`, Kafka end versus
committed checkpoint, `P8_BATCH`/`P8_PROGRESS`, container exits/OOM, free disk and RAM.
Stop source writers and investigate if: parse errors >0; consumer not RUNNING;
slot missing/invalid; retained WAL >=256 MiB or safe WAL <512 MiB; lag grows across
three triggers or fails to drain; commit failures; RAM <3 GiB or disk <30 GiB.
The slot cap is 1 GiB; exceeding it can invalidate the slot. Kafka retention is
72 hours/1 GiB per data partition, subject to segments: a row-rate SLA is not implied.
Cold callbacks can exceed the 30-second trigger; evaluate sustained lag, not one
startup duration. Monitoring is operator-run; there is no background alert service.

## Coordinated offline recovery point

Only `merchantpulse_p9_demo_*` projects with matching session/ownership labels are
supported by the shipped backup helper. It never operates on the batch baseline.
Declare all source writers frozen. The helper stops consumer, records Kafka end,
checkpoint and source fingerprint, stops Connect/broker/source/catalog/object store,
verifies every volume has no running attachment, then archives all eight volumes:
source (including WAL/slot), Kafka (including Connect offsets), sink/checkpoint,
catalog PostgreSQL, objects, and Connect config/data/logs. Archives and configuration
are SHA256 checked; incomplete/corrupt sets are rejected before restore mutations.

Unconsumed Kafka events are deliberately allowed in a recovery point; they resume
from the saved checkpoint. This is not a cross-service online transaction or a live
PostgreSQL directory copy. Do not take individual in-place volume backups while writers run.

```bash
python3.11 -m tools.cdc.recovery backup --writers-frozen \
  --session artifacts/p9/demo/session.json --backup artifacts/p9/backup-001
python3.11 -m tools.cdc.recovery restore --backup artifacts/p9/backup-001 \
  --session artifacts/p9/restored-001/session.json --project merchantpulse_p9_demo_restored_001
python3.11 -m tools.cdc.p9_demo start --session artifacts/p9/restored-001/session.json
python3.11 -m tools.cdc.p9_demo trace --session artifacts/p9/restored-001/session.json
```

Restore records the backup's code commit and requires identical ETL/schema hashes
and original image IDs. Documentation/operator-only fixes may change the commit;
runtime contract changes require a separately reviewed migration. Choose a fresh
project/session with no namespace/volume collision. All eight volumes are restored
together, including source LSN/slot, Kafka UUID and state tombstones. Validate source
fingerprint, all source fields versus Silver, raw Kafka/Bronze hashes, unique
IDs/offsets and committed end offset before releasing writers. Keep failed projects
and original archives until acceptance, then use only the guarded P9 test reset.

Backup before any replay/maintenance experiment, and at each frozen demo checkpoint.
Keep at least two successful generations for seven days. Copy the complete checked
bundle, configuration and saved images to independent storage for host/disk-loss
protection; a same-disk archive alone cannot provide that protection. This release
drills fresh-project restore on the same host, not an actual host/disk failure.
RPO covers the frozen recovery point, including its Kafka backlog; writes after the
latest recoverable archive are outside this guarantee. No unmeasured RTO is promised.

If Kafka retention has removed data or the source slot is lost, freeze writers,
preserve the failed environment, and restore the complete matching recovery set to
a new project. If the archive lacks subsequent writes, reconcile that gap from
retained raw CDC/another verified source of change history before advancing.
Current source snapshots alone cannot reconstruct arbitrary past updates/deletes.
An unavailable change history means continuity cannot be claimed: stop and plan a
new explicit cutover/import with a declared gap. Never silently skip missing data.

The destructive release drill deletes a real Kafka range with two unconsumed rows,
verifies fail-closed startup, and restores those events from the coordinated set.
It separately drops a slot on a sacrificial restored project, verifies refusal to
recreate it, then restores again into another new project. No baseline data is reset.

## Maintenance horizon

No automatic snapshot, checkpoint, raw CDC or tombstone expiry is enabled.
Keep CDC state/delete markers for the entire supported replay history; never purge
them merely to save disk. Bronze remains logically/raw append-only; this release
does not compact Bronze or rewrite its audit history.

With all writers stopped and a verified backup, compact Silver small files using
Iceberg `rewrite_data_files`; compare all columns/IDs/amount and source reconciliation
before returning ownership. Acceptance runs this procedure and an orphan dry run.
Never delete an orphan based only on a filename or an interrupted commit.

For a later reviewed expiry operation, retain snapshots for at least seven days and
at least ten snapshots, longer than the oldest supported replay/rollback/reader.
Extend that horizon if a checkpoint or recovery generation still needs older data.
First run `remove_orphan_files` with `dry_run => true`; actual deletion must use an
age >=7 days and exceed the longest writer/reader/retry window. Review object paths,
outstanding commits and backup restorability. This release performs no destructive
snapshot/orphan/delete-state expiry; bounded local demos retain data and inspect disk.

Primary references: [Debezium PostgreSQL 3.0](https://debezium.io/documentation/reference/3.0/connectors/postgresql.html)
and [Iceberg maintenance](https://iceberg.apache.org/docs/1.4.1/maintenance/).
The seven-day horizon and offline eight-volume procedure above are this project's
operator policy, not upstream durability/HA guarantees.
