# P8: Kafka → Iceberg CDC Bronze → Silver

P8 is optional, enabled only by Compose profile `streaming`. It does not refresh
Gold, serving views or dashboard data. Run commands from the repository root.
Keep the batch release `v0.1.0` available independently.

## Boundary and source contract

Review [P7 operations](README.md), sealed `artifacts/p7/cutover.json`, Kafka
retention/offsets, connector task, source slot and `artifacts/p8/reconciliation.json`
before enabling a consumer on the existing lakehouse. Do not rerun credentials or
cutover on the existing source. Do not seed/reseed, drop/advance a slot or delete a
checkpoint/volume. Use `python3.11 tools/cdc/connector.py wal` while source is running.

The consumer starts **partition 0 at offset 0**, the empty-topic boundary sealed
in P7, and rejects initial retention gaps. Restarts use the saved Spark offsets.
The checkpoint manifest binds source, targets, P7 cutover hash and actual Kafka
topic UUID. Topic replacement, additional partitions or changed contracts fail
closed. Preserve state and reconcile instead of silently choosing `latest`.

P7's first live event has LSN **3780073808**, exactly equal to sealed
`lsn_after=0/E14F5950`. PostgreSQL reports the next WAL insertion position:
**include LSN >= lsn_after**. A strict `>` would lose that first transaction.
No snapshot READ or pre-boundary event is admitted into Silver. Source identity
must match `postgresql/cdc/core_db/core/payment_txn`.

The baseline reconciles source ingestion dates `[2026-10-01, 2026-12-02)` against
920,963 Silver transactions, amount 339,592,729,000.00 VND, with zero differences
in IDs and source fields. This includes 69 late-arriving September 30 transactions.
Another **3,055,956** pre-cutover source rows are outside that released batch
scope and remain unimported. This is an explicit scope boundary, not a complete
history claim. A future historical import must enumerate its missing IDs/range,
coordinate the Silver writer and reconcile separately. The two P7 demo probes are
post-cutover fixtures, outside production-like baseline totals.

Although the business contract says append-only (refund is a new row), PostgreSQL
does not enforce that restriction. `data_generator/cli.py::_write_day` even deletes
and reinserts that day's IDs on rerun. The consumer therefore supports `c`, `u`,
`d` and Kafka delete tombstones. Full `after` images supply creates/updates;
delete `before` needs only `txn_id` with default replica identity. Primary-key
changes follow Debezium's delete/tombstone/create sequence. Truncate, READ,
schema drift, invalid money, another currency, missing source metadata and
key/value mismatches are auditable contract errors, never silently dropped.

## Tables, ordering and retry

`lakehouse.bronze_cdc.payment_txn_cdc` is a separate append-only Iceberg v2 table,
partitioned by ingest day. It preserves schema-enabled raw JSON key/value (NULL
value for tombstones), operation, business ID, decoded source fields, source LSN,
txId, source/envelope timestamps, Kafka topic/partition/offset/timestamp, ingest
time and parse error. Decimal bytes are signed big-endian with scale 2;
ZonedTimestamp fields are parsed with timezone, then derived dates/hours use
`Asia/Ho_Chi_Minh`. `cob_dt` follows source `created_at`, as batch does.

A `foreachBatch` callback first appends offsets not already in Bronze. It never
updates/deletes Bronze or writes to `bronze.core_payment_txn`. This anti-join is
safe under the enforced single consumer writer lock on the durable local volume.
Spark's callback session owns all SQL/temp views. The raw table remains the audit
trail even if parsing or a later commit fails.

`bronze_cdc.payment_txn_state` stores the latest enriched fact image, operation,
source LSN and Kafka offset per `txn_id`. Ordering is `(source_lsn, kafka_offset)`
within the one partition and source identity. State retains delete markers so
older replay cannot resurrect a deleted transaction. Full current state for
touched IDs then drives a Silver MERGE **on txn_id alone**, supporting event-date
changes and deletes. Point-in-time SCD2 joins match batch behavior, including
NULL attributes when a dimension version is missing; overlapping versions fail.

Bronze, state, Silver and the Spark checkpoint are **independent commits**. They
are recoverable through retry, not an atomic cross-table transaction. Failure
after any of those Iceberg commits leaves the Kafka batch unacknowledged; restart
the same query/checkpoint to repeat safely. Replayed older payloads consult the
newer persisted state before touching Silver. Never purge delete state to reduce
disk usage. A bad record remains in Bronze and blocks offset advancement until a
reviewed contract fix is deployed; do not skip it or edit the raw audit history.

## Versions and budget

| Component | Pin |
| --- | --- |
| Spark / Scala / Java | 3.5.0 / 2.12.18 / 11.0.20.1, unchanged baseline |
| Iceberg Spark runtime / AWS bundle | 1.4.3, runtime artifact `3.5_2.12` |
| Spark Kafka source / token provider | `3.5.0`, Scala `2.12` |
| Kafka client / commons-pool2 | 3.4.1 / 2.11.1 |
| Kafka broker / Debezium Connect | P7 digest pins 3.9.0 / 3.0.8.Final |
| REST catalog | Existing 1.6.0, tested separately from the 1.4.3 client |

The four additional JARs have fixed SHA256s in
[`kafka-jars.lock`](../../docker/streaming/kafka-jars.lock). The stream image extends
the existing batch image; Kafka dependencies are not added to Spark batch or
Airflow. Existing Spark JARs provide jsr305 3.0.0, lz4 1.8.0, snappy 1.1.10.3,
zstd 1.5.5-4 and SLF4J. No runtime Maven download/`--packages`.
Primary sources: [Spark 3.5.0 Kafka integration](https://spark.apache.org/docs/3.5.0/structured-streaming-kafka-integration.html),
[artifact POM](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.pom),
[Iceberg 1.4.3 streaming](https://iceberg.apache.org/docs/1.4.3/spark-structured-streaming/).

Consumer uses `local[1]`, 768 MiB heap, 2048 MiB container cap, 256 offsets/trigger,
30-second trigger, no host ports. This isolates it from the baseline Spark worker.
Batch + dashboard + Kafka/Connect + consumer caps total **17,488 MiB** (17.078 GiB),
excluding initialization tasks. This cap is not measured consumption or a promise
of safe concurrent heavy batch/backfill on this host.

## Enable, stop, restart

Ensure existing lakehouse services are ready, source writers match the retained
cutover contract, and **no batch/backfill job writes Silver fact while streaming
owns it**. The POSIX lock serializes P8 consumers sharing the checkpoint volume;
the unchanged batch job does not participate in that lock. Freeze scheduled and
manual fact writers for the streaming window. Concurrent batch/stream ownership
and long-running throughput are outside this local acceptance.

1. Build only the optional image:

   ```bash
   docker compose --env-file docker/.env -f docker/docker-compose.yml --profile streaming build payment-txn-stream
   ```

2. Restore existing P7 infrastructure (never repeat first initialization):

   ```bash
   python3.11 tools/cdc/connector.py infra
   python3.11 tools/cdc/connector.py worker
   python3.11 tools/cdc/connector.py status
   python3.11 tools/cdc/connector.py wal
   ```

3. Run `python3.11 -m tools.cdc.baseline_reconcile reconcile` for read-only reconciliation.
   It uses existing local credentials without printing them and binds its result
   to the sealed P7 cutover. Stop if differences or historical gaps are unexpected.
   The checked-in P8 config requires that local evidence before any sink writes.

4. Start only the consumer after the lakehouse is ready:

   ```bash
   docker compose --env-file docker/.env -f docker/docker-compose.yml --profile streaming up -d --no-deps payment-txn-stream
   docker compose --env-file docker/.env -f docker/docker-compose.yml --profile streaming logs -f payment-txn-stream
   ```

5. Stop the consumer gracefully, retain its named volume, then stop P7 if desired:

   ```bash
   docker compose --env-file docker/.env -f docker/docker-compose.yml --profile streaming stop payment-txn-stream
   python3.11 tools/cdc/connector.py stop
   ```

   To resume, restore Kafka/Connect and start the same consumer again. Never remove
   `payment-txn-checkpoints`, `p8-contract.json`, Iceberg CDC state, source slot or
   Kafka offsets. Monitor WAL whenever PostgreSQL is running with Connect stopped.
   To return Silver ownership to batch, drain and stop the consumer first.

Keep `COMPOSE_PROFILES=lakehouse,batch` in the default local environment. Neither
batch nor dashboard depends on the new consumer or on Kafka.

## Verify and inspect

```bash
python3.11 -m unittest tests.test_cdc tests.test_operations -v
python3.11 -m tools.cdc.integration
python3.11 -m tools.cdc.integration_rest
```

Integration creates a fresh timestamped project with its own source, Kafka,
catalog, objects, network and sink/checkpoint volumes, no host ports and no
production credentials. It retains every volume. An interrupted run can resume
**the same session** with `python3.11 -m tools.cdc.integration --resume`; examine
the failed log first. Stages are journaled, failpoints fire once and logs are
preserved. Never erase the journal or failpoint file to manufacture a green run.
The REST lane uses the same retained source/topic fixtures and fresh isolated
REST/S3 storage. All assertions read real Iceberg tables.

`P8_BATCH` logs input count, parse errors, source age, callback duration, each
Iceberg write-command duration and three snapshot IDs. Write-command timing includes
planning/IO/commit, not pure metadata commit latency. `P8_PROGRESS` includes offsets, durationMs and Kafka
offset lag where available; bounded `availableNow` sometimes reports no latest
offset, so compare final Kafka end offset against the persisted checkpoint too.
`P8_CHECKPOINT_BYTES` reports logical file bytes, not allocated storage. Use
`docker stats --no-stream`, `df -h`, topic retention and `connector.py wal` alongside it.
Failures are visible in container exit status and preserved logs. There is no
background alerting or automatic restart policy.

P9 should add a repeatable demo/operator workflow, monitoring/alerts and maintenance
policy for snapshots, small files, delete state and checkpoint backups, retention
gap recovery and writer handoff. Gold refresh needs its own contract before any
claim that dashboard KPIs include CDC.
