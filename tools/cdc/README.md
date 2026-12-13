# P7: PostgreSQL → Debezium → Kafka (local demo)

This tool captures **only `core.payment_txn`**. It does not start a Spark streaming
consumer, write Iceberg, change Gold/dashboard logic, or install ML/DL or CI/CD.
Use Python **3.11**, Docker Compose v2, and Linux `setfacl` for the local secret.
Run from this worktree; all operations explicitly target `merchantpulse_lakehouse`.
Do not point this tool at another project or an empty source volume.

## Baseline and version evidence

P7 branches from `origin/develop` **485126c**, which contains release `v0.1.0`
**35e5baf** with an identical tree. PRs [1](https://github.com/hquan07/merchantpulse-lakehouse/pull/1),
[2](https://github.com/hquan07/merchantpulse-lakehouse/pull/2), and
[3](https://github.com/hquan07/merchantpulse-lakehouse/pull/3) were merged; the
[release](https://github.com/hquan07/merchantpulse-lakehouse/releases/tag/v0.1.0)
is published. Local `develop` was 16 commits behind and was not moved. The original
dirty checkout and its six modified documentation files were not changed.
Use a future reviewed P7 PR into current `develop`; do not merge the old local
branch into this work. No push, merge, tag, or new release is part of P7.

| Component | Pin / actual verification |
| --- | --- |
| PostgreSQL core | Existing PostgreSQL **15.19**, same image content as the original volume; `postgres:15-alpine@sha256:aae6554de426ae1990f1a939ff183a0299146cf7142a6f4c379c3357af9cc2d8` |
| Kafka broker | `apache/kafka:3.9.0@sha256:fbc7d7c428e3755cf36518d4976596002477e4c052d1f80b5b9eafd06d0fff2f`; one combined KRaft broker/controller |
| Connect + PostgreSQL plugin | `quay.io/debezium/connect:3.0.8.Final@sha256:15bf1198757acca522d3e498decbbf7a3a1e20cbf353750fdc28fe18fec4b39d`; inspected jars: Connect/Kafka **3.9.0**, Debezium **3.0.8.Final**; Java **21.0.6** |
| Logical decoding | PostgreSQL built-in `pgoutput`; no external server plugin |
| Batch runtime retained | Spark **3.5.0**, Scala **2.12.18**, Java **11.0.20.1**, Iceberg **1.4.3** |
| P8 dependency decision only | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`; official POM pins `kafka-clients:3.4.1` and token provider `3.5.0`; **not installed or runtime-tested in P7** |

[Debezium 3.0.8 release notes](https://debezium.io/releases/3.0/release-notes)
identify Kafka/Connect 3.9.0 as the tested set. The
[3.0 tested versions](https://debezium.io/releases/3.0/) include PostgreSQL 15 and
`pgoutput`. The [Spark 3.5.0 guide](https://spark.apache.org/docs/3.5.0/structured-streaming-kafka-integration.html)
specifies the Scala 2.12 artifact and Kafka 0.10+ broker protocol. The
[artifact POM](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.pom)
confirms the transitive dependency pins. This establishes the P8 dependency choice;
it does not prove a Spark consumer or Iceberg sink works.

## First startup and cutover

1. Inspect Git refs, Docker containers, ports, RAM/disk and source volume. Keep
   `COMPOSE_PROFILES=lakehouse,batch` in local `docker/.env`; never add `streaming`
   by default. Keep credentials only in ignored files. Existing local env/volume
   configuration must be reviewed before using this tool. Kafka/Connect bind
   loopback **19092/18083** (override with `CDC_KAFKA_PORT`/`CDC_CONNECT_PORT`).
2. Freeze **every** source writer, including simulator/scheduled Airflow DAGs,
   until cutover is sealed. No backfill or heavy source generation during resource
   measurement. `infra` restarts core if settings change; use an idle source and
   the existing data volume. Never invoke seed, volume deletion or reset.
3. Run:

   ```bash
   python3.11 tools/cdc/p7.py infra
   python3.11 tools/cdc/p7.py credentials   # once only; refuses existing credentials/role
   python3.11 tools/cdc/p7.py worker
   python3.11 tools/cdc/p7.py cutover --writers-frozen
   python3.11 tools/cdc/p7.py status
   ```

`infra` starts only core, Kafka and the topic initializer; `worker` explicitly
starts Connect with `--no-deps`. Neither command runs batch jobs or `source-seed`.
The secret is a local ignored `docker/streaming/secrets/cdc.properties`, readable
by the owner and Connect UID 1001 through POSIX ACLs. Connect resolves it using
Kafka's FileConfigProvider; the connector JSON contains file references.

The admin creates a separate `mp_cdc` LOGIN/REPLICATION role with only explicit
CONNECT, schema USAGE and SELECT on `core.payment_txn`. It has no table ownership,
SUPERUSER, CREATEDB, CREATEROLE, source DML or master-table SELECT. The admin creates
`mp_payment_txn_pub` for exactly that table; connector autocreation is disabled.
Logical authentication uses the existing host SCRAM rule, not a new trust rule.
REPLICATION is inherently a powerful PostgreSQL privilege; a publication filter is
not a production security boundary. This stack is a local single-node demo.

The initial connector uses **`snapshot.mode=no_data`**, a fresh
`mp_payment_txn_slot`, a new empty CDC topic and no previous worker connectors.
It never scans/publishes old rows as READ events. The tool records source
count/amount/date range and two order-independent row-hash sums, starts the
connector, waits for one RUNNING task and an active slot, then verifies the source
fingerprint did not change and the topic is still empty. LSNs and the source
baseline are sealed in ignored `artifacts/p7/cutover.json`. Only then unfreeze
writers or explicitly emit a probe:

```bash
python3.11 tools/cdc/p7.py probe --id P7_unique_demo_id
```

A probe appends one `FAILED` payment for `P7_DEMO`, amount 1 VND, with the current
event timestamp. It remains in the append-only source; do not delete it to clean
up. It is outside the closed October–November release reporting period. P8 must
explicitly exclude demo fixtures when validating production-like totals.

**Boundary:** all rows present at cutover remain outside Kafka. In this acceptance
run that is 3,976,919 rows through source `created_at` 2026-12-01 00:09:59+07,
while the released batch analytics cover only 61 event days (Oct–Nov). This is an
intentional CDC start boundary, not proof of analytical continuity. Before P8
merge, retain this source baseline, reconcile existing source IDs against the
batch Silver scope, and import only the explicitly missing range/IDs with dedupe.
Never assume the release tag time is a database snapshot/LSN. A live cutover
without a writer freeze needs a separately designed consistent-snapshot protocol.

If cutover registration was attempted and interrupted, preserve the pending
record, connector, Kafka metadata and slot. Inspect state and, while writers
remain frozen, use `resume-cutover --writers-frozen` to finish the **same** attempt.
Do not remove the guard files or rerun first initialization. Failed validation
before registration is side-effect-free; preserve its diagnostic record for review.

## Readiness, topics and recovery

```bash
python3.11 tools/cdc/p7.py status  # worker, connector/task, slot and topic metadata
python3.11 tools/cdc/p7.py wal     # works even if Connect/Kafka are stopped
python3.11 tools/cdc/p7.py stop    # Connect first, then broker; retain slot/volume
# Subsequent startup: do not rerun credentials or cutover.
python3.11 tools/cdc/p7.py infra
python3.11 tools/cdc/p7.py worker
python3.11 tools/cdc/p7.py status
```

Kafka health executes a metadata request. Connect health requires the REST plugin
listing to contain the PostgreSQL connector; separately check **both** connector
and task RUNNING plus active `pgoutput` slot. Worker liveness alone does not prove
CDC readiness. Restart is operator-controlled (Compose default `restart: no`).
`worker` refuses a sealed cutover restart with an absent/invalidated slot or an
empty Connect offsets topic. Do not blindly recreate a lost slot or offsets.

| Topic | Partition / RF | Policy |
| --- | --- | --- |
| `cdc.core.payment_txn` | 1 / 1 | delete; 259200000 ms (3 days), 1073741824 bytes (1 GiB); 64 MiB segments, 1-hour roll |
| `mp_connect_configs` | 1 / 1 | compact, retention.ms=-1 |
| `mp_connect_offsets` | 1 / 1 | compact, retention.ms=-1 |
| `mp_connect_status` | 1 / 1 | compact, retention.ms=-1 |

Auto topic creation is disabled in both broker and Connect. The initializer is
idempotent for correct topics and fails on conflicting existing settings instead
of changing them. Retention is segment-based and asynchronous; 1 GiB is not a hard
instantaneous disk cap. See [Kafka 3.9 topic settings](https://kafka.apache.org/39/generated/topic_config.html).

JSON key/value converters retain schemas; the event key's payload is
`{"txn_id":"..."}`. Values preserve the Debezium envelope, source LSN, timestamp,
operation and precise decimal encoding. Do not flatten away recovery metadata.
Delivery is at least once; observed counts in this small test are not an exactly
once guarantee. A future consumer must deduplicate on source identity/LSN and
business key as appropriate. There is no Schema Registry or Spark checkpoint yet.

Core keeps logical mode even when streaming is off, so default batch restarts
can preserve the logical slot. Two slots/senders are allowed; P7 uses one.
`max_slot_wal_keep_size=1024MB` is an outage safeguard applied at checkpoints,
not a guarantee against WAL growth or data loss. If exceeded the slot can become
unusable. `wal` exits nonzero at retained WAL >=256 MiB, safe WAL headroom <512 MiB,
missing slot after cutover, or unexpected WAL status. While source is running and
Connect is stopped, check it regularly (for example every minute), plus free disk,
`pg_replication_slots`, connector status and Connect source offsets. If thresholds
are crossed, freeze writers, restore the existing connector promptly, and inspect
before checkpoint invalidation. Never drop/advance the slot as routine cleanup.
No background monitoring automation was created.

Heartbeat is disabled to keep this foundation to the single data topic. A quiet
payment table with other database writes can still hold WAL; monitor even with a
RUNNING connector. Broad database traffic needs a separately reviewed heartbeat
and retention design. See [Debezium PostgreSQL operations](https://debezium.io/documentation/reference/3.0/connectors/postgresql.html).

## Batch isolation and validation

The base command remains:

```bash
docker compose --env-file docker/.env -f docker/docker-compose.yml \
  --profile lakehouse --profile batch config --quiet
```

It does not activate the three streaming services. P7 changes only core's pinned
image/logical settings/profile membership among existing service definitions;
all other batch services match `v0.1.0`. Do not use a broad `up` to test existing
sources if it can execute one-shot seed jobs. For an existing installation, use
explicit service lists/`--no-deps` and inspect DAG states first.

```bash
python3.11 -m unittest discover -s tests -p test_p7_contracts.py -v
bash -n docker/streaming/init-topics.sh
```

Acceptance on 2026-12-13 exercised a live insert, a stopped-worker insert/recovery,
a broker/worker restart preserving records/offsets, least-privilege SQL checks,
213 read-only dashboard/Trino checks with streaming, a small read-only Spark
compute and dashboard checks with streaming stopped, source preservation and Gold
snapshot comparison. Detailed local evidence and report: `artifacts/p7/`.
P7 has not rerun the heavy batch/backfill acceptance or proven peak concurrent
batch+stream load, long-outage recovery, Kafka retention expiry, or Spark→Iceberg.

Budget: Kafka 1536 MiB/heap 768 MiB, Connect 1024 MiB/heap 512 MiB; topic initializer
one-shot 384 MiB. Batch+dashboard+P7 caps total 15,440 MiB (15.08 GiB), excluding the
one-shot initializer. P8's extra stream driver 1024 MiB is still a plan. Measure
actual usage and other projects before running; caps are not a benchmark.
