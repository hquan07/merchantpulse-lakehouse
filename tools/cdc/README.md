# MerchantPulse CDC operations — P9

P9 cung cấp demo vận hành cô lập. Phần P7 bên dưới giữ vai trò runbook cho
cutover/nguồn hiện hữu; không dùng `p7.py` để điều khiển project demo P9.

## P9 batch/dashboard baseline

Đọc [release v0.1.0](../../release/v0.1.0/README.md) để dựng **mới** toàn bộ batch
với project/env/volume/port riêng, bootstrap nguồn và batch 61 ngày. Bản release
bất biến không cần Kafka/Connect/stream consumer. Không chạy seed của hướng dẫn
đó vào dữ liệu hiện tại. Full cold batch acceptance là P6; P9 kiểm tra lại bằng
compute/read-only + API trên dữ liệu baseline giữ lại, không chạy lại full backfill.

Trên baseline local đã có dữ liệu, từ repo root, kiểm tra `.env` trỏ đúng
`merchantpulse_lakehouse`, volume/port, active DAG/task trước. Không in credential:

```bash
free -h
df -h .
docker compose ls
docker ps --format '{{.Names}}\t{{.Status}}\t{{.Ports}}'
docker stats --no-stream
ss -ltn
# Không có Kafka/Connect/consumer trong service mặc định:
docker compose --env-file docker/.env -f docker/docker-compose.yml --profile lakehouse --profile batch config --services
# Resume read-only baseline: không seed, init hay scheduler tự chạy task.
docker compose --env-file docker/.env -f docker/docker-compose.yml --profile lakehouse --profile batch \
  up -d --no-deps postgres-core postgres minio iceberg-rest spark-master trino
```

Chờ PostgreSQL `pg_isready`, MinIO `/minio/health/live`, REST `/v1/config`,
Trino `/v1/info` sẵn sàng; xem `docker compose ... ps`. Không xem container
`running` là đủ. Khi muốn chạy batch thật, kiểm tra/khôi phục Oracle/SFTP/worker,
DAG/task và quyền sở hữu Silver theo runbook P4/release. Consumer phải dừng trước
khi trả quyền ghi Silver cho batch. P9 không thay DAG hoặc chạy Gold refresh CDC.

Kiểm tra Spark batch độc lập bằng `python3.11 -m tools.cdc.p9_baseline_check`.
Helper dùng image batch không Kafka, driver riêng cap 2 GiB/heap 768 MiB trên
network baseline, chỉ SELECT Iceberg và compute. Không chạy local driver trong
container master cap 512 MiB. Nó ghi source-code log và snapshot read-only ở
`artifacts/p9/baseline-batch-*.json`; so toàn bộ snapshot trước/sau demo/reset.

Dashboard là process Flask trên host. Dùng venv hiện có đã cài dependency, hoặc
`python3.11 -m venv .venv` và `.venv/bin/pip install -r dashboard/requirements.txt`:

```bash
DASHBOARD_TRINO_URL=http://127.0.0.1:8085 .venv/bin/python -m flask --app dashboard.app \
  run --host 127.0.0.1 --port 8090
# terminal khác
curl -fsS http://127.0.0.1:8090/api/metadata
curl -fsS 'http://127.0.0.1:8090/api/dashboard/overview?start=2026-11-01&end=2026-11-30'
```

Đổi URL/cổng theo `.env` thực tế. Ctrl-C để dừng Flask. Stop danh sách service đã
bật bằng `docker compose ... stop`; giữ mọi volume. Không `down -v`.

## P9 kiến trúc và quyền ghi

```mermaid
flowchart LR
  PG[(PostgreSQL core.payment_txn)] -->|logical WAL / pgoutput slot| DBZ[Debezium on Kafka Connect]
  DBZ -->|schema JSON + LSN| K[Kafka cdc.core.payment_txn / partition 0]
  K --> SS[Spark Structured Streaming / 30s trigger]
  CP[(Durable checkpoint + topic UUID contract)] <--> SS
  SS --> BC[(Iceberg CDC Bronze append-only)]
  BC --> ST[(CDC latest state + delete markers)]
  ST --> SF[(Silver fact_payment_txn / MERGE txn_id)]
  BP[Batch Bronze + dimensions] -->|exclusive writer window| SF
  BP --> G[Batch Gold / serving views]
  G --> T[Trino] --> D[Read-only dashboard]
```

Silver enrichment được consumer thực hiện từ dimension PIT hiện có; Bronze/state/
Silver/checkpoint commit riêng và retry khi lỗi. Raw Bronze không được overwrite.
CDC **chưa có contract refresh Gold/dashboard**. Không suy ra KPI realtime từ trace.
Batch không tham gia lock consumer: operator phải dừng lịch/manual fact writer
trước khi bật CDC trên lakehouse hiện hữu. Demo P9 không có batch writer nên cô lập
quyền ghi bằng project. Không chạy hai consumer/replay cùng lúc trên một sink.

## P9 demo streaming cô lập

Yêu cầu: Python 3.11, Docker Compose v2, Linux, image P8 có sẵn hoặc build bên dưới,
RAM/disk đủ. Không cần `docker/.env`, credential hay cutover của baseline.
Từ **clone sạch của commit P9 local** (P9 chưa push), có thể tạo clone bằng:

```bash
git clone --no-hardlinks --branch codex/p9-streaming-demo /home/hquan07/Desktop/merchantpulse-lakehouse /home/hquan07/Desktop/Final_Project/merchantpulse-p9-demo
cd /home/hquan07/Desktop/Final_Project/merchantpulse-p9-demo
git status --short
# Chỉ build khi chưa có image local; không khởi động service baseline.
docker build -t merchant-spark:3.5.0-py311 docker/spark
docker build -t merchant-stream:3.5.0-kafka3.4.1-iceberg1.4.3 docker/streaming
docker build -t merchant-minio:2026-08-04 --build-arg BASE_IMAGE=pgsty/minio:RELEASE.2026-08-04T00-00-00Z docker/tz
docker build -t merchant-mc:2026-09-16 --build-arg BASE_IMAGE=pgsty/mc:RELEASE.2026-09-16T00-00-00Z docker/tz
```

Dùng image MinIO/mc cùng pin baseline trong Compose thực tế; kiểm tra build args
ở `docker/docker-compose.yml` trước khi build. Các tag local không phải lock nội dung
bit-for-bit. P9 dùng lại image P8 đã chạy; không tuyên bố rebuild registry offline.

```bash
python3.11 -m tools.cdc.p9_demo init --project merchantpulse_p9_demo_manual01
python3.11 -m tools.cdc.p9_demo start
python3.11 -m tools.cdc.p9_demo status
python3.11 -m tools.cdc.p9_demo probe --id P9_DEMO_001
python3.11 -m tools.cdc.p9_demo trace
```

`init` từ chối checkout dirty, namespace/volume/network có sẵn, session không rỗng,
RAM khả dụng <3 GiB hoặc disk <30 GiB. Đây là ngưỡng dừng tối thiểu, không phải sizing
an toàn cho mọi workload. Xem các project khác trước; không tự dừng stack khác.
`init` sinh `artifacts/p9/demo/compose.json` với mount clone read-only, **không host
port/external volume/network**, nhãn session và 8 volume riêng (gồm 3 volume phụ trợ của image Connect). Account test chỉ dùng
trong mạng này. `start` lần đầu tạo nguồn trống, topic/cutover `no_data`, Silver fixture
và daemon 30 giây. Hai dimension synthetic chỉ phục vụ demo, không phải lịch sử batch.
Nếu bootstrap bị ngắt, giữ `bootstrap-pending.json` và mọi tài nguyên để điều tra;
không xóa journal để chạy lại. Sau khi sửa nguyên nhân, dùng `python3.11 -m tools.cdc.p9_demo resume-bootstrap`: chỉ tiếp tục nếu source/topic còn trống, publication/connector đúng contract; slot và offset hiện có được giữ. Chọn session/project khác khi cần chạy mới độc lập.

Probe là payment SUCCESS **123.45 VND**, merchant/store `P8_MERCHANT/P8_STORE`,
event UTC `2026-12-14T03:00:00Z` (10:00 giờ VN). ID có tiền tố `P9_`; insert lặp cùng ID
không tạo thêm row/event. Không seed/rerun ngày. `trace` kiểm tra toàn bộ field nguồn
(txn_id, merchant/store, channel, type/status, money, original/terminal ID, event/created
timestamps) giữa source, Kafka latest state và Silver; raw key/value SHA256 từng offset
phải bằng Bronze, không trùng key/offset và không parse error. Silver MCC phải là 5411.
Evidence có LSN, offset, commit snapshot và checkpoint query ID/end offset. Trace chờ
microbatch hoàn tất; Kafka end là **next offset**, lag = end trừ checkpoint **đã commit**.
Nếu fail, giữ log/checkpoint và điều tra; không lấy offset log chưa commit làm thành công.

## P9 stop, resume và restart

```bash
python3.11 -m tools.cdc.p9_demo trace  # drain và ghi bằng chứng trước khi dừng
python3.11 -m tools.cdc.p9_demo stop
python3.11 -m tools.cdc.p9_demo start  # cùng session/volume/slot/topic/checkpoint
python3.11 -m tools.cdc.p9_demo trace
# Từng restart độc lập; mỗi lệnh stop service, ghi probe trong outage, start lại rồi đối soát:
python3.11 -m tools.cdc.p9_demo restart --service kafka-cdc
python3.11 -m tools.cdc.p9_demo restart --service connect
python3.11 -m tools.cdc.p9_demo restart --service consumer
```

Stop theo consumer → Connect → broker/storage; giữ checkpoint, manifest, slot và
Connect offsets. Resume không đăng ký connector lại, không cutover mới và không seed.
Sau broker restart, chờ metadata và connector/task/slot active; Connect có thể tạm
retry. Sau Connect restart, nguồn dùng slot + source offsets cũ. Sau consumer restart,
query ID giữ nguyên, run ID đổi, đọc từ committed checkpoint. Nếu consumer đã exit do
outage, xem log rồi `start` lại cùng session. Không bật retry loop vô hạn để che lỗi.
Lỗi sau Iceberg commit nhưng trước checkpoint được P8 xử lý bằng dedupe/ordered state.

```bash
# Replay có chủ đích, chỉ demo cô lập, consumer chính phải được dừng:
python3.11 -m tools.cdc.p9_demo replay
```

Replay dừng daemon, tạo **checkpoint thử nghiệm mới** và chạy `availableNow` từ offset 0
vào cùng test sink, rồi resume checkpoint chính. Nó so raw offsets và Silver trước/sau;
không xóa checkpoint chính hay thay source slot/topic. Nếu replay fail, daemon còn dừng:
giữ bằng chứng, sửa nguyên nhân, rồi resume. P8 đã thử old update/delete replay;
P9 demo fixture insert kiểm tra operator flow. Trên lakehouse baseline chỉ dùng
[P8 recovery](P8.md); không áp dụng reset/replay test vào baseline.

## P9 quan sát, ngưỡng và xử lý

```bash
python3.11 -m tools.cdc.p9_demo status
# Trong terminal riêng; Ctrl-C ghi xong mẫu cuối:
python3.11 -m tools.cdc.p9_resources --project merchantpulse_p9_demo_manual01 \
  --output artifacts/p9/demo/resources.jsonl
# Compose cụ thể đã được init kiểm tra (read-only inspection):
docker compose -p merchantpulse_p9_demo_manual01 -f artifacts/p9/demo/compose.json \
  --profile streaming logs --tail 100 consumer connect
```

| Tầng | Kiểm tra readiness/progress | Dừng và điều tra khi |
| --- | --- | --- |
| Source | `status`: slot active, restart_lsn/confirmed_flush_lsn, retained_bytes/safe_wal_size; `pg_isready` chỉ là liveness | WAL >=256 MiB, headroom <512 MiB, slot missing/lost/unreserved: freeze writer, phục hồi connector cũ, không drop/advance slot |
| Connect | REST plugin health và **connector + task RUNNING**, slot active | task FAILED/repeated reconnect: giữ log, sửa nguyên nhân, restart worker/task cùng config/offsets |
| Kafka | metadata health, topic UUID/partition, earliest/end offset | retention mất offset cần đọc hoặc topic UUID đổi: ngừng sink, phục hồi từ archive/backup được kiểm chứng rồi reconcile; không đổi thành latest |
| Spark | `P8_PROGRESS`, `P8_BATCH`, input/parse_errors, durationMs, write durations; query ID và commits/offsets trong trace | parse_error >0, exit !=0, lag không giảm sau 3 trigger có input hoặc batch liên tục >30s: xem log, CPU/RAM/IO, không skip raw |
| Iceberg | trace đọc 3 bảng snapshots, Bronze operation append, unique offsets, Silver source equality | thiếu snapshot/commit failure: retry cùng checkpoint khi nguyên nhân đã sửa; commits không atomic xuyên bảng |
| Disk/checkpoint | checkpoint logical bytes, free disk; Docker stats sampled working-set | RAM khả dụng <3 GiB/disk <30 GiB: không mở thêm job; tăng trưởng WAL/topic/checkpoint/small files cần điều tra |

Spark Structured Streaming quản lý offsets bằng checkpoint, không dùng Kafka group
lag làm nguồn chân lý cho sink. `startingOffsets` chỉ có hiệu lực với query mới,
resume đọc checkpoint ([Spark 3.5 guide](https://spark.apache.org/docs/3.5.0/structured-streaming-kafka-integration.html)).
WAL `lost` nghĩa là slot không còn sử dụng được
([PostgreSQL 15](https://www.postgresql.org/docs/15/view-pg-replication-slots.html));
không tái tạo slot rồi tuyên bố liên tục dữ liệu. Xem thêm
[Debezium recovery](https://debezium.io/documentation/reference/3.0/connectors/postgresql.html).
Ngưỡng trên là checklist operator local, **không có background alerts**.

16.08 GiB trong P6 là dự trù cũ. P8 cap tổng batch/dashboard/stream là **17.078 GiB**;
P8 measured sampled stream peak 1.31 GiB, tổng baseline nhỏ + test 4.71 GiB, RAM host
khả dụng thấp nhất 6.51 GiB. Không phải full concurrent batch benchmark. P9 ghi số đo
riêng bên dưới; Docker stats không phải cgroup peak/RSS hoặc giới hạn JVM heap.

## P9 safe reset — destructive, chỉ môi trường thử nghiệm

`stop`, `restart`, `trace`, `replay` ở trên **không xóa volume/slot/checkpoint**.
Chỉ lệnh sau xóa dữ liệu; tên project phải chính xác bằng session đã init:

```bash
python3.11 -m tools.cdc.p9_demo stop
python3.11 -m tools.cdc.p9_demo reset --destroy-test-data merchantpulse_p9_demo_manual01
```

Reset kiểm tra hash Compose, prefix project, nhãn token/session + Compose project
của **từng** volume/container và mọi container đang gắn volume trước khi dừng/xóa.
Nó `down` không `-v`, sau đó `docker volume rm` đúng các tên đã kiểm tra (8 volume ở session mới). Không prune,
không wildcard, không external volume. Chạy lại session đã destroy bị từ chối.

| Volume test bị xóa | Dữ liệu mất |
| --- | --- |
| `_source` | toàn bộ PostgreSQL synthetic, WAL, publication/replication slot |
| `_kafka` | topic events, broker metadata, Connect config/status/source offsets |
| `_sink` | Spark checkpoint chính/replay, contract manifest, writer lock |
| `_catalog` | metadata Iceberg JDBC catalog test |
| `_objects` | Bronze/state/Silver Iceberg metadata và data files test |
| `_connect-config`, `_connect-data`, `_connect-logs` | config runtime, dữ liệu phụ trợ và logs Connect test; source offsets chính nằm trong Kafka |

Evidence `artifacts/p9/...` ở host giữ nguyên; baseline và P8 test project khác không
bị xóa. Dựng lại bằng **session directory/project mới** (`--session artifacts/p9/new/session.json`),
không dùng old checkpoint với topic mới. Không chạy `down -v` trên project đang dùng.

Trước streaming release cần thiết kế backup/restore phối hợp source cutover + topic
UUID/offset archive + catalog/objects + checkpoint/state; dừng/drain writer rồi chụp
bộ nhất quán, checksum và diễn tập restore ở namespace mới. Copy checkpoint đơn lẻ
không khôi phục được chuỗi. Không expire snapshot/remove orphan/compact hay purge
state/delete markers trong demo. Trước maintenance cần retention horizon lớn hơn
recovery/replay window, backup kiểm chứng, một writer và đối soát sau compaction.
Mất slot/topic retention chưa có archive phục hồi đã thử: giữ trạng thái và thiết kế
cutover/backfill hữu hạn riêng; không coi reset như recovery.

## P9 kết quả nghiệm thu

Đang chờ runtime từ clone sạch. Chỉ đánh dấu đạt sau khi trace, restart/replay/reset,
standalone baseline và số đo tài nguyên được ghi nhận. Full batch/backfill rebuild,
outage vượt retention, host/disk loss, tải dài và Gold refresh vẫn ngoài phạm vi P9.

---

## P7: PostgreSQL → Debezium → Kafka (local demo)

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
