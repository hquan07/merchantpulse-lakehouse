# P8 — CDC vào Iceberg và Silver: đạt nghiệm thu local cô lập

Ngày 13/12/2026, Asia/Ho_Chi_Minh. Repository
`/home/hquan07/Desktop/merchantpulse-lakehouse`, branch **`codex/p8-cdc-iceberg`**,
từ baseline P7 **`35f6295`**. Commit triển khai được ghi trong kết quả bàn giao và
`artifacts/p8/completion.json`; không push, merge hoặc tạo tag.

## Baseline và phạm vi

Đã xác minh checkout sạch ở `feature/workspace-sync` trước khi mở branch P8.
Tag annotated `v0.1.0` có object `d49f946`, trỏ commit **`35e5baf`**. Remote main
cũng ở `35e5baf`, develop ở `485126c`, workspace-sync ở `35f6295`, P7 ở `f5733b9`.
Local main/develop cũ hơn remote; không di chuyển hoặc merge chúng.

Đã rà P7 source, connector JSON, acceptance, cutover, restart/resume và message
thật còn trong topic. Topic cũ vẫn có offset 0..1, key là hai probe P7; source slot
`mp_payment_txn_slot` được giữ nguyên. Cutover `no_data` và envelope có schema,
Decimal base64 scale 2, ZonedTimestamp, op/LSN/txId. Event P7 đầu tiên có LSN bằng
`lsn_after`: biên đúng là **>=**, không phải >.

Nguồn chỉ có contract nghiệp vụ append-only, không có ràng buộc SQL chặn update/
delete; generator rerun một ngày còn delete/reinsert ID. P8 xử lý `c/u/d`, tombstone,
thay đổi ngày giao dịch, refund riêng và replay cũ. Snapshot READ/truncate hoặc
schema/nguồn không đúng bị giữ raw trong Bronze rồi làm batch lỗi, không bỏ qua.

P8 không refresh Gold, đổi KPI/serving/dashboard, triển khai ML/DL hoặc CI/CD.
Consumer trên Silver baseline **chưa được bật**; toàn bộ phép ghi nghiệm thu dùng
project/network/volume riêng. Có cấu hình để bật consumer trên stack hiện hữu sau
khi kiểm tra reconciliation và quyền sở hữu writer theo [runbook](ICEBERG_SINK.md).

## Thay đổi

| File/nhóm | Nội dung |
| --- | --- |
| `code_etl/streaming/contract.py`, `payment_txn.py`, `__init__.py` | Parse envelope, cutover, raw Bronze, state có tombstone, MERGE Silver, checkpoint/lock/topic UUID, metrics |
| `docker/streaming/Dockerfile`, `kafka-jars.lock`, `p8.json` | Image riêng, dependency có SHA256, contract/query/checkpoint riêng |
| `docker/docker-compose.yml` | Service `payment-txn-stream` chỉ profile streaming, volume bền vững và budget |
| `tools/cdc/p8_integration.py`, `p8_fixture.py`, hai file Compose test, `p8_rest.py` | PostgreSQL/Debezium/Kafka/Spark/Iceberg thật, failure injection và restart/replay, hai catalog lane cô lập |
| `tools/cdc/p8_baseline.py`, `p8_reconcile.py`, `p8_batch_smoke.py` | Đối soát và smoke baseline read-only |
| `tests/test_cdc.py`, `tests/cdc_payment_event.json` | Unit/contract từ message P7 thật |
| `README.md`, `tools/cdc/ICEBERG_SINK.md`, báo cáo này, evidence JSON | Vận hành, giới hạn và bằng chứng |

Không sửa image Spark batch, job Bronze overwrite, Silver YAML batch, Gold,
dashboard, Airflow DAG hay `.gitignore`. `/docs/` vẫn ignored; không force-add docs.

## Compatibility đã chạy thật

Spark **3.5.0**, Scala **2.12.18**, Java **11.0.20.1**, Iceberg runtime/AWS bundle
**1.4.3**; Kafka source/token provider **3.5.0** cho Scala 2.12; Kafka client
**3.4.1**, commons-pool2 **2.11.1**. Bốn JAR bổ sung khóa SHA256. Broker **3.9.0**,
Debezium **3.0.8.Final**, PostgreSQL **15.19** giữ bộ pin P7. REST catalog **1.6.0**
và MinIO cùng image version baseline được chạy trên storage riêng.

Version Spark/Scala/Java và tên JAR đã đọc lại từ image thực. Cả Hadoop Iceberg
catalog trên volume riêng và REST/PostgreSQL/MinIO S3 đều ghi/đọc được. POM/docs
chính thức và đường dẫn artifact nằm trong [P8.md](ICEBERG_SINK.md#versions-and-budget).

## Đối soát và acceptance runtime

Reconciliation read-only so toàn bộ ID và source fields (bao gồm timestamp,
amount, loại/status/original ID) cùng date/hour/cob_dt suy ra:

| Phạm vi | Count / amount | Kết quả |
| --- | --- | --- |
| Baseline `created_at` [01/10, 02/12/2026), bị chặn bởi snapshot P7 | 920.963 / 339.592.729.000,00 VND | Source minus Silver = 0, Silver minus source = 0; ID duy nhất |
| Ba fixture insert/refund đầu | 3 / 346,90 | PostgreSQL → Kafka → Bronze → Silver khớp |
| Sau update A và delete B, thêm C | 3 / 224,00 | A đổi ngày sang 15/12, B bị xóa; không trùng ID |
| Cuối test sau thêm D | 4 / 234,00 | ID còn lại A/C/D/REFUND khớp source, Kafka current state và Silver |
| Raw Kafka/Bronze cuối | 8 event | 5 create, 1 update, 1 delete, 1 tombstone; raw key/value SHA256 khớp từng offset |

Không cộng tổng raw CDC như tổng fact: các event update/delete có semantics riêng.
Bronze không có duplicate `(topic, partition, offset)` và mọi snapshot quan sát
được đều operation `append`. Silver giữ một dòng/txn_id. State giữ tombstone B.
Baseline gồm 69 giao dịch ngày 30/9 đến trễ; không được bỏ chúng khi đối soát.
**3.055.956** dòng nguồn trước cutover nằm ngoài phạm vi ingestion baseline và
không được import. Không tuyên bố liên tục toàn bộ lịch sử 334 ngày.

Restart/retry đã chạy trên các process Spark thực, dùng Structured Streaming
`availableNow` và Kafka offsets/checkpoint thật:

- Lỗi chủ động sau commit Bronze: Bronze có đủ 3 event, Silver còn rỗng; restart
  cùng checkpoint hoàn thành batch, Bronze không tăng duplicate.
- Lỗi sau commit state: restart hoàn thành update/date change và delete vào Silver.
- Lỗi sau commit Silver trước checkpoint: dữ liệu đã đúng; restart không đổi
  count/sum và không nhân đôi.
- Query chính giữ ID `32805bd3-e6e5-4602-8e7d-fed4211c60fe` qua các restart, đi tới
  end offset **8**; restart không có event mới không thêm dữ liệu.
- Replay đầu topic bằng checkpoint thử nghiệm riêng, **mỗi batch một offset**:
  old create B không khôi phục B đã xóa, old A không ghi đè update mới. 7 event
  tại bước replay vẫn là 7 dòng Bronze và Silver vẫn 3 / 224,00.
- REST/S3: đọc cả 8 event → 8 Bronze, 4 Silver / 234,00; restart checkpoint và replay
  toàn bộ cùng input trên checkpoint thử nghiệm khác vẫn giữ đúng kết quả.

Các bảng commit độc lập. Đây là retry-safe dưới một writer, **không phải transaction
atomic xuyên Bronze/state/Silver/checkpoint** hoặc bảo đảm exactly-once của Kafka.

## Baseline khi streaming tắt và bảo toàn dữ liệu

38 unit/contract qua: P8 11, P7 10, P6 6, P4 6 trong image Airflow, dashboard 5.
213 phép kiểm API/SQL parity dashboard qua cả khi CDC bật và khi Kafka/Connect tắt.
HTTP thật của HTML, metadata, overview và sales trả 200 trên loopback khi streaming
tắt; server thử nghiệm được đóng sau kiểm tra.

Image Spark **batch**, không có Kafka connector, tính `sum(0..999)=499500` và đọc
baseline Silver đúng count/sum/snapshot khi streaming tắt. Đây là smoke read-only,
**không** phải chạy lại full batch/backfill. Fingerprint count/sum/date range/hai
hash sums của 3.976.919 dòng nguồn cũ khớp P7 sau loại đúng hai probe P7; snapshot
của cả bảy bảng Gold giữ nguyên. Silver baseline vẫn snapshot `7841741820797502513`.

Static/Python checks: Ruff lint/format, compile, Compose config cho batch và
streaming, diff-check; các guard topology/target/boundary, isolation và parser có
unit/contract. Chưa thử outage vượt retention, đổi topic UUID thật, mất slot,
host crash, concurrent writer hay tải full batch cùng stream.

Các lỗi phát hiện lúc dựng test được giữ log và sửa: UID thử nghiệm thiếu passwd/
Ivy home, owner thư mục checkpoint và temp view nằm ở Spark session khác. Tiếp tục
cùng session/source/slot/volume; không reset state để đạt kết quả. Host thiếu
PyYAML và lần import `tests` trong image bị package trùng;
đã chạy thành công bằng discovery trong image Airflow baseline đầy đủ dependency.

## Tài nguyên quan sát

128 mẫu Docker stats từ **11:01:38 đến 11:16:47** giờ VN, gồm fixture nhỏ và đọc
reconciliation; chỉ bật một phần baseline, không chạy Oracle/Airflow/full batch.
Startup đầu của một số service nằm trước cửa sổ lấy mẫu. Đây không phải benchmark
hoặc cgroup peak/RSS/heap measurement.

| Quan sát | Giá trị |
| --- | ---: |
| Spark consumer/test sampled peak | 1.341,44 MiB (~1,31 GiB), cap 2 GiB, heap 768 MiB |
| Isolated broker / Connect peak riêng | 438,2 / 453,6 MiB |
| Tổng MerchantPulse baseline + test cao nhất trong cùng mẫu | 4.820,558 MiB |
| RAM host khả dụng thấp nhất trong mẫu | 6.663,39 MiB (~6,51 GiB) |
| Callback thành công quan sát được | 2.629–24.664 ms, cold startup và replay khác nhau |
| REST replay 8 event | 18.165 ms callback; Bronze/state/Silver write command 4.234 / 5.369 / 3.237 ms |
| Kafka offset lag cuối | 0; durable consumer end offset = broker end offset = 8 |
| Parse errors ở fixture hợp lệ | 0 |
| Checkpoint logical bytes | Main 2.599; replay 5.511; REST 1.143; REST replay 1.143 |
| Slot test tại mẫu cuối sau stop Connect | inactive/reserved, retained 656 byte, safe 1.080.459.896 byte |
| Slot nguồn baseline trước stop core | inactive/reserved, retained 3.888 byte, safe 1.085.294.304 byte |
| Disk còn trống cuối kiểm tra | khoảng 196 GiB |

Write command duration gồm planning/IO/commit, không phải latency metadata commit
thuần. Source lag là tuổi event tại ingest; replay/failure cố ý làm event cũ tới
~751 giây, không được dùng làm benchmark latency steady-state. WAL là các mẫu điểm,
không đo peak liên tục. Container giữ lại không báo OOM; consumer exits đúng kết
quả thành công hoặc lỗi failpoint đã xác minh bằng traceback. Không quan sát dấu
hiệu OOM trong log/test; đây không phải cgroup peak audit. Dự án stock khác vẫn chạy nguyên.

## Vận hành, trạng thái cuối và P9

Cách bật/tắt, reconciliation và recovery nằm trong [P8.md](ICEBERG_SINK.md#enable-stop-restart).
Chỉ service `payment-txn-stream` thuộc profile streaming. Batch mặc định vẫn không
có dependency Kafka/consumer. Checkpoint đặt ở volume `payment-txn-checkpoints`;
restart giữ volume, manifest/topic UUID và bảng state chứa delete markers.

Đã dừng mọi container MerchantPulse/test như trạng thái đầu phiên, giữ toàn bộ
volume nguồn, Kafka, catalog/object store thử nghiệm, checkpoint và replication
slot. Không seed lại, không xóa volume/checkpoint/slot, không thêm probe vào nguồn
baseline, không thay Gold. Raw evidence ở `artifacts/p8/` ignored; summary đã lọc
ở [p8-acceptance-2026-12-13.json](../../release/v0.2.0/evidence/cdc/iceberg-sink-2026-12-13.json).

Giới hạn cần giữ rõ: consumer lock chỉ phối hợp các consumer dùng cùng volume;
batch hiện hữu không tham gia lock, nên phải bảo đảm một writer Silver trong cửa
sổ streaming. Enrichment giữ behavior point-in-time/NULL của batch; dimension CDC
không nằm trong P8. Test dùng availableNow hữu hạn, chưa benchmark daemon dài.

P9: workflow demo/start-stop/replay dễ lặp lại, kiểm soát writer handoff, cảnh báo
lag/WAL/parse/commit/checkpoint, backup/restore và retention-gap recovery, chính sách
snapshot/small-file/tombstone maintenance. Thiết kế contract Gold refresh riêng
trước khi nói KPI/dashboard đã nhận CDC; lịch sử ngoài baseline cần kế hoạch nạp
bù có giới hạn và đối soát riêng. ML/DL, CI/CD tiếp tục ngoài phạm vi.
