# Đề xuất nâng cấp dự án Merchant Payment Lakehouse

> Bản đề xuất dựa trên code hiện có trong `..`. Dữ liệu tiếp tục là dữ liệu giả lập. Kiến trúc batch và các công nghệ hiện tại được giữ làm nền; phần streaming/CDC được thiết kế như một phần mở rộng tùy chọn để cùng chốt trước khi triển khai.

## 1. Tóm tắt hiện trạng

Dự án hiện dựng lakehouse batch theo mô hình Bronze → Silver → Gold. Generator mô phỏng ba nguồn: Postgres `core`, Oracle `mdm` và file đối soát `switch` trên SFTP. Airflow điều phối Spark; Iceberg lưu bảng trên MinIO; Trino truy vấn các bảng Gold và serving views.

| Thành phần | Vai trò hiện tại |
|---|---|
| Postgres 15 | Nguồn giao dịch và master `core`; đồng thời có instance riêng cho Airflow, Iceberg catalog và bảng vận hành |
| Oracle XE 21 | Nguồn danh mục `mdm` |
| SFTP | Giao file POS và settlement giả lập |
| Spark 3.5.0 | ETL batch; cấu hình Iceberg REST catalog dùng Iceberg 1.4.3 |
| Apache Iceberg | Lưu Bronze, Silver, Gold trên MinIO |
| Airflow 2.10 | Điều phối batch, backfill, mô phỏng nguồn và bảo trì |
| Trino 481 | Truy vấn bảng Iceberg, phục vụ SQL/BI |
| Docker Compose | Chạy stack trên một máy; các profile hiện có là `lakehouse`, `batch`, `tools` |

Các đặc điểm ảnh hưởng trực tiếp đến CDC:

- `core.payment_txn` là append-only, có khóa `txn_id`; đây là nguồn phù hợp nhất để bắt đầu CDC.
- `core.merchant`, `core.store`, `core.account` là snapshot trạng thái hiện tại. Generator hiện xóa và nạp lại toàn bộ các bảng master trong mỗi ngày nghiệp vụ. Nếu bật CDC trực tiếp cho chúng, luồng sẽ phát nhiều delete/insert kể cả khi bản ghi không đổi, và lịch sử thay đổi sẽ khó phản ánh đúng ý nghĩa nghiệp vụ.
- Bronze hiện ghi theo `cob_dt` và có thể ghi đè partition; streaming cần bảng event append-only riêng để không xung đột với cách ghi batch hiện tại.
- `source_simulate_dag` chạy thủ công từng ngày; đây có thể tiếp tục là cơ chế tạo dữ liệu mới giả lập sau ngày cắt. CDC sẽ bắt những dòng được ghi thêm vào Postgres trong lần mô phỏng đó.
- Oracle và SFTP không tự trở thành CDC chỉ nhờ thêm Kafka. Phạm vi MVP nên giữ chúng trong batch.

## 2. Mục tiêu nâng cấp

1. Có luồng giao dịch giả lập từ Postgres tới lakehouse với độ trễ thấp hơn lịch batch hằng ngày.
2. Giữ nguyên các báo cáo, lịch sử SCD2, quy trình backfill và cách truy vấn hiện có.
3. Có khả năng khởi động lại consumer mà không mất offset; chống ghi trùng khi xử lý lại micro-batch.
4. Dùng CDC thật từ PostgreSQL WAL để học đúng cách bắt thay đổi, thay vì chỉ phát message giả lập từ generator.
5. Tách rõ thành phần bắt buộc cho MVP với các lựa chọn cần được thảo luận trước khi thêm vào code/deployment.

## 3. Kiến trúc đề xuất

### Giai đoạn đầu: CDC giao dịch `payment_txn`

```text
data_generator / source_simulate_dag
        │ INSERT giao dịch giả lập
        ▼
Postgres core (WAL, logical replication)
        │ Debezium PostgreSQL connector
        ▼
Kafka topic: cdc.core.payment_txn
        │ Spark Structured Streaming (micro-batch)
        ▼
Iceberg Bronze append-only: bronze.core_payment_txn_cdc
        │ batch MERGE hiện có hoặc job Silver thích ứng CDC
        ▼
Silver fact_payment_txn → Gold hiện có → Trino
```

Các service mới được đề xuất đặt trong Compose profile riêng, ví dụ `streaming`, để người dùng có thể chạy batch hiện tại như trước và chỉ bật broker/connector/consumer khi muốn demo CDC. Airflow tiếp tục quản lý batch, backfill, đối soát và bảo trì. Stream consumer là tiến trình chạy liên tục, không nên coi một DAG Airflow chạy theo lịch là engine streaming.

**Lựa chọn đề xuất để thảo luận:** Kafka làm message broker; Debezium Kafka Connect đọc WAL của PostgreSQL; Spark Structured Streaming đọc Kafka và ghi Iceberg. Cách này tái sử dụng Spark/Iceberg hiện hữu, còn Kafka và Debezium là phần bổ sung mới. Chưa đề xuất thay Postgres, Spark, Iceberg, Airflow, MinIO hay Trino.

### Trách nhiệm từng phần

| Phần | Trách nhiệm | Ghi chú thiết kế |
|---|---|---|
| Postgres core | Nguồn sự thật của giao dịch | Bật logical replication và cấp quyền riêng cho connector; không cấp superuser nếu không cần |
| Debezium | Snapshot có kiểm soát ban đầu và đọc thay đổi từ WAL | Chỉ capture `core.payment_txn` ở MVP; theo dõi replication slot và WAL bị giữ lại |
| Kafka | Lưu đệm sự kiện giữa nguồn và Spark | Topic có retention phù hợp demo; xác định replication factor theo môi trường, không giả định HA trên một máy |
| Spark Structured Streaming | Đọc micro-batch, chuẩn hóa envelope CDC, ghi Bronze | Kafka offsets và checkpoint phải bền vững qua restart; tách checkpoint theo query/bảng |
| Iceberg Bronze CDC | Lưu event append-only và metadata nguồn | Ghi `op`, `before`, `after`, thời điểm nguồn, LSN, topic, partition, offset, thời điểm ingest và mã event |
| Silver/Gold | Cập nhật mô hình phân tích | MVP giao dịch chỉ xử lý insert; duy trì batch hiện tại làm đường đối chiếu và phục hồi |
| Airflow | Quản lý quy trình batch và kiểm tra vận hành | Không chạy vòng lặp stream vô hạn; có thể điều phối backfill, reconciliation và kiểm tra freshness |

### Nguyên tắc về delivery và chống trùng

Không nên mô tả toàn tuyến như “exactly once” chỉ dựa vào checkpoint. Kafka có thể phát lại message sau restart và job có thể hoàn tất ghi Iceberg nhưng chưa kịp lưu offset. Mỗi sự kiện cần khóa nhận dạng ổn định, ví dụ ghép topic/partition/offset, rồi ghi theo cách idempotent (có thể dùng `foreachBatch` + `MERGE` vào bảng event theo khóa này). Silver fact tiếp tục MERGE theo khóa nghiệp vụ `txn_id` và `txn_date`. Cần kiểm chứng cơ chế commit/checkpoint với đúng phiên bản connector và runtime khi triển khai.

Bronze batch hiện tại và Bronze CDC nên là hai đầu vào có thể đối chiếu. Khi chạy song song, đặt ranh giới bootstrap rõ ràng (snapshot/LSN hoặc mốc cutover), và MERGE theo `txn_id` để không nhân đôi giao dịch lịch sử.

## 4. Vì sao bắt đầu từ `payment_txn`

`payment_txn` đã có khóa chính `txn_id`, generator ghi giao dịch theo kiểu append-only và dữ liệu hiện tại phù hợp với mô hình insert event. Vì vậy có thể chứng minh CDC end-to-end mà chưa phải thay đổi ý nghĩa dữ liệu hay quy tắc SCD2.

Đề xuất luồng chuyển đổi:

1. Dùng batch hiện có để nạp lịch sử tới ngày cắt và tạo baseline Bronze/Silver.
2. Chọn mốc cutover cụ thể; bật connector sau mốc đó và xác nhận CDC bắt được các giao dịch mới.
3. Cho `source_simulate_dag` tạo một ngày giả lập mới. Kiểm tra event được ghi vào Kafka, Bronze CDC và Silver với cùng `txn_id`.
4. Chạy lại consumer hoặc mô phỏng restart; xác nhận không sinh bản ghi trùng trong bảng đích.
5. Đối chiếu tổng số dòng, tổng amount và số lượng theo ngày giữa nguồn Postgres, CDC Bronze, Silver fact và truy vấn Trino.
6. Khi kết quả ổn định, quyết định có dùng CDC làm đường chính cho giao dịch mới hay tiếp tục chạy batch song song như đối chiếu.

Không cần stream lại toàn bộ gần 4 triệu giao dịch lịch sử từ Kafka trong demo đầu tiên. Batch nạp baseline; CDC tập trung vào các thay đổi mới sau ngày cắt. Nếu muốn trình diễn snapshot ban đầu của Debezium, cần ước lượng riêng thời gian, dung lượng topic và cách phân biệt snapshot records với live changes.

## 5. Mở rộng CDC cho master và các nguồn khác

### Master Postgres (`merchant`, `store`, `account`)

Chỉ mở rộng CDC sau khi thay đổi cách generator ghi master. Hướng đề xuất là cập nhật/insert theo từng khóa (UPSERT), chỉ phát thay đổi thực sự; không xóa sạch rồi COPY lại toàn bảng mỗi ngày. Với delete thật, cần quyết định dùng delete event hay soft-delete và bảo đảm có khóa/before-image đủ để downstream đóng version SCD2 chính xác.

Sau đó, consumer có thể biến đổi các `c/u/d` event thành lịch sử trạng thái. Thiết kế phải thống nhất thời gian hiệu lực dùng `source.ts_ms` hay `updated_at`, cách xử lý nhiều thay đổi cùng một khóa trong một micro-batch, thứ tự theo LSN, và sự kiện đến trễ. Logic này cần tương thích với quy tắc hiện tại: Silver dim chạy tiến theo `cob_dt` và fact join dim theo thời điểm giao dịch.

### Oracle MDM và file SFTP

Giữ batch là lựa chọn hợp lý cho phạm vi hiện tại. Nếu sau này cần gần thời gian thực, có thể bàn riêng về CDC Oracle hoặc cơ chế phát file/event từ hệ thống giả lập. Không đưa thêm connector Oracle hay thay SFTP trong MVP Postgres để tránh làm tăng số thay đổi cần debug cùng lúc.

## 6. Các nâng cấp chất lượng nên làm cùng lộ trình

Những mục dưới đây củng cố tính tin cậy của pipeline; có thể chia theo ưu tiên và không yêu cầu thay stack chính.

### Ưu tiên cao

- **Data quality theo hợp đồng bảng:** kiểm tra khóa null/trùng, freshness, số dòng tối thiểu, miền giá trị và cân đối tổng amount; ghi kết quả vào bảng ops để xem lịch sử.
- **Đối soát nguồn–đích:** báo cáo count/sum theo `cob_dt` hoặc ngày giao dịch; riêng CDC thêm số event theo `op`, topic, partition/offset và độ trễ.
- **Schema evolution:** quản lý thay đổi schema event có kiểm soát; schema sai hoặc không tương thích phải được cách ly và cảnh báo, không làm consumer âm thầm bỏ dữ liệu.
- **Dead-letter/quarantine:** lưu message lỗi kèm thông tin nguồn và lý do để có thể sửa rồi phát lại.
- **Quan sát vận hành:** log có `run_id`, `cob_dt`, batch ID/offset range; dashboard hoặc truy vấn vận hành theo dõi consumer lag, checkpoint tuổi, lỗi, replication slot/WAL và freshness Bronze.
- **Checkpoint bền vững:** đặt checkpoint ở storage bền vững dùng được khi container thay mới; không lưu trong filesystem tạm của container.

### Ưu tiên sau MVP

- **Quản lý Iceberg tốt hơn:** theo dõi số lượng file nhỏ do micro-batch tạo, đặt lịch compact/snapshot expiration phù hợp, không để maintenance xóa dữ liệu còn cần cho recovery.
- **Backfill có phiên bản:** ghi nhận phiên bản logic/SQL và phạm vi chạy lại để giải thích vì sao Gold thay đổi sau khi tính lại.
- **PII và truy cập:** rà soát quyền đọc các tầng; tránh đưa trường nhạy cảm không cần thiết vào Kafka, log hoặc dashboard; giữ nguyên quy tắc masking trước Gold.
- **Tách cấu hình môi trường:** dùng profile và biến môi trường rõ cho local demo; không đưa credential vào YAML, mã nguồn hay cấu hình connector được commit.

## 7. Lộ trình triển khai

| Giai đoạn | Phạm vi | Điều kiện hoàn thành |
|---|---|---|
| 0. Chốt thiết kế | Chọn topic naming, cutover, retention, định nghĩa độ trễ và ngân sách RAM | Có sơ đồ, config mẫu và tiêu chí đối chiếu được duyệt |
| 1. Nền CDC | Bổ sung profile `streaming`, Kafka, Kafka Connect/Debezium; cấu hình logical replication cho `postgres-core` | Connector healthy, topic được tạo, WAL/slot có thể quan sát; profile batch cũ vẫn chạy độc lập |
| 2. CDC Bronze | Spark Structured Streaming đọc topic và ghi Iceberg Bronze CDC với checkpoint bền vững, mã event ổn định, quarantine | Sự kiện thử nghiệm xuất hiện đúng schema; restart không mất và không nhân đôi event đích |
| 3. Tích hợp Silver | MERGE giao dịch mới vào Silver fact, giữ logic point-in-time; kiểm tra late-arriving record | `txn_id` không trùng, thông tin dim vẫn đúng theo ngày giao dịch, đối chiếu count/sum đạt |
| 4. Vận hành và học tập | Runbook start/stop/replay, theo dõi lag/WAL, xử lý lỗi/schema, so sánh batch và CDC | Có thể demo recovery, replay và giải thích đường đi của một giao dịch |
| 5. CDC master (tùy chọn) | Sửa generator thành cập nhật theo khóa; phát CDC cho master; chuyển event thành SCD2 | Không còn full-table delete/reload; lịch sử dim đúng với các thay đổi giả lập đã định trước |

## 8. Tiêu chí nghiệm thu đề xuất

Các con số dưới đây là mục tiêu ban đầu để thảo luận, không phải cam kết hiệu năng trên máy hiện tại.

- Với giao dịch mới được generator ghi vào Postgres, p95 thời gian tới Bronze CDC dưới 60 giây trong demo local.
- Sau khi dừng/khởi động lại Spark consumer, không mất giao dịch và bảng Bronze/Silver không có event hoặc `txn_id` trùng theo khóa đã định nghĩa.
- Có thể truy vết một giao dịch từ Postgres → Kafka offset → Iceberg Bronze CDC → Silver fact → Trino.
- Số dòng và tổng amount đối chiếu được theo phạm vi thời gian; sai lệch được ghi nhận và giải thích, không chỉ nhìn trạng thái service xanh.
- Restart connector/consumer và replay một micro-batch không làm sai Gold hoặc bảng batch hiện tại.
- Thể hiện được trạng thái replication slot, Kafka lag, checkpoint và thông báo khi một thành phần ngừng tiến triển.

## 9. Các thay đổi cần cùng quyết định trước khi code

| Câu hỏi | Đề xuất hiện tại | Lý do cần chốt |
|---|---|---|
| Có chấp nhận thêm Kafka và Debezium không? | Có, chỉ trong profile tùy chọn `streaming` | Đây là hai thành phần mới chính để thực hiện CDC thật từ WAL |
| Bảng nào vào phạm vi CDC đầu tiên? | Chỉ `core.payment_txn` | Append-only, có khóa chính, ít rủi ro với lịch sử SCD2 |
| Có thay cách generator ghi master ngay không? | Chưa; để giai đoạn sau | Cách hiện tại xóa/nạp lại toàn bộ master, không phù hợp để diễn giải CDC master |
| Lịch sử cũ được nạp thế nào? | Batch hiện hữu; CDC chỉ tiếp tục sau mốc cutover | Tránh replay hàng triệu dòng qua Kafka trong MVP và giảm rủi ro trùng/gap |
| Có thay đổi phiên bản Spark/Iceberg không? | Chưa đề xuất đổi; phải kiểm chứng connector tương thích với runtime đang đóng gói | Cần pin artifact Kafka source và kiểm tra đúng Spark 3.5.0/Iceberg 1.4.3 trước khi khóa phiên bản |
| Độ trễ mục tiêu là bao nhiêu? | Tạm đề xuất p95 < 60 giây local | Giúp chọn trigger interval và cân bằng CPU/RAM với batch |
| Có thêm Grafana/Prometheus/UI Kafka không? | Để tùy chọn sau MVP; giai đoạn đầu có thể dùng metrics, log và truy vấn ops | Tránh tăng RAM và số dịch vụ trước khi xác nhận nhu cầu |

## 10. Rủi ro và cách giảm thiểu

- **WAL tăng khi connector ngừng lâu:** replication slot giữ WAL cần thiết; theo dõi dung lượng và cảnh báo, có runbook xử lý slot bị bỏ quên. Không xóa slot tùy tiện khi còn cần resume.
- **Trùng hoặc thiếu ở điểm chuyển batch/CDC:** xác định mốc cutover, lưu metadata offset/LSN, deduplicate theo event ID và đối chiếu với nguồn.
- **Thay đổi schema:** version hóa hợp đồng event, kiểm thử tương thích; đưa record không hợp lệ vào quarantine.
- **Micro-batch tạo nhiều file nhỏ:** đo kích thước batch và lịch compact Iceberg; tránh compact quá thường xuyên vì tốn tài nguyên và tạo snapshot mới.
- **Cạnh tranh tài nguyên (cập nhật 12/12/2026):** trần batch là 12,33 GiB, dashboard dự trù 256 MiB; ngân sách đủ batch + dashboard + streaming tương lai khoảng 16,08 GiB. Worker quảng bá 2560m/2 cores trong container 3584m; batch giữ spark_pool=1. Kafka/Connect/driver stream mới là dự trù, chưa triển khai. Dành RAM cho OS/headroom, đo peak khi có workload thực và lên lịch backfill nặng riêng; giữ Trino healthy trong batch_window/quality. Xem [runbook tài nguyên](../release/v0.1.0/README.md).
- **CDC master không phản ánh thay đổi nghiệp vụ:** chưa capture master cho tới khi generator chuyển sang UPSERT theo khóa và có bộ tình huống thay đổi có thể đối chiếu.
- **Một máy không tạo thành HA:** nhiều container local là môi trường học/demo, không chứng minh broker, object storage, database hay consumer có khả năng chịu lỗi production.

## 11. Kết luận đề xuất

Nâng cấp theo hướng **batch hiện tại + CDC tùy chọn cho giao dịch Postgres**. Giữ nguyên dữ liệu giả lập và các công nghệ đang có; bổ sung Kafka, Debezium và Spark Structured Streaming trong profile riêng sau khi thống nhất phạm vi, tài nguyên, cutover và tiêu chí nghiệm thu. Master Postgres, Oracle và SFTP tiếp tục dùng batch trong MVP. Sau khi luồng giao dịch chạy ổn định và đối chiếu được, mới quyết định có sửa generator và mở rộng CDC cho master hay không.

### Tài liệu tham khảo kỹ thuật

- [Debezium PostgreSQL Connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) — logical decoding, publication/replication slot và yêu cầu vận hành WAL.
- [Spark 3.5 Structured Streaming + Kafka Integration](https://spark.apache.org/docs/3.5.0/structured-streaming-kafka-integration.html) — Kafka source cho Structured Streaming; cần pin package khớp Spark/Scala runtime.
- [Apache Iceberg: Spark Structured Streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/) — ghi streaming vào Iceberg bằng DataStreamWriter và checkpoint; cần kiểm chứng với Iceberg runtime đang dùng.

### Tài liệu trong codebase đã rà soát

- `../README.md`
- `architecture.md`
- `business_overview.md`
- `how_to_run.md`
- `../docker/docker-compose.yml`
- `../docker/spark/conf/spark-defaults.conf`
- `../data_generator/simulate.py` và `config.yml`
- `../code_etl/bronze/core/payment_txn.yml`
- `../code_etl/silver/fact/fact_payment_txn.yml`
