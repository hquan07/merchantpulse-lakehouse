# Kafka UI — quan sát CDC local bằng Kafbat

Kafbat UI **1.5.1** xem broker, topic/partition/offset, key/value, JSON, timestamp
và consumer group. UI hạ tầng này chạy độc lập với Next.js/Flask và không refresh
Gold/dashboard. Broker kết nối nội bộ bằng `kafka-cdc:9092`, không phải localhost.
Profile **`kafka-ui`** là tùy chọn; mặc định vẫn `lakehouse,batch`. Không dependency
nào trong service UI tự bật Kafka, Connect, consumer, seed hoặc baseline storage.

## Mở phiên demo đã nghiệm thu ngày 22/12/2026

Tại repo triển khai UI:

```bash
cd /home/hquan07/Desktop/merchantpulse-lakehouse
python3.11 -m tools.cdc.kafka_ui start \
  --session /home/hquan07/Desktop/Final_Project/merchantpulse-kafka-ui-demo-20261222/artifacts/p9/kafka-ui/session.json \
  --port 18082
```

Mở **[http://127.0.0.1:18082](http://127.0.0.1:18082)**. Chọn cluster
`merchantpulse` → Topics → `cdc.core.payment_txn` → Messages. Chọn **Newest** rồi
**Refresh**, hoặc dùng ô tìm kiếm `P9_KAFKA_UI_20261222_001` / `002`. Nhấn dòng
message để mở key/value dạng cây JSON; bật Preview nếu muốn xem ngay trong bảng.

[Link thẳng Messages](http://127.0.0.1:18082/ui/clusters/merchantpulse/all-topics/cdc.core.payment_txn/messages?limit=100&mode=LATEST).
Trong Overview có first/next offset, leader/replica và partition. Cột timestamp
trong Messages là Kafka record timestamp; `payload.after.event_time` và
`created_at` là thời gian nghiệp vụ/nguồn riêng. Probe P9 dùng event_time cố định
14/12/2026, không phải thời gian vừa bấm probe. Giá trị Decimal như `amount` giữ
encoding Debezium bytes/base64 theo schema (`scale=2`), không phải lỗi UI.

Demo nằm ở clone sạch riêng, project **`merchantpulse_p9_demo_kafkaui_20261222`**;
UI nằm ở project **`merchantpulse_kafka_ui_kafkaui_20261222`**. UI chỉ attach vào
network demo đã có **`merchantpulse_p9_demo_kafkaui_20261222_default`**. Không expose
host port broker, không attach network baseline hoặc dùng volume/checkpoint nguồn.
Clone P9 dùng commit `a7cac9c`; helper UI trong repo chính nhận đường dẫn session
nên không cần chép cấu hình UI vào clone đó.

`start` kiểm tra manifest/hash Compose, namespace/token, labels network/broker,
broker healthy và port còn trống. Helper chỉ chạy `up --no-deps kafka-ui` của file
Compose dành riêng UI. Port dùng `--port` hoặc biến `KAFKA_UI_PORT` (mặc định 18082),
luôn bind **127.0.0.1**, không có tùy chọn bind công khai. Không tự dừng ứng dụng
đang chiếm port. `start` lặp trên đúng UI/session/port đang chạy là idempotent.

Nếu demo đã dừng, resume **cùng session** trước khi mở UI:

```bash
cd /home/hquan07/Desktop/Final_Project/merchantpulse-kafka-ui-demo-20261222
python3.11 -m tools.cdc.p9_demo start --session artifacts/p9/kafka-ui/session.json
```

Không chạy lại `init`, bootstrap, seed hoặc cutover trên phiên đã có dữ liệu.
Nếu cần một demo khác, dùng workflow P9 trong [README](README.md) từ một clone sạch,
namespace/session mới; không bỏ guard checkout sạch hoặc sửa manifest để tái dùng
nguồn baseline. Helper UI nhận được đường dẫn session của clone khác.

## Tạo và tìm probe mới

Trong **clone P9**, dùng ID mới có tiền tố `P9_`:

```bash
cd /home/hquan07/Desktop/Final_Project/merchantpulse-kafka-ui-demo-20261222
python3.11 -m tools.cdc.p9_demo probe --session artifacts/p9/kafka-ui/session.json \
  --id P9_KAFKA_UI_MANUAL_001
python3.11 -m tools.cdc.p9_demo trace --session artifacts/p9/kafka-ui/session.json
```

Trở lại Messages → Refresh, tìm ID vừa dùng. Key JSON có
`payload.txn_id`; value có `payload.after.txn_id` giống hệt, `op=c`, source
`core.payment_txn`, cùng partition/offset ở bảng. Mỗi ID mới tạo một giao dịch
synthetic; lặp cùng ID không tạo thêm giao dịch. Probe P9 là PAYMENT SUCCESS
123.45 VND, merchant/store synthetic, chỉ nằm trong nguồn và sink demo riêng.
`trace` kiểm tra tiếp Bronze CDC và Silver; việc thấy message trong UI chỉ chứng
minh Kafka đã có event, chưa chứng minh Spark/sink đã bắt kịp.

Trong Consumers, Kafbat hiển thị group và lag khi Kafka có committed group offsets.
**Spark Structured Streaming quản lý tiến độ bằng checkpoint**, không commit tiến
độ sink vào Kafka consumer group. Các group `console-consumer-*` từ công cụ trace
có thể EMPTY và `consumerLag=null` (UI hiển thị 0); không suy ra Spark lag=0 từ đó.
Dùng `p9_demo status/trace` và committed checkpoint để đánh giá Spark.

## Dừng riêng UI và mở lại

```bash
cd /home/hquan07/Desktop/merchantpulse-lakehouse
python3.11 -m tools.cdc.kafka_ui status \
  --session /home/hquan07/Desktop/Final_Project/merchantpulse-kafka-ui-demo-20261222/artifacts/p9/kafka-ui/session.json
python3.11 -m tools.cdc.kafka_ui stop \
  --session /home/hquan07/Desktop/Final_Project/merchantpulse-kafka-ui-demo-20261222/artifacts/p9/kafka-ui/session.json
# Mở lại bằng lệnh start ở đầu tài liệu.
```

Chỉ container UI dừng; broker/Connect/Spark tiếp tục chạy. Không `down`, không xóa
volume/network/topic/slot/checkpoint. Muốn dừng cả demo sau khi quan sát, dừng UI
trước rồi dùng `p9_demo stop --session artifacts/p9/kafka-ui/session.json` trong
clone P9. Giữ volume/session để resume; không dùng `reset` để dừng.

## Chế độ chỉ đọc và giới hạn quyền thực tế

Cấu hình `KAFKA_CLUSTERS_0_READONLY=true`, dynamic config **false**, MCP **false**,
key/value serde **String** cho schema-enabled Debezium JSON. Không cấu hình Kafka
Connect hoặc Schema Registry trong UI, không truyền credential vào UI/frontend,
không mount Docker socket hoặc checkpoint. UI không có volume dữ liệu, root
filesystem read-only, chạy user image không phải root, tmpfs `/tmp`, drop mọi
capability và bật `no-new-privileges`.

Đã kiểm tra cả giao diện (Produce Message/Dropdown bị disable) và backend: API
produce, xóa/sửa topic, reset group offsets đều trả **HTTP 405 / code 4003 / This
cluster is in read-only mode**. Các request kiểm dùng tên topic/group **không tồn
tại**, nên không thể sửa dữ liệu thật nếu có lỗi gate. Đây là enforcement ở
**backend Kafbat**, không chỉ ẩn nút giao diện.

Broker demo hiện có `authorizer.class.name` rỗng, listener **PLAINTEXT**, không
SASL/ACL. Vì vậy broker **không cấp một principal chỉ đọc riêng cho UI**. Client
kết nối trực tiếp vào network demo vẫn có thể ghi; việc đổi read-only của ứng dụng
hoặc thay client không bị broker chặn. Không thay auth/ACL broker trong công việc
này. Khi cần bảo vệ ở broker, phải thiết kế principal + READ/DESCRIBE ACL riêng
trong một thay đổi được duyệt; local UI read-only không thay thế được lớp đó.

UI không có login vì chỉ phục vụ localhost trên máy demo. Không public port,
reverse proxy ra LAN/Internet hoặc sửa static config để cho phép thao tác ghi.
Không dùng topic/message preview như một công cụ cập nhật dữ liệu.

## Phiên bản, tài nguyên và cấu hình baseline

Image pin cả version và digest:

```text
ghcr.io/kafbat/kafka-ui:v1.5.1@sha256:c0585fdfed6a9b8adedc3b0965113d4a84f292d61e58a2c7dcc603394defb7d1
```

UI hiển thị v1.5.1/commit `d769a08`; chạy Java 25.0.5.1 riêng trong container,
không đổi Java của Spark. Đã test trực tiếp với Kafka **3.9.0**/KRaft và event
Debezium **3.0.8.Final** hiện có. Primary sources:

- [Release v1.5.1](https://github.com/kafbat/kafka-ui/releases/tag/v1.5.1): gồm bản sửa thao tác consumer offset trên cluster read-only.
- [Cấu hình Kafbat](https://ui.docs.kafbat.io/configuration/configuration-file): read-only, bootstrap servers, serde.
- [Filter read-only tại tag đã pin](https://github.com/kafbat/kafka-ui/blob/v1.5.1/api/src/main/java/io/kafbat/ui/config/ReadOnlyModeFilter.java): chặn API ghi; GET/OPTIONS và thao tác filter/analysis an toàn là ngoại lệ.
- [Tests upstream](https://github.com/kafbat/kafka-ui/blob/v1.5.1/api/src/test/java/io/kafbat/ui/ReadOnlyModeTests.java): kỳ vọng HTTP 405.

UI cap **768 MiB**, heap **128–384 MiB**; quan sát khoảng 350 MiB ở tải demo nhỏ.
Đây là phần ngân sách bổ sung, không phải benchmark tải lớn. Kiểm `free -h`, disk,
`docker stats --no-stream` trước khi mở thêm job; không chạy backfill nặng đồng thời.

Để kiểm profile mặc định (không khởi động service):

```bash
docker compose --env-file docker/.env.example -f docker/docker-compose.yml \
  --profile lakehouse --profile batch config --services
```

Không có `kafka-ui` trong kết quả. Kiểm thử so Compose render của mọi service batch
và streaming hiện hữu với HEAD trước thay đổi: giữ nguyên hoàn toàn. Chỉ thêm
service UI cùng profile mới. Kafka/Connect/consumer/checkpoint/schema không đổi.

Trên baseline, **chỉ khi broker baseline đã được operator chủ động bật và healthy**,
có thể dùng service UI trong Compose chính. Công việc nghiệm thu này không bật
streaming baseline. Kiểm port trước, rồi chỉ bật UI:

```bash
export KAFKA_UI_PORT=18082
python3.11 -c 'import os,socket; s=socket.socket(); s.bind(("127.0.0.1", int(os.environ["KAFKA_UI_PORT"])))'
docker compose --env-file docker/.env -f docker/docker-compose.yml \
  --profile kafka-ui up -d --no-deps --wait kafka-ui
# Dừng riêng UI baseline:
docker compose --env-file docker/.env -f docker/docker-compose.yml \
  --profile kafka-ui stop kafka-ui
```

Không chạy đồng thời UI baseline và UI demo trên cùng host port. Demo dùng
`kafka-ui-demo.yml` + external network được xác minh; không chạy Compose chính với
`-p` demo vì điều đó có thể tạo nhầm service/volume/network khác.

## Nghiệm thu

Ngày 22/12/2026: UI localhost healthy; topic/partition/offset và JSON probe nhìn
thấy trong browser thật; consumer group API/UI đọc được; bốn API ghi bị từ chối
read-only; dừng riêng UI giữ nguyên container ID/start time của broker/consumer.
Probe thứ hai được phát và trace trong lúc UI dừng, sau đó xem lại được khi mở UI.
Không chạy streaming baseline, không đổi container của các project đang chạy.

9 test mới kiểm profile isolation, port binding/collision, manifest/namespace/
network/session guards. Suite CDC hiện có: 50 pass, 2 skip do yêu cầu môi trường.
Compose config/lint/syntax qua. Raw evidence local:
`/home/hquan07/Desktop/Final_Project/kafka-ui-acceptance-20261222/`.
