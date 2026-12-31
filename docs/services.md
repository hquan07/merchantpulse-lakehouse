# Dịch vụ và cổng

[Cài đặt và chạy](how_to_run.md) · [Compose chính](../docker/docker-compose.yml) · [Cấu hình mẫu](../docker/.env.example) · [Danh sách image](../docker/images.lock.json)

## Chọn đúng tập dịch vụ

| Tác vụ | Dịch vụ cần kiểm tra |
|---|---|
| Đọc Gold và Insights đã công bố | PostgreSQL catalog, MinIO, Iceberg REST và Trino batch, sau đó Flask và Next.js trên host |
| Nạp batch mới | Profile `lakehouse,batch` đầy đủ. Kiểm tra riêng job khởi tạo và scheduler trước khi nạp. |
| Xem CDC đã công bố | Catalog, MinIO, REST và Trino của phiên P10. Để có snapshot mới cần thêm nguồn, Kafka, Connect, consumer và publisher. |
| Chạy model offline | Python 3.11 và môi trường ML riêng |
| Chạy DAG nghiệm thu Insights | Dịch vụ đọc batch, quyền publish đúng đích, image Airflow và tài nguyên cho job hữu hạn. Xem [giới hạn launcher](runbooks/isolated_stack.md#insights). |

## Compose chính

Cổng dưới đây là **host → container theo file mẫu**. File env, biến shell hoặc overlay của phiên có thể thay đổi cổng host. Tên service dùng cho Compose khác tên container Docker. Dấu — nghĩa là không khai báo cổng host.

| Service | Profile | Cổng mẫu | Vai trò |
|---|---|---|---|
| `postgres` | lakehouse | 5433 → 5432 | Metadata Airflow và catalog |
| `postgres-accounts` | lakehouse | — | Tạo tài khoản dịch vụ trong Postgres, chạy một lần |
| `postgres-core` | lakehouse, streaming | 5434 → 5432 | Giao dịch Core |
| `minio` | lakehouse | 9000 → 9000, 9001 → 9001 | Object storage và console |
| `mc` | lakehouse | — | Tạo bucket và tài khoản MinIO, chạy một lần |
| `catalog-migrate` | lakehouse | — | Nâng cấp database của catalog, chạy một lần |
| `iceberg-rest` | lakehouse | 8181 → 8181 | Catalog Iceberg REST (Lakekeeper) |
| `catalog-setup` | lakehouse | — | Khai báo kho dữ liệu cho catalog, chạy một lần |
| `oracle` | batch | 1521 → 1521 | Master data |
| `sftp-data-init` | batch | — | Khởi tạo thư mục SFTP, chạy một lần |
| `sftp` | batch | 2222 → 22 | File Switch |
| `spark-master` | batch | 8080 → 8080, 7077 → 7077 | UI và Spark master |
| `spark-worker` | batch | 8081 → 8081 | Worker thực thi Spark |
| `airflow-init` | batch | — | Khởi tạo Airflow, chạy một lần |
| `airflow-webserver` | batch | 8084 → 8080 | Airflow UI |
| `airflow-scheduler` | batch | — | Điều phối DAG, chạy driver Spark |
| `airflow-dag-processor` | batch | — | Đọc file DAG |
| `source-seed` | batch | — | Khởi tạo dữ liệu nguồn, chạy một lần |
| `trino` | batch | 8085 → 8080 | SQL batch, serving và Insights |
| `data-generator` | tools | — | Công cụ phát dữ liệu theo yêu cầu |
| `kafka-cdc` | streaming | 19092 → 19092 | Broker, listener nội bộ 9092 |
| `kafka-cdc-init` | streaming | — | Khởi tạo Kafka, chạy một lần |
| `payment-txn-stream` | streaming | — | Consumer Spark, checkpoint và cập nhật Silver |
| `connect-cdc` | streaming | 18083 → 8083 | Kafka Connect và Debezium |
| `kafka-ui` | kafka-ui | 18082 → 8080 | Xem Kafka, chỉ đọc |

Kiểm kê cấu hình mà không bật dịch vụ. File mẫu bật 19 service, gồm 12 service thường trực và 7 job một lần. Lệnh thứ hai liệt kê đủ 25 service của mọi profile.

```bash
docker compose --env-file docker/.env.example -f docker/docker-compose.yml config --services
docker compose --env-file docker/.env.example -f docker/docker-compose.yml --profile '*' config --services
```

## P10 và ứng dụng trên host

P9/P10 tạo project Compose riêng từ [cấu hình Kafka](../tools/cdc/integration.yml) và [cấu hình catalog](../tools/cdc/integration_rest.yml). Tên `pg`, `catalog-pg`, `connect`, `consumer` và các volume thuộc session. Không dùng Compose chính để quản lý chúng.

- Kiểm tra các image local trước phiên mới bằng lệnh dưới. Nếu thiếu, xem [thứ tự build và yêu cầu tách tag](../release/v0.2.0/OPERATIONS.md#build-and-independent-startup). Không ghi đè image của baseline. Nếu 28085 đã bận, dùng phiên sở hữu cổng đó để đọc hoặc hoãn phiên mới. Helper P10 kiểm tra cố định cổng này.
- Flask đọc batch qua `DASHBOARD_TRINO_URL` và CDC qua `DASHBOARD_REALTIME_TRINO_URL`. Khi thiếu URL thứ hai, Flask có thể dùng lại client batch. Chỉ bật CDC khi đã xác minh đích. View P10 nằm ở catalog riêng.
- Next.js chuyển tiếp API bằng `API_INTERNAL_URL`. Trình duyệt chỉ cần cổng Next.js. Playwright mặc định cần cả 8090 và 8092 trống để chạy fixture riêng.

```bash
docker image inspect --format '{{.Id}}' merchant-stream:3.5.10-kafka3.4.1-iceberg1.7.2-v0.2.0 \
  merchant-minio:2026-08-04-v0.2.0 merchant-mc:2026-09-16-v0.2.0 \
  merchant-trino:481-v0.2.0 merchant-generator:1-py311-v0.2.0
```

## Đổi cổng dashboard

Ví dụ dùng Trino của P6 với offset 30000. Xác nhận 38085 là cổng trong session và 38090, 38092 còn trống. P6 không kiểm tra trước cổng Next.js 38092. Dùng hai terminal tại clone đã cài dependency, không build chồng thư mục Next.js đang chạy.

```bash
# Terminal 1
DASHBOARD_TRINO_URL=http://127.0.0.1:38085 .venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 38090
```

```bash
# Terminal 2
cd frontend
export API_INTERNAL_URL=http://127.0.0.1:38090
export DASHBOARD_PRODUCTION=1
npm run build && ./node_modules/.bin/next start --hostname 127.0.0.1 --port 38092
```

Mở [Tổng quan thử nghiệm](http://127.0.0.1:38092/overview). Mở theo cách này thì Flask không yêu cầu đăng nhập và chỉ nhận trình duyệt trên cùng máy.

## Chẩn đoán nhanh

| Dấu hiệu | Kiểm tra |
|---|---|
| MinIO không trả lời ở 9000 | Chạy `docker compose ... port minio 9000` với đúng project và env của bản đang chạy. Cổng host lấy từ `MINIO_API_PORT` trong `docker/.env`. |
| Trino healthy nhưng metadata lỗi | Kiểm tra catalog, serving views và URL Flask. Trino P10 độc lập không có Gold batch. |
| Flask trả đúng, Next.js trả lỗi | So upstream build và start, kiểm tra cổng proxy, tránh dùng build của phiên khác. |
| P6 chưa ready | Xem log startup và readiness. Kiểm tra OOM, job nào thoát khác 0 hoặc service chưa healthy. Không seed lần nữa. |
| P10 stale hoặc số liệu đứng yên | So watermark, thời điểm projection và trạng thái publisher. Nguồn idle có thể cho cùng số liệu ở nhiều lần đọc. |
| Insights thiếu hoặc cũ | Kiểm tra run được công bố, snapshot đầu vào và coverage trước khi cân nhắc chạy lại. |
