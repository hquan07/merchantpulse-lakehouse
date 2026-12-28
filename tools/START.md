# Khởi động local trên dữ liệu đã có

Từ repo root, cần Docker, .venv Python 3.11 với dashboard/requirements.txt, Node 24.12 và npm ci trong frontend. Dùng MP_PYTHON nếu venv nằm ngoài repo. Xem `./start.sh status` và `./start.sh all --dry-run` trước. Script mở lại đúng container Compose đã tạo, theo project merchantpulse_lakehouse (đổi bằng MP_PROJECT) hoặc merchantpulse_monitoring. Thiếu container thì dừng trước khi khởi động nhóm. Để thiết lập lần đầu xem [quickstart](../release/v0.3.0/QUICKSTART.md) và [monitoring](monitoring/README.md).

| Lệnh | Phạm vi |
|---|---|
| ./start.sh | PostgreSQL metadata, MinIO, Iceberg REST, Trino, Flask và Next.js dev |
| ./start.sh dashboard | Chỉ Flask và Next.js với Trino đã sẵn sàng |
| ./start.sh batch | Lakehouse, Core, Oracle, SFTP, Spark master/worker và Airflow (web, dag-processor, scheduler) |
| ./start.sh streaming | Core, Kafka và Connect. Connector đã đăng ký có thể tự tiếp tục đọc WAL |
| ./start.sh monitoring | Collector, Prometheus, Alertmanager, Grafana |
| ./start.sh all | Hợp các nhóm và dashboard, cần đủ RAM và container |
| ./start.sh status | Trạng thái và HTTP probe, không khởi động |

Dùng MP_API_PORT và MP_WEB_PORT để đổi 8090/8092, DASHBOARD_TRINO_URL để đổi endpoint truy vấn. Mở http://127.0.0.1:8092/overview. API đang chạy được tái sử dụng khi trả đúng service-status, không tự nạp bản code mới. Ctrl+C dừng các process dashboard vừa tạo. Docker tiếp tục chạy. Đối chiếu status trước/sau và chỉ dừng container do bạn vừa mở. Không seed, init hay bật Spark streaming writer. Chuyển quyền ghi Silver riêng theo runbook. Healthcheck container được chờ tối đa 300 giây, service không có healthcheck chỉ xác nhận đang chạy. Dashboard kiểm tra thêm serving view và HTTP.

Nhóm batch và all bật cả Airflow scheduler, nên DAG đang bật công tắc sẽ chạy theo lịch. Nếu đã lỡ lượt 01:00, `daily_pipeline_dag` chạy ngay sau khi scheduler lên rồi nạp bù từng ngày. Không muốn chạy thì tắt công tắc DAG trước khi dừng nhóm. Đừng dừng nhóm khi pipeline đang chạy. Bật nhóm batch từ trạng thái tắt hết cần khoảng 15,7 GiB RAM khả dụng (tổng trần 13984 MiB và 2 GiB dự phòng), thiếu thì script dừng trước khi bật dịch vụ nào.

21/12/2026 trên base 989944c, 4 unit test và chạy lặp default/dashboard trên dịch vụ có sẵn đạt. Fingerprint 4 bảng nguồn và 18 snapshot không đổi. Chỉ kiểm tra kế hoạch cho nhóm batch, streaming, monitoring và all, chưa chạy đồng thời các nhóm.

## Vận hành bản demo trên Linux

Dùng cùng checkout và biến môi trường cho cả ba script. Trước khi khởi động, chạy `./start.sh status` để xem commit của checkout và cổng hiện có. Commit này chỉ nhận diện mã trên đĩa. Một dịch vụ đã chạy từ trước có thể dùng bản khác.

```bash
./start.sh dashboard
# Mở terminal thứ hai trong cùng checkout
./stop.sh dashboard --dry-run
./restart.sh dashboard
# Từ terminal khác
./stop.sh dashboard
```

Cả ba lệnh nhận default, dashboard, batch, streaming, monitoring hoặc all. Mặc định gồm nhóm lưu trữ và dashboard. Dashboard giữ terminal khi có tiến trình mới. Đặt DASHBOARD_PRODUCTION=1 để dùng bản đã build trong frontend với cùng biến và API_INTERNAL_URL trỏ đúng cổng Flask. Mặc định vẫn dùng Next dev.

- MP_PROJECT chọn project batch. MP_MONITOR_PROJECT chọn project monitoring. Các nhóm dùng chung dịch vụ, ví dụ batch và streaming dùng chung postgres-core. Dừng một nhóm có thể ảnh hưởng nhóm khác nếu chính launcher đã mở dịch vụ chung đó. Dùng terminal riêng và xem tình trạng writer trước khi dừng.
- Launcher ghi ID, thời điểm Docker khởi động và danh tính tiến trình cha vào thư mục .mp-runtime của checkout. Lệnh stop chỉ gửi SIGTERM tới supervisor đúng phiên trên Linux có pidfd và dừng ngược thứ tự những container launcher đã mở. Container đã chạy trước hoặc được khởi động lại từ bên ngoài vẫn được giữ nguyên. Không xóa volume.
- Restart thực hiện stop rồi start. Nếu API hoặc web đã chạy bên ngoài launcher, lệnh có thể dùng lại bản đang chạy. Khi cần xác nhận phiên bản, mở cặp cổng mới trong checkout riêng. Không dùng restart để thay thế tiến trình chưa xác minh.
- Khi thiếu container, chạy hướng dẫn cài mới trong project riêng. Khi thiếu RAM, chạy từng nhóm. Không chạy đồng thời nhiều writer trên cùng bảng hoặc checkpoint.
