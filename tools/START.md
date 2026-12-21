# Khởi động local trên dữ liệu đã có

Từ repo root, cần Docker, .venv Python 3.11 với dashboard/requirements.txt, Node 24.12 và npm ci trong frontend. Dùng MP_PYTHON nếu venv nằm ngoài repo. Xem `./start.sh status` và `./start.sh all --dry-run` trước. Script mở lại đúng container Compose đã tạo, theo project merchantpulse_lakehouse (đổi bằng MP_PROJECT) hoặc merchantpulse_monitoring. Thiếu container thì dừng trước khi khởi động nhóm. Để thiết lập lần đầu xem [quickstart](../release/v0.3.0/QUICKSTART.md) và [monitoring](monitoring/README.md).

| Lệnh | Phạm vi |
|---|---|
| ./start.sh | PostgreSQL metadata, MinIO, Iceberg REST, Trino, Flask và Next.js dev |
| ./start.sh dashboard | Chỉ Flask và Next.js với Trino đã sẵn sàng |
| ./start.sh batch | Lakehouse, Core, Oracle, SFTP, Spark master/worker và Airflow web |
| ./start.sh streaming | Core, Kafka và Connect. Connector đã đăng ký có thể tự tiếp tục đọc WAL |
| ./start.sh monitoring | Collector, Prometheus, Alertmanager, Grafana |
| ./start.sh all | Hợp các nhóm và dashboard, cần đủ RAM và container |
| ./start.sh status | Trạng thái và HTTP probe, không khởi động |

Dùng MP_API_PORT và MP_WEB_PORT để đổi 8090/8092, DASHBOARD_TRINO_URL để đổi endpoint truy vấn. Mở http://127.0.0.1:8092/overview. API đang chạy được tái sử dụng khi trả đúng service-status, không tự nạp bản code mới. Ctrl+C dừng các process dashboard vừa tạo. Docker tiếp tục chạy. Đối chiếu status trước/sau và chỉ dừng container do bạn vừa mở. Không seed, init, bật Airflow scheduler hay Spark streaming writer. Chuyển quyền ghi Silver riêng theo runbook. Healthcheck container được chờ tối đa 300 giây, service không có healthcheck chỉ xác nhận đang chạy. Dashboard kiểm tra thêm serving view và HTTP.

21/12/2026 trên base 989944c, 4 unit test và chạy lặp default/dashboard trên dịch vụ có sẵn đạt. Fingerprint 4 bảng nguồn và 18 snapshot không đổi. Chỉ kiểm tra kế hoạch cho nhóm batch, streaming, monitoring và all, chưa chạy đồng thời các nhóm.
