# Khởi động local trên dữ liệu đã có

Từ repo root, cần Docker, .venv Python 3.11 với dashboard/requirements.txt, Node 24.12 và npm ci trong frontend. Dùng MP_PYTHON nếu venv nằm ngoài repo. Xem `./start.sh status` và `./start.sh all --dry-run` trước. Script mở lại đúng container Compose đã tạo, theo project merchantpulse_lakehouse (đổi bằng MP_PROJECT) hoặc merchantpulse_monitoring. Thiếu container thì dừng trước khi khởi động nhóm. Để thiết lập lần đầu xem [quickstart](../docs/runbooks/isolated_stack.md) và [monitoring](monitoring/README.md).

| Lệnh | Phạm vi |
|---|---|
| ./start.sh | PostgreSQL metadata, MinIO, Iceberg REST, Trino, Flask và dashboard production có đăng nhập |
| ./start.sh dashboard | Chỉ Flask và Next.js với Trino đã sẵn sàng |
| ./start.sh batch | Lakehouse, Core, Oracle, SFTP, Spark master/worker và Airflow (web, dag-processor, scheduler) |
| ./start.sh streaming | Core, Kafka và Connect. Connector đã đăng ký có thể tự tiếp tục đọc WAL |
| ./start.sh monitoring | Collector, Prometheus, Alertmanager, Grafana |
| ./start.sh all | Hợp các nhóm và dashboard, cần đủ RAM và container |
| ./start.sh status | Trạng thái và HTTP probe, không khởi động |

Dùng MP_API_PORT và MP_WEB_PORT để đổi 8090/8092, DASHBOARD_TRINO_URL để đổi endpoint truy vấn. Mở http://127.0.0.1:8092/overview. Cổng 8090 phục vụ API và giao diện Flask cũ, không phải dashboard Next.js. API đang chạy chỉ được tái sử dụng khi chế độ đăng nhập và loại kho tài khoản phù hợp; frontend cần khớp mã nguồn và cấu hình API. Nếu không khớp, launcher báo cần restart và không ghi đè tiến trình. Ctrl+C dừng các process dashboard vừa tạo. Docker tiếp tục chạy. Đối chiếu status trước/sau và chỉ dừng container do bạn vừa mở. Không seed, init hay bật Spark streaming writer. Chuyển quyền ghi Silver riêng theo runbook. Healthcheck container được chờ tối đa 300 giây, service không có healthcheck chỉ xác nhận đang chạy. Dashboard kiểm tra thêm serving view và HTTP.

Nhóm batch và all bật cả Airflow scheduler, nên DAG đang bật công tắc sẽ chạy theo lịch. Nếu đã lỡ lượt 01:00, `daily_pipeline_dag` chạy ngay sau khi scheduler lên rồi nạp bù từng ngày. Không muốn chạy thì tắt công tắc DAG trước khi dừng nhóm. Đừng dừng nhóm khi pipeline đang chạy. Bật nhóm batch từ trạng thái tắt hết cần khoảng 15,7 GiB RAM khả dụng (tổng trần 13984 MiB và 2 GiB dự phòng), thiếu thì script dừng trước khi bật dịch vụ nào.

21/12/2026 trên base 989944c, 4 unit test và chạy lặp default/dashboard trên dịch vụ có sẵn đạt. Fingerprint 4 bảng nguồn và 18 snapshot không đổi. Chỉ kiểm tra kế hoạch cho nhóm batch, streaming, monitoring và all, chưa chạy đồng thời các nhóm.

29/12/2026, sửa khởi động mất cấu hình đăng nhập sau reboot. 89 kiểm thử operations,
auth và workflow đạt, production build và kiểm tra trình duyệt với tài khoản có sẵn
đạt. Chạy lại `start.sh dashboard` dùng đúng phiên hiện tại, không build lại hoặc
đổi supervisor. Kiểm tra trước/sau restart xác nhận tài khoản, vai trò, mật khẩu băm
và mã mời không thay đổi.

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

Cả ba lệnh nhận default, dashboard, batch, streaming, monitoring hoặc all. Mặc định gồm nhóm lưu trữ và dashboard. Dashboard giữ terminal khi có tiến trình mới.

## Đăng nhập và bản build sau khi khởi động lại máy

`start.sh` và `restart.sh` mặc định `MP_DASHBOARD_LOGIN=1`, `DASHBOARD_PRODUCTION=1`.
Nếu `.dashboard/auth.sqlite3` đã có, launcher tự chọn kho này; nếu không có thì dùng
`.dashboard/users.json`. Các biến `MP_DASHBOARD_AUTH_DB` và `MP_DASHBOARD_USERS` đặt
rõ trong môi trường vẫn được ưu tiên. Tài khoản, mật khẩu, vai trò và mã mời được giữ
nguyên; launcher không migrate, tạo lại DB hoặc tự cấp tài khoản. Nếu chưa có tài
khoản, tạo bằng CLI theo [hướng dẫn đăng nhập](../frontend/README.md#đăng-nhập-và-đăng-ký-bằng-mã-mời).

Lần đầu chạy hoặc khi source, dependency lock hay cổng API thay đổi, launcher build
production trước khi mở frontend. Những lần tiếp theo dùng lại build khớp cấu hình.
Build cũ được giữ trong `.mp-runtime/dashboard-build-*`; nếu build lỗi, khôi phục
artifact cũ và dừng khởi động. Không trả về bản cũ dưới thông báo khởi động thành công.

Muốn chạy demo không đăng nhập hoặc phát triển, phải chọn rõ cho cả start/restart.

```bash
MP_DASHBOARD_LOGIN=0 ./start.sh dashboard
DASHBOARD_PRODUCTION=0 ./start.sh dashboard
```

Lệnh thứ hai vẫn yêu cầu đăng nhập. Backend Flask chạy trực tiếp bằng `python -m
flask` giữ mặc định demo cũ; dùng launcher để có cấu hình đăng nhập tự động.

- MP_PROJECT chọn project batch. MP_MONITOR_PROJECT chọn project monitoring. Các nhóm dùng chung dịch vụ, ví dụ batch và streaming dùng chung postgres-core. Dừng một nhóm có thể ảnh hưởng nhóm khác nếu chính launcher đã mở dịch vụ chung đó. Dùng terminal riêng và xem tình trạng writer trước khi dừng.
- Launcher ghi ID, thời điểm Docker khởi động, danh tính của chính nó và của Flask, Next.js nó mở vào thư mục .mp-runtime của checkout. Danh tính gồm PID, thư mục chạy và thời điểm mở, nên PID được cấp lại cho chương trình khác không bị nhầm. Nếu launcher bị tắt đột ngột (kill, đóng terminal), Flask và Next.js có thể còn chạy: lệnh stop, restart và lần start kế tiếp khi thiếu một trong hai sẽ dừng đúng các tiến trình đã ghi. Lệnh stop chỉ gửi SIGTERM tới supervisor đúng phiên trên Linux có pidfd và dừng ngược thứ tự những container launcher đã mở. Container đã chạy trước hoặc được khởi động lại từ bên ngoài vẫn được giữ nguyên. Không xóa volume.
- Restart thực hiện stop rồi start. API/web chạy bên ngoài launcher chỉ được dùng lại nếu vượt kiểm tra cấu hình. Launcher không dừng tiến trình bên ngoài. Với dịch vụ systemd, dùng đúng tên unit và kiểm tra thư mục chạy trước khi restart, không kill PID để tránh dịch vụ tự mở lại.
- Khi thiếu container, chạy hướng dẫn cài mới trong project riêng. Khi thiếu RAM, chạy từng nhóm. Không chạy đồng thời nhiều writer trên cùng bảng hoặc checkpoint.
