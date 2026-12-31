# MerchantPulse Lakehouse

Nền tảng dữ liệu thanh toán dành cho ngân hàng, từ thu thập giao dịch QR/POS đến đối soát, báo cáo và phân tích merchant. Dự án dùng dữ liệu giả lập để minh họa một hệ thống Data Engineering trên máy local.

[Cài đặt](docs/how_to_run.md) · [Kiến trúc](#4-kiến-trúc) · [Dashboard](#8-dashboard) · [Kết quả](#10-kết-quả) · [Chạy thử](#11-chạy-thử) · [Tài liệu](#15-tài-liệu)

## 1. Tổng quan dự án

MerchantPulse kết nối dữ liệu giao dịch, danh mục và đối soát từ nhiều hệ thống để tạo một nguồn báo cáo thống nhất. Đội vận hành có thể theo dõi doanh thu, tìm giao dịch POS chênh lệch và xem hồ sơ merchant trên dashboard. Đội dữ liệu có thể truy vấn các bảng Iceberg bằng SQL và kiểm tra nguồn gốc số liệu.

Phạm vi đã nghiệm thu gồm batch trên 334 ngày dữ liệu (01/01 – 30/11/2026), dashboard, Insights trên 61 ngày cuối và CDC trong môi trường cô lập. Đây là bản demo một máy, sử dụng dữ liệu giả lập. [Trạng thái v1.0](release/v1.0.0/STATUS.md) ghi rõ kết quả và phần còn thiếu.

## 2. Bài toán nghiệp vụ

Ngân hàng nhận thanh toán cho cửa hàng và merchant, trong khi dữ liệu nằm ở Core PostgreSQL, danh mục Oracle và file đối soát Switch trên SFTP. Khi doanh thu giảm, người dùng cần kiểm tra kỳ báo cáo, giao dịch thất bại, hoàn tiền và chênh lệch POS trước khi kết luận nguyên nhân.

| Người dùng | Câu hỏi | Đầu ra |
|---|---|---|
| Quản lý kinh doanh | Doanh thu thay đổi ở ngày hoặc khu vực nào? | Tổng quan, Doanh thu, Khu vực |
| Chuyên viên merchant | Merchant nào tăng trưởng và có thể so sánh với nhóm nào? | Xếp hạng theo ngành, Merchant 360 |
| Đội đối soát | Core và Switch lệch số tiền hay thiếu giao dịch? | Báo cáo đối soát POS |
| Đội vận hành | Nguồn có cập nhật không, tín hiệu nào cần kiểm tra? | CDC cô lập, trạng thái dữ liệu, Insights |

[Xem chi tiết nghiệp vụ và hạt dữ liệu](docs/business_overview.md).

## 3. Tính năng chính

- **Batch Lakehouse:** nạp nguồn vào Bronze, chuẩn hóa và lưu lịch sử ở Silver, tổng hợp báo cáo ở Gold.
- **Đối soát:** so giao dịch POS giữa Core và Switch, phân loại thiếu giao dịch hoặc lệch số tiền.
- **CDC:** theo dõi thay đổi từ PostgreSQL qua Debezium, Kafka và Spark. Dashboard có cửa sổ 5, 15, 60 phút khi kết nối phiên CDC riêng.
- **Dashboard:** lọc báo cáo, xem biểu đồ và bảng, so sánh merchant, tải dữ liệu và kiểm tra độ mới.
- **Insights và xử lý:** cảnh báo, nhóm merchant, dự báo 7 ngày, đánh giá mô hình và hồ sơ xử lý lưu riêng trong SQLite.
- **Giám sát:** theo dõi pipeline và cảnh báo cục bộ với Prometheus, Alertmanager và Grafana.

## 4. Kiến trúc

```mermaid
flowchart LR
    PG["PostgreSQL · Core"] --> B["Bronze · Iceberg"]
    OR["Oracle · MDM"] --> B
    SF["SFTP · Switch"] --> B
    B --> S["Silver · làm sạch, SCD2, facts"]
    S --> G["Gold · báo cáo"]
    G --> T["Trino · serving views"]
    G --> I["Insights · kết quả đã công bố"]
    I --> T
    T --> A["Flask API"]
    A --> N["Next.js dashboard"]
    A <--> W[("SQLite · hồ sơ xử lý")]
    PG -. "CDC tùy chọn" .-> D["Debezium / Kafka"]
    D --> K["Spark Streaming"]
    K --> C["Iceberg CDC · phiên riêng"]
    C -. "Trino CDC riêng" .-> A
```

Spark thực hiện biến đổi dữ liệu, MinIO lưu object của bảng Iceberg, Airflow điều phối các job batch. Trino cung cấp SQL cho API và người dùng phân tích. CDC dùng nguồn và đích riêng trong phiên nghiệm thu; số liệu CDC không cộng vào Gold.

[Kiến trúc chi tiết và cách tính KPI](release/v0.3.0/ARCHITECTURE.md).

## 5. Luồng dữ liệu

1. Generator tạo giao dịch và danh mục giả lập cho PostgreSQL, Oracle và file Switch trên SFTP.
2. Bronze lưu dữ liệu nguồn theo ngày xử lý. File Switch được kiểm tra số dòng và tổng tiền trước khi nạp.
3. Silver chuẩn hóa giao dịch, xử lý khóa và lịch sử thuộc tính, đối soát Core với Switch.
4. Gold tổng hợp doanh thu theo ngày, kỳ, merchant và khu vực. Serving views cung cấp dữ liệu có thể truy vấn qua Trino.
5. Flask xác thực tham số và đọc Trino. Next.js hiển thị báo cáo, trạng thái dữ liệu và kết quả Insights đã công bố.
6. Với CDC, Debezium chuyển thay đổi vào Kafka; Spark ghi bảng Iceberg trong phiên riêng. Publisher tạo các cửa sổ tổng hợp cho API.

Doanh thu trước hoàn tiền chỉ tính PAYMENT thành công. Tổng amount nguồn gồm nhiều loại và trạng thái giao dịch. Kiểm tra coverage trước khi diễn giải báo cáo tháng hoặc 30 ngày.

## 6. Công nghệ

| Công nghệ | Vai trò | Lý do sử dụng |
|---|---|---|
| PostgreSQL, Oracle, SFTP | Nguồn giao dịch, danh mục, file đối soát | Mô phỏng các hệ thống nguồn khác nhau |
| Apache Spark | Batch và streaming | Biến đổi, tổng hợp và xử lý dữ liệu theo lô |
| Apache Iceberg, MinIO | Định dạng bảng và lưu trữ object | Snapshot, thao tác bảng và lưu trữ local |
| Airflow | Điều phối DAG | Theo dõi thứ tự và trạng thái job |
| Trino | SQL trên lakehouse | Truy vấn serving views và đối chiếu báo cáo |
| Debezium, Kafka | CDC và truyền sự kiện | Theo dõi thay đổi từ PostgreSQL |
| Flask, Next.js, TypeScript | API và giao diện | Tách truy vấn dữ liệu khỏi tương tác dashboard |
| scikit-learn, PyTorch | Thử nghiệm mô hình | So sánh phương pháp phát hiện bất thường và phân nhóm |
| Prometheus, Alertmanager, Grafana | Giám sát | Thu thập chỉ số, hiển thị và gửi cảnh báo |
| Docker Compose | Môi trường dịch vụ | Chạy các thành phần local theo nhóm |

## 7. Kỹ thuật Data Engineering

- **Medallion:** tách dữ liệu nguồn, dữ liệu chuẩn hóa và bảng báo cáo thành Bronze, Silver, Gold.
- **SCD2 và point-in-time:** giữ phiên bản thuộc tính khi có thay đổi được quan sát, giúp báo cáo dùng thuộc tính tại ngày giao dịch. Nguồn master hiện tại không khôi phục được lịch sử trước snapshot ban đầu.
- **Incremental và replay:** dùng khóa giao dịch, MERGE và checkpoint theo luồng xử lý; kiểm tra kết quả khi chạy lại trong phạm vi đã thử.
- **Data Quality:** kiểm tra trùng khóa, coverage, tổng tiền, quy tắc hoàn tiền và đối soát POS. Các lỗi chặn xuất bản được phân biệt với cảnh báo.
- **Lineage:** truy vết từ chỉ số Gold về Silver, Bronze và nguồn bằng ngày, khóa và snapshot tương ứng.

[Xem kiểm tra chất lượng và truy vết](release/v0.6.0/DATA_QUALITY.md) · [Runbook batch](docs/runbooks/batch_window.md).

## 8. Dashboard

![Tổng quan MerchantPulse trên màn hình desktop](release/v1.0.0/evidence/overview-1440.png)

| Màn hình | Cách sử dụng |
|---|---|
| Tổng quan, Doanh thu | Chọn kỳ, xem KPI và diễn biến theo ngày |
| Merchant, Merchant 360 | So sánh merchant và xem hồ sơ, lý do gợi ý sản phẩm |
| Khu vực | Xem doanh thu theo cấp địa lý và đi sâu xuống quận, huyện |
| Đối soát POS | Lọc nhóm lệch, xem số lượng và chênh lệch |
| Insights | Xem cảnh báo, nhóm tương đồng, dự báo và đánh giá mô hình |

![Ví dụ hồ sơ xử lý cảnh báo](release/v1.0.0/evidence/workflow.png)

Bộ lọc, trạng thái nguồn và kỳ báo cáo giúp người dùng xác định phạm vi số liệu. Hồ sơ xử lý được lưu trong SQLite của API. [Hướng dẫn dashboard](frontend/README.md) · [Quy trình xử lý](frontend/ALERT_WORKFLOW.md).

## 9. ML và Insights

Insights dùng snapshot merchant theo ngày để phát hiện tín hiệu doanh thu, số giao dịch, tỷ lệ lỗi và hoàn tiền bất thường. K-Means nhóm merchant theo hành vi; dự báo 7 ngày so sánh ETS với phương pháp mùa vụ. Isolation Forest và Dense Autoencoder được đánh giá offline cùng quy tắc nền.

Trong bảy tình huống giả lập, Precision@20 trung bình của quy tắc là 91,43%, Isolation Forest 89,29% và Autoencoder 74,29%. Quy tắc vẫn được chọn cho cảnh báo phục vụ dashboard. Các tín hiệu hỗ trợ ưu tiên kiểm tra, chưa xác nhận gian lận thực tế.

[Xem quy trình, cách chia tập theo thời gian và đánh giá](tools/insights/README.md).

## 10. Kết quả

| Hạng mục | Kết quả đã kiểm chứng |
|---|---|
| Batch cả năm | 334 ngày, 3.976.919 giao dịch từ 01/01 đến 30/11/2026, từng ngày khớp nguồn. Nạp ngày 25/12/2026 |
| Batch từ clone sạch | 61 ngày, 920.894 giao dịch từ 01/10 đến 30/11/2026. Chạy ngày 21/12/2026 |
| Doanh thu 61 ngày | 325.184.120.000 VND từ 880.503 PAYMENT thành công, trước hoàn tiền |
| Đối chiếu 61 ngày | 24/24 điều kiện batch và 266 phép so sánh dashboard/SQL đạt |
| CDC | 45 giao dịch qua 6 đợt, lag cuối bằng 0 trong phiên cô lập một partition |
| Kiểm thử | 198 Python, 42 Vitest và 42 Playwright đạt trong lần nghiệm thu |
| Hiệu năng | Benchmark vật lý 1–10 triệu dòng; Silver MERGE là bước tốn thời gian nhất trong phép thử |

[Lần nạp 334 ngày](release/v1.0.0/STATUS.md#334-ngày) · [Bằng chứng nghiệm thu 21/12](release/v1.0.0/final/README.md) · [Benchmark](release/v0.8.0/BENCHMARK.md).

## 11. Chạy thử

**Máy mới.** Cần Linux, Docker Compose v2, Python 3.11, Node 24.12, npm 11.6.2, khoảng 16 GiB RAM khả dụng và 30 GiB đĩa trống.

```bash
git clone https://github.com/hquan07/merchantpulse-lakehouse.git
cd merchantpulse-lakehouse
```

Rồi làm theo [cài đặt và chạy](docs/how_to_run.md): bảy bước từ cấu hình, dựng container, nạp dữ liệu tới mở dashboard.

**Máy đã cài.** Kiểm tra trạng thái trước khi mở dashboard:

```bash
./start.sh status
./start.sh dashboard --dry-run
./start.sh dashboard
```

Mở [Tổng quan](http://127.0.0.1:8092/overview). Launcher yêu cầu đăng nhập. Chưa có tài khoản thì tạo trước, mật khẩu tối thiểu 12 ký tự:

```bash
.venv/bin/python -m dashboard.auth add TEN --role operator
```

Launcher tự build lại giao diện production khi mã nguồn hoặc cổng API thay đổi. Lệnh dashboard cần Trino và serving views đã sẵn sàng. Nếu phiên do launcher mở trước đó còn chạy sai cấu hình, dùng `./restart.sh dashboard`. Cổng 8090 là API và giao diện Flask cũ. Dùng Ctrl+C để dừng tiến trình dashboard vừa mở trong terminal.

- [Các nhóm dịch vụ và stop/restart](tools/START.md)
- [Lịch hằng ngày, nâng cấp, sao lưu, sự cố](docs/operations.md)
- [Dựng thêm một stack cô lập để thử](docs/runbooks/isolated_stack.md)
- [Cấu hình CDC cô lập](tools/cdc/REALTIME.md)
- [Kafka UI chỉ đọc trên localhost](tools/cdc/KAFKA_UI.md)

Giữ nguyên volume và dữ liệu baseline. Không chạy seed, reset hoặc mở thêm writer trên cùng đích Silver khi chưa xác minh phiên sở hữu.

## 12. Cấu trúc repository

```text
airflow/         DAG và thành phần điều phối
code_etl/        Job Bronze, Silver, Gold và streaming
data_generator/  Sinh dữ liệu nguồn giả lập
ddl/             Định nghĩa bảng và schema
docker/          Compose, image và cấu hình dịch vụ
sql/trino/       Truy vấn nghiệp vụ mẫu
dashboard/       Flask API, truy vấn, cache và workflow
frontend/        Next.js, component và kiểm thử giao diện
tools/           Launcher, CDC, Insights, quality và benchmark
tests/           Kiểm thử Python và hợp đồng dữ liệu
release/         Hồ sơ nghiệm thu theo mốc, không phải bản cài
docs/            Tài liệu cài đặt, vận hành, nghiệp vụ và slide
```

## 13. Kiểm thử và giám sát

Kiểm thử bao gồm hợp đồng dữ liệu, truy vấn API, giao diện và đối chiếu SQL. Một phần Playwright dùng mock; các kịch bản kết nối thật với Flask, Trino và Next.js được chạy riêng. Lần thử monitoring cục bộ ghi nhận ba cảnh báo sau 48,49 giây và hết sau 27,47 giây kể từ khi gỡ lỗi giả lập.

```bash
(cd frontend && npm run test:unit)
(cd frontend && npm run test:e2e)
```

Bộ E2E cần cổng mặc định trống. Các bài thử workflow thật cần SQLite thử riêng. [Hướng dẫn chạy test](tests/README.md) · [Hồ sơ kiểm thử](release/v1.0.0/final/evidence/tests.json) · [Monitoring](tools/monitoring/README.md) · [Dịch vụ và cổng](docs/services.md).

## 14. Giới hạn và hướng phát triển

- Dữ liệu giả lập, chạy trên một máy. Đã giám sát liên tục 24 giờ một lần, chưa đủ để cam kết SLA. Chưa kiểm chứng CDC nhiều partition.
- Lịch tự động đã chạy nhiều ngày dữ liệu liên tiếp trong một buổi và một đêm thật, chưa qua nhiều đêm. [Tiêu chí v1.0 còn thiếu](release/v1.0.0/STATUS.md).
- CDC được đo trên 45 giao dịch trong phiên riêng. Trung vị từ trước lúc tạo giao dịch đến trình duyệt là 43,09 giây, với mẫu nhỏ và có mốc đếm được quan sát gộp.
- Đã nạp đủ 334 ngày trên một stack, chưa chạy lại từ clone sạch.
- Insights theo lịch hằng đêm đã thử với scheduler thật trên bản sao dữ liệu, chưa quan sát trọn một đêm. Mặc định DAG này tắt. [Chi tiết](tools/insights/README.md#run-after-every-nightly-load).
- Lịch sử master trước snapshot chưa được xác minh. Benchmark 10 triệu dòng dùng workload rút gọn, chưa đại diện toàn bộ pipeline.
- Hướng tiếp theo là để lịch chạy nhiều đêm, chạy tải dài hơn, kiểm tra CDC nhiều partition và tối ưu MERGE với tập thay đổi nhỏ.

## 15. Tài liệu

| Nhu cầu | Tài liệu |
|---|---|
| Hiểu nghiệp vụ | [Business overview](docs/business_overview.md) |
| Hiểu kiến trúc | [Kiến trúc hiện tại](docs/architecture.md), [luồng dữ liệu v0.3.0](release/v0.3.0/ARCHITECTURE.md) |
| Hiểu mô hình dữ liệu | [ERD, khóa và quyết định thiết kế](docs/data_model.md) |
| Cài đặt | [Cài đặt và chạy](docs/how_to_run.md), [dịch vụ và cổng](docs/services.md) |
| Vận hành | [Vận hành](docs/operations.md), [launcher](tools/START.md), [chạy từng DAG](docs/runbooks/dag_by_dag.md) |
| Kiểm chứng kết quả | [Mục lục hồ sơ nghiệm thu](release/README.md), [trạng thái v1.0](release/v1.0.0/STATUS.md) |
| Xem slide | [Bộ tài liệu trình chiếu](docs/slides/README.md) |
| Theo dõi thay đổi | [Changelog](CHANGELOG.md) |

## Giấy phép

[MIT](LICENSE) © 2026 hquan07.
