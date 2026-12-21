# MerchantPulse Lakehouse

[Nghiệm thu F1–F8](release/v1.0.0/final/README.md) · [Slide và tài liệu thuyết trình](docs/slides/README.md)

MerchantPulse dùng dữ liệu thanh toán giả lập để trả lời ba câu hỏi của đội vận hành ngân hàng. Doanh thu thay đổi ở đâu? Giao dịch POS nào lệch giữa Core và Switch? Merchant nào cần được kiểm tra hôm nay?

**Trạng thái** · [Nghiệm thu V1 và kịch bản demo](release/v1.0.0/README.md) trên dữ liệu giả lập 61 ngày. Đã đối soát batch, dashboard, Insights và CDC cô lập. Chưa phát hành V1. [Hồ sơ xử lý và ngưỡng KPI](frontend/D2.md) lưu riêng trên máy chạy API.

[Quickstart](release/v0.3.0/QUICKSTART.md) · [Dịch vụ và cổng](release/v0.3.0/SERVICES.md) · [Kiến trúc và luồng dữ liệu](release/v0.3.0/ARCHITECTURE.md) · [Chạy dashboard](frontend/README.md) · [Lịch sử thay đổi](CHANGELOG.md)

Mở lại môi trường đã có bằng `./start.sh` · [Các nhóm dịch vụ](tools/START.md)

## Chọn màn hình theo câu hỏi

| Người dùng và câu hỏi | Màn hình | Dữ liệu và cách kiểm chứng |
|---|---|---|
| Quản lý kinh doanh muốn biết doanh thu giảm ở ngày hoặc cửa hàng nào | Tổng quan, Doanh thu | Gold theo ngày/kỳ · [SQL doanh thu](sql/trino/01_sales_by_period.sql) |
| Chuyên viên merchant muốn so sánh 2–4 merchant trong cùng kỳ | Merchant | `rpt_merchant_rank_mcc` và số liệu doanh thu · [SQL xếp hạng](sql/trino/02_rank_in_mcc.sql) |
| Quản lý khu vực muốn tìm tỉnh, quận hoặc chi nhánh tăng trưởng | Khu vực | `rpt_region_period` · [SQL khu vực](sql/trino/03_region_growth.sql) |
| Chuyên viên cần xem hồ sơ và lý do gợi ý sản phẩm | Merchant 360 | Snapshot mới nhất của `mart_merchant_360` · [SQL hồ sơ](sql/trino/04_merchant_360_reco.sql) |
| Đội đối soát cần xem số lượng và số tiền chênh lệch | Đối soát POS | `rpt_pos_recon_daily` · [SQL Core và Switch](sql/trino/07_pos_recon.sql) |
| Đội vận hành muốn xem thanh toán trong 5, 15 hoặc 60 phút qua | Chọn CDC tại Tổng quan, Doanh thu hoặc Merchant | [Snapshot P10 cô lập](tools/cdc/P10.md) |
| Chuyên viên muốn tìm tín hiệu bất thường, nhóm tương đồng và dự báo 7 ngày | Phân tích merchant, Merchant 360 | [Kết quả Insights đã công bố](tools/insights/README.md) |

## Ba phạm vi dữ liệu

- **Batch Gold** tổng hợp theo ngày giao dịch và kỳ báo cáo. Kiểm tra `lakehouse.serving.v_batch_coverage` trước khi diễn giải MTD hoặc 30 ngày. Hồ sơ hiện tại có thể khác thuộc tính tại ngày giao dịch. Xem [lịch sử SCD2](sql/trino/05_scd2_history.sql) và [so sánh theo thời điểm](sql/trino/06_point_in_time_vs_current.sql).
- **CDC P10** dùng giao dịch phát sinh sau cutover trong môi trường riêng. Panel kỹ thuật cộng PAYMENT thành công và thất bại. Doanh thu chỉ cộng PAYMENT thành công. [Ví dụ tính KPI](release/v0.3.0/ARCHITECTURE.md#vi-du-cdc) giải thích chênh lệch. Không cộng số CDC vào Gold.
- **Insights** dùng snapshot đầu vào của lần chạy đã công bố. Cảnh báo giúp ưu tiên kiểm tra. Kết quả đánh giá trên tình huống giả lập chưa xác nhận gian lận thực tế.

## Bắt đầu từ môi trường của bạn

| Tình huống | Hướng dẫn |
|---|---|
| Đã có Trino và serving views | [Khởi động Flask và Next.js](frontend/README.md#chạy-local), mở [Tổng quan](http://127.0.0.1:8092/overview) |
| Đã có dữ liệu và volume, cần mở lại dịch vụ | [Danh sách dịch vụ baseline P9](tools/cdc/README.md#p9-batchdashboard-baseline) và [runbook cửa sổ batch](docs/runbooks/p4_batch.md) |
| Dựng lại bản batch đã phát hành trong project trống | [Hướng dẫn riêng của v0.1.0](release/v0.1.0/README.md#manual-reproduction-from-a-clean-clone) |
| Theo dõi một giao dịch từ Core đến Silver | [Demo P9 cô lập](tools/cdc/README.md#p9-demo-streaming-cô-lập) và [hợp đồng P8](tools/cdc/P8.md) |
| Mở dashboard với cả Gold và CDC | [Cấu hình hai nguồn P10](tools/cdc/P10.md#combined-read-only-demo-configuration) |
| Kiểm tra dữ liệu đầu vào và chạy Insights | [Runbook Insights](tools/insights/README.md) |
| Theo dõi pipeline, freshness và cảnh báo cục bộ | [Monitoring tùy chọn P1-A](tools/monitoring/README.md) |
| Kiểm tra chất lượng và truy vết doanh thu, POS, ML | [P2-A](release/v0.6.0/P2-A.md) |
| Đo hiệu năng Spark, Trino, dashboard và CSV | [Benchmark P2-C](release/v0.8.0/P2-C.md) |

**Giữ nguyên dữ liệu đang có.** Không bootstrap, seed, chạy `sim-day` hoặc reset trên baseline. Mặc định `lakehouse,batch` chạy độc lập với Kafka và Connect. Chỉ một writer được ghi cùng đích Silver tại một thời điểm. Đọc [quy trình vận hành](release/v0.2.0/OPERATIONS.md) trước khi chuyển writer.

## Phạm vi đã kiểm chứng

| Mốc | Bằng chứng và giới hạn |
|---|---|
| [v0.1.0](release/v0.1.0/README.md) | 01/10–30/11/2026, 61 ngày, 920.894 giao dịch, tổng amount nguồn 339.567.408.000 VND. Đây là tổng tiền nguồn, chưa áp dụng bộ lọc doanh thu. |
| [v0.2.0](release/v0.2.0/README.md) | CDC tùy chọn đến Bronze CDC, state và Silver. Gold và dashboard của bản phát hành này dùng batch. |
| [Ứng viên v0.3.0](release/v0.3.0/README.md) | [P0.04](release/v0.3.0/P0-04.md) đã kiểm tra batch mới trong cửa sổ giới hạn, CDC live và publish ML trên bản sao. Chưa phát hành. |

Đây là demo local trên một máy. Chưa nghiệm thu backfill 334 ngày hoặc lịch sử master trước snapshot 30/11. Master nguồn bị ghi đè theo ngày nên không thể suy ra các phiên bản cũ từ trạng thái hiện tại. Các bảng trong một cửa sổ batch commit riêng, cần chờ kiểm tra chất lượng hoàn tất trước khi dùng kết quả.
