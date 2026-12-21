# Dashboard interactions — 14/12/2026

Branch: `feature/dashboard-operations-mvp`, base `2ab0ffb` (sau v0.2.0).
Kiểm tra trên dữ liệu/volumes đang có, báo cáo tháng 11/2026; không phải cold acceptance.
Không seed, backfill, chạy pipeline, thay bảng/schema/ACL hoặc profile/cổng Compose.

## Kết quả

- 8 unit/contract tests dashboard đạt, bao gồm escape search, cache/freshness, lỗi API an toàn,
  ranh giới browser/server và filter EXCEPTIONS áp dụng trên mọi query POS.
- `sql_parity.json`: 266 kiểm tra API/SQL Trino đạt. Flask test client thực thi backend hiện tại,
  so sánh với truy vấn độc lập: KPI/filter hiện có, name search, chuỗi giao dịch theo ngày,
  POS EXCEPTIONS và tổng Core/Switch/diff/abs-group-diff theo ngày.
- Browser runtime: process mới trên loopback 8091 để tránh gián đoạn process người dùng tại 8090.
  Kiểm tra bằng Chromium headless / Playwright đã cài trên host, không thêm dependency dashboard.
  Đã chạy cả 5 tab, chọn KPI, focus/Enter trên điểm/cột, drill ngày, trạng thái POS,
  tỉnh → quận → mã quận, chọn hàng merchant và Merchant 360, URL reload và Back/Forward, CSV tối đa 25 dòng,
  chiều rộng KPI tại viewport 820px; không có pageerror/CSP error.
- Ruff check/format, node syntax check và git diff whitespace check đạt.

## Giới hạn

- Không kiểm tra toàn bộ test suite pipeline/CDC vì không sửa phạm vi đó.
- Chưa audit accessibility toàn diện, thiết bị tablet vật lý, Firefox/Safari hoặc tải đồng thời.
- Tooltip ngày hiện qua focus/hover và nhãn accessible; chọn điểm sẽ thu phạm vi về ngày đó.
- Biểu đồ merchant chỉ là 10 hàng đầu trang hiện tại. Biểu đồ vùng giới hạn 12 vùng theo doanh thu;
  chọn KPI giao dịch đổi giá trị hiển thị trên cùng tập vùng, không đổi định nghĩa top.
- Chọn KPI tỷ lệ chỉ giải thích phép tính; API chưa cung cấp chuỗi tỷ lệ theo ngày.
- Process Flask đang chạy trước đó cần restart để nạp backend mới. Không sửa service hoặc cổng cấu hình.

Chạy lại theo `docs/runbooks/p5_dashboard.md`, phần KPI và biểu đồ tương tác.
