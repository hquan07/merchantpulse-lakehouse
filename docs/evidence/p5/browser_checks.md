# Quan sát trình duyệt P5 — 12/12/2026

Ứng dụng thật tại `http://127.0.0.1:8090`, backend Python 3.11 / Trino 481,
Chrome engine của in-app browser. Dữ liệu trực tiếp từ serving, không dùng API fixture.

| Kiểm tra | Quan sát |
|---|---|
| Tổng quan mặc định tháng 11 | Revenue 165.520.930.000, net 163.423.566.000, 447.483 payment thành công, ticket 369.893,22, success 97,02%, refund 1,27%; khớp SQL parity |
| Doanh thu | Tab hiển thị KPI cùng tổng tháng 11, daily trend, bảng store; header có freshness riêng cho 2 bảng |
| Merchant / 360 | Merchant M001689: hạng MCC 1, prev 1, change 0, revenue 1.017.941.000, growth +6,31%; click mở 360 latest 30/11 và POS_TERMINAL recommendation có lý do |
| Khu vực | Tháng 11 cấp tỉnh: 12 vùng, revenue/txn khớp tổng; Đà Nẵng revenue 16.355.617.000, growth +8,77%, growth rank 5 |
| Thiếu kỳ | Đổi Khu vực sang tháng 10: banner “Chưa đủ kỳ”, growth/growth_rank/is_fast_growing hiển thị “—”, không 0% |
| POS | 104.879 GD đối soát, 222 ngoại lệ; Core−Switch 6.288.000; nhãn record đối soát không gọi là payment thành công |
| POS filter | AMOUNT_MISMATCH: 85 record, Core 44.124.000, Switch 44.209.000, diff −85.000; row đầu chỉ có đúng trạng thái lọc |
| Context filters | Ranking không có province/store; POS chỉ merchant/date/status; vùng chỉ cấp địa lý/tỉnh/vùng/mã địa lý |
| Overview filter | HCM + MCC 5812: revenue 1.109.100.000, net 1.097.599.000, 3.800 payment thành công, ticket 291.868,42 |
| Pagination / CSV | Filter HCM + 5812, trang 2/2 có 9 dòng. Download `merchantpulse-overview-page-2.csv`, parse thực xác nhận 9 data rows + header, 4 cột |
| Empty | Merchant NO_SUCH_MERCHANT: thông báo không có dữ liệu, count/revenue 0, tỷ lệ/ticket “—” |
| Freshness | Header overview committed_at 12/12 03:55:57.796 giờ VN, báo cáo tới 30/11, cob_dt=30/11; POS cob_dt=01/12 và báo cáo tới 30/11 |
| Tablet | Viewport 1024×768: sidebar và filters wrap, KPI thành 2 cột, đọc được số tiền; đã reset viewport sau kiểm tra |
| Final state | Trở về tổng quan tất cả tháng 11, trang 1/84; screenshot `overview.jpg` |

Browser tải UI/JS/CSS cùng origin và gọi các endpoint `/api/*`; source frontend không có URL
Trino/MinIO/Iceberg, chỉ một helper `fetch(path)` với path API cố định. Header CSP
`connect-src 'self'` đã assert trong test; API dùng principal chỉ SELECT serving.
Không có packet capture/network waterfall trong bộ bằng chứng này. Không dừng Trino để ép
lỗi UI; lỗi unavailable/timeout trả JSON 503 và thông báo retry được kiểm bằng unit test handler.

Ảnh screenshot thật: `overview.jpg`, `pos.jpg`, `tablet.jpg`. Giữ dashboard local chạy trên loopback.
