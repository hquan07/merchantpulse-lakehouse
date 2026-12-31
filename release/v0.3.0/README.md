# MerchantPulse v0.3.0 · Dashboard và Insights

**Đang chuẩn bị, chưa phát hành.** Mốc tích hợp là `develop` tại `962653f` sau [PR #9](https://github.com/hquan07/merchantpulse-lakehouse/pull/9) và [PR #10](https://github.com/hquan07/merchantpulse-lakehouse/pull/10). Commit này xác định đầu vào của P0. Mốc ứng dụng dùng cho P0.04 là `cf67e49`.

[Quickstart](../../docs/runbooks/isolated_stack.md) · [Dịch vụ và cổng](../../docs/services.md) · [Trang dự án](../../README.md) · [Kiến trúc](ARCHITECTURE.md) · [Giao diện và API](../../frontend/README.md) · [Changelog](../../CHANGELOG.md)

## Xem gì trong bản ứng viên

1. Tại **Tổng quan**, kiểm tra phạm vi ngày và độ đầy đủ của dữ liệu. Mở **Doanh thu** để xác định ngày biến động, rồi chọn merchant trong cùng kỳ để so sánh.
2. Tại **Merchant 360**, phân biệt hồ sơ mới nhất với số liệu theo kỳ. Xem cảnh báo và nhóm tương đồng nếu có run Insights đã công bố. Ghi chú cá nhân hiện lưu trên trình duyệt theo run.
3. Tại **Đối soát POS**, xem cả chênh lệch có dấu và tổng lệch tuyệt đối. Hai khoản lệch trái dấu có thể triệt tiêu nhau khi cộng có dấu.
4. Nếu đã cấu hình P10, chuyển **Nguồn phân tích** sang CDC tại Tổng quan. Chọn cửa sổ 15 phút và kiểm tra mốc xác minh trước khi đọc KPI. Quay về Batch Gold để tiếp tục phân tích lịch sử.

## Tiến độ nghiệm thu

[Kiểm tra bổ sung P0.04](INTEGRATION_FOLLOWUP.md) đã xác nhận ba DAG Gold thật phát Dataset và Insights chặn publish khi thiếu coverage, đồng thời bổ sung chẩn đoán lỗi truy vấn CDC.

[P0.04](INTEGRATION.md) kiểm tra batch dựng mới, sự kiện CDC, scheduler theo Dataset và ML publish lặp. Xem [kết quả theo từng luồng](evidence/p0-04.json) và phạm vi ngày đủ dữ liệu.

[P0.03 ngày 20/12/2026](ACCEPTANCE.md) đã kiểm tra 61 ngày trên dữ liệu giữ lại, chạy lại hai test PostgreSQL P10, chấm điểm ML offline và xác minh giao diện qua API thật. Xem [bằng chứng](evidence/p0-03.json) và các điều kiện được chuyển sang P0.04. Bảng dưới ghi lại điểm xuất phát trước P0.03.

### Bằng chứng trước P0.03

| Phạm vi | Đã có | Còn phải xác minh trên bản ứng viên |
|---|---|---|
| Tích hợp G0 | [PR #10](https://github.com/hquan07/merchantpulse-lakehouse/pull/10) ghi nhận 178 test đạt, gồm 36 Playwright dùng API giả lập. Hai test PostgreSQL P10 chưa chạy. | Dựng sạch với dependency cài mới, kiểm tra giao diện qua Flask và Trino thật. |
| Batch | [Bằng chứng v0.1.0](../v0.1.0/README.md) và [v0.2.0](../v0.2.0/README.md) | Chạy độc lập khi tắt streaming và ML. Đối chiếu nguồn, ngày, trạng thái, tiền và coverage trên cùng khoảng. |
| CDC | [Bằng chứng P10 ngày 16/12/2026](evidence/realtime-20261216/) | Chạy hai test PostgreSQL trong container cô lập, kiểm tra thay đổi giao dịch, nguồn idle, dashboard và fingerprint Gold trước/sau. |
| Insights | [Báo cáo ngày 17/12/2026](../../tools/insights/COMPLETION.md) | Kiểm tra chạy lặp, snapshot thay đổi, trạng thái stale và việc scheduler nhận đủ ba Dataset. Nghiệm thu trước dùng `dag.test()`. |

## Kiểm tra hướng dẫn P0.02

Trên máy demo ngày 20/12/2026, kiểm tra đọc qua Next.js và Flask cho tháng 11 trả coverage đầy đủ. Panel và analytics CDC trả `stale`, Insights trả `historical`. Đây là trạng thái của dịch vụ đang chạy, chưa xác nhận commit triển khai của chúng.

Đã đối chiếu danh sách dịch vụ với Compose và thử P6 init trong clone sạch tại `6fd443d` đến bước tạo cấu hình phiên. Chưa build lại image, seed, chạy batch, phát giao dịch hoặc publish ML trong bước tài liệu này.

## Điều kiện đề xuất phát hành

- Có hướng dẫn tách riêng dựng sạch, mở lại baseline, chạy CDC cô lập và Insights. Ghi phiên bản, cấu hình máy, commit, seed và phạm vi ngày thực sự chạy.
- Kết quả đối soát có giá trị mong đợi, thực tế, bằng chứng và trạng thái PASS, FAIL, SKIP hoặc BLOCKED. Chỉ tính PASS khi đã kiểm tra đúng phạm vi.
- Có ảnh desktop và mobile từ ứng viên dùng dữ liệu synthetic, kiểm tra filter, drill-down, export và trường hợp dữ liệu thiếu. Báo riêng kết quả dùng mock.
- Các kiểm tra bắt buộc đạt trên cùng ứng viên. Ghi rõ giới hạn về dữ liệu lịch sử, thời gian cập nhật và tài nguyên máy.
