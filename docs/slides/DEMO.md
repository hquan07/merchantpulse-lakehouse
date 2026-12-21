# MerchantPulse · Kịch bản bảo vệ đồ án

Thời lượng dự kiến 11 phút 20 giây, chưa tính câu hỏi. Bốn bố cục trong Slide Master gồm bìa, kết quả, quy trình và ảnh minh họa. Nhân bản slide theo bố cục, thay số liệu kèm đơn vị và cập nhật nguồn ở chân trang. Tông xanh đậm #102E43, xanh ngọc #00786E, nền #F7FAF9, Arial, khung hình 16:9.

## 1. MerchantPulse

30 giây. Nếu một cửa hàng báo doanh thu giảm, làm sao biết tình hình kinh doanh thay đổi hay dữ liệu đến muộn? Em sẽ lần theo một chỉ số từ dashboard về nguồn.

Tham khảo Hồ sơ đồ án Data Engineering, tháng 12/2026.

## 2. Doanh thu nào cần đối soát?

50 giây. Tổng số tiền của mọi giao dịch là 339.567.408.000 đồng. Chỉ cộng PAYMENT thành công để có 325.184.120.000 đồng. Theo dõi riêng 4.181.957.000 đồng hoàn thành công.

Tham khảo Đối soát Core và Gold theo ngày, 61 ngày.

## 3. Dữ liệu đi từ điểm bán đến báo cáo ra sao?

75 giây. Lấy ví dụ một giao dịch đổi trạng thái. Chỉ ra vì sao phải giữ dữ liệu gốc để đối chiếu và nối với đúng phiên bản thông tin cửa hàng tại thời điểm thanh toán.

Tham khảo Kiến trúc lakehouse và luồng xử lý theo ngày.

## 4. Từ doanh thu toàn hệ thống đến một cửa hàng

90 giây. Mở Tổng quan, kiểm tra độ mới và chọn kỳ báo cáo. Khi thu hẹp bộ lọc, đọc lại phạm vi trước khi so sánh các chỉ số. Nếu mất kết nối, dùng ảnh bên trái.

Tham khảo Dashboard Tổng quan, phiên kiểm thử F7.

## 5. Khi số tiền Core và Switch khác nhau

65 giây. Mở POS, chọn AMOUNT_MISMATCH và giải thích cách tìm merchant, ngày và giao dịch gốc. 434 là số ngoại lệ thuộc nhiều nhóm, không phải 434 giao dịch gian lận.

Tham khảo Kiểm tra chất lượng P2-A và đối soát F4.

## 6. Theo dõi giao dịch mới trong 5, 15 và 60 phút

60 giây. Nhấn mạnh luồng CDC sau thời điểm bắt đầu riêng. Không cộng 45 giao dịch thử nghiệm vào doanh thu lịch sử. Khi chạy demo hãy bật tự làm mới.

Tham khảo Kịch bản CDC P1-B và kiểm thử F5.

## 7. Mất bao lâu để thấy giao dịch trên dashboard?

60 giây. So với trung vị API 41,46 giây. Đây là cận trên tính từ trước khi phát sinh sự kiện. Đối chiếu cuối cho thấy 38 thành công, 7 thất bại và lag bằng 0. Sáu mẫu chưa đủ cam kết SLA.

Tham khảo Đo độ trễ CDC trên trình duyệt, F5.

## 8. Mô hình nào ưu tiên đúng cảnh báo cần xem?

60 giây. Giải thích Precision@20 bằng câu hỏi trong 20 hồ sơ đầu có bao nhiêu tín hiệu đúng theo kịch bản. Với dự báo doanh thu, ETS có WAPE 1,865% so với 2,806% của dự báo theo mùa trên tập kiểm tra.

Tham khảo Báo cáo đánh giá mô hình Insights, 17/12/2026.

## 9. Cảnh báo trở thành hồ sơ điều tra như thế nào?

90 giây. Mở Insights, chọn cảnh báo, nhận xử lý và ghi chú. Tải lại rồi mở lịch sử. Dữ liệu thao tác nằm trong SQLite riêng. Minh họa ngưỡng KPI bằng chế độ xem trước.

Tham khảo Hồ sơ xử lý trên SQLite riêng, F7.

## 10. Khi dữ liệu ngừng cập nhật

55 giây. Mở timeline Prometheus và Alertmanager. Phân biệt độ trễ của cảnh báo kỹ thuật với độ trễ giao dịch. Không tính thời gian phát hiện là thời gian sửa lỗi.

Tham khảo Thử nghiệm cảnh báo F6 trên nguồn mô phỏng.

## 11. Phạm vi đã kiểm chứng và giới hạn của đồ án

45 giây. Quay lại câu hỏi mở đầu. Trước khi kết luận doanh thu giảm, hãy kiểm tra độ mới, phạm vi và bằng chứng đối soát. Mời hội đồng chọn một chỉ số để truy vết.

Tham khảo Tổng hợp nghiệm thu MerchantPulse, 21/12/2026.
