# D2 · Điều tra và xử lý cảnh báo local

Trong **Phân tích merchant → Cảnh báo**, chọn một tín hiệu. Xem bằng chứng, nhập người phụ trách, chọn Nhận xử lý rồi Lưu xử lý. Chuyển lần lượt Mới → Đã xác nhận → Đang điều tra → Đã xử lý. Bắt buộc có lý do khi đóng hoặc mở lại. Mở Merchant 360 và POS trong tab riêng để giữ nguyên bộ lọc, trang và hộp thoại. Mở **Hồ sơ xử lý** để lọc các hồ sơ từng lưu, kể cả run cũ. Monitoring tiếp tục quản lý cảnh báo hạ tầng.

## Hợp đồng

- Flask dùng SQLite tại `artifacts/workflow/cases.sqlite3`, có thể đặt MP_CASE_DB thành đường dẫn tuyệt đối. Đây là dữ liệu ứng dụng dùng chung trên máy local. Không ghi vào Trino, Gold, ML hoặc CDC. Ghi chú cá nhân cũ vẫn ở localStorage và không tự đồng bộ lên máy chủ.
- GET /api/workflow/cases đọc trạng thái mới nhất, thêm ?id= để xem nhật ký. POST cùng đường dẫn cần id, run_id, version, request_id, owner, status, note và reason khi đổi trạng thái đóng. Lần đầu kiểm tra sự kiện trong serving bằng incident_id. Lưu bản bằng chứng đầu tiên gồm nguồn, model, ngày, run và mức độ. Sự kiện cùng merchant, reason và ngày đầu có cùng ID khi nối thêm ngày hoặc chạy lại. Nếu gộp thay ngày đầu sẽ tạo ID khác, không tự gộp lịch sử. Sự kiện biến mất vẫn mở được từ hàng đợi. Không tạo mới nếu chưa từng lưu và nguồn đã mất.
- SQLite BEGIN IMMEDIATE kiểm tra lại phiên bản và request_id trong một giao dịch. Cùng request_id, cùng payload trả kết quả trước. Dùng lại mã cho payload khác hoặc phiên bản cũ trả 409. Nếu timeout 15 giây hãy bấm lại với cùng nội dung. Nếu xung đột, sao chép ghi chú đang sửa trước khi nhấn Tải lại hồ sơ.
- **Hồ sơ xử lý → Ngưỡng KPI theo merchant**. Nhập merchant, revenue VND (tối đa hai chữ số thập phân) hoặc txn_count nguyên, mức độ và khoảng ngày hiệu lực, tối đa 366 ngày. Điều kiện là tổng ngày nhỏ hơn ngưỡng không âm. Thiếu dữ liệu không tính là 0. POST /api/workflow/preview không ghi, trả fingerprint và số ngày bị ảnh hưởng. POST /api/workflow/rules kiểm tra lại input và version rồi lưu cả kết quả. GET cùng đường dẫn trả lịch sử. Một merchant × metric × ngày chỉ tạo một hồ sơ, kể cả khi sửa ngưỡng. Phiên bản mới không sửa bằng chứng cũ. Đánh giá theo lệnh trên dữ liệu đã có, chưa có scheduler tự đánh giá ngày tương lai.

## Kiểm chứng 21/12/2026

Base e2d8788, Python 3.11, Node 24, Next 16.5.1. Bốn test trong tests/test_workflow.py dùng Trino mock và SQLite thật, gồm hai tab, retry sau mất phản hồi, nguồn biến mất, phiên bản và kiểm tra biên. Production build và 42 frontend unit test đạt. Playwright ở 29092 → Flask 29090 → Trino retained với SQLite trống riêng đã kiểm tra xung đột HTTP 409, reload, ghi chú, lọc, bốn lần chuyển trạng thái, preview và 30 hồ sơ KPI. 4 bảng Core và 18 snapshot giữ nguyên. Không ghi hồ sơ vào phiên dùng hằng ngày.

Chạy lại với MP_CASE_DB riêng trống, build và chạy Next cùng API_INTERNAL_URL nối tới Flask thử nghiệm. Trong frontend chạy `MP_WORKFLOW_TEST_URL=http://127.0.0.1:29092 node tests/workflow-live.mjs`. Script có ghi dữ liệu test. Dùng npm run test:e2e với API giả riêng để kiểm thử hồi quy giao diện.

Hồi quy E2E fixture có 40/41 ca đạt lần đầu. Ca còn lại đã đạt khi chạy lại sau khi giới hạn selector vào tiêu đề hàng đợi.
