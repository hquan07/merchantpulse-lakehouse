# MerchantPulse · Demo đồ án

[PowerPoint có ghi chú](https://github.com/hquan07/merchantpulse-lakehouse/blob/89e7147f3ae25d2cccd94e6e6bc5b6faf7513bf7/docs/slides/MerchantPulse.pptx) · [PDF ngoại tuyến](https://github.com/hquan07/merchantpulse-lakehouse/blob/89e7147f3ae25d2cccd94e6e6bc5b6faf7513bf7/docs/slides/MerchantPulse.pdf) · [Kịch bản 11 phút 20 giây](https://github.com/hquan07/merchantpulse-lakehouse/blob/89e7147f3ae25d2cccd94e6e6bc5b6faf7513bf7/docs/slides/DEMO.md) · [Kết quả V1 ban đầu](../README.md)

Ngày 21/12/2026, chạy trên một máy Linux với dữ liệu giả lập. Mã ứng dụng gốc là `e05fcc4c9d27`. Các thay đổi về launcher, công cụ nghiệm thu và CDC được thử riêng trên nền mã này. Chưa gắn tag phát hành.

## Câu hỏi mở đầu

Một cửa hàng báo doanh thu giảm. Liệu khách mua ít đi, giao dịch bị từ chối hay báo cáo chưa cập nhật? Mở Tổng quan và đọc ngày dữ liệu trước. Chọn từ 01/10 đến 30/11/2026 theo giờ Việt Nam. Trên [bộ dữ liệu đã có](evidence/daily.json), 920.894 giao dịch gồm nhiều loại và trạng thái. Chỉ 880.503 thanh toán thành công đóng góp 325.184.120.000 đồng doanh thu trước hoàn tiền. Tổng hoàn thành công là 4.181.957.000 đồng.

Chuyển sang POS, lọc AMOUNT_MISMATCH rồi tìm cửa hàng tương ứng. Mở Insights để xem bằng chứng, nhận xử lý và ghi chú. Kết thúc bằng cách làm mới trang và kiểm tra lịch sử. Tránh suy luận nguyên nhân kinh doanh chỉ từ một ngoại lệ kỹ thuật.

## Phạm vi nghiệm thu

| Bước | Kết quả | Cách kiểm chứng |
|---|---|---|
| F1 · Điều khiển dịch vụ | Đã mở các nhóm batch, streaming, monitoring, all và khởi động lại dashboard trên cổng riêng. Đã thử dừng dashboard hai lần. | [Hướng dẫn launcher](../../../tools/START.md). Chỉ dừng riêng các dịch vụ thử đã xác minh. Chưa chạy trọn lệnh stop all trên máy dùng chung. |
| F2 · Cài ứng dụng | Cài Python 3.11 và npm ci trong bản sao riêng. Build Next.js 16.5.1 bằng webpack, chạy bản production. | [Kết quả kiểm thử](evidence/tests.json) |
| F3 · Batch mới | [Nguồn mới](evidence/bootstrap.json) có 3.976.919 giao dịch trong 334 ngày và 668 tệp SFTP. Chỉ xử lý và đối soát 61 ngày cuối. | [9 đợt nạp và 10 đợt tính báo cáo](evidence/history_steps.jsonl). [24/24 kiểm tra đạt](evidence/sealed_november.json). |
| F4 · Đối soát và Insights | [266 phép so sánh](evidence/parity.json) khớp. Hai lượt [Airflow](evidence/airflow.json) qua đủ 7 tác vụ mỗi lượt. | [Nguồn lưu sẵn](evidence/trace.json) có phiên bản snapshot nhưng thiếu mã kiểm tra chất lượng của lần công bố cũ. |
| F5 · CDC | 6 đợt, 45 giao dịch, 38 thành công và 7 thất bại. Ba cửa sổ 5, 15, 60 phút cùng khớp nguồn tại thời điểm chốt, lag cuối bằng 0. | [Kafka, checkpoint, API và trình duyệt](evidence/cdc.json) |
| F6 · Giám sát | Ba cảnh báo xuất hiện trong 48,49 giây và hết sau 27,47 giây kể từ khi gỡ lỗi giả lập. | [Timeline](evidence/timeline.json). Thử ngắn với Prometheus và Alertmanager, chưa đo độ ổn định 24 giờ. |
| F7 · Dashboard | Kiểm tra 360, 768, 1280 và 1440 px. Thử bộ lọc, lịch sử, xung đột cập nhật, biểu đồ mô hình và tải lại liên kết. | [Trình duyệt với CDC mới](evidence/d1-live.json) và [kết quả bổ sung](evidence/tests.json) |
| F8 · Trình bày | 11 slide có ghi chú và 4 bố cục mẫu, PDF và kịch bản nói. | Các liên kết đầu trang. |

**Cách đọc độ trễ.** Trung vị từ trước khi gọi bộ tạo giao dịch đến API là 41,46 giây và đến trình duyệt là 43,09 giây. Cận trên lớn nhất trên trình duyệt là 63,68 giây. Chỉ 5 trong 6 mức đếm xuất hiện riêng, một đợt được quan sát cùng đợt kế tiếp. Khi dừng phát, giao diện chuyển sang “Đang cũ”. Mẫu nhỏ, nguồn CDC riêng và không cộng vào doanh thu batch.

## Đối chiếu hai môi trường

Bản cài mới và bản lưu sẵn có cùng mã SHA-256 của số liệu từng ngày. [Trước](evidence/fresh-daily.json) và [sau khi công bố ML](evidence/after-ml.json), cả 10 snapshot đầu vào của bản mới đều giữ nguyên. [Kiểm tra chất lượng](evidence/quality.json) và [truy vết](evidence/fresh-trace.json) cùng trỏ tới phiên `96e28a2b45aeb8e6b80423e0`. Hai truy vấn mẫu khớp doanh thu và POS. Hai lượt chạy dùng dag.test với metadata riêng, chưa kiểm chứng lịch tự động.

Trong [lần kiểm tra giao diện trên batch mới](evidence/fresh-ui.json), CDC đã dừng nên trạng thái là unavailable. Lần F5 dùng CDC đang phát cùng batch lưu sẵn. Đã dừng các dịch vụ thử, giữ volume và so khớp lại 4 bảng nguồn, 18 lịch sử snapshot của môi trường gốc.

## Chuẩn bị trình chiếu

Từ thư mục gốc có sẵn các dịch vụ và dependencies, dùng terminal thứ nhất để kiểm tra rồi mở dashboard. Nếu cổng đã có ứng dụng khác, dùng cặp cổng trống để bảo đảm phiên mới đọc đúng cơ sở dữ liệu hồ sơ. Khi chạy Next production, build trước với API_INTERNAL_URL trỏ tới cổng Flask tương ứng.

```bash
./start.sh status
./start.sh dashboard --dry-run
export MP_API_PORT=29690 MP_WEB_PORT=29692
export MP_CASE_DB="$(mktemp -d)/demo.sqlite3"
./start.sh dashboard
```

Mở [Tổng quan](http://127.0.0.1:29692/overview). Khi Trino chưa chạy, xem [hướng dẫn mở lại dịch vụ](../../../tools/START.md). Trong terminal thứ hai dùng `MP_API_PORT=29690 MP_WEB_PORT=29692 ./stop.sh dashboard` khi kết thúc. Không có sandbox CDC đang chạy thì dùng slide 6–7 cùng số liệu lưu, không trình bày dữ liệu cũ như giao dịch trực tiếp.

## Tái lập bài thử

1. Theo [hướng dẫn stack cô lập](../../../docs/runbooks/isolated_stack.md#batch) với checkout sạch và thư mục MP_P6_SESSION mới ngoài mã nguồn. Dùng `--trino-memory-mib 3200` nếu máy đủ RAM. Ở mức mặc định khi đó là 1.800 MiB, Docker đã dừng Trino vì vượt bộ nhớ khi đối soát. Sau khi nâng lên 3.200 MiB, chỉ chạy lại đối soát và giữ nguyên các bảng. Chọn project bắt đầu bằng mp_f3_ hoặc mp_p6_. Nếu Docker hết dải địa chỉ, thêm `--subnets` và hai CIDR /24 riêng còn trống khi init. Phiên này khai báo dải mạng trong tệp Compose riêng. Mã mới hỗ trợ tham số đó qua kiểm thử đơn vị.
2. Sau bootstrap và `python3.11 tools/acceptance/history.py load`, kiểm tra sealed_november.json đạt. Dùng môi trường Python có dependencies dashboard và môi trường Insights theo [hướng dẫn mô hình](../../../tools/insights/README.md). Chạy `python -m tools.acceptance.final_batch "$MP_P6_SESSION"`. Lệnh cập nhật view dashboard và công bố kết quả ML trong catalog thử, cần một writer duy nhất. Kiểm tra daily.json, parity.json, trace.json và after-ml.json trong thư mục evidence của phiên.
3. Thử [CDC](../../v0.5.0/STREAMING.md) trên sandbox riêng. Chỉ định cùng cổng API và web cho launcher và bộ kiểm thử. Không chuyển checkpoint hoặc writer của batch sang phiên này. Xem [quy trình giám sát](../../../tools/monitoring/README.md) để thử lỗi nguồn, thiếu ngày và CDC cũ.
4. Trong frontend chạy `npm run test:unit` và `npm run test:e2e`. Các kịch bản kết nối thật nằm trong tests/filters-freshness-live.mjs, tests/insights-model-live.mjs và tests/workflow-live.mjs. Luôn dùng tệp SQLite thử riêng khi chạy workflow vì bài thử tạo hồ sơ.
