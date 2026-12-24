# v1.0 · Tiêu chí còn thiếu

Cập nhật 25/12/2026 trên nhánh `fix/hoan-thien-v1`. **Chưa phát hành.** Bảng này bổ sung cho [nghiệm thu V1](README.md) và [F1–F8](final/README.md), không thay các kết quả cũ.

Các kết quả dưới đây đo với Spark 3.5.0, Iceberg 1.4.3 và Airflow 2.10. Phần nâng cấp sau đó nằm trong [CHANGELOG](../../CHANGELOG.md).

Chạy trên một máy Linux, stack Compose riêng dựng từ clone sạch, dữ liệu giả lập, giờ Việt Nam. [Số liệu gốc](evidence/daily-pipeline.json).

| Tiêu chí | Trạng thái | Đã kiểm chứng | Còn thiếu |
|---|---|---|---|
| Lịch tự động | **Đạt một phần** | Lịch của Airflow tự mở `daily_pipeline_dag`; các ngày sau nối tiếp nhau, không bấm tay. 01/12 – 04/12 liên tiếp không lỗi, mỗi ngày khoảng 16 phút. Cả 7 ngày 01/12 – 07/12 cuối cùng đều đạt 82/82 kiểm tra số liệu | Đây là các ngày dữ liệu chạy dồn trong một buổi tối. Chưa có lượt 01:00 qua nhiều đêm thật |
| Xử lý lỗi | **Đạt** cho hai lỗi | Tắt SFTP giữa ngày 05/12: tác vụ chạy 3 lần, cảnh báo tới webhook 130 giây sau khi tắt, cờ `F`. SFTP trở lại thì làm lại đúng ngày 05/12 và hoàn tất. Ngày 07/12 lượt đầu dừng ở bước kiểm tra vì bản clone thiếu `artifacts/` (đã sửa ở `d5aae8c`); chạy lại cả ngày không đổi số dòng, số file hay doanh thu | Chưa thử lỗi Spark, MinIO, Oracle hay mất điện giữa chừng |
| Giám sát 24 giờ | **Chưa nghiệm thu** | Chỉ có thử ngắn 21/12 với Prometheus và Alertmanager; `data_freshness_dag` nạp được, chưa chạy theo lịch 08:00 | Chạy liên tục 24 giờ |
| Toàn bộ 334 ngày | **Chưa nghiệm thu** | 61 ngày (01/10 – 30/11) đã đối soát ở mốc trước | 273 ngày đầu năm chưa nạp vào Gold |
| Phân quyền và tài khoản | **Đạt**, còn hở phần xác thực Trino | Nâng cấp tại chỗ một stack đang có dữ liệu: số dòng và số file của 12 bảng không đổi. 21/21 phép thử quyền Trino. ETL không xóa được landing; catalog và Trino không đọc được landing. Khóa SFTP giả bị từ chối. Ngày 07/12 chạy trọn bằng các tài khoản mới, 82/82 kiểm tra số liệu | Trino chưa xác thực tên người dùng; Oracle còn dùng chung một tài khoản |
| Dashboard có đăng nhập | **Đạt** | Next.js + Flask + Trino thật: chưa đăng nhập nhận 401, `viewer` ghi nhận 403, năm màn hình không lỗi, mặc định mở tháng mới nhất | Các script `frontend/tests/*-live.mjs` đã sửa để đăng nhập nhưng chưa chạy lại |
| CI | **Có**, chạy trên mỗi pull request | Lần đầu trên [#32](https://github.com/hquan07/merchantpulse-lakehouse/pull/32), kết quả xem tại đó | CI không dựng Oracle, MinIO, Trino hay Spark standalone |

Hai tiêu chí **giám sát 24 giờ** và **334 ngày** cần được chạy hoặc ghi nhận chính thức là ngoài phạm vi trước khi gắn tag v1.0.0.

**Bộ nhớ.** Trino 1800 MiB từng bị dừng vì thiếu bộ nhớ khi đối soát 61 ngày ([F1–F8](final/README.md)). Lần này cửa sổ chỉ 9 ngày nên không thử lại được giới hạn đó.

**Dữ liệu cũ.** Gold tính trước các bản sửa số liệu trong [CHANGELOG](../../CHANGELOG.md) phải chạy lại cho những ngày bị ảnh hưởng.
