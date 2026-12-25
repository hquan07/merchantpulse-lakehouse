# v1.0 · Tiêu chí còn thiếu

Cập nhật 25/12/2026 trên nhánh `fix/hoan-thien-v1`. **Chưa phát hành.** Bảng này bổ sung cho [nghiệm thu V1](README.md) và [F1–F8](final/README.md), không thay các kết quả cũ.

Các kết quả dưới đây đo với Spark 3.5.0, Iceberg 1.4.3 và Airflow 2.10. Phần nâng cấp sau đó nằm trong [CHANGELOG](../../CHANGELOG.md).

Chạy trên một máy Linux, stack Compose riêng dựng từ clone sạch, dữ liệu giả lập, giờ Việt Nam. [Số liệu gốc](evidence/daily-pipeline.json).

| Tiêu chí | Trạng thái | Đã kiểm chứng | Còn thiếu |
|---|---|---|---|
| Lịch tự động | **Đạt một phần** | Lịch của Airflow tự mở `daily_pipeline_dag`; các ngày sau nối tiếp nhau, không bấm tay. 01/12 – 04/12 liên tiếp không lỗi, mỗi ngày khoảng 16 phút. Cả 7 ngày 01/12 – 07/12 cuối cùng đều đạt 82/82 kiểm tra số liệu | Đây là các ngày dữ liệu chạy dồn trong một buổi tối. Chưa có lượt 01:00 qua nhiều đêm thật |
| Xử lý lỗi | **Đạt** cho hai lỗi | Tắt SFTP giữa ngày 05/12: tác vụ chạy 3 lần, cảnh báo tới webhook 130 giây sau khi tắt, cờ `F`. SFTP trở lại thì làm lại đúng ngày 05/12 và hoàn tất. Ngày 07/12 lượt đầu dừng ở bước kiểm tra vì bản clone thiếu `artifacts/` (đã sửa ở `d5aae8c`); chạy lại cả ngày không đổi số dòng, số file hay doanh thu | Chưa thử lỗi Spark, MinIO, Oracle hay mất điện giữa chừng |
| Giám sát 24 giờ | **Chưa nghiệm thu** | Chỉ có thử ngắn 21/12 với Prometheus và Alertmanager; `data_freshness_dag` nạp được, chưa chạy theo lịch 08:00 | Chạy liên tục 24 giờ |
| Toàn bộ 334 ngày | **Đạt** ngày 25/12/2026 | 01/01 – 30/11 đủ ở Bronze, Silver và Gold. Từng ngày khớp nguồn về số giao dịch, doanh thu và hoàn tiền, không trùng giao dịch. Cách chạy và giới hạn ở [mục dưới](#334-ngày) | Chạy trên một stack đã nâng cấp, chưa chạy lại từ clone sạch |
| Phân quyền và tài khoản | **Đạt**, còn hở phần xác thực Trino | Nâng cấp tại chỗ một stack đang có dữ liệu: số dòng và số file của 12 bảng không đổi. 21/21 phép thử quyền Trino. ETL không xóa được landing; catalog và Trino không đọc được landing. Khóa SFTP giả bị từ chối. Ngày 07/12 chạy trọn bằng các tài khoản mới, 82/82 kiểm tra số liệu | Trino chưa xác thực tên người dùng; Oracle còn dùng chung một tài khoản |
| Đăng nhập dashboard | **Đạt, tắt mặc định** | Từ 25/12 bản demo mở thẳng, chỉ trên máy đang chạy; `MP_DASHBOARD_LOGIN=1` bật lại. Đo khi bật: Next.js + Flask + Trino thật: chưa đăng nhập nhận 401, `viewer` ghi nhận 403, năm màn hình không lỗi, mặc định mở tháng mới nhất | Các script `frontend/tests/*-live.mjs` đã sửa để đăng nhập nhưng chưa chạy lại |
| CI | **Có**, chạy trên mỗi pull request | Lần đầu trên [#32](https://github.com/hquan07/merchantpulse-lakehouse/pull/32), kết quả xem tại đó | CI không dựng Oracle, MinIO, Trino hay Spark standalone |

Tiêu chí **giám sát 24 giờ** cần được chạy hoặc ghi nhận chính thức là ngoài phạm vi trước khi gắn tag v1.0.0.

**Bộ nhớ Trino.** Trần 1800 MiB với heap 768 MiB không đủ khi có cả năm: ngày 25/12/2026 Trino bị dừng nhiều lần khi đối soát và khi mở dashboard. Đo trên một Trino riêng, chỉ đọc cùng dữ liệu; mỗi vòng mở 60 màn hình dashboard rồi chạy 82 kiểm tra:

| Cấu hình, trần 2560 MiB | Kết quả | Đỉnh bộ nhớ | Lần dọn rác lớn |
|---|---|---:|---:|
| Heap 768 MiB, như cũ | Hết heap ở kiểm tra thứ 24 | 2157 MiB | 65 |
| Thêm cách đếm khóa theo phần | 1 vòng đạt | 2203 MiB | 47 |
| Thêm `MALLOC_ARENA_MAX=2`, heap 1024 MiB | 3 vòng đạt, kiểm tra chậm dần 123 → 185 giây | 1994 MiB | 127 |
| Thêm `query.min-expire-age=1m` (**đang dùng**) | 3 vòng đạt, kiểm tra 116 – 129 giây | 2067 MiB | 27 |

Đây là tải dồn trong khoảng 12 phút trên một máy, chưa phải đo dài ngày.

**Dữ liệu cũ.** Gold tính trước các bản sửa số liệu trong [CHANGELOG](../../CHANGELOG.md) phải chạy lại cho những ngày bị ảnh hưởng.

## 334 ngày

Chạy ngày 25/12/2026 trên stack có sẵn 61 ngày (01/10 – 30/11), sau khi nâng lên Spark 3.5.10, Iceberg 1.7.2 và Airflow 3.4.1.

| Việc | Công cụ | Thời gian |
|---|---|---|
| Nạp 01/01 – 04/10, 40 tuần, mỗi tuần một phiên Spark | `code_etl/ops/history_chunk.py --snapshot 2026-11-30` | Khoảng 1 phút mỗi tuần |
| Tính lại các kỳ ngày, tuần, tháng từ 01/01 | `code_etl/ops/refresh_periods.py`, từng tuần | 73 – 138 giây mỗi tuần |
| Chạy tiếp 01/12 – 24/12 | `daily_pipeline_dag` | 5 – 9 phút mỗi ngày |

- Sau mỗi tuần, số giao dịch và tổng tiền từng ngày được so giữa nguồn, Bronze và Silver; lệch thì dừng.
- Cả 24 ngày tháng 12 đạt 82/82 kiểm tra. Ngày 13/12 lượt đầu bị chặn đúng: nguồn còn hai giao dịch thử của P7 thuộc merchant không có trong danh mục.
- `code_etl.ops.acceptance` chạy cho cả 11 cuối tháng và báo **không đạt**, vì cổng này giả định dữ liệu dừng đúng ngày cuối tháng. Mỗi mục báo lệch được đối chiếu với số dòng do tuần chưa trọn, mart chỉ giữ ngày mới nhất, hoặc tháng 12/2025 không có ở nguồn gây ra; không còn mục nào ngoài các lý do đó.
- **Không dùng `history_load_dag` khi đã có dữ liệu sau 20/11**: DAG này dừng ở 20/11 và sẽ ghi lại các kỳ của tháng 11.
