# v1.0 · Tiêu chí còn thiếu

Cập nhật 26/12/2026. **Chưa phát hành.** Bảng này bổ sung cho [nghiệm thu V1](README.md) và [F1–F8](final/README.md), không thay các kết quả cũ.

Các kết quả dưới đây đo với Spark 3.5.0, Iceberg 1.4.3 và Airflow 2.10, trừ mục 334 ngày và giám sát 24 giờ đo sau khi nâng cấp. Phần nâng cấp nằm trong [CHANGELOG](../../CHANGELOG.md).

Chạy trên một máy Linux, stack Compose riêng dựng từ clone sạch, dữ liệu giả lập, giờ Việt Nam. [Số liệu gốc](evidence/daily-pipeline.json).

| Tiêu chí | Trạng thái | Đã kiểm chứng | Còn thiếu |
|---|---|---|---|
| Lịch tự động | **Đạt một phần** | Lịch của Airflow tự mở `daily_pipeline_dag`; các ngày sau nối tiếp nhau, không bấm tay. 01/12 – 04/12 liên tiếp không lỗi, mỗi ngày khoảng 16 phút. Cả 7 ngày 01/12 – 07/12 cuối cùng đều đạt 82/82 kiểm tra số liệu. Lượt 01:00 ngày 26/12 tự chạy đúng giờ trên stack thật, xong sau 8 phút, 82/82 | Mới qua một đêm thật; các ngày khác chạy dồn trong một buổi |
| Xử lý lỗi | **Đạt** cho hai lỗi | Tắt SFTP giữa ngày 05/12: tác vụ chạy 3 lần, cảnh báo tới webhook 130 giây sau khi tắt, cờ `F`. SFTP trở lại thì làm lại đúng ngày 05/12 và hoàn tất. Ngày 07/12 lượt đầu dừng ở bước kiểm tra vì bản clone thiếu `artifacts/` (đã sửa ở `d5aae8c`); chạy lại cả ngày không đổi số dòng, số file hay doanh thu | Chưa thử lỗi Spark, MinIO, Oracle hay mất điện giữa chừng |
| Giám sát 24 giờ | **Đạt** ngày 26/12/2026 | Chạy liên tục 24 giờ trên stack thật, thu đủ 100% mẫu. Lượt 01:00 và `data_freshness_dag` 08:00 tự chạy đúng lịch. Không dịch vụ nào khởi động lại, không cảnh báo sai. Chi tiết ở [mục dưới](#giám-sát-24-giờ) | Một lần, trên một máy, không có CDC và không có sự cố mới trong lúc đo |
| Toàn bộ 334 ngày | **Đạt** ngày 25/12/2026 | 01/01 – 30/11 đủ ở Bronze, Silver và Gold. Từng ngày khớp nguồn về số giao dịch, doanh thu và hoàn tiền, không trùng giao dịch. Cách chạy và giới hạn ở [mục dưới](#334-ngày) | Chạy trên một stack đã nâng cấp, chưa chạy lại từ clone sạch |
| Phân quyền và tài khoản | **Đạt**, còn hở phần xác thực Trino | Nâng cấp tại chỗ một stack đang có dữ liệu: số dòng và số file của 12 bảng không đổi. 21/21 phép thử quyền Trino. ETL không xóa được landing; catalog và Trino không đọc được landing. Khóa SFTP giả bị từ chối. Ngày 07/12 chạy trọn bằng các tài khoản mới, 82/82 kiểm tra số liệu | Trino chưa xác thực tên người dùng; Oracle còn dùng chung một tài khoản |
| Đăng nhập dashboard | **Đạt, bật mặc định** | `./start.sh` yêu cầu đăng nhập từ 29/12. `MP_DASHBOARD_LOGIN=0`, hoặc chạy Flask trực tiếp, mở chế độ demo không đăng nhập, chỉ trên máy đang chạy. Đo khi bật: Next.js + Flask + Trino thật: chưa đăng nhập nhận 401, `viewer` ghi nhận 403, năm màn hình không lỗi, mặc định mở tháng mới nhất | Các script `frontend/tests/*-live.mjs` đã sửa để đăng nhập nhưng chưa chạy lại |
| CI | **Có**, chạy trên mỗi pull request | Lần đầu trên [#32](https://github.com/hquan07/merchantpulse-lakehouse/pull/32), kết quả xem tại đó | CI không dựng Oracle, MinIO, Trino hay Spark standalone |

Mọi tiêu chí đã được chạy. Trước khi gắn tag v1.0.0 cần quyết định có chấp nhận các phần ở cột **Còn thiếu** không, nhất là lịch 01:00 mới qua một đêm.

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

## Giám sát 24 giờ

Từ 21:27:26 ngày 25/12 đến 21:27:26 ngày 26/12/2026, trên stack của mục 334 ngày, bản `7127ab0`. Tiêu chí được chốt trước khi có kết quả. [Số liệu gốc](evidence/monitoring-24h.json).

| Tiêu chí | Kết quả |
|---|---|
| Đủ 24 giờ, thu ít nhất 99% mẫu | **Đạt.** 5.761 lần lấy mẫu, mỗi 15 giây, không thiếu lần nào |
| `daily_pipeline_dag` 01:00 theo lịch, 82/82 | **Đạt.** 01:00:01 – 01:08:05, không bước nào thử lại, ngày 25/12 đạt 82/82 |
| `data_freshness_dag` 08:00 theo lịch | **Đạt.** 08:00:01, thành công ngay lần đầu |
| Không dịch vụ nào chết, hết bộ nhớ hay khởi động lại | **Đạt.** 16 container, 0 lần. Trino cao nhất 2226 trên 2560 MiB, cuối kỳ 2031 MiB |
| Không cảnh báo sai, không bỏ sót sự cố | **Đạt.** Hai cảnh báo đã kêu, đều đúng |

- **Cảnh báo:** `AirflowDagFailure` của lượt hỏng ngày 25/12 kêu tới 12:39:56 rồi tự hết, đúng 24 giờ cộng 2 phút giữ. `InsightsSnapshotStale` kêu suốt, vì Insights mới tính tới 30/11. Không cảnh báo nào bị ngắt quãng. Tổng cộng 39 tin nhắc, mỗi giờ một lần cho mỗi cảnh báo, và một tin báo hết.
- **Sát ngưỡng:** lúc 01:06 – 01:07, khi pipeline kiểm tra số liệu, phép đo `batch` và `insights` quá hạn 8 giây hai lần mỗi loại. `SourceProbeFailed` vào trạng thái chờ nhưng không kêu. Sau lần đo, ngưỡng của nó được nới từ 30 giây lên 2 phút.
- **Hai lần đo trước bị bỏ** vì lộ lỗi của chính bộ giám sát: không theo dõi `daily_pipeline_dag` và hai cảnh báo sai ([#43](https://github.com/hquan07/merchantpulse-lakehouse/pull/43)); cảnh báo báo hết rồi kêu lại khi có người mở dashboard ([#45](https://github.com/hquan07/merchantpulse-lakehouse/pull/45)).
- **Giới hạn:** trong 24 giờ không có sự cố mới, nên lần chạy này chưa chứng minh bộ giám sát phát hiện được mọi loại lỗi. Tin cảnh báo chỉ gửi tới bộ nhận trên cùng máy. Kết quả này không phải cam kết SLA.
