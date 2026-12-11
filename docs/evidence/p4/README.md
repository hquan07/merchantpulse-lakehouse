# Bằng chứng P4 — 11–12/12/2026

Phạm vi: source snapshot 2026-11-30; window 29–30/11, thêm ingestion boundary 28/11.
Giữ nguyên nguồn và volume. Không seed/sim-day/rebuild hoặc nạp toàn bộ lịch sử.

| Artifact | Bằng chứng |
|---|---|
| [first.json](first.json) | 86 gate; nguồn PostgreSQL/Oracle/SFTP → 29 bảng Bronze/Silver/Gold, KPI và serving |
| [rerun.json](rerun.json) | 89 gate; rerun cùng window, 29 fingerprint nghiệp vụ và nguồn không đổi |
| [old_window.json](old_window.json) | 85 gate; backfill riêng 29/11, giữ Gold as-of 30/11, fingerprint không đổi |
| [source_edge_cases.json](source_edge_cases.json) | 744 refund, 231 partial, 639 delayed; lag max 7; 262 late transactions; đủ 668 file nguồn |
| [spark_regressions.txt](spark_regressions.txt) | SCD2/PIT/retry/guard, empty overwrite, SFTP/PII và tăng trưởng D/W/M trên fixture độc lập |
| [unit_tests.txt](unit_tests.txt) | 6 test cấu hình/window/Decimal/landing retry/salt/partition |
| [runtime_state.json](runtime_state.json) | DagRuns/task attempts thật; source flags, 13 Gold success flags của old-window restore; services, pool, paused, refs |

Các JSON không chứa dòng PII hay secret. Fingerprint dùng count + Trino checksum không phụ thuộc thứ tự,
bỏ `_ingested_at`, `_updated_at`, `_source_file`; SHA-256 riêng cho file nguồn. Phép đối chiếu với nguồn
còn kiểm từng trường nghiệp vụ/khóa, không chỉ dựa vào checksum hoặc tổng tiền.

`first`/`rerun` kiểm 3 ngày ingestion; `old_window` kiểm 2 ngày nên số gate/file ít hơn.
Tổng 51.949 giao dịch khớp nguồn/Bronze/Silver. Gold 28–29/11 khớp nguồn đầy đủ; 30/11 provisional
vì chưa ingest 01/12. Coverage tuần/tháng/30 ngày vẫn false khi thiếu lịch sử. Các fixture đa ngày
không chứng minh nguồn master đã tiến ngày hoặc lịch sử trước snapshot đã được tái dựng.

Lượt đầu có các lỗi vận hành được xử lý: Airflow container giữ Oracle env cũ; Spark driver -9 tại trần
scheduler 1500m; Trino OOM tại trần 1200m; validator ban đầu chưa đổi timestamp UTC về VN và chưa
canonical Decimal. ETL được retry cùng window, gate được retry riêng sau sửa. Metadata giữ số attempt
thực tế, không xóa các lần lỗi. Cấu hình cuối: scheduler 2000m, Trino 1800m/heap 768m, Spark driver 512m,
JVM ngắn chạy tuần tự. Chưa nghiệm chứng backfill dài hoặc CI trên Git host/clone sạch.

Đường chạy, giới hạn, dependency nhánh và xử lý lỗi: [runbook P4](../../runbooks/p4_batch.md).


## Chốt kỳ 30/11 cho P5

Đợt chốt kỳ dùng 01/10–30/11/2026. Snapshot master và cả ba cờ nguồn vẫn ở 30/11.
Ngày cuối nhận 55 giao dịch đã có trong PostgreSQL qua nửa đêm 01/12. Phần này chỉ
đóng ngày giao dịch 30/11. Nguồn giữ 3.976.919 giao dịch, tổng 1.457.648.385.000 VND
và 668 file SFTP.

| Bằng chứng | Kết quả |
|---|---|
| [sealed_november.json](sealed_november.json) | 24 kiểm tra qua, gồm độ phủ D/W/M/30D, nguồn, settlement, POS, KPI theo từng nhóm, rank kỳ trước và Merchant 360 |
| [unrefreshed_gold_probe.json](unrefreshed_gold_probe.json) | Cổng trả về false trên dữ liệu Gold chưa refresh dù 4 kỳ đều đủ coverage |
| [scd2_jdbc_integration.txt](scd2_jdbc_integration.txt) | PostgreSQL fixture → JDBC → Bronze → SCD2 → fact PIT → Gold. Hai version và ba fact sau retry. |
| [sealed_november_retry.json](sealed_november_retry.json) | 25 kiểm tra qua, 10 fingerprint nghiệp vụ không đổi khi replay qua biên tháng và cutoff |
| [sealed_november_runtime.json](sealed_november_runtime.json) | Số tổng hợp cuối tại nguồn, 55 giao dịch tail, tháng 11 Gold, DAG paused và Spark idle |
