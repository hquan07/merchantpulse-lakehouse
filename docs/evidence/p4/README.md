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
