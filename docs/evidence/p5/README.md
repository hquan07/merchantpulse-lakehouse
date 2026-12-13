# Bằng chứng P5-01 — read-only dashboard

Kiểm tra ngày 12/12/2026 trên dữ liệu P4 hiện có, cutoff 30/11/2026; không seed/backfill,
không thay Gold SQL, DDL bảng P4 hoặc định nghĩa serving P4. Không phải nghiệm thu P6.

- `sql_parity.json`: kết quả script `python -m tools.acceptance.check_dashboard`; API handlers thực
  qua Flask test client và SQL Trino độc lập. Bao gồm KPI/filter, tỷ lệ gộp có trọng số,
  chart totals, pagination, D/W/M, rank trong MCC, rank change, 3 cấp địa lý, POS 4 trạng thái,
  Merchant 360, empty và coverage. Xem `check_count`, mọi check phải true.
- `serving_schema.json`: schema phục vụ thực lấy từ `lakehouse.information_schema.columns`.
- `source_preservation.json`: count/sum nguồn và số CSV SFTP khớp P4.
- `p4_preservation.json`: count/checksum cả 10 bảng Silver/Gold khớp nguyên
  `docs/evidence/p4/sealed_november.json`.
- `browser_checks.md`: quan sát UI, filter, phân trang, CSV, trạng thái dữ liệu và tablet.
- `overview.jpg`, `pos.jpg`, `tablet.jpg`: ảnh trình duyệt thực.

KPI tháng 11 tổng: revenue 165.520.930.000 VND; refund 2.097.364.000 VND;
net revenue 163.423.566.000 VND; 447.483 payment thành công, 13.723 payment thất bại.
Ticket 369.893,22 VND; success rate 97,02%; refund amount rate 1,27% khi làm tròn UI.
POS: 104.879 record đối soát, 222 ngoại lệ; Core 39.994.931.000 VND,
Switch 39.988.643.000 VND; chênh 6.288.000 VND; tổng abs(diff) ở grain Gold 45.202.000 VND.
Filter AMOUNT_MISMATCH: 85 record, Core 44.124.000 VND, Switch 44.209.000 VND, diff −85.000 VND.

Bổ sung kiểm tra:

- 5 unit/contract tests P5 pass; Ruff pass; pip check pass trên venv Python 3.11.
- Venv dashboard không chứa dependencies batch (`PyYAML`); chạy test P4 ở container Airflow
  đã có dependencies: 6 tests pass. Không cài lại/thay runtime batch.
- Principal `merchantpulse_dashboard` SELECT serving thành công; đọc Gold/Silver bị
  `PERMISSION_DENIED`. `EXPLAIN INSERT INTO lakehouse.gold.rpt_store_daily SELECT * FROM
  lakehouse.gold.rpt_store_daily WHERE false` bị `Cannot insert into table`.
  Đây chỉ là EXPLAIN quyền, không thực thi DML.
- Nguồn Postgres vẫn count 3.976.919 / sum(amount) 1.457.648.385.000,00 VND;
  SFTP còn 668 CSV, khớp `docs/evidence/p4/sealed_november_runtime.json`.
- Gold committed_at 7 bảng vẫn từ khoảng 03:55–03:57 ngày 12/12/2026 (giờ VN),
  tách khỏi cob_dt báo cáo. POS cob_dt=01/12 biểu thị ngày xử lý giao dịch 30/11,
  không tuyên bố đã nạp đủ nguồn giao dịch 01/12.
- Diff `docs/Quan_Final_Project.md` khớp byte với diff trước P5, không staged/commit.

## Phạm vi và giới hạn

Base feature: `9bf516d` có đủ P4; local/remote develop vẫn `a57db86` chưa tích hợp P3/P4.
Không merge, push hoặc tag. Framework Flask 3.1.2 + HTML/CSS/JS đã ghi runbook trước khi
thêm dependency. Server loopback, Trino local chưa có authentication/TLS; đây là demo local.
UI không cần Kafka/CDC/streaming. P6 clone sạch/backfill/release và authentication ngoài máy
không nằm trong bằng chứng này.

Tham khảo kỹ thuật: [Flask quickstart](https://flask.palletsprojects.com/en/stable/quickstart/),
[Trino HTTP client protocol](https://trino.io/docs/current/develop/client-protocol.html),
[Trino file ACL](https://trino.io/docs/current/security/file-system-access-control.html).
Các hành vi trong báo cáo được kiểm chứng trên runtime Trino 481 của repo, không suy từ version tài liệu mới hơn.
