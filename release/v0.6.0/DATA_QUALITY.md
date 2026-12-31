# P2-A · Chất lượng và truy vết Insights

Ngày 21/12/2026 (Asia/Ho_Chi_Minh), base `8a782c2`. Phạm vi là một luồng từ payment đến quyết định publish Insights. Batch và CDC giữ nguyên writer. Không tạo catalog, service hoặc tag.

## Chạy lại

Từ gốc repo, dùng Python 3.11 với môi trường dashboard, Trino đã có dữ liệu và biến DASHBOARD_TRINO_URL nếu khác mặc định. Fixture chỉ cần Trino, dùng SELECT trên dữ liệu giả lập ngay trong câu lệnh.

```bash
python -m unittest discover -s tests -p test_quality.py
python -m unittest discover -s tests -p 'test_insights.py'
python -m tools.quality.fixtures
python -m tools.quality.gate 2026-10-01 2026-11-30 --output artifacts/p2-a
python -m tools.quality.trace
python -c 'from tools.quality.rules import rules; print(rules("2026-10-01","2026-11-30")["STORE"][2])'
```

Lệnh cuối in SQL điều tra. Thay STORE bằng mã bên dưới. Chỉ chạy tuần tự, tối đa 366 ngày, timeout mỗi SELECT 45 giây phía server. Máy kiểm tra có 16 CPU, 8,6 GiB RAM khả dụng và 158 GiB đĩa trống. Dừng khi truy vấn lỗi hoặc thiếu bộ nhớ. Không khởi động cả stack.

## Kiểm kê và hợp đồng

| Đã có | Giới hạn | Bổ sung |
|---|---|---|
| 36 YAML ETL, macro trong code_etl/shared/business/definitions.py, Spark require_unique kiểm khóa null/trùng | Guard tại writer không giải thích trạng thái bản ML | Dùng lại macro và kiểm sau ghi theo ngày |
| code_etl/ops/validate_batch.py kiểm nguồn, khóa, SCD2, settlement, Gold, POS. tools/acceptance/dashboard_checks.py kiểm serving | Nghiệm thu tách khỏi publish | Kiểm lại payment, merchant và cửa hàng trong khóa publish |
| tools/insights/readiness.py kiểm coverage, lịch, tổng ngày và snapshot. incidents.py đối chiếu số lượng và chênh lệch POS | Tổng ngày có thể che sai lệch giữa cửa hàng | Đối soát từng store, phân biệt lỗi phân loại POS và ngoại lệ thật |
| tools/insights/publish.py kiểm checksum, số dòng và activation. dashboard/insights.py đọc bản active | Chưa gắn quyết định kiểm tra với run | Ghi quality_attempt cho manifest mới, audit riêng từng lần thử |

[Contract v1](../../tools/quality/payment.v1.json) mô tả đủ 19 cột Silver. Ngày giao dịch tính theo event_time tại Việt Nam. cob_dt là ngày ingest. amount là DECIMAL(18,2) VND không dấu âm, không làm tròn lại. terminal_id và original_txn_id có thể null, riêng REFUND cần tham chiếu hợp lệ. Các trường bắt buộc kiểm theo giá trị vì Iceberg cho phép null vật lý. Chỉ mở rộng bằng cột nullable. Đổi nghĩa, kiểu, khóa, bỏ cột hoặc đổi major phải duyệt contract mới. Test so metadata khai báo, SQL không tự phát hiện đổi nghĩa ngầm. Không xuất mẫu dòng.

[Registry và SQL](../../tools/quality/rules.py) dùng ngưỡng 0 cho từng rule. Phạm vi mặc định là [start,end] theo txn_date. Kết quả vắng ngày trong counts nghĩa là không có lỗi khi rule đã chạy. WARN ghi nhận và cho qua. QUARANTINE ghi danh sách partition cần điều tra và giữ lại cả ứng viên ML vì model dùng chung lịch sử. BLOCK dừng trước DDL và ghi kết quả. Không tự sửa hay di chuyển dòng nguồn.

| Mã | Owner | Bảng, cột và điều kiện vi phạm | Mức |
|---|---|---|---|
| SCHEMA | Core | information_schema.columns của fact_payment_txn khác contract, in hằng SCHEMA | BLOCK |
| COVERAGE | Batch | v_batch_coverage thiếu ngày D, lặp hoặc is_complete sai, gồm ingest D+1 | BLOCK |
| FRESHNESS | Batch | max(txn_date) toàn rpt_store_daily khác ngày cuối đã chọn | BLOCK |
| PAYMENT | Core | fact_payment_txn thiếu trường, sai ngày, loại, trạng thái, kênh hoặc amount âm | BLOCK |
| DUPLICATE | Core | txn_id lặp kể cả khác partition | BLOCK |
| REFUND | Core | original_txn_id thiếu, sai merchant, gốc không thành công, hoàn sớm hoặc vượt gốc | BLOCK |
| PRE_HISTORY | Core | Gốc vắng, ID TyyyyMMdd + 7 chữ số chỉ ngày trước min(cob_dt) trong 7 ngày theo data_generator/simulate.py và config.yml | WARN |
| SCD2 | MDM | Toàn dim_merchant có khoảng rỗng, hở, chồng, khác 1 current hoặc sai mốc 9999-12-31. Ghi nhận tại ngày cuối | BLOCK |
| AS_WAS | MDM | merchant_id không khớp phiên bản [effective_from,effective_to) hoặc sai merchant_mcc_code | BLOCK |
| STORE | Analytics | rpt_store_daily trùng hoặc thiếu store/ngày, sai merchant, số giao dịch, doanh thu, hoàn hoặc net so với Silver | BLOCK |
| POS_INVALID | Switch | fact_pos_recon mất cả hai amount hoặc recon_status trái với hai phía | QUARANTINE |
| POS_EXCEPTION | Operations | MISSING_IN_CORE, MISSING_IN_SWITCH hoặc AMOUNT_MISMATCH | WARN |
| SNAPSHOT | Data Platform | Thiếu hoặc đổi phiên bản nguồn trong lúc kiểm tra, điều tra bằng snapshots(client) trong readiness.py | BLOCK |

Audit mặc định tại `.insights-local/quality/<attempt>.json` cạnh publish.lock. Đọc run_id, snapshots, checks và quarantined_partitions. Khi bị từ chối, giữ activation cũ. Dùng trace để lấy snapshot của run đang phục vụ. Khi nguồn đổi, v_insights_runs.source_matches=false làm API metadata trả stale và frontend hiện cảnh báo. Nếu nguồn giữ nguyên, lỗi thử lại không tự làm cũ bản hợp lệ. Gate đạt chỉ xác nhận đầu vào, activation mới xác nhận đã công bố. Không có transaction xuyên các bảng.

## Từ điển KPI

[SQL Q1–Q6](../../tools/quality/glossary.sql) dùng 30/11 cho batch và run active cho ML. Ngày đóng theo coverage, kỳ D/W/M theo lần tính Gold mới nhất. ML theo forecast_origin hoặc data_date của run, kiểm tra source_matches. Các phép cộng và đếm không có mẫu số. Tỷ lệ trả NULL khi mẫu số bằng 0. Không cộng CDC.

| KPI | Công thức, bộ lọc và grain | Owner, freshness, SQL | Ca biên |
|---|---|---|---|
| Revenue | Tổng amount PAYMENT SUCCESS theo ngày/cửa hàng | Finance, D+1, Q1/Q2 | Hoàn tiền không trừ vào gross |
| Payment amount | Tổng amount PAYMENT mọi trạng thái theo ngày | Core, D+1, Q2 | FAILED có tính, REFUND loại |
| Transaction count | Đếm PAYMENT SUCCESS theo ngày/cửa hàng | Analytics, D+1, Q1 | Chỉ có thất bại thì 0 |
| Success rate | Tổng thành công / tổng PAYMENT theo ngày | Analytics, D+1, Q1 | Chỉ refund thì NULL |
| Refund rate | REFUND SUCCESS theo ngày hoàn / revenue ngày đó | Finance, D+1, Q1 | Có thể trên 100% |
| Merchant active | Đếm distinct merchant có txn_count > 0 theo ngày | Business, D+1, Q1 | Hai store cùng merchant chỉ tính một |
| MCC rank | RANK doanh thu giảm dần theo kỳ và MCC as-was, chỉ revenue > 0 | Business, kỳ Gold, Q3 | Hòa 1,1,3. Doanh thu 0 có hạng NULL |
| POS mismatch | Tổng txn_count theo ngày, merchant, trạng thái khác MATCHED. Diff = Core − Switch, phía thiếu tính 0 | Operations, D+1, Q4 | Hai lệch trái dấu không triệt tiêu số vụ |
| Forecast | H+1..7 theo hệ thống/MCC và metric, lặp tuần cuối hoặc ETS cộng chu kỳ 7, trend giảm dần theo model đã chọn | ML, run active, Q5 | Không công bố chuỗi không đạt holdout |
| Anomaly score | Revenue merchant/ngày, trị tuyệt đối 0,6745 × (actual − median) / MAD | ML, run active, Q6 | MAD 0 dùng trị tuyệt đối độ lệch / 1.000.000 VND |

## Lineage và diễn tập đổi cột

Chọn sự kiện OpenLineage dạng file để kiểm thử luồng dọc. Gate tự lấy danh sách snapshot, UUID, thời gian, COMPLETE/FAIL và đường dẫn báo cáo logic. Marquez có thể tiếp nhận sự kiện, cần thêm API, DB và UI. OpenMetadata thêm dịch vụ catalog, tìm kiếm và ingestion khi cần quản trị rộng hơn. Chưa đo hai stack, chưa nạp Marquez hay xác nhận tương thích schema ngoài. Không chạy thêm dịch vụ trên máy dùng chung.

Mapping thủ công dưới đây bổ sung cạnh DAG, view, API và màn hình. [Trace](../../tools/quality/trace.py) tự truy vấn manifest active, ghim phiên bản Silver/Gold, so với Bronze hiện tại, kiểm lại activation và chỉ trả ngày, trạng thái, snapshot, thời gian.

- Revenue đi từ core.payment_txn qua bronze_core_dag → bronze.core_payment_txn → silver.fact_payment_txn → gold.rpt_store_daily → v_store_sales_daily → /api/dashboard/sales → Doanh thu.
- POS đi từ Core và SFTP qua bronze_switch_dag → bronze.switch_pos cùng bronze.core_payment_txn → silver.fact_pos_recon → gold.rpt_pos_recon_daily → v_pos_recon_daily → /api/dashboard/pos → Đối soát.
- Tín hiệu revenue dùng rpt_store_daily và dim_merchant → merchant_insights_dag → features → median_mad_v1 → ml.insight_results → v_insights_results → /api/insights/anomalies → Phân tích merchant.

Diễn tập đổi core.payment_txn.amount từ VND sang đơn vị nhỏ hơn bằng thay đổi metadata trong fixture. Contract từ chối. Nếu bỏ qua, cả ba đường trên bị ảnh hưởng. DAG Silver/Gold có tên schema_table_dag, ví dụ silver_fact_payment_txn_dag. Kiểm tra tiếp rpt_store_period, rpt_merchant_period, rpt_merchant_rank_mcc, rpt_region_period và mart_merchant_360 cùng API dashboard overview, merchant, region và /api/merchant/&lt;id&gt;. Tách riêng kiểm tra CDC trước khi thay nguồn thật.

## Bằng chứng và giới hạn

- [Gate](evidence/gate.json) trên 61 ngày 01/10–30/11/2026, 10 snapshot, 0 BLOCK và 0 partition cách ly. 434 ngoại lệ POS và 702 refund có gốc 24–30/09 ngoài lịch sử ingest. Có 69 giao dịch 30/09 tới muộn ngày 01/10. Không suy diễn đã đối soát được gốc ngoài lịch sử. Fingerprint 4 bảng nguồn và 18 bảng snapshot khớp bản sau P1-B.
- [Điều tra](evidence/trace.json) mất 3.697 ms cho cả hai truy vấn đối soát và đọc activation, một lần đo tự động. Tín hiệu revenue và POS lệch tiền ngày 30/11 đều khớp. Run cũ chưa có quality_attempt.
- Q1–Q6 chạy thật. Ngày 30/11 có 5.500.993.000 VND payment amount, 5.339.832.000 VND revenue, 14.230 thành công và 1.890 merchant active. Không lệch trong 1.904 dòng MCC và 4.442 tín hiệu revenue median/MAD.
- Trino chạy 11 kiểm tra trên fixture hợp lệ và 12 ca tiêm lỗi/ngoại lệ. Unit test kiểm tra quyết định publish, retry, stale và lỗi truy vấn. Không ghi lại ML trên baseline, chưa chạy mới toàn bộ Airflow, Spark writer hay trình duyệt cho P2-A. Gate chỉ bảo vệ publish Insights. Coverage đo ngày ingest hiện diện, không bảo đảm nguồn đã giao đủ từng dòng.
