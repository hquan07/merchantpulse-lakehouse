# Nạp một ngày từ PostgreSQL

Hồ sơ lần chạy đầu tiên của dự án (giai đoạn 3): một ngày dữ liệu, một nguồn, một bảng Gold. Để cài dự án, xem [cài đặt và chạy](../how_to_run.md).

## Kết quả nghiệm thu ngày 2026-12-11 (giờ Việt Nam)

Đạt vertical slice cho `cob_dt=2026-11-30`:

```text
generator (seed có sẵn) → PostgreSQL core → Bronze Iceberg
  → Silver dim_merchant + dim_store → fact_payment_txn
  → Gold rpt_store_daily → Trino
```

Nguồn đã seed 2026-01-01 → 2026-11-30: 3.976.919 giao dịch và 668 file SFTP.
Trong đợt nghiệm thu không seed lại hoặc sinh ngày mới; `source-seed` báo bỏ qua dữ liệu đã có.
Tổng nguồn và phạm vi Bronze khác nhau: Bronze chọn đúng cửa sổ `created_at` một ngày theo giờ Việt Nam.

| Kiểm tra | Lần đầu thành công | Sau chạy lại cùng ngày |
|---|---:|---:|
| PostgreSQL / Bronze / Silver fact: số giao dịch | 14.950 | 14.950 |
| Bronze / Silver fact: `txn_id` duy nhất | 14.950 | 14.950 |
| PostgreSQL / Bronze / Silver fact: tổng amount (VND) | 5.572.508.000,00 | 5.572.508.000,00 |
| Silver dim merchant: version / khóa / hiện hành | 2.776 / 2.776 / 2.776 | 2.776 / 2.776 / 2.776 |
| Silver dim store: version / khóa / hiện hành | 11.294 / 11.294 / 11.294 | 11.294 / 11.294 / 11.294 |
| Gold: số dòng | 4.861 | 4.861 |
| Gold: PAYMENT/SUCCESS count | 14.263 | 14.263 |
| Gold: PAYMENT/FAILED count | 474 | 474 |
| Gold: revenue (VND) | 5.346.833.000,00 | 5.346.833.000,00 |
| Gold: refund_amount (VND, logic có sẵn) | 65.809.000,00 | 65.809.000,00 |
| Gold: net_revenue (VND) | 5.281.024.000,00 | 5.281.024.000,00 |

Kiểm tra cuối qua Trino: Gold có 4.861 khóa `(txn_date, store_id)` duy nhất; fact không thiếu `store_mcc_code`
hoặc `merchant_mcc_code`. Count/sum và số khóa không đổi sau chạy lại. Bronze overwrite theo `cob_dt`,
dim/fact MERGE, Gold overwrite partition. Các cột kỹ thuật như `_ingested_at` có thể đổi khi chạy lại.

Gold có cửa sổ `txn_date` từ 2026-11-29 tới 2026-11-30 (`lookback_days=1`), vì Bronze ngày 11-30 còn chứa
giao dịch ngày trước ghi vào nguồn muộn. Đây là kết quả của một batch ingestion; **chưa phải doanh thu đầy đủ
của cả hai ngày giao dịch**. Nguồn còn giao dịch ngày 11-30 có `created_at` sang 12-01 chưa được slice này nạp.

## Bằng chứng Airflow và Git

Tất cả run sau kết thúc `success`:

| DAG | Run ID lần đầu | Run ID chạy lại |
|---|---|---|
| `ops_create_tables_dag` | `manual__p3_tables_20261130` | Không cần tạo lại DDL |
| `bronze_core_dag` | `manual__p3_bronze_core_20261130` | `manual__p3_bronze_core_rerun_20261130` |
| `silver_dim_merchant_dag` | `manual__p3_dim_merchant_20261130` | `manual__p3_dim_merchant_rerun_20261130` |
| `silver_dim_store_dag` | `manual__p3_dim_store_20261130` | `manual__p3_dim_store_rerun_20261130` |
| `silver_fact_payment_txn_dag` | `manual__p3_fact_payment_20261130` | `manual__p3_fact_payment_rerun_20261130` |
| `gold_rpt_store_daily_dag` | `manual__p3_gold_store_daily_20261130` | `manual__p3_gold_store_daily_rerun_20261130` |

Merchant dim lần đầu bị kill mã `-9`; bảng vẫn rỗng sau lỗi. Cấu hình driver riêng giảm từ 768m xuống 512m
để chia sẻ giới hạn 1500m của scheduler với Airflow. Retry cùng DagRun thành công và lượt chạy lại cũng xanh.
Sửa lỗi nằm trong commit `587e193` (`fix: lower merchant dim Spark driver memory`).

Nhánh `feature/3-batch-vertical-slice` tạo từ `cdc1c79` trên `feature/compose-local-isolation` vì `develop`
và `origin/develop` ở `a57db86` chưa chứa hai commit hạ tầng `4e99bbb`, `cdc1c79` khi kiểm tra.
Đây là feature phụ thuộc feature hạ tầng: khi tích hợp sau này cần đưa hạ tầng vào develop trước, rồi cập nhật
base của feature P3. Chưa merge vào `develop` hoặc `main`.

DDL tạo đủ 11 Bronze + 11 Silver + 7 Gold, nhưng **chỉ các bảng trong slice nêu trên đã được nạp và nghiệm thu**.
Bronze core DAG còn nạp `core_account`, song Silver account không nằm trong slice.
Hai dim dùng job SCD2 có sẵn cho snapshot đầu và chạy lại cùng ngày; chưa nghiệm thu thay đổi SCD2 qua nhiều ngày.
Refund trong Gold là kết quả logic kế thừa, chưa phải nghiệm thu nghiệp vụ refund P4.
Oracle/SFTP, settlement, POS reconciliation, backfill, PII masking, dashboard và CDC/streaming để các giai đoạn sau.

## Chạy lại ngày demo

Điều kiện: stack hiện tại healthy, nguồn `core` vẫn đứng ở `2026-11-30` với cờ `S`; dim chưa tiến sang ngày mới hơn.
Bronze master không thể đọc lại snapshot cũ từ nguồn sau khi nguồn đã tiến ngày. Nếu điều kiện này không đúng,
dừng quy trình chạy lại và kiểm tra trạng thái; không reset hay sinh lại nguồn để ép ngày.

Trong thư mục gốc repo, xác nhận stack và cờ nguồn:

```bash
docker compose -f docker/docker-compose.yml ps --all
docker compose -f docker/docker-compose.yml exec -T postgres psql -U ops -d ops -c \
  "SELECT DISTINCT ON (table_name) table_name, cob_dt, status FROM ops.flag_job_etl WHERE schema_name='source' ORDER BY table_name, id DESC;"
```

Trên Airflow ở `http://localhost:8084`, mở từng DAG theo thứ tự bên dưới, unpause, Trigger w/ config
`{"cob_dt":"2026-11-30"}`, đợi run `success` rồi mới chuyển sang dòng tiếp theo. Dùng Run ID mới mỗi lần.
Các DAG này có `schedule=None`, vì vậy truyền `cob_dt` rõ ràng; không phụ thuộc logical date của lần trigger.

1. `ops_create_tables_dag` — tùy chọn nếu đã có bảng; `CREATE IF NOT EXISTS` chạy lại được.
2. `bronze_core_dag`.
3. `silver_dim_merchant_dag`.
4. `silver_dim_store_dag`.
5. `silver_fact_payment_txn_dag`.
6. `gold_rpt_store_daily_dag`.

Có thể dùng CLI thay UI, ví dụ với Bronze (thay DAG ID và run-id để chạy từng DAG khác trong danh sách):

```bash
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler airflow dags unpause bronze_core_dag
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler airflow dags trigger bronze_core_dag \
  --run-id "manual__p3_demo_$(date +%Y%m%dT%H%M%S)" --conf '{"cob_dt":"2026-11-30"}'
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler airflow dags list-runs -d bronze_core_dag --output table
# Lặp lại list-runs tới khi run mới success; nếu failed, đọc log và sửa trước khi sang DAG kế tiếp.
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler airflow dags pause bronze_core_dag
```

Sau khi chạy, pause lại các DAG vừa dùng và đối chiếu SQL dưới đây. Đợt nghiệm thu đã trả tất cả về `paused`.
Không chạy `source_simulate_dag`, seed-history, rebuild dim, history load hoặc backfill để chạy lại demo P3.

## SQL đối chiếu

PostgreSQL nguồn (`core_db`):

```sql
SELECT count(*) AS txn_count, sum(amount) AS amount_sum
FROM core.payment_txn
WHERE created_at >= (TIMESTAMP '2026-11-30' AT TIME ZONE 'Asia/Ho_Chi_Minh')
  AND created_at <  (TIMESTAMP '2026-12-01' AT TIME ZONE 'Asia/Ho_Chi_Minh');
-- 14950 | 5572508000.00
```

Trino (`lakehouse`), chạy từng câu:

```sql
SET TIME ZONE 'Asia/Ho_Chi_Minh';

SELECT 'bronze' AS layer, count(*) AS n, count(DISTINCT txn_id) AS unique_n, sum(amount) AS amount_sum
FROM lakehouse.bronze.core_payment_txn WHERE cob_dt = DATE '2026-11-30'
UNION ALL
SELECT 'silver', count(*), count(DISTINCT txn_id), sum(amount)
FROM lakehouse.silver.fact_payment_txn WHERE cob_dt = DATE '2026-11-30';
-- Cả hai: 14950 | 14950 | 5572508000.00

SELECT 'merchant' AS dim, count(*) AS versions, count_if(is_current) AS current_n,
       count(DISTINCT merchant_id) AS keys
FROM lakehouse.silver.dim_merchant
UNION ALL
SELECT 'store', count(*), count_if(is_current), count(DISTINCT store_id)
FROM lakehouse.silver.dim_store;
-- merchant: 2776 | 2776 | 2776; store: 11294 | 11294 | 11294

SELECT count(*) AS n,
       count(DISTINCT ROW(txn_date, store_id)) AS unique_n,
       sum(txn_count) AS txn_count, sum(failed_txn_count) AS failed_txn_count,
       sum(revenue) AS revenue, sum(refund_amount) AS refund_amount, sum(net_revenue) AS net_revenue
FROM lakehouse.gold.rpt_store_daily WHERE cob_dt = DATE '2026-11-30';
-- 4861 | 4861 | 14263 | 474 | 5346833000.00 | 65809000.00 | 5281024000.00

SELECT sum(CASE WHEN txn_type='PAYMENT' AND status='SUCCESS' THEN amount ELSE 0 END) AS revenue,
       sum(CASE WHEN txn_type='REFUND' AND status='SUCCESS' THEN amount ELSE 0 END) AS refund_amount,
       count_if(txn_type='PAYMENT' AND status='FAILED') AS failed_txn_count
FROM lakehouse.silver.fact_payment_txn
WHERE txn_date BETWEEN DATE '2026-11-29' AND DATE '2026-11-30';
-- 5346833000.00 | 65809000.00 | 474; khớp tổng Gold

SELECT count_if(store_mcc_code IS NULL) AS missing_store,
       count_if(merchant_mcc_code IS NULL) AS missing_merchant
FROM lakehouse.silver.fact_payment_txn WHERE cob_dt = DATE '2026-11-30';
-- 0 | 0
```

Baseline trên chỉ áp dụng trước khi nạp thêm ngày hoặc thay logic. Nếu sau này mở rộng phạm vi dữ liệu,
đối chiếu cùng cửa sổ và khóa nguồn thay vì coi các hằng số này là kết quả của toàn bộ lịch sử.
