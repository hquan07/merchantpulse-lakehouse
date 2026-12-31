# Chạy từng DAG

Tài liệu để học pipeline hoặc chạy lại một bảng bằng giao diện Airflow. Để cài dự án, dùng [cài đặt và chạy](../how_to_run.md): ít thao tác hơn và là cách đã nghiệm thu.

**Chưa nghiệm thu.** `history_load_dag` và bốn DAG `backfill_*` (phần 2 và 3) chưa được chạy đủ 334 ngày. Bản 334 ngày hiện có được nạp bằng [`history_chunk.py`](batch_window.md).

**Chỉ chạy phần 1 – 4 trên stack chưa nạp lịch sử.** Đã có dữ liệu sau 20/11 thì không chạy `history_load_dag`: DAG này dừng ở 20/11 và ghi lại các kỳ của tháng 11.

Cần có trước: xong [bước 1 – 3 của phần cài đặt](../how_to_run.md), rồi chạy `ops_create_tables_dag` một lần. Các câu SQL kiểm tra chạy trong [DBeaver](../operations.md#kết-nối-bằng-dbeaver).

## Thuật ngữ

| Thuật ngữ | Nghĩa |
|---|---|
| `cob_dt` | Ngày dữ liệu đang được xử lý. Không phải ngày giao dịch. Run lúc 01:00 ngày D xử lý `cob_dt = D−1` |
| Bronze / Silver / Gold | Ba tầng dữ liệu: bản sao thô từ nguồn / dữ liệu đã chuẩn hóa (dim, fact) / báo cáo cho nghiệp vụ |
| Master, dim, fact | Master là danh mục ở nguồn (merchant, cửa hàng, chi nhánh...); dim là bản master trong Silver; fact là giao dịch |
| SCD2 | Dim giữ nhiều version của một đối tượng theo thời gian (`effective_from`, `effective_to`), để biết cửa hàng thuộc chi nhánh nào vào ngày nào |
| Cờ | Dòng trong bảng `ops.flag_job_etl`: mỗi job ghi `R` khi bắt đầu và `S` khi xong, theo (tầng, bảng, `cob_dt`) |
| Sensor | Task đầu của DAG Silver/Gold: chờ cờ `S` mới nhất của bảng nguồn cùng `cob_dt` rồi mới cho chạy |
| Idempotent | Chạy lại cùng một ngày cho kết quả y hệt, không nhân đôi dữ liệu |
| History load | Nạp một dải dài ngày bằng một spark-submit cho mỗi tầng (`history_load_dag`) |
| Backfill catchup | Nạp bù mỗi ngày một run của Airflow (`backfill_*`); dùng cho dải ngắn để học và chạy lại từng ngày |
| Config `cob_dt` | Ngày dữ liệu cần chạy, truyền khi trigger: `{"cob_dt":"2026-11-30"}`. Luôn truyền rõ; ô Logical date của form Trigger không dùng để chọn ngày |

## Daily, history load và backfill

### Ba kiểu chạy

| | Daily (hằng ngày) | History load | Backfill catchup |
|---|---|---|---|
| Trả lời câu hỏi | "Hôm qua có gì mới?" | "Nạp cả năm cho nhanh" | "Nạp bù từng ngày, chạy lại được từng ngày" |
| Ngày xử lý | Một `cob_dt`, là ngày vừa kết thúc | Một dải dài, một lần | Một dải ngắn, mỗi ngày một run |
| Một lần chạy | Mỗi bảng một spark-submit | Mỗi **tầng** một spark-submit cho cả dải ngày | Mỗi bảng, mỗi ngày một spark-submit |
| DAG trong dự án | `bronze_*`, `silver_*`, `gold_*` | `history_load_dag` | `backfill_*` |

Ba kiểu dùng **cùng job, cùng YAML, cùng bảng cờ**. Khác nhau ở danh sách ngày và cách gom job.

History load nhanh vì dùng chung một SparkSession cho cả dải ngày, không khởi động JVM (~40 giây) cho mỗi ngày mỗi bảng. Đổi lại, nếu fail thì phải chạy lại cả dải của tầng đó (kết quả không đổi vì job idempotent). Backfill catchup chậm hơn nhưng cho thấy từng ngày trên lưới run và chạy lại riêng được từng ngày, nên dự án dùng nó cho 10 ngày cuối để học.

### Vì sao cần backfill

Pipeline mới dựng chỉ có dữ liệu từ ngày nó bắt đầu chạy. Nguồn thì đã có giao dịch từ trước. Nếu chỉ chạy daily:

- Báo cáo tháng chỉ có một ngày (Q1).
- Merchant 360 cần doanh thu 30 ngày, độ ổn định `cv_30d` và tăng trưởng 15 ngày. Thiếu lịch sử thì gợi ý sản phẩm sai (Q4).
- Tăng trưởng theo tuần, tháng và khu vực không có kỳ trước để so (Q2, Q3).

### Trên production, backfill xảy ra khi nào

| Tình huống | Ví dụ | Phạm vi nạp bù |
|---|---|---|
| Go-live hệ thống mới | Dựng lakehouse, nghiệp vụ cần số của nhiều tháng trước | Toàn bộ lịch sử nguồn còn giữ |
| Pipeline ngừng vài ngày | Hạ tầng sự cố cuối tuần, nguồn gửi file trễ | Đúng các ngày bị thiếu |
| Sửa logic hoặc sửa lỗi | Đổi định nghĩa một KPI | Tính lại Silver/Gold từ Bronze, không đọc lại nguồn |
| Thêm bảng hoặc cột mới | Thêm một báo cáo Gold | Chỉ bảng mới và các bảng phụ thuộc nó |

### Cái gì backfill được, cái gì không

| Loại dữ liệu | Backfill từ nguồn | Lý do |
|---|---|---|
| Giao dịch `core.payment_txn` | Được | Append-only, lọc được theo `created_at` |
| File `pos_switch`, `settlement` | Được, khi nguồn còn giữ file | Mỗi ngày một file riêng. Thực tế phía gửi chỉ giữ file trong một thời hạn |
| Master (merchant, store, account, danh mục) | **Không** | Nguồn chỉ giữ trạng thái hiện tại. Địa chỉ hay chi nhánh của ngày hôm qua đã bị ghi đè |

Vì vậy master phải chụp **ngay** khi go-live, và lịch sử thay đổi (SCD2) chỉ được ghi từ ngày đó trở đi. Mỗi ngày trì hoãn là một ngày lịch sử master mất hẳn.

### Kế hoạch của dự án: daily, rồi history load, rồi backfill

Ngày cắt 2026-11-30 đóng vai ngày go-live.

```
                 2026-01-01 ───── 2026-11-20 │ 2026-11-21 ──── 2026-11-29 │ 2026-11-30 │ 2026-12-01 trở đi
Phần 1: daily                                                             │ Bronze, dim│
Phần 2: history_load_dag ═════════════════════                            │            │
Phần 3: backfill Bronze                       ═══════════════════════════ │            │
Phần 3: backfill Silver fact, Gold            ═════════════════════════════════════════│
Phần 4: daily                                                             │ Merchant360│
Hằng ngày                                                                 │            │ mỗi ngày một vòng
```

| Phần | Làm gì | Vì sao ở vị trí này |
|---|---|---|
| 1 | Daily ngày 11-30: Bronze và dim | Chụp master trước khi nguồn đổi. Chứng minh kết nối Postgres, Oracle, SFTP và job chạy đúng trên **một ngày** trước khi nhân lên nhiều ngày. Fact cần dim để join |
| 2 | History load 01-01 → 11-20 | Dải dài, nạp một lần. `history_load_dag` chờ cờ dim ở ngày cắt (phần 1) |
| 3 | Backfill catchup 11-21 → 11-30 | Phải sau phần 2: Gold kỳ tuần và kỳ tháng của ngày 11-21 tính lại từ các ngày trước đó, và so với kỳ trước |
| 4 | Daily Merchant 360 ngày 11-30 | Snapshot tổng hợp 30 ngày, chỉ tính khi lịch sử đã đủ |

### Quy trình backfill trên production

1. **Daily chạy đúng trước.** Lỗi cấu hình sửa trên một ngày rẻ hơn nhiều so với trên hàng trăm ngày.
2. **Chốt phạm vi**: bảng nào, từ ngày nào tới ngày nào, nguồn còn giữ dữ liệu không.
3. **Kiểm tra job idempotent.** Backfill gần như chắc chắn phải chạy lại một vài ngày.
4. **Ước lượng thời gian và tài nguyên**, chọn khung giờ không tranh tài nguyên với job daily và báo cho người dùng báo cáo.
5. **Chạy thử vài ngày đầu**, đối chiếu số dòng và tổng tiền với nguồn.
6. **Chạy cả dải theo tầng** Bronze → Silver → Gold, theo ngày tăng dần.
7. **Đối chiếu lại toàn dải** rồi mới công bố số liệu.

Hỏi trước khi sang phần thực hành: vì sao không backfill được `dim_store`? Nếu chạy lại ngày 11-25 hai lần thì số dòng có tăng không, vì sao? Vì sao phần 3 không được chạy trước phần 2?

## 1. Daily cho ngày cắt: Bronze và dim

Đây là lần chạy daily đầu tiên. Master chỉ nạp được ngày nguồn **đang đứng**, và nguồn vừa seed đang đứng đúng ở 2026-11-30.

Với **từng DAG** trong danh sách dưới, theo đúng thứ tự: Airflow UI → bật công tắc (unpause) → ▶ **Trigger DAG w/ config** → giữ nguyên ô **Logical date**, điền ô config

```json
{"cob_dt":"2026-11-30"}
```

→ **Trigger**, rồi đợi DAG xanh mới sang DAG kế tiếp (Spark chỉ có 1 slot nên chạy lần lượt).

**Phải truyền `cob_dt`.** Các DAG này có `schedule=None`, nên Airflow không lùi về ngày hôm trước: để trống config thì `cob_dt` là chính ngày trong ô Logical date. Ví dụ Logical date `2026-12-01 12:00` với config trống chạy ngày **01/12**, không phải 30/11. `cob_dt` trong config luôn được ưu tiên. Kiểm tra lại ở run đầu tiên: task `start_flag` → **Rendered Template** phải thấy `2026-11-30`.

| Thứ tự | DAG | Việc |
|---|---|---|
| 1 | `bronze_core_dag` | Bronze merchant, store, account, payment_txn (ngày 11-30) |
| 2 | `bronze_mdm_dag` | Bronze region, district, branch, mcc, merchant_product |
| 3 | `bronze_switch_dag` | Tải 2 file SFTP ngày 11-30 về landing, Bronze switch_pos, switch_settlement |
| 4 | `silver_dim_merchant_dag` | dim_merchant (SCD2) |
| 5 | `silver_dim_store_dag` | dim_store (SCD2) |
| 6 | `silver_dim_account_dag` | dim_account (SCD2) |
| 7 | `silver_dim_region_dag` | dim_region (SCD1) |
| 8 | `silver_dim_district_dag` | dim_district (SCD1) |
| 9 | `silver_dim_branch_dag` | dim_branch (SCD2) |
| 10 | `silver_dim_mcc_dag` | dim_mcc (SCD2) |
| 11 | `silver_dim_merchant_product_dag` | dim_merchant_product (SCD2) |

Version đầu của mỗi khóa SCD2 có `effective_from` lùi về ngày mở/onboard nên giao dịch cũ vẫn join được dim. Với `dim_branch` và `dim_mcc` (nguồn không có ngày mở), version đầu bắt đầu từ `HISTORY_START_DATE = 2026-01-01`, nên giao dịch từ ngày đầu năm vẫn có chi nhánh và ngành.

**Kiểm tra trong DBeaver** (`core_payment_txn` lấy theo `created_at` nên khác một ít so với số giao dịch ngày 11-30 mà `seed-history` in theo `event_time`):

```sql
SELECT 'bronze.core_merchant' AS bang, count(*) AS so_dong FROM lakehouse.bronze.core_merchant WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.core_store', count(*) FROM lakehouse.bronze.core_store WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.core_account', count(*) FROM lakehouse.bronze.core_account WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.core_payment_txn', count(*) FROM lakehouse.bronze.core_payment_txn WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.mdm_region', count(*) FROM lakehouse.bronze.mdm_region WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.mdm_district', count(*) FROM lakehouse.bronze.mdm_district WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.mdm_branch', count(*) FROM lakehouse.bronze.mdm_branch WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.mdm_mcc', count(*) FROM lakehouse.bronze.mdm_mcc WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'bronze.mdm_merchant_product', count(*) FROM lakehouse.bronze.mdm_merchant_product WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'silver.dim_merchant', count(*) FROM lakehouse.silver.dim_merchant WHERE is_current
UNION ALL SELECT 'silver.dim_store', count(*) FROM lakehouse.silver.dim_store WHERE is_current
UNION ALL SELECT 'silver.dim_account', count(*) FROM lakehouse.silver.dim_account WHERE is_current
UNION ALL SELECT 'silver.dim_region', count(*) FROM lakehouse.silver.dim_region
UNION ALL SELECT 'silver.dim_district', count(*) FROM lakehouse.silver.dim_district
UNION ALL SELECT 'silver.dim_branch', count(*) FROM lakehouse.silver.dim_branch WHERE is_current
UNION ALL SELECT 'silver.dim_mcc', count(*) FROM lakehouse.silver.dim_mcc WHERE is_current
UNION ALL SELECT 'silver.dim_merchant_product', count(*) FROM lakehouse.silver.dim_merchant_product WHERE is_current;
```

Mỗi bảng Bronze và bảng dim tương ứng phải có cùng số dòng. Số dòng theo cấu hình seed mặc định (từ `expected`):

| Bảng | Số dòng |
|---|---|
| `core_merchant` / `dim_merchant`, `core_account` / `dim_account` | 2.776 |
| `core_store` / `dim_store` | 11.294 |
| `mdm_region` / `dim_region` | 12 |
| `mdm_district` / `dim_district` | 96 |
| `mdm_branch` / `dim_branch` | 24 |
| `mdm_mcc` / `dim_mcc` | 12 |
| `mdm_merchant_product` / `dim_merchant_product`, `core_payment_txn` ngày 11-30 | xem log `source-seed` hoặc đếm ở nguồn; chưa có số cố định |

Hai bảng switch phải có dòng:

```sql
SELECT 'switch_pos' AS bang, count(*) AS so_dong FROM lakehouse.bronze.switch_pos WHERE cob_dt = DATE '2026-11-30'
UNION ALL SELECT 'switch_settlement', count(*) FROM lakehouse.bronze.switch_settlement WHERE cob_dt = DATE '2026-11-30';
```

## 2. History load: 01/01 – 20/11

`history_load_dag` nạp 324 ngày giao dịch trong một lần trigger. Mỗi tầng là một **TaskGroup**, mỗi bảng là một task con và là một spark-submit chạy **cả dải ngày** trong một SparkSession, ghi cờ R/S cho từng ngày (`job_name = 'history_load'`). Trên lưới run mở nhóm ra là thấy bảng nào xong, đang chạy hay lỗi. DAG không có lịch, nên không có run `scheduled__` nào cần xóa.

| Thứ tự | Task (nhóm.bảng) | Việc |
|---|---|---|
| 1 | `wait_silver_dim_merchant_cutoff`, `wait_silver_dim_store_cutoff` | Chờ cờ `S` của dim ở ngày cắt 11-30 (phần 1). Fact join dim as-was nên cần dim trước |
| 2 | `bronze_core.core_payment_txn` | Bronze `core_payment_txn`, từng ngày theo `created_at` |
| 3 | `fetch_switch_files` | Tải file SFTP của mọi ngày về landing. Thiếu file của ngày nào thì fail và ghi rõ ngày đó |
| 4 | `bronze_switch.switch_pos`, `bronze_switch.switch_settlement` | Bronze hai bảng switch |
| 5 | `silver_fact.fact_payment_txn`, `fact_pos_recon`, `fact_settlement` | 3 bảng fact |
| 6 | `gold_report.rpt_store_daily` → `rpt_store_period`, `rpt_merchant_period`, `rpt_region_period` → `rpt_merchant_rank_mcc`; `rpt_pos_recon_daily` | 6 báo cáo Gold, thứ tự lấy từ `source.tables` của YAML |

Mỗi bảng chạy trọn 324 ngày rồi mới tới bảng kế (Spark chỉ có 1 slot nên các bảng trong một nhóm chạy lần lượt). Mỗi bảng khởi động lại SparkSession (khoảng 40 giây) nên tổng thời gian cao hơn một chút so với chạy cả tầng một lần.

Không có Merchant 360 trong DAG này: bảng đó chạy một lần ở phần 4. Master (merchant, store, mdm) cũng không nạp ở đây vì nguồn chỉ giữ trạng thái hiện tại.

Airflow UI → `history_load_dag` → bật công tắc → ▶ **Trigger DAG** (không cần config) → **Trigger**. Chạy một lần, các task nối tiếp nhau; đây là bước lâu nhất của cả quy trình. Mỗi task có `execution_timeout` 12 giờ và **không tự retry**, vì mỗi lần thử lại phải chạy cả dải.

**Theo dõi** trong DBeaver (kết nối Postgres ops):

```sql
SELECT schema_name, table_name, count(DISTINCT cob_dt) AS so_ngay_s,
       min(cob_dt) AS tu, max(cob_dt) AS den
FROM ops.flag_job_etl
WHERE job_name = 'history_load' AND status = 'S'
GROUP BY 1, 2
ORDER BY 1, 2;
```

Xong khi 12 bảng (3 Bronze, 3 fact, 6 báo cáo Gold) đều có `so_ngay_s = 324`, `tu = 2026-01-01`, `den = 2026-11-20`.

Một task bảng fail: sửa nguyên nhân, trên UI chọn đúng task bảng đó → **Clear** (kèm downstream) để chạy lại cả dải của bảng đó và các bảng phía sau; các bảng đã xanh không phải chạy lại. An toàn vì mọi tầng idempotent. Xong thì pause `history_load_dag`.

## 3. Backfill catchup: 21/11 – 30/11

Bốn DAG ở `airflow/dags/backfill/` nạp 10 ngày cuối. Cả bốn khai báo `schedule=@daily`, `catchup=True`, `start_date=2026-11-21`, `max_active_runs=2`, `max_active_tasks=2`: khi bật công tắc, Airflow **tự tạo mỗi ngày một run** và chạy lần lượt từng ngày, tối đa 2 task cùng lúc. Không cần Trigger tay. `end_date` khác nhau theo tầng: Bronze là 2026-11-29 (9 run, vì 11-30 đã nạp ở phần 1), Silver và Gold là 2026-11-30 (10 run).

Mỗi ngày có khoảng 12 lần spark-submit nên cả bốn DAG chạy mất khoảng 1–2 giờ (ước tính, chưa đo; tùy máy).

Vì Spark chỉ có 1 slot, **chạy từng DAG một, từng tầng một**, không bật đồng thời. Với mỗi DAG: bật công tắc → đợi toàn bộ lưới run xanh → sang DAG kế tiếp.

| Thứ tự | Tầng | DAG | Một run (một ngày) làm gì |
|---|---|---|---|
| 1 | Bronze | `backfill_core_dag` | Bronze `core_payment_txn` |
| 2 | Bronze | `backfill_switch_dag` | Tải file SFTP về landing, Bronze `switch_pos`, `switch_settlement` |
| 3 | Silver | `backfill_silver_dag` | 3 bảng fact: `fact_payment_txn`, `fact_settlement`, `fact_pos_recon` |
| 4 | Gold | `backfill_gold_dag` | 6 báo cáo Gold, thứ tự theo phụ thuộc |

Silver fact join được dim cho ngày cũ là nhờ phần 1. Thứ tự trên là bắt buộc: `fact_pos_recon` cần cả Bronze core lẫn Bronze switch, và Gold đọc Silver fact. Mỗi tầng chỉ chờ cờ tầng trước, không chờ dim (dim chỉ có ở ngày cắt).

**Theo dõi.** Lưới run trên Airflow UI cho thấy từng ngày. Số ngày đã xong theo từng bảng, gộp cả history load và catchup, chạy trong DBeaver (kết nối Postgres ops):

```sql
SELECT schema_name, table_name, count(DISTINCT cob_dt) AS so_ngay_s,
       min(cob_dt) AS tu, max(cob_dt) AS den
FROM ops.flag_job_etl
WHERE status = 'S'
  AND table_name IN ('core_payment_txn', 'switch_pos', 'switch_settlement',
                     'fact_payment_txn', 'fact_settlement', 'fact_pos_recon',
                     'rpt_store_daily', 'rpt_pos_recon_daily')
GROUP BY 1, 2
ORDER BY 1, 2;
```

Xong một tầng khi các bảng của tầng đó có `so_ngay_s = 334`, `tu = 2026-01-01`, `den = 2026-11-30` (với Bronze, ngày 11-30 là cờ của DAG daily ở phần 1). Một ngày fail: sửa nguyên nhân, trên UI chọn task fail → **Clear** (kèm downstream) để chạy lại. An toàn vì mọi tầng idempotent.

Xong một DAG thì pause lại nó (công tắc) trước khi sang DAG sau.

## 4. Merchant 360 cho ngày cắt

`backfill_gold_dag` và `history_load_dag` gồm 6 báo cáo, không gồm Merchant 360 vì bảng này là snapshot tổng hợp 30 ngày gần nhất. Airflow UI → `gold_mart_merchant_360_dag` → bật công tắc → ▶ **Trigger DAG w/ config** → điền config `{"cob_dt":"2026-11-30"}` → **Trigger**.

Khác với backfill, DAG hằng ngày chờ **đủ mọi cờ nguồn, kể cả dim** của cùng `cob_dt`. Mở task `check_source` để thấy từng sensor.

## 5. Kiểm tra cả 7 bảng Gold

Chạy trong DBeaver:

```sql
SELECT 'rpt_store_daily' AS t, count(*) AS n, CAST(max(txn_date) AS varchar) AS latest FROM lakehouse.gold.rpt_store_daily
UNION ALL SELECT 'rpt_store_period', count(*), CAST(max(period_start) AS varchar) FROM lakehouse.gold.rpt_store_period
UNION ALL SELECT 'rpt_merchant_period', count(*), CAST(max(period_start) AS varchar) FROM lakehouse.gold.rpt_merchant_period
UNION ALL SELECT 'rpt_merchant_rank_mcc', count(*), CAST(max(period_start) AS varchar) FROM lakehouse.gold.rpt_merchant_rank_mcc
UNION ALL SELECT 'rpt_region_period', count(*), CAST(max(period_start) AS varchar) FROM lakehouse.gold.rpt_region_period
UNION ALL SELECT 'rpt_pos_recon_daily', count(*), CAST(max(txn_date) AS varchar) FROM lakehouse.gold.rpt_pos_recon_daily
UNION ALL SELECT 'mart_merchant_360', count(*), CAST(max(cob_dt) AS varchar) FROM lakehouse.gold.mart_merchant_360;
```

Đạt khi cả 7 dòng có `n > 0`. `mart_merchant_360` có 2.776 dòng. `latest` là 2026-11-30 với `rpt_store_daily` và `mart_merchant_360`; các bảng kỳ ghi ngày bắt đầu kỳ.

`rpt_pos_recon_daily` dừng ở 11-29 là đúng: ngày chạy `cob_dt` đối soát giao dịch của `cob_dt − 1`.

Kiểm tra dải ngày của `rpt_store_daily` phủ đủ lịch sử, phải ra `2026-01-01`, `2026-11-30` và `334`:

```sql
SELECT min(txn_date) AS tu, max(txn_date) AS den, count(DISTINCT txn_date) AS so_ngay
FROM lakehouse.gold.rpt_store_daily;
```

Dữ liệu bắt đầu từ 2026-01-01 nên có ba kiểu NULL ở cột tăng trưởng (`growth_pct`) và đổi hạng (`prev_rank`, `rank_change`), đều đúng:

- **Kỳ tháng 1/2026**: NULL toàn bộ, vì không có tháng 12/2025. Từ tháng 2 trở đi có số.
- **Tuần đầu** (bắt đầu 2025-12-29, chỉ có ngày 01-01 đến 01-04): NULL. Các tuần sau có số.
- **Kỳ ngày**: NULL ở ngày đầu, và ở nơi hôm trước không có doanh thu (mẫu so sánh bằng 0).

Mở và chạy các truy vấn nghiệp vụ `sql/trino/01_…` đến `07_…` trong DBeaver để xem kết quả theo từng câu hỏi Q1–Q6. `05` và `06` (lịch sử SCD2, as-was so với as-is) chỉ có nhiều dòng sau khi chạy vài ngày tháng 12, vì thay đổi cố ý của generator (`M000002` đổi ngành 12-02, `S000001` đổi chi nhánh 12-03) nằm sau ngày cắt.

## Chạy từng ngày bằng từng DAG

Từ 01/12, mỗi ngày mới là một vòng: sinh nguồn → Bronze → Silver dim → Silver fact → Gold. Nguồn master bị ghi đè mỗi ngày nên **phải đi tuần tự từng ngày**, không nhảy cóc. `D` là ngày đang làm, bắt đầu từ `2026-12-01`.

**Sinh nguồn cho ngày D.** Airflow UI → `source_simulate_dag` → bật công tắc (lần đầu) → ▶ **Trigger DAG** → **Trigger**, không cần đổi ô Logical date hay config: DAG này không có lịch và tự sinh **ngày kế tiếp** của nguồn (nguồn đang đứng 11-30 thì sinh 12-01).

Đợi DAG xanh. Mỗi lần sinh mất khoảng 90 giây, vì generator mô phỏng lại từ 2026-01-01 để trạng thái khớp lịch sử đã seed. Nguồn master bị ghi đè, giao dịch append thêm, thêm 2 file SFTP, ghi cờ `source.*`. Chỉ đi tiến, và DAG từ chối khi Bronze ngày trước chưa đủ cờ `S`.

**Chạy pipeline cho ngày D.** Với từng DAG trong bảng, theo đúng thứ tự: ▶ **Trigger DAG w/ config** → điền config `{"cob_dt":"D"}` với D dạng `YYYY-MM-DD` (vd `{"cob_dt":"2026-12-01"}`) → **Trigger** → đợi xanh rồi sang DAG kế tiếp. Lần đầu mỗi DAG cần bật công tắc (unpause) trước; các ngày sau công tắc đã bật.

| Tầng | Thứ tự DAG |
|---|---|
| Bronze | 1. `bronze_core_dag` · 2. `bronze_mdm_dag` · 3. `bronze_switch_dag` |
| Silver dim | 4. `silver_dim_merchant_dag` · 5. `silver_dim_store_dag` · 6. `silver_dim_account_dag` · 7. `silver_dim_region_dag` · 8. `silver_dim_district_dag` · 9. `silver_dim_branch_dag` · 10. `silver_dim_mcc_dag` · 11. `silver_dim_merchant_product_dag` |
| Silver fact | 12. `silver_fact_payment_txn_dag` · 13. `silver_fact_settlement_dag` · 14. `silver_fact_pos_recon_dag` |
| Gold | 15. `gold_rpt_store_daily_dag` · 16. `gold_rpt_pos_recon_daily_dag` · 17. `gold_rpt_store_period_dag` · 18. `gold_rpt_merchant_period_dag` · 19. `gold_rpt_region_period_dag` · 20. `gold_rpt_merchant_rank_mcc_dag` · 21. `gold_mart_merchant_360_dag` |

Thứ tự trên đã theo phụ thuộc (ví dụ `rpt_merchant_rank_mcc` chờ `rpt_merchant_period`). `bronze_switch_dag` có bước `wait_files`: file SFTP của ngày D chưa có thì chờ rồi fail sau timeout, nên phải sinh nguồn xong trước.

**Kiểm tra** sau mỗi tầng, trong DBeaver (kết nối Postgres ops), đổi ngày cho đúng D:

```sql
SELECT schema_name, status, count(*) AS so_bang
FROM (
  SELECT DISTINCT ON (schema_name, table_name) schema_name, table_name, status
  FROM ops.flag_job_etl
  WHERE cob_dt = DATE '2026-12-01'
    AND schema_name IN ('bronze', 'silver', 'gold')
  ORDER BY schema_name, table_name, id DESC
) t
GROUP BY 1, 2
ORDER BY 1;
```

Mỗi dòng đếm số bảng theo **cờ mới nhất** (`S` xong, `R` đang chạy, `F` lỗi hẳn sau khi hết lượt thử lại). Xong cả ngày khi có `bronze S 11`, `silver S 11`, `gold S 7`.

**Ngày kế tiếp.** Đổi `D` thành `2026-12-02` rồi lặp lại từ bước sinh nguồn; cứ thế tới ngày muốn dừng. Hai thay đổi cố ý của generator xuất hiện ở 12-02 và 12-03.

**Lưu ý về lịch.** Từng DAG Bronze, Silver, Gold không có lịch (`schedule=None`), nên chỉ chạy khi được trigger và luôn cần `cob_dt`; lịch hằng ngày nằm ở `daily_pipeline_dag`. Bốn DAG `backfill_*` ở phần 3 vẫn tự tạo run cho dải 11-21 → 11-30.

### Kiểm tra sau mỗi ngày

Chạy lại [câu kiểm tra 7 bảng](#5-kiểm-tra-cả-7-bảng-gold). Cột `latest` mỗi bảng tiến tới giá trị sau (D là ngày vừa chạy):

| Bảng | `latest` |
|---|---|
| `rpt_store_daily`, `mart_merchant_360` | D |
| `rpt_pos_recon_daily` | D−1 (đối soát ngày hôm trước) |
| `rpt_store_period`, `rpt_merchant_period`, `rpt_merchant_rank_mcc`, `rpt_region_period` | Ngày đầu kỳ chứa D: thứ Hai của tuần, hoặc mùng 1 của tháng |

Với D từ 2026-12-01 đến 12-03, các bảng kỳ có `latest = 2026-12-01` (kỳ tháng) và tuần bắt đầu 2026-11-30. Kỳ tháng 12 so được với cùng kỳ tháng 11 nên tăng trưởng tháng có số. Rồi mở `sql/trino/05_scd2_history.sql` và `06_point_in_time_vs_current.sql` trong DBeaver. Sau 12-03 phải thấy `S000001` có 2 version và doanh thu cũ vẫn thuộc chi nhánh cũ (as-was).

## Cách chạy và `cob_dt`

| Cách chạy | `cob_dt` |
|---|---|
| Trigger kèm config `{"cob_dt":"D"}` (cách dùng trong tài liệu này; khóa `logical_date` cũng được nhận) | `D`, ưu tiên hơn ô Logical date |
| Trigger tay, config trống (không nên dùng) | Ngày của ô Logical date theo giờ VN; không lùi ngày vì DAG không có lịch |
| `backfill_*` catchup, mỗi run một ngày | ngày của run đó (giờ VN) |
| `history_load_dag` | mỗi ngày trong 2026-01-01 → 2026-11-20 (khai báo trong file DAG), không phụ thuộc ô Logical date |

`{{ ds }}` là ngày UTC và bị cấm trong dự án: mọi nơi dùng chung macro `COB_DT` ([common.py](../../airflow/plugins/common.py)).
