# Kiến trúc và công nghệ

Tài liệu này mô tả hệ thống được dựng thế nào và vì sao chọn như vậy.

- Bài toán nghiệp vụ, đầu vào, đầu ra: [business_overview.md](business_overview.md)
- Cách chạy: [how_to_run.md](how_to_run.md)

## 1. Tổng quan

**Mốc đã kiểm chứng:** Giai đoạn 3 ngày 2026-12-11 chạy thành công một batch PostgreSQL tại
`cob_dt=2026-11-30` qua Bronze → hai dim merchant/store → payment fact → `gold.rpt_store_daily` → Trino,
đối chiếu count/sum và chạy lại không trùng. Xem [bằng chứng và runbook P3](runbooks/p3_batch_demo.md).
P4 bổ sung đường chạy batch có giới hạn và gate đối chiếu ba nguồn; xem [runbook P4](runbooks/p4_batch.md).
Nghiệm chứng ban đầu dùng cửa sổ nhỏ. Đợt chốt kỳ mở phạm vi giao dịch 01/10–30/11 và dùng cổng riêng cho dữ liệu phục vụ P5 tại 30/11. Phạm vi này có đủ dữ liệu Merchant 360 30 ngày và kỳ so sánh tháng 10.

Pipeline batch kiểu **medallion** (Bronze → Silver → Gold) trên lakehouse: dữ liệu nằm ở object storage dưới dạng bảng
Iceberg, Spark biến đổi, Trino truy vấn, Airflow điều phối.

```
 NGUỒN (data_generator đóng vai hệ thống thật)
   core   Postgres   merchant, store, account, payment_txn ──JDBC──────────────┐
   mdm    Oracle     region, district, branch, mcc, merchant_product ──JDBC───┤
   switch SFTP       pos_switch_*.csv, settlement_*.csv ──Airflow──► landing ──┤
                                                  (s3://landing, bất biến)     │
                                                                               ▼
 LAKEHOUSE  (MinIO s3://lakehouse · bảng Iceberg · catalog REST tên "lakehouse")
   BRONZE  bản sao nguyên trạng của nguồn + cob_dt          bronze.core_*, mdm_*, switch_*   (11 bảng)
      │    ghi đè đúng phần cob_dt
      ▼
   SILVER  làm sạch, mô hình hóa                             6 dim SCD2 · 2 dim SCD1 · 3 fact  (11 bảng)
      │    dim giữ lịch sử, fact MERGE hoặc ghi đè partition
      ▼
   GOLD    báo cáo và mart cho nghiệp vụ, đã che PII         6 rpt_* + mart_merchant_360       (7 bảng)
      │
      ▼
   Trino ──► view lakehouse.serving ──► DBeaver / BI; truy vấn mẫu trong sql/trino/

 ĐIỀU PHỐI: Airflow chạy `spark-submit run_job.py --configs <YAML> --cob_dt <ngày>`;
            mỗi bảng ghi cờ R (đang chạy) / S (xong) vào Postgres `ops.flag_job_etl`;
            DAG sau dùng SqlSensor chờ cờ S của bảng nó đọc.
```

## 2. Công nghệ và lý do chọn

Python 3.11 là baseline cho venv PyCharm, generator, Airflow và Spark driver/executor. Image Airflow được pin tag Python 3.11; Spark image bổ sung Python 3.11 và đặt `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` rõ ràng để driver và executors dùng cùng minor version. `pyproject.toml` giới hạn project ở Python 3.11.

| Công nghệ | Phiên bản | Vai trò | Vì sao |
|---|---|---|---|
| Postgres (`postgres-core`) | 15 | Nguồn giao dịch `core` | Nguồn OLTP phổ biến; JDBC; `timestamptz` giữ đúng thời điểm khi qua Spark |
| Oracle XE (`oracle`) | 21 slim | Nguồn danh mục `mdm` | Có nguồn thứ hai khác loại để đọc bằng JDBC Oracle; `TIMESTAMP` không mang múi giờ nên bắt buộc đặt `-Duser.timezone` (mục 6) |
| SFTP | `atmoz/sftp` | Nguồn file `switch` | Mô phỏng file đối soát của đối tác, có header/trailer |
| MinIO | `pgsty/minio` | Object storage tương thích S3 | Chạy trên laptop; một bucket `lakehouse` cho bảng, một bucket `landing` cho file nhận về |
| Apache Iceberg | 1.4.3 (format v2) | Table format | `MERGE`/`DELETE` có ACID (một câu lệnh = một commit), partition ẩn kiểu `days(txn_date)`, snapshot để dọn bằng maintenance |
| Iceberg REST catalog | `tabulario/iceberg-rest` 1.6.0, backend JDBC | Danh mục bảng | Spark và Trino dùng chung một catalog; backend JDBC (Postgres) để bảng không mất khi restart container |
| Apache Spark | 3.5.0, Python 3.11, Java 11 (standalone: 1 master, 1 worker 2 core) | Công cụ ETL | `spark.sql` chạy `MERGE INTO` trên Iceberg; JDBC đọc nguồn; mọi logic bằng SQL/DataFrame, không dùng Python UDF |
| Apache Airflow | 2.10.0, Python 3.11 | Điều phối | `SparkSubmitOperator`, `SqlSensor`, `SFTPSensor`; dựng DAG từ YAML |
| Trino | 481 | Truy vấn, phục vụ BI | Đọc Iceberg qua cùng catalog; truy vấn tương tác bằng SQL mà không phải dựng job Spark cho mỗi câu hỏi |
| Postgres (`postgres`) | 15 | Metadata Airflow, catalog Iceberg, bảng cờ `ops` | Gom ba việc vào một instance để tiết kiệm RAM |
| Docker Compose | profile `lakehouse`, `batch`, `tools` | Dựng toàn bộ trên một máy | Mỗi service có `mem_limit`, `healthcheck` và `depends_on: service_healthy` |

Thư viện Python chính: PyYAML (đọc cấu hình job), psycopg2 (bảng cờ), paramiko (SFTP), boto3 (landing), pyspark.

## 3. Ba tầng dữ liệu

| Tầng | Chứa gì | Cách ghi | Vì sao chạy lại không hỏng |
|---|---|---|---|
| **Bronze** | Nguyên trạng nguồn + `cob_dt`, `_ingested_at`, `_source`. Partition theo `cob_dt` | `overwrite(cob_dt = X)` | Chỉ thay đúng phần `cob_dt`, kể cả khi nguồn hôm nay rỗng |
| **Silver dim** | SCD2: mỗi thay đổi thuộc tính là một version `[effective_from, effective_to)`. SCD1: ghi đè | Một câu `MERGE` | So `row_hash`; chạy lại cùng ngày không sinh version mới |
| **Silver fact** | Giao dịch, đối soát POS, settlement, gắn sẵn thuộc tính dim tại ngày giao dịch | `MERGE` theo khóa nghiệp vụ (`fact_payment_txn`, `fact_settlement`); `fact_pos_recon` ghi đè trọn partition | Cùng khóa thì cập nhật, hoặc tính lại trọn partition: không nhân đôi; giao dịch đến trễ vẫn vào đúng ngày |
| **Gold** | Báo cáo theo ngày, tuần, tháng; Merchant 360 | `overwrite(predicate)` theo scope YAML | Tính lại đúng partition, kể cả kết quả rỗng; không giữ dòng cũ |

Gold chỉ đọc Silver/Gold, không đọc Bronze. PII chỉ ra khỏi Silver qua macro che (mục 6).

## 4. Điều phối

### Quy ước ngày `cob_dt`

`cob_dt` là ngày dữ liệu được xử lý, không phải ngày giao dịch. Mọi biến ngày trong SQL (`cob_dt_next`, `cob_dt_prev`…)
dẫn xuất từ nó. Trong Airflow, `cob_dt` lấy từ `data_interval_start` đổi sang giờ VN: run theo lịch 01:00 ngày D xử lý
`cob_dt = D − 1`. Không dùng `{{ ds }}` vì là ngày UTC. Trigger tay: `--conf '{"cob_dt":"YYYY-MM-DD"}'`.

### DAG (30 DAG)

| Nhóm | DAG | Cách dựng |
|---|---|---|
| Bronze (3) | `bronze_core_dag`, `bronze_mdm_dag`, `bronze_switch_dag` | **1 DAG mỗi nguồn**, mỗi bảng một TaskGroup độc lập `start_flag → ingest → end_flag` |
| Silver (11) | 8 `silver_dim_*_dag`, 3 `silver_fact_*_dag` | **1 DAG mỗi bảng**: `check_source → start_flag → spark_<bảng> → end_flag` |
| Gold (7) | 6 `gold_rpt_*_dag`, `gold_mart_merchant_360_dag` | như Silver |
| Backfill (6) | `backfill_{core,switch,silver,gold}_dag`, `history_load_dag`, `batch_window_dag` | P4 dùng window thủ công ≤7 ngày, có boundary, lock, JVM ngắn và gate nguồn; các đường dài cũ chưa nghiệm chứng toàn dải |
| Vận hành (3) | `ops_create_tables_dag`, `ops_iceberg_maintenance_dag`, `source_simulate_dag` | tạo bảng, dọn file Iceberg, giả lập nguồn |

Lịch (giờ VN): Bronze 01:00 → Silver dim 02:00 → Silver fact 02:30 → Gold 03:00 – 03:30. Lịch chỉ là mốc thức dậy; thứ tự thật
do cờ quyết định.

### Cờ ETL và sensor

- Bảng `ops.flag_job_etl` chỉ INSERT. Mỗi lần chạy ghi `R` lúc bắt đầu và `S` lúc xong, theo `(schema, table, cob_dt)`.
- `check_source` của DAG Silver/Gold gồm một `SqlSensor` cho mỗi bảng trong `source.tables` của YAML. Sensor kiểm cờ
  **mới nhất** có phải `S` không. Một bảng đang chạy lại (vừa ghi `R` sau `S` cũ) sẽ chặn DAG sau.
- Phụ thuộc chỉ khai báo ở một nơi: `source.tables` trong YAML. DAG đọc nó để sinh sensor, `run_job` đọc nó để sắp thứ tự.
- Bronze không có sensor chờ cờ nguồn. Job `ingestion_jdbc` tự kiểm nguồn đứng đúng `cob_dt` trước khi đọc bảng
  master, nên chạy tay hay qua DAG đều không nạp nhầm ngày. `bronze_switch_dag` chờ file SFTP rồi tải về landing.

## 5. Cấu trúc code: cấu hình thay cho code lặp

Một entrypoint, một lớp cha, mỗi bảng một YAML.

```
code_etl/
  run_job.py                  entrypoint DUY NHẤT của spark-submit
  bronze/ silver/ gold/       mỗi tầng: base_job/*.py (logic theo loại job) + YAML theo miền
  shared/                     spark_session, iceberg_utils, base_job, yaml_loader, sql_renderer, dates, logger, ops_db, flags, definitions, pii
  ops/                        tạo bảng, bảo trì Iceberg
  templates/                  mẫu YAML và DAG để thêm bảng mới
airflow/
  dags/                       mỗi file chỉ khai báo YAML và lịch
  plugins/                    common (cob_dt), etl_flag (cờ, sensor), spark_task, table_dag (dựng DAG 1 bảng), sftp_fetch
ddl/                          nguồn duy nhất của DDL: nguồn, ops, bảng Iceberg (mỗi bảng một file)
```

Vòng đời một job: `run_job.py` nạp YAML → kiểm schema → sắp thứ tự theo `source.tables` → mở **một** SparkSession →
`job.type` chọn lớp trong `base_job/` (`ingestion_jdbc`, `ingestion_file`, `scd_type1`, `scd_type2`, `fact_merge`, `fact_insert`, `gold_sql`)
→ render SQL (thay `{{ cob_dt }}`, macro nghiệp vụ) → chạy → ghi → log số dòng.

Thêm một bảng:
- **Bronze**: một YAML vào thư mục nguồn (DAG tự có TaskGroup) và một DDL.
- **Silver/Gold**: một YAML, một DDL, một file DAG khoảng 5 dòng gọi `build_table_dag()`.

DAG không chứa SQL hay logic xử lý, chỉ có lịch, phụ thuộc, cờ, sensor và lệnh spark-submit.

## 6. Kỹ thuật cốt lõi

| Vấn đề | Giải pháp | Nơi trong code |
|---|---|---|
| Chạy lại không đổi kết quả (idempotency) | Mỗi tầng ghi bằng cách thay đúng phần của mình (overwrite theo `cob_dt`, `MERGE`, `overwritePartitions`) | `shared/spark/iceberg_utils.py`, `*/base_job/` |
| Giao dịch đến trễ | Bronze lọc theo `created_at` (lúc vào hệ thống) chứ không theo `event_time`; fact `MERGE` theo `txn_id`, partition theo `txn_date` | `bronze/core/payment_txn.yml`, `fact_merge.py` |
| Lịch sử thuộc tính (SCD2) | Một câu `MERGE` với "staged union": dòng đổi vào nguồn hai lần, lần 1 đóng version cũ, lần 2 chèn version mới. Một commit nên fail giữa chừng không để lại 2 bản `is_current` | `silver/base_job/scd_type2.py` |
| Chạy lùi ngày làm hỏng lịch sử | SCD2 chỉ chạy tiến: `cob_dt < max(effective_from)` thì `ForwardOnlyError`; chặn thêm snapshot đổi cùng ngày; không dùng `--rebuild` trên dữ liệu đang vận hành | `scd_type2.py` |
| Báo cáo quá khứ bị kéo theo thuộc tính mới | Fact join dim **tại ngày giao dịch** (`txn_date >= effective_from AND txn_date < effective_to`), không join `is_current`. Chỉ Merchant 360 dùng thuộc tính hiện tại | `silver/fact/fact_payment_txn.yml`, `gold/` |
| Version đầu của một key không join được giao dịch cũ | `effective_from = LEAST(open_date, cob_dt)` | `scd_type2.py` |
| Lộ PII | Che tên, SĐT và băm `owner_key` bằng macro `{{ mask_name }}`, `{{ mask_phone }}`, `{{ owner_key }}`; salt đọc từ biến môi trường vào UDF closure, không vào SQL literal/plan, YAML hoặc log | `shared/business/pii.py` |
| SQL sót biến | `render_sql` báo lỗi nếu còn `{{ ... }}` chưa thay, thay vì chạy SQL sai | `shared/utils/sql_renderer.py` |
| Định nghĩa KPI lệch nhau giữa các báo cáo | Bộ lọc doanh thu, hoàn tiền, kỳ báo cáo định nghĩa một lần, dùng qua macro | `shared/business/definitions.py` |
| Bí mật | Mật khẩu DB, salt, khóa MinIO chỉ nằm trong biến môi trường của container, không qua `application_args` | `airflow/plugins/spark_task.py` |
| Múi giờ | Mọi thành phần `Asia/Ho_Chi_Minh`: `TZ` ở container, `spark.sql.session.timeZone` và `-Duser.timezone` cho Spark (nếu thiếu thì Oracle `TIMESTAMP` lệch 7 giờ), `timezone` ở Postgres, `Asia/Ho_Chi_Minh` ở Airflow | `docker/`, `spark-defaults.conf` |

## 7. Triển khai

Một file `docker/docker-compose.yml`, mạng `merchant_net`, ba profile: `lakehouse` (postgres, postgres-core, minio, mc, iceberg-rest), `batch`
(oracle, sftp, spark, airflow, trino), `tools` (data-generator). Ngân sách RAM nằm ở đầu file compose; profile `lakehouse + batch`
có tổng trần 12624 MiB (12,33 GiB) sau điều chỉnh 12/12/2026; dashboard dự trù thêm 256 MiB. Worker có trần 3584m, quảng bá 2560m/2 cores, đủ sức chứa cấu hình cho hai executor 1g/1 core. Batch vẫn tuần tự qua `spark_pool` 1 slot; streaming chỉ triển khai sau baseline, có ngân sách driver riêng. P4 giữ scheduler 2000m và Trino 1800m/heap 768m sau các lỗi tài nguyên đã quan sát. Ngân sách đầy đủ sau streaming là 16464 MiB (16,08 GiB), chưa phải benchmark workload thực. Xem [runbook tài nguyên](../release/v0.1.0/README.md).

| Giao diện | Địa chỉ |
|---|---|
| Airflow | http://localhost:8084 |
| Trino | http://localhost:8085 |
| Spark master | http://localhost:18080 |
| MinIO console | http://localhost:19001 |

## 8. Giới hạn và đánh đổi

- **Chi phí khởi động JVM**: mỗi bảng một `spark-submit` (khoảng 29 lần mỗi ngày) đúng khuôn khóa học nhưng chậm khi nạp lịch sử.
  Vì thế có đường nạp nhanh `run_job.py --end_dt --write_flags`: một SparkSession lặp nhiều ngày.
- **Master ở nguồn bị ghi đè mỗi ngày**, nên Bronze master chỉ nạp được ngày nguồn đang đứng; lịch sử thay đổi nằm ở Bronze và dim SCD2.
- **Data quality trong repo**: guard khóa/null trước MERGE, kiểm shape/kiểu/header/trailer SFTP,
  kiểm SCD2 và gate nguồn/chi tiết/Gold/PII/serving với JSON checksum. Chưa tích hợp framework bên ngoài.
- **Phạm vi dữ liệu**: kỳ P4 được chốt tại 30/11 với hai tháng lịch sử; `serving.v_batch_coverage` công bố kỳ thiếu dữ liệu. Snapshot dim trước
  cutoff không thể tái dựng từ nguồn hiện tại. Không có transaction chung cho các bảng khi refresh.
- **Một node**: Spark và Trino tranh nhau RAM; giữ Trino healthy cho batch_window/gate, dùng JVM ngắn và không tăng song song.
- P4 chỉ hoàn thiện batch. Dashboard thuộc Giai đoạn 5, nghiệm thu/release baseline Giai đoạn 6, CDC/streaming từ Giai đoạn 7 trở đi.

## 9. Dashboard P5 (read-only)

Đã thêm Flask 3.1.2 + HTML/CSS/JS trên Python 3.11; không cần Node hay API microservice riêng.
Luồng: browser → dashboard/API cùng origin → Trino (`merchantpulse_dashboard`) → allowlist serving views.
Không có đường browser → Iceberg/MinIO/Trino. Backend chỉ SELECT, filter được validate, bảng 25 dòng/trang,
query timeout 45 giây, cache 30 giây keyed theo commit Gold. CSP giới hạn network cùng origin.

View P5 `serving.v_gold_freshness` chỉ đọc snapshot metadata 7 bảng Gold để công bố committed_at;
không sửa schema/nghiệp vụ/data P4. Trino file ACL giới hạn principal dashboard ở SELECT serving,
giữ quyền principal batch khác. Runtime local P4 chưa có authentication/TLS, dashboard bind loopback.
Bảng Gold không có transaction chung; API phát hiện commit đổi trong lúc query và yêu cầu tải lại.
Coverage P4 quyết định hiển thị growth/rank change, không thay NULL bằng 0. Chi tiết query/filter,
compatibility/resource limits và vận hành: [runbook P5](runbooks/p5_dashboard.md).

P5 feature xếp trên P4 `9bf516d` vì develop còn thiếu chuỗi P3/P4; không merge/release.
P6 baseline đã nghiệm thu từ clone sạch cho 61 ngày, 01/10–30/11/2026; xem [baseline v0.1.0](../release/v0.1.0/README.md). CDC/streaming chưa triển khai.
