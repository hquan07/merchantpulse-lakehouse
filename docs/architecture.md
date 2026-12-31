# Kiến trúc và công nghệ

Tài liệu này mô tả hệ thống được dựng thế nào và vì sao chọn như vậy.

- Bài toán nghiệp vụ, đầu vào, đầu ra: [business_overview.md](business_overview.md)
- Cách chạy: [how_to_run.md](how_to_run.md)

## 1. Tổng quan

**Mốc đã kiểm chứng:** Giai đoạn 3 ngày 2026-12-11 chạy thành công một batch PostgreSQL tại
`cob_dt=2026-11-30` qua Bronze → hai dim merchant/store → payment fact → `gold.rpt_store_daily` → Trino,
đối chiếu count/sum và chạy lại không trùng. Xem [bằng chứng và runbook P3](runbooks/single_day_batch.md).
P4 bổ sung đường chạy batch có giới hạn và gate đối chiếu ba nguồn; xem [runbook P4](runbooks/batch_window.md).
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
            `daily_pipeline_dag` chạy trọn một ngày: nguồn → Bronze → Silver → Gold → đối soát → độ mới;
            mỗi bảng ghi cờ R (đang chạy) / S (xong) / F (lỗi hẳn) vào Postgres `ops.flag_job_etl`;
            DAG lẻ của từng bảng dùng SqlSensor chờ cờ S của bảng nó đọc.
```

## 2. Công nghệ và lý do chọn

Python 3.11 là baseline cho venv PyCharm, generator, Airflow và Spark driver/executor. Image Airflow được pin tag Python 3.11; Spark image bổ sung Python 3.11 và đặt `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` rõ ràng để driver và executors dùng cùng minor version. `pyproject.toml` giới hạn project ở Python 3.11.

| Công nghệ | Phiên bản | Vai trò | Vì sao |
|---|---|---|---|
| Postgres (`postgres-core`) | 15 | Nguồn giao dịch `core` | Nguồn OLTP phổ biến; JDBC; `timestamptz` giữ đúng thời điểm khi qua Spark |
| Oracle XE (`oracle`) | 21 slim | Nguồn danh mục `mdm` | Có nguồn thứ hai khác loại để đọc bằng JDBC Oracle; `TIMESTAMP` không mang múi giờ nên bắt buộc đặt `-Duser.timezone` (mục 6) |
| SFTP | `atmoz/sftp` | Nguồn file `switch` | Mô phỏng file đối soát của đối tác, có header/trailer |
| MinIO | `pgsty/minio` | Object storage tương thích S3 | Chạy trên laptop; một bucket `lakehouse` cho bảng, một bucket `landing` cho file nhận về |
| Apache Iceberg | 1.7.2 (format v2) | Table format | `MERGE`/`DELETE` có ACID (một câu lệnh = một commit), partition ẩn kiểu `days(txn_date)`, snapshot để dọn bằng maintenance |
| Iceberg REST catalog | Lakekeeper 0.15.3 | Danh mục bảng | Spark và Trino dùng chung một catalog; danh mục nằm ở Postgres nên không mất khi restart container. Thay `tabulario/iceberg-rest`, bản mẫu để thử nghiệm và không còn được cập nhật |
| Apache Spark | 3.5.10, Python 3.11, Java 11 (standalone: 1 master, 1 worker 2 core) | Công cụ ETL | `spark.sql` chạy `MERGE INTO` trên Iceberg; JDBC đọc nguồn; mọi logic bằng SQL/DataFrame, không dùng Python UDF |
| Apache Airflow | 3.4.1, Python 3.11 | Điều phối | `SparkSubmitOperator`, `SqlSensor`, `SFTPSensor`; dựng DAG từ YAML |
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

### DAG (35 DAG)

| Nhóm | DAG | Cách dựng |
|---|---|---|
| **Hằng ngày (1)** | `daily_pipeline_dag`, 01:00 | Một DAG cho cả ngày, 4 phiên Spark: `spark_bronze`, `spark_silver`, `spark_gold`, và `spark_switch` cho file đối soát cùng các bảng phụ thuộc nó. Danh sách bảng và thứ tự lấy từ YAML; `run_job` ghi cờ từng bảng ([số đo](../release/v1.0.0/PERFORMANCE.md)) |
| Bronze (3) | `bronze_core_dag`, `bronze_mdm_dag`, `bronze_switch_dag` | **1 DAG mỗi nguồn**, mỗi bảng một TaskGroup độc lập `start_flag → ingest → end_flag` |
| Silver (11) | 8 `silver_dim_*_dag`, 3 `silver_fact_*_dag` | **1 DAG mỗi bảng**: `check_source → start_flag → spark_<bảng> → end_flag` |
| Gold (7) | 6 `gold_rpt_*_dag`, `gold_mart_merchant_360_dag` | như Silver |
| Backfill (6) | `backfill_{core,switch,silver,gold}_dag`, `history_load_dag`, `batch_window_dag` | P4 dùng window thủ công ≤7 ngày, có boundary, lock, JVM ngắn và gate nguồn; các đường dài cũ chưa nghiệm chứng toàn dải |
| Vận hành (4) | `ops_create_tables_dag`, `ops_iceberg_maintenance_dag`, `source_simulate_dag`, `data_freshness_dag` (08:00) | tạo bảng, dọn file Iceberg, giả lập nguồn, báo động khi Gold cũ hơn hôm qua |
| Phân tích và CDC (3) | `merchant_insights_dag`, `realtime_source_dag`, `gold_refresh_changes_dag` | Insights chạy theo Dataset của ba bảng Gold; nguồn phát thử cho CDC; đưa giao dịch cũ bị CDC sửa vào Gold, 30 phút một lần, chỉ bật khi chạy CDC |

Chỉ `daily_pipeline_dag` và `data_freshness_dag` có lịch hằng ngày. DAG lẻ của từng bảng có `schedule=None`, dùng khi học hoặc
chạy lại một bảng.

**Chọn ngày.** `daily_pipeline_dag` không lấy ngày từ đồng hồ. Master ở nguồn bị ghi đè mỗi ngày, nên ngày đang đứng chưa xong thì
phải làm lại ngày đó; xong rồi mới sang ngày kế tiếp (`code_etl/ops/daily_plan.py`). Còn chậm hơn hôm qua thì run thành công tự gọi
run tiếp theo.

**Khi lỗi.** Mỗi task thử lại 2 lần. Hết lượt thì `failure.py` gửi cảnh báo (webhook `MP_ALERT_WEBHOOK_URL`, luôn kèm một dòng log có
cấu trúc) và ghi cờ `F`, nên sensor của DAG sau dừng ngay thay vì chờ hết 3 giờ. Riêng `history_load_dag` không tự thử lại vì mỗi task
chạy nhiều giờ.

### Cờ ETL và sensor

- Bảng `ops.flag_job_etl` chỉ INSERT. Mỗi lần chạy ghi `R` lúc bắt đầu, `S` lúc xong hoặc `F` khi lỗi hẳn, theo `(schema, table, cob_dt)`.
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
  plugins/                    common (cob_dt), etl_flag (cờ, sensor), spark_task, table_dag (dựng DAG 1 bảng), backfill (khoảng ngày nạp bù), sftp_fetch, source_day, failure (cảnh báo, cờ F)
ddl/                          nguồn duy nhất của DDL: nguồn, ops, bảng Iceberg (mỗi bảng một file)
```

Vòng đời một job: `run_job.py` nạp YAML → kiểm schema → sắp thứ tự theo `source.tables` → mở **một** SparkSession →
`job.type` chọn lớp trong `base_job/` (`ingestion_jdbc`, `ingestion_file`, `scd_type1`, `scd_type2`, `fact_merge`, `fact_insert`, `gold_sql`)
→ render SQL (thay `{{ cob_dt }}`, macro nghiệp vụ) → chạy → ghi → log số dòng.

Thêm một bảng:
- **Bronze**: một YAML vào thư mục nguồn (DAG tự có TaskGroup) và một DDL.
- **Silver/Gold**: một YAML, một DDL, một file DAG khoảng 5 dòng gọi `build_table_dag()`.

YAML là danh sách duy nhất của các bảng. Đặt tên file Gold trùng tên bảng và khai báo khóa (`target.unique_key`, hoặc
`business_key`/`merge_keys` của SCD2 và fact). Kế hoạch ngày, độ mới, tính lại kỳ, tính lại khi giao dịch cũ đổi, giám sát và
đếm trùng khóa đọc từ đó. Muốn đưa bảng ra dashboard thì thêm view trong `ddl/`, cả ở `v_gold_freshness`.

Giá trị dùng chung nằm ở một nơi:

| Giá trị | Nơi khai báo |
|---|---|
| Múi giờ nghiệp vụ, công thức KPI, ngày đầu lịch sử | `code_etl/shared/business/definitions.py`; giao diện dùng `TIME_ZONE` trong `frontend/src/lib/format.ts` |
| Ngày nguồn dừng, ngày đầu của dữ liệu sinh | `data_generator/config.yml` |
| Khoảng ngày nạp lịch sử và backfill | `airflow/plugins/backfill.py`, tính từ hai nơi trên |
| Địa chỉ dịch vụ | Biến môi trường `TRINO_URL`, `MINIO_ENDPOINT`, `ICEBERG_DB_HOST`; dashboard dùng `DASHBOARD_TRINO_URL` |
| Giao thức Trino | `code_etl/shared/utils/trino.py` |

`tests/test_code_rules.py` báo lỗi khi một trong các giá trị này bị chép ra nơi khác hoặc hai nơi không còn khớp.

DAG không chứa SQL hay logic xử lý, chỉ có lịch, phụ thuộc, cờ, sensor và lệnh spark-submit.

## 6. Kỹ thuật cốt lõi

| Vấn đề | Giải pháp | Nơi trong code |
|---|---|---|
| Chạy lại không đổi kết quả (idempotency) | Mỗi tầng ghi bằng cách thay đúng phần của mình (overwrite theo `cob_dt`, `MERGE`, `overwritePartitions`) | `shared/spark/iceberg_utils.py`, `*/base_job/` |
| Giao dịch đến trễ | Bronze lọc theo `created_at` (lúc vào hệ thống) chứ không theo `event_time`; fact `MERGE` theo `txn_id`, partition theo `txn_date`. YAML khai báo `source.late_arrivals`: job tìm mọi ngày giao dịch mà lần chạy này vừa nhận thêm dòng và tính lại đúng các ngày đó; SQL và phạm vi ghi đè dùng chung một danh sách ngày, dòng nằm ngoài phạm vi thì job dừng | `bronze/core/payment_txn.yml`, `fact_merge.py`, `overwrite.py` |
| CDC sửa, xóa hoặc dời ngày một giao dịch cũ | Đọc changelog Iceberg của fact từ snapshot đã xử lý lần trước, tính lại đúng các ngày bị đổi và các kỳ chứa chúng. Mốc ở `ops.gold_sync` chỉ tiến sau khi Gold ghi xong; mất mốc thì so toàn bộ `rpt_store_daily` với Silver | `ops/refresh_changed_gold.py` |
| Lịch sử thuộc tính (SCD2) | Một câu `MERGE` với "staged union": dòng đổi vào nguồn hai lần, lần 1 đóng version cũ, lần 2 chèn version mới. Một commit nên fail giữa chừng không để lại 2 bản `is_current` | `silver/base_job/scd_type2.py` |
| Đổi tên khác đổi thuộc tính | `overwrite_columns` là cột nhãn (tên cửa hàng): sửa tại chỗ trên version hiện hành, không tạo version. Cột tracked (kể cả `merchant_id` của cửa hàng) tạo version mới | `silver/dim/dim_store.yml`, `scd_type2.py` |
| Chạy lùi ngày làm hỏng lịch sử | SCD2 chỉ chạy tiến: `cob_dt < max(effective_from)` thì `ForwardOnlyError`; chặn thêm snapshot đổi cùng ngày; không dùng `--rebuild` trên dữ liệu đang vận hành | `scd_type2.py` |
| Báo cáo quá khứ bị kéo theo thuộc tính mới | Fact join dim **tại ngày giao dịch** (`txn_date >= effective_from AND txn_date < effective_to`), không join `is_current`. Chỉ Merchant 360 dùng thuộc tính hiện tại | `silver/fact/fact_payment_txn.yml`, `gold/` |
| Version đầu của một key không join được giao dịch cũ | `effective_from = LEAST(open_date, cob_dt)` | `scd_type2.py` |
| Dashboard và Airflow chạy bằng hai người dùng nhưng cùng cần quy tắc KPI | Mỗi bên chỉ ghi file của mình: pipeline đọc quy tắc từ sổ của dashboard ở chế độ chỉ đọc và ghi mỗi sự cố một file; dashboard tự nhập. Mã sự cố chỉ phụ thuộc quy tắc và ngày nên không trùng | `ops/kpi_alerts.py`, `shared/business/kpi_rules.py`, `dashboard/workflow.py` |
| Lộ PII | Che tên, SĐT và băm `owner_key` bằng macro `{{ mask_name }}`, `{{ mask_phone }}`, `{{ owner_key }}`; salt đọc từ biến môi trường vào UDF closure, không vào SQL literal/plan, YAML hoặc log | `shared/business/pii.py` |
| SQL sót biến | `render_sql` báo lỗi nếu còn `{{ ... }}` chưa thay, thay vì chạy SQL sai | `shared/utils/sql_renderer.py` |
| Định nghĩa KPI lệch nhau giữa các báo cáo | Bộ lọc doanh thu, hoàn tiền, kỳ báo cáo định nghĩa một lần, dùng qua macro | `shared/business/definitions.py` |
| Bí mật | Mật khẩu DB, salt, khóa MinIO chỉ nằm trong biến môi trường của container, không qua `application_args` | `airflow/plugins/spark_task.py` |
| Múi giờ | Mọi thành phần `Asia/Ho_Chi_Minh`: `TZ` ở container, `spark.sql.session.timeZone` và `-Duser.timezone` cho Spark (nếu thiếu thì Oracle `TIMESTAMP` lệch 7 giờ), `timezone` ở Postgres, `Asia/Ho_Chi_Minh` ở Airflow | `docker/`, `spark-defaults.conf` |

## 7. Triển khai

Một file `docker/docker-compose.yml`, mạng `merchant_net`, ba profile: `lakehouse` (postgres, postgres-core, postgres-accounts, minio, mc, iceberg-rest, catalog-migrate, catalog-setup), `batch`
(oracle, sftp, spark, airflow, trino), `tools` (data-generator). Ngân sách RAM nằm ở đầu file compose; profile `lakehouse + batch`
có tổng trần 13984 MiB (13,66 GiB) từ khi Airflow 3 thêm `airflow-dag-processor`; dashboard dự trù thêm 256 MiB. Worker có trần 3584m, quảng bá 2560m/2 cores, đủ sức chứa cấu hình cho hai executor 1g/1 core. Batch vẫn tuần tự qua `spark_pool` 1 slot; streaming chỉ triển khai sau baseline, có ngân sách driver riêng. Scheduler giữ 2000m. Trino 2560m/heap 1024m và tự bật lại khi chết vì lỗi, vì trần 1800m/heap 768m không đủ khi có cả năm dữ liệu ([số đo](../release/v1.0.0/STATUS.md)). Ngân sách đầy đủ sau streaming là 18848 MiB (18,41 GiB), chưa phải benchmark workload thực. Xem [runbook tài nguyên](../release/v0.1.0/README.md).

| Giao diện | Địa chỉ |
|---|---|
| Airflow | http://localhost:8084 |
| Trino | http://localhost:8085 |
| Spark master | http://localhost:18080 |
| MinIO console | http://localhost:19001 |

### Quyền truy cập

Mọi cổng chỉ mở trên `127.0.0.1`. Hệ thống chưa có TLS nên không đưa ra mạng ngoài.

| Lớp | Cách làm | Nơi khai báo |
|---|---|---|
| Trino | Mặc định từ chối. Vai trò: `merchantpulse_dashboard` (view serving), `analyst` (chỉ đọc, không thấy tên chủ, SĐT, mã số thuế), `ml_readiness_observer`, `ml_publisher`, `p4-quality` (tạo view serving), `p10_projection_owner`. Không ai ghi được Bronze, Silver, Gold qua Trino | `docker/trino/etc/dashboard-access.json` |
| Dashboard | Demo: không đăng nhập, chỉ nhận trình duyệt trên chính máy đó. `MP_DASHBOARD_LOGIN=1` bật phiên cookie với quyền `viewer` hoặc `operator`. Nhật ký hồ sơ ghi `actor` từ phiên (demo: `demo`), không từ nội dung gửi lên | `dashboard/auth.py` |
| MinIO | `mp-etl`, `mp-catalog`, `mp-trino`; tài khoản root chỉ còn ở MinIO và job tạo tài khoản. ETL không xóa được file landing | `docker/minio/setup.sh` |
| Postgres | `airflow_app`, `iceberg_app` sở hữu database riêng, không phải superuser; `core_reader` chỉ đọc nguồn | `ddl/ops/20_service_accounts.sh` |
| SFTP | Khóa máy chủ cố định trong volume; client so khóa trước khi gửi mật khẩu | `docker/sftp/10-host-keys.sh`, `shared/utils/sftp.py` |

**Còn hở:** Trino chưa xác thực, nên tên vai trò là do client tự khai; phân quyền chỉ có nghĩa khi cổng nằm trên loopback. Oracle vẫn
dùng chung tài khoản sở hữu schema cho giả lập nguồn và ETL. Scheduler vừa giả lập nguồn vừa chạy ETL nên giữ cả hai tài khoản `core`.

## 8. Giới hạn và đánh đổi

- **Chi phí khởi động JVM**: DAG lẻ chạy mỗi bảng một `spark-submit`, dễ học và dễ chạy lại nhưng chậm. `daily_pipeline_dag` gộp 29 bảng vào 4 phiên;
  đổi lại, thử lại một nhóm là chạy lại mọi bảng trong nhóm đó.
  Vì thế có đường nạp nhanh `run_job.py --end_dt --write_flags`: một SparkSession lặp nhiều ngày.
- **Master ở nguồn bị ghi đè mỗi ngày**, nên Bronze master chỉ nạp được ngày nguồn đang đứng; lịch sử thay đổi nằm ở Bronze và dim SCD2.
- **Data quality trong repo**: guard khóa/null trước MERGE, kiểm shape/kiểu/header/trailer SFTP,
  kiểm SCD2 và gate nguồn/chi tiết/Gold/PII/serving với JSON checksum. Chưa tích hợp framework bên ngoài.
- **Phạm vi dữ liệu**: kỳ P4 được chốt tại 30/11 với hai tháng lịch sử; `serving.v_batch_coverage` công bố kỳ thiếu dữ liệu. Snapshot dim trước
  cutoff không thể tái dựng từ nguồn hiện tại. Không có transaction chung cho các bảng khi refresh.
- **Catalog chưa có đăng nhập**: Lakekeeper chỉ mở trên loopback và mạng Compose, như catalog trước. Ai vào được mạng đó thì sửa được danh mục.
- **Một node**: Spark và Trino tranh nhau RAM; giữ Trino healthy cho batch_window/gate, dùng JVM ngắn và không tăng song song.
- **CDC chỉ sửa Gold, không tạo ngày mới**: luồng Kafka/Debezium là tùy chọn. `gold_refresh_changes_dag` đưa thay đổi của ngày cũ vào Gold sau tối đa
  30 phút cộng thời gian tính; ngày mới vẫn do pipeline ngày tạo. Đối soát POS đọc Bronze của batch nên không đổi theo CDC.

## 9. Dashboard

Giao diện chính là Next.js 16 ([frontend/README.md](../frontend/README.md)), gọi API Flask 3.1.3 qua proxy cùng origin. Flask cũng phục vụ
một giao diện HTML đơn giản, không cần Node.
Luồng: browser → Next.js → Flask → Trino (`merchantpulse_dashboard`) → allowlist serving views.
Không có đường browser → Iceberg/MinIO/Trino. Backend chỉ SELECT, filter được validate, bảng 25 dòng/trang,
query timeout 45 giây, cache theo commit Gold. Không truyền ngày thì lấy tháng mới nhất có trong Gold. CSP giới hạn network cùng origin.

View P5 `serving.v_gold_freshness` chỉ đọc snapshot metadata 7 bảng Gold để công bố committed_at;
không sửa schema/nghiệp vụ/data P4. Quyền truy cập: mục 7.
Bảng Gold không có transaction chung; API phát hiện commit đổi trong lúc query và yêu cầu tải lại.
Coverage P4 quyết định hiển thị growth/rank change, không thay NULL bằng 0. Chi tiết query/filter,
compatibility/resource limits và vận hành: [runbook P5](runbooks/dashboard.md).

## 10. Kiểm tra tự động

[CI](../.github/workflows/ci.yml) chạy trên mỗi pull request: ruff và test Python, test số liệu bằng Spark và Iceberg thật, nạp toàn bộ DAG
trong Airflow 3.4, pip-audit, và lint, kiểm tra kiểu, unit test, build, Playwright cho giao diện. CI không dựng Oracle, MinIO, Trino hay
Spark standalone; phần đó cần chạy nghiệm thu trong project riêng ([release/v0.1.0](../release/v0.1.0/README.md)).
