# MerchantPulse Lakehouse — Batch

Lakehouse batch cho nghiệp vụ thanh toán merchant của ngân hàng: từ ba hệ thống nguồn tới báo cáo doanh thu,
xếp hạng, khu vực, đối soát POS và Merchant 360.

## Baseline v0.1.0

Batch và dashboard read-only đã qua P6 từ clone sạch, cấu hình mới và 7 volume riêng.
Phạm vi xác nhận: **01/10–30/11/2026, 61 ngày, 920.894 giao dịch, amount 339.567.408.000 VND**.
Chưa nghiệm thu backfill đủ 334 ngày hoặc lịch sử master trước snapshot 30/11.
Hướng dẫn dựng mới có cô lập, ngân sách RAM, lệnh thủ công và bằng chứng:
[release/v0.1.0](release/v0.1.0/README.md). Dashboard chạy local/loopback, không phải dịch vụ
đã có authentication/TLS để mở Internet. Baseline v0.1.0 chưa bao gồm CI/CD hoặc CDC/streaming;
nhánh hiện tại có CDC P7 tùy chọn như mô tả bên dưới.

## Giá trị nghiệp vụ

| Câu hỏi | Bảng Gold | Truy vấn mẫu |
|---|---|---|
| Doanh thu, số giao dịch, tỷ lệ hoàn theo ngày/tuần/tháng | `rpt_store_daily`, `rpt_store_period`, `rpt_merchant_period` | `sql/trino/01` |
| Thứ hạng merchant trong cùng ngành | `rpt_merchant_rank_mcc` | `02` |
| Khu vực tăng trưởng nhanh (tỉnh, quận, chi nhánh) | `rpt_region_period` | `03` |
| Merchant nên được mời vay, mở tiết kiệm, lắp POS, và lý do | `mart_merchant_360` | `04` |
| Lịch sử thay đổi; báo cáo quá khứ không bị kéo theo thuộc tính mới | `silver.dim_*` (SCD2) | `05`, `06` |
| Giao dịch POS lệch giữa Core và Switch | `rpt_pos_recon_daily` | `07` |

## Kiến trúc

```
source_simulate_dag ─► core (Postgres) · mdm (Oracle) · switch (SFTP) ─► cờ source.*
                                     │ job Bronze tự kiểm nguồn đang đứng đúng cob_dt
                                     ▼
        Bronze (Iceberg, theo cob_dt) ─► Silver (6 dim SCD2, 2 dim SCD1, 3 fact) ─► Gold (7 bảng) ─► Trino
```

Người dùng BI truy vấn view trong schema `lakehouse.serving` ([ddl/trino/serving_views.sql](ddl/trino/serving_views.sql)).

Bài toán nghiệp vụ, đầu vào, đầu ra: [docs/business_overview.md](docs/business_overview.md).
Kiến trúc và công nghệ: [docs/architecture.md](docs/architecture.md).

## Tiếp tục trên dữ liệu hiện tại

P4 dùng `batch_window_dag` và [runbook batch P4](docs/runbooks/p4_batch.md): cửa sổ nhỏ,
đối chiếu ba nguồn, SCD2/PII, retry checksum và serving coverage. Không seed/sim-day/reset
khi chạy tiếp. MTD/30 ngày chưa đầy đủ nếu `serving.v_batch_coverage.is_complete=false`.
Bằng chứng có phạm vi tại [docs/evidence/p4](docs/evidence/p4).

## Dựng môi trường ban đầu

```bash
cd docker
cp -n .env.example .env  # lần đầu; thay placeholder trước khi khởi động
docker compose --profile lakehouse --profile batch build spark-master airflow-webserver
docker compose --profile lakehouse --profile batch up -d   # service source-seed tự sinh nguồn 2026-01-01 → 2026-11-30
docker compose logs -f source-seed                                  # lần đầu vài phút, kết thúc Exited (0)
```

Phần còn lại làm trên giao diện Airflow (http://localhost:8084) và kiểm tra bằng SQL trong DBeaver:
trigger `ops_create_tables_dag` (tạo bảng), nạp master ngày cắt 2026-11-30 (Trigger DAG w/ config, Logical date `2026-12-01 12:00`),
nạp lịch sử giao dịch (`history_load_dag` tới 2026-11-20, rồi backfill catchup 10 ngày cuối), rồi chạy từng ngày từ 2026-12-01.

Hướng dẫn từng bước: [docs/how_to_run.md](docs/how_to_run.md).

## Cấu trúc

| Thư mục | Nội dung |
|---|---|
| `code_etl/` | `run_job.py`, base job theo loại, YAML mỗi bảng, `templates/` |
| `airflow/` | DAG theo tầng và plugin dùng chung |
| `data_generator/` | Đóng vai hệ thống nguồn, tất định theo (seed, ngày) |
| `ddl/` | DDL nguồn, ops và Iceberg |

## Giới hạn đã biết

- Dữ liệu là giả lập. Master ở nguồn bị ghi đè mỗi ngày nên Bronze master không nạp lại được ngày cũ.
- Có guard và gate data quality trong repo; chưa tích hợp framework bên ngoài. Coverage và snapshot dim giới hạn cách diễn giải lịch sử.
- Các bảng commit độc lập trong một window; chờ quality success trước khi phục vụ.
- Máy đầy swap: giữ Spark tuần tự; scheduler 2000m, Trino 1800m; chưa nghiệm chứng backfill dài.
- Baseline v0.1.0 là batch + dashboard. P8 bổ sung consumer CDC tùy chọn tới Bronze CDC/Silver;
  Gold và dashboard vẫn theo batch, chưa nhận CDC qua cơ chế refresh riêng.

## Dashboard read-only (P5)

5 tab nghiệp vụ đọc serving views qua Trino; chạy local Python 3.11 tại <http://127.0.0.1:8090>.
Xem [runbook P5](docs/runbooks/p5_dashboard.md) và [bằng chứng kiểm tra](docs/evidence/p5/README.md).
Dùng dữ liệu demo P4 tháng 11/2026 hiện có; không cần seed hoặc backfill để mở dashboard.

## Optional P7 CDC foundation

PostgreSQL `core.payment_txn` → Debezium/Kafka Connect → Kafka is available only
with profile `streaming`. First cutover requires frozen source writers and uses
`no_data`; there is no Spark consumer or Iceberg sink in P7. See
[the CDC operations and compatibility notes](tools/cdc/README.md) before startup.
Batch/dashboard remain independently usable without Kafka or Connect.

## Optional P8 CDC to Iceberg

P8 adds a separate Spark consumer in profile `streaming`: Kafka → append-only
`bronze_cdc.payment_txn_cdc` → ordered CDC state → `silver.fact_payment_txn`.
The batch Spark image, batch Bronze overwrite jobs and dashboard are unchanged.
See [P8 operation and recovery](tools/cdc/P8.md) and
[acceptance report](tools/cdc/P8_REPORT.md). Keep the P7 cutover, topic/slot,
checkpoint and CDC state; never reset them to restart.

## Checkout phát triển hiện tại — 13/12/2026

Repo chính: `/home/hquan07/Desktop/merchantpulse-lakehouse`.
Nhánh P8 `codex/p8-cdc-iceberg` xuất phát từ `feature/workspace-sync` tại `35f6295`,
gồm baseline P3–P6, release `v0.1.0` và CDC P7. Không merge main/develop, tag hoặc push.
`Final_Project/merchantpulse-p7` là worktree cùng repo.
Tài liệu tổng hợp: [kế hoạch và trạng thái dự án](docs/Quan_Final_Project.md).
Kế hoạch Next.js và ML/DL trong `docs/plans/` vẫn là đề xuất.
Trạng thái cutover P7 và credential local được giữ trong các đường dẫn ignored;
không chạy lại bước cutover/credentials khi tiếp tục trên dữ liệu đã có.
