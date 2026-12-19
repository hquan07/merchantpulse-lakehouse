# MerchantPulse Lakehouse

Lakehouse batch cho nghiệp vụ thanh toán merchant của ngân hàng: từ ba hệ thống nguồn tới báo cáo doanh thu,
xếp hạng, khu vực, đối soát POS và Merchant 360.

## Release v0.2.0 — streaming

CDC payment tùy chọn từ PostgreSQL qua Debezium/Kafka tới Bronze CDC, state và Silver.
Default `lakehouse,batch` giữ batch/dashboard độc lập; Gold/dashboard vẫn theo batch.
[Release v0.2.0](release/v0.2.0/README.md) có bằng chứng cold build, workload,
writer handoff, backup/restore, retention-gap/slot-loss và giới hạn demo local.
Image v0.2.0 dùng tag riêng; không ghi đè tag hoặc alias image của baseline.
Không CI/CD hoặc ML/DL trong bản này.

## Baseline v0.1.0

Batch và dashboard read-only đã qua P6 từ clone sạch, cấu hình mới và 7 volume riêng.
Phạm vi xác nhận: **01/10–30/11/2026, 61 ngày, 920.894 giao dịch, amount 339.567.408.000 VND**.
Chưa nghiệm thu backfill đủ 334 ngày hoặc lịch sử master trước snapshot 30/11.
Hướng dẫn dựng mới có cô lập, ngân sách RAM, lệnh thủ công và bằng chứng:
[release/v0.1.0](release/v0.1.0/README.md). Dashboard chạy local/loopback, không phải dịch vụ
đã có authentication/TLS để mở Internet. Baseline v0.1.0 chưa bao gồm CI/CD hoặc CDC/streaming;
bản v0.2.0 có CDC P7–P9 tùy chọn như mô tả bên dưới.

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

## Chọn cách dựng demo (P9)

- **Batch/dashboard mới, volume mới:** dùng quy trình cô lập ở
  [release v0.1.0](release/v0.1.0/README.md#manual-reproduction-from-a-clean-clone).
  Bước bootstrap ở đó có sinh dữ liệu; chỉ chạy trong project mới. Streaming không cần bật.
- **Tiếp tục baseline hiện tại:** dùng [runbook P9](tools/cdc/README.md#p9-batchdashboard-baseline)
  với danh sách service cụ thể; giữ nguồn, Gold và slot hiện có.
- **Demo streaming độc lập:** theo [P9 streaming demo](tools/cdc/README.md#p9-demo-streaming-cô-lập).
  Nguồn synthetic, Kafka, REST/S3 và checkpoint riêng; không ghi vào baseline.

Không dùng bootstrap/seed trên project đã có dữ liệu. Các biến `COMPOSE_PROFILES`
mặc định vẫn là `lakehouse,batch`; Kafka/Connect/consumer chỉ thuộc `streaming`.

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
Trạng thái filter có thể chia sẻ bằng URL trên cùng máy; tìm tên trong phạm vi ngày/kỳ,
drill từ doanh thu sang Merchant 360/POS, hoặc từ tỉnh xuống quận. CSV chỉ xuất trang hiện tại
(tối đa 25 dòng). KPI có thể chọn để xem ý nghĩa/xu hướng; chọn điểm/cột biểu đồ để lọc ngày,
trạng thái POS, vùng hoặc mở merchant liên quan. Dashboard vẫn chỉ đọc và không trigger batch/CDC.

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

## Vận hành streaming

Theo [runbook demo](tools/cdc/README.md) và [recovery/maintenance](release/v0.2.0/OPERATIONS.md).
Giữ source slot, Kafka offsets, checkpoint và state để resume; source writers và batch
phải bàn giao độc quyền Silver. Backup/restore hỗ trợ project demo cô lập và recovery
point đã đóng băng; không bảo đảm các ghi chưa được backup sau điểm đó. Tag `v0.2.0`
trên main xác định source phát hành; Gitflow và bằng chứng nằm trong thư mục release.
Giữ `/docs/` ignored, không commit credential/data/checkpoint/volume.
