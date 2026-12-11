# P4 — hoàn thiện batch

## Baseline và phạm vi đã kiểm tra

Ngày 2026-12-11, working tree ban đầu sạch; HEAD `52b5be2` trên
`feature/3-batch-vertical-slice`; remote heads khớp local. `develop` và `origin/develop`
ở `a57db86`, thiếu `4e99bbb`, `cdc1c79` của `feature/compose-local-isolation` và
`587e193`, `52b5be2` của P3. Feature P4 được xếp chồng trên P3, không tạo từ develop
thiếu hạ tầng; khi tích hợp phải đưa các dependency vào develop theo thứ tự qua PR.
Không merge main/develop trong đợt này.

Các DagRun P3 trong [runbook P3](p3_batch_demo.md) đều success trong metadata DB.
Kiểm tra trực tiếp nguồn và Trino: 14.950 giao dịch, 5.572.508.000 VND;
Gold 4.861 dòng, revenue 5.346.833.000 VND, refund 65.809.000 VND.
Nguồn có 3.976.919 giao dịch, không có DagRun running/queued. Chưa có schema serving.

| Yêu cầu | Trước P4 | Việc cần làm |
|---|---|---|
| Oracle | Có JDBC + 5 YAML, DDL, generator, DAG; chưa nạp | Chạy snapshot hiện tại, đối chiếu nguồn/Bronze/dim |
| SFTP | Có fetch bất biến, 2 YAML, DDL, DAG, header/trailer | Kiểm kiểu/shape/khóa; retry dùng landing khi SFTP mất kết nối |
| SCD2 | Có staged MERGE, 6 dim, forward-only, PIT | Chặn snapshot đổi cùng ngày; kiểm fixture nhiều ngày, overlap/current |
| Refund | Có dòng riêng, ngày hoàn, lọc KPI dùng chung | Đối chiếu nguồn theo ngày/merchant/store và liên kết giao dịch gốc |
| Settlement | Có file, Bronze, MERGE fact, Merchant 360 | Đối chiếu gross/fee/net/refund ở từng merchant/ngày |
| POS reconciliation | Có FULL OUTER JOIN, 4 trạng thái, report | Dependency phải chờ core D-1/D và switch D-1; đối chiếu từng khóa |
| Backfill | Có catchup và history_load cố định dài | Thêm cửa sổ thủ công nhỏ, boundary ngày trước, chạy tuần tự/rerun |
| PII | Có macro; salt nội suy lúc parse SQL | Chuyển hash sang UDF closure, kiểm plan và Gold/serving không lộ PII |
| Data quality | Thiếu gate tự động | Khóa/null, SCD2, count/sum, đối chiếu nghiệp vụ, checksum rerun |
| Gold/serving/runbook | Có SQL 7 Gold/10 views; chỉ daily đã chạy | Nạp đầy đủ, tạo views, kiểm grain/KPI và ghi bằng chứng |

## Các lát cắt Gitflow

Đây là mã work item cục bộ để chia phạm vi, chưa phải GitHub issue đã tạo.

1. **P4-01 / feature/p4-01-batch-correctness** — sửa retry/partition, guard khóa/SCD2,
   hợp đồng SFTP, dependency POS và PII. Regression Spark/Iceberg bằng fixture riêng.
2. **P4-02 / feature/p4-02-quality-reconciliation** — cửa sổ backfill có giới hạn,
   gate đối chiếu với ba nguồn và checksum nghiệp vụ.
3. **P4-03 / feature/p4-03-batch-validation** — chạy đầu-cuối/rerun, tạo serving views,
   bằng chứng và runbook theo hành vi thực tế. Không tạo nhánh phase dài hạn.

## Rủi ro vận hành

- Máy đang chạy các dự án khác; lúc preflight RAM khả dụng khoảng 4 GB, swap gần đầy.
  Chỉ một Spark app, driver 512m, executor 1g; dùng Airflow spark_pool 1 slot.
- Không seed, sim-day, rebuild dim, down -v, xóa volume hoặc đổi secret.
  Master hiện chỉ có snapshot 30/11; không thể tái dựng thuộc tính thực sự của các ngày trước cutoff.
- Bắt đầu cửa sổ 29–30/11, nạp thêm boundary 28/11 cho core/switch để đối soát D-1.
  Ghi lại các partition dẫn xuất trong cửa sổ bằng tính toán tất định; không thay đổi nguồn.
  Gold ngày 30/11 vẫn có thể thiếu các giao dịch created_at sang 01/12. Không coi đó là ngày đã chốt.
- MTD/30 ngày chỉ đầy đủ khi đã nạp đủ lịch sử. Cửa sổ nhỏ không chứng minh các KPI dài hạn đầy đủ.
- Đối soát POS cố ý có sai lệch: pass nghĩa là phân loại đúng và khớp từng dòng, không phải tất cả MATCHED.

## Kiểm tra regression

```bash
docker compose -f docker/docker-compose.yml exec -T -w /opt/project airflow-scheduler \
  python -m unittest discover -s /opt/project/tests -v
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler \
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 512m \
  --conf spark.ui.enabled=false /opt/project/tests/p4_spark_regressions.py
```

Fixture được tạo mới dưới `lakehouse.p4_validation`, không sửa bảng nghiệp vụ.
Regression đã qua SCD2 đổi/không đổi/retry/PIT/forward-only/cùng ngày,
khóa ghép, partition rỗng và giữ partition bên cạnh, SFTP sai kiểu và hash không lộ salt trong plan.
