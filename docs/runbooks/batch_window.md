# Nạp batch theo cửa sổ

Cách nạp có giới hạn bằng `batch_window_dag`, `history_chunk.py` và `refresh_periods.py`, cùng cổng đối chiếu nguồn. Để cài dự án, xem [cài đặt và chạy](../how_to_run.md); tài liệu đó dùng chính các công cụ này. Phần dưới là hồ sơ của giai đoạn P4 (tháng 12/2026): thiết kế, lệnh và kết quả đo khi đó.

## Baseline và phạm vi đã kiểm tra

Ngày 2026-12-11, working tree ban đầu sạch; HEAD `52b5be2` trên
`feature/3-batch-vertical-slice`; remote heads khớp local. `develop` và `origin/develop`
ở `a57db86`, thiếu `4e99bbb`, `cdc1c79` của `feature/compose-local-isolation` và
`587e193`, `52b5be2` của P3. Feature P4 được xếp chồng trên P3, không tạo từ develop
thiếu hạ tầng; khi tích hợp phải đưa các dependency vào develop theo thứ tự qua PR.
Không merge main/develop trong đợt này.

Các DagRun P3 trong [runbook P3](single_day_batch.md) đều success trong metadata DB.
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
  --conf spark.ui.enabled=false /opt/project/tests/spark_iceberg_regressions.py
```

Fixture được tạo mới dưới `lakehouse.p4_validation`, không sửa bảng nghiệp vụ.
Regression đã qua SCD2 đổi/không đổi/retry/PIT/forward-only/cùng ngày,
khóa ghép, partition rỗng và giữ partition bên cạnh, SFTP sai kiểu và hash không lộ salt trong plan.

## Chạy P4 trên dữ liệu đang có

**Với một cửa sổ daily hoặc retry ngắn, dùng `batch_window_dag`.** Với replay phục vụ chốt kỳ, xem mục nghiệm chứng trước P5 ở cuối runbook. Không bật history load 324 ngày hoặc
các DAG catchup cũ để tiếp tục P4 trên stack hiện tại. Chúng vẫn được giữ để tham khảo,
chưa được nghiệm chứng cho cả lịch sử; chạy các bảng Gold theo tầng cho toàn dải có thể
khác thứ tự từng ngày của đường chạy P4.

1. `docker compose -f docker/docker-compose.yml ps --all`; kiểm tra RAM, swap và ổ đĩa.
   Kiểm tra không có batch khác đang chạy; giữ các DAG khác paused. Trino phải healthy khi bắt đầu window và chạy gate; không stop Trino cho đường chạy này.
2. Nguồn/master vẫn phải đứng ở snapshot đã chọn. `bootstrap=true` chỉ đọc Oracle hiện tại
   và cập nhật dim từ Bronze hiện có; không tạo dữ liệu nguồn. Core master Bronze ở snapshot
   phải đã có cờ S. Sau lần đầu, dùng `bootstrap=false` để tránh chạy lại dim không cần thiết.
3. Unpause và trigger cửa sổ nhỏ; đợi cả `batch`, `serving`, `quality` success:

```bash
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler airflow dags unpause batch_window_dag
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler airflow dags trigger batch_window_dag \
  --run-id manual__p4_example_unique \
  --conf '{"start":"2026-11-29","end":"2026-11-30","snapshot":"2026-11-30","bootstrap":false}'
```

Không dùng lại một run-id. `start/end` gồm cả hai đầu, tối đa 7 ngày; không được vượt snapshot dim.
Runner nạp thêm ngày trước `start` (trừ ngày đầu lịch sử 2026-01-01). Ngày biên dùng cho core/switch,
payment và settlement; POS/Gold bắt đầu ở `start`, vì POS của run D đối soát D-1.
Ngày biên và mọi cờ nguồn của cả dải được kiểm trước khi ghi. Master không đọc lùi từ nguồn.

Runner dùng `run_job.py --write_flags` kế thừa nên `job_name` trong cờ Spark vẫn là
`history_load`; `run_id` là DagRun thật của window. Khi truy vết/lọc bằng chứng, dùng `run_id`,
không chỉ `job_name`.

Một advisory lock chặn hai window chạy đồng thời; Airflow giữ `spark_pool` trong suốt window.
DAG chạy Spark tuần tự với driver 512m, executor 1g. JVM kết thúc giữa các chặng Bronze/Silver,
bootstrap và từng báo cáo Gold để hạn chế bộ nhớ tích lũy. Scheduler cần giới hạn **2000m**;
1500m đã gặp driver SIGKILL `-9` khi chạy nhiều bảng. Không tăng song song để bù tốc độ.

Runner giữ ngày `period_end` đã có của tuần/tháng bị ảnh hưởng: sau backfill cũ nó tính lại các
ngày đó theo thứ tự tăng dần. Merchant 360 hiện có ở snapshot cũng được làm mới. Vì vậy backfill
cũ không để báo cáo tuần/tháng hiện tại bị lùi mốc tính. Không truy vấn phục vụ trong lúc window
đang ghi: commit là theo từng bảng/partition, chưa có transaction chung cho cả lakehouse.

4. Muốn chứng minh retry, trigger cùng cửa sổ với `previous` trỏ tới JSON lượt trước:

```json
{"start":"2026-11-29","end":"2026-11-30","snapshot":"2026-11-30","bootstrap":false,
 "previous":"/opt/project/artifacts/p4/manual__p4_example_unique/quality.json"}
```

Gate so fingerprint nghiệp vụ của **29 bảng** (count + checksum không phụ thuộc thứ tự),
bỏ `_ingested_at`, `_updated_at`, `_source_file`; kiểm nguồn core và SHA-256 file SFTP không đổi.
Khi mở rộng dải hoặc đổi logic, fingerprint có thể đổi đúng chủ đích: chạy gate nguồn/chi tiết trước,
lưu baseline mới, rồi retry cùng phạm vi. Không so với hằng số P3 sau khi đã nạp thêm dữ liệu.

5. JSON nằm tại `artifacts/p4/<run_id>/quality.json` (ignored trong Git), không chứa dòng PII.
   Khi retry, giữ bản JSON cũ có timestamp và đánh dấu bản hiện tại chưa passed cho tới lúc gate xong; không dùng artifact success cũ để thay trạng thái task hiện tại.
   Giữ artifact của phiên ở thư mục local; công bố kết quả đã rà soát trong hồ sơ nghiệm thu.
6. Chạy xong thì pause DAG. Chỉ mở rộng từng cửa sổ nhỏ sau khi gate/rerun qua và còn đủ RAM.

```bash
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler airflow dags pause batch_window_dag
```

## Đọc Gold và serving an toàn

DDL hiện tạo 7 bảng Gold, 10 view nghiệp vụ và `v_batch_coverage`.
Các mã khu vực/ngành giữ as-was; tên đi kèm trong serving là nhãn hiện hành.
Không có owner_name/owner_phone/tax_code/account_no rõ trong Gold hoặc serving.
Hash PII là UDF closure có salt trong môi trường driver; đây là ngoại lệ có chủ đích đối với
SQL native, để salt không được nội suy vào SQL hoặc query plan. Không log SQL chứa PII.

```sql
SELECT * FROM lakehouse.serving.v_batch_coverage ORDER BY period_type,period_start;
```

`is_complete` chỉ true khi có đủ các ngày nạp giao dịch cho kỳ và thêm D+1 theo hợp đồng late arrival.
Đây là kiểm tra bảo thủ dựa trên các ngày có fact, không chứng minh được ngày nguồn hoàn toàn rỗng.
MTD/30 ngày và các kỳ thiếu lịch sử được công bố là chưa đầy đủ, không coi giá trị thiếu là doanh thu 0 đã chốt.
Ngày cuối 30/11 chưa có ingestion 01/12 nên vẫn provisional; file settlement 30/11 là đầy đủ theo file nguồn.
Các phép so sánh SQL timestamp Trino phải dùng `AT TIME ZONE 'Asia/Ho_Chi_Minh'` trước khi cast ngày/format:
`current_timezone()` đúng chưa đủ, vì timestamp từ Iceberg mang zone UTC.

## Xử lý lỗi

| Triệu chứng | Xử lý giữ nguyên dữ liệu |
|---|---|
| Oracle ORA-01017 dù service healthy | Kiểm boolean khớp biến môi trường client/Oracle; không in password. Nếu docker/.env và Compose đã đúng nhưng container cũ lệch, chờ run dừng rồi `up -d --no-deps --force-recreate airflow-scheduler airflow-webserver`. `restart` không cập nhật env; không reset tài khoản hoặc seed |
| Spark driver -9 | Xem log, RAM/swap, giới hạn scheduler 2000m; giữ 1 Spark app, JVM ngắn. Không tự dừng các dự án khác. Retry cùng window; không reset nguồn |
| Trino ngắt kết nối giữa gate | Kiểm OOMKilled/health trước; trần 1200m, rồi 1800m/heap 768m đều đã OOM; nay dùng 2560m/heap 1024m và Trino tự bật lại. Mã thoát 137 là chạm trần container, mã 3 là hết heap. Chờ Trino healthy rồi Clear quality; không cần ETL lại. GET có retry hữu hạn, POST không tự gửi lại |
| SFTP thiếu/sai header/trailer/kiểu/khóa | Không ghi Bronze khi vi phạm; kiểm file nguồn và landing đã nhận. Landing bất biến, retry dùng lại file đã có kể cả SFTP tạm mất. Không ghi đè lịch sử để ép gate qua |
| SCD2 chạy lùi hoặc snapshot cùng ngày đã bị đổi | Dừng và đối chiếu snapshot Bronze ban đầu. Dùng đúng snapshot để retry; không `--rebuild` trên dữ liệu hiện tại |
| Gate count/sum/chi tiết fail | Xem tên check trong JSON/log, kiểm ngày VN, boundary, late arrival và grain. Không đánh đồng POS mismatch cố ý với lỗi gate |
| Task batch fail sau vài commit | Clear task `batch` cùng downstream rồi chạy lại **cùng run/window**. Các ghi Bronze/MERGE/overwrite partition đều idempotent; trạng thái R chưa có S không được coi là hoàn tất |
| Chỉ quality fail do lỗi validator/định dạng so sánh | Sửa validator rồi Clear riêng quality, không cần chạy lại ETL. Decimal phải so giá trị số; không làm tròn qua float |
| Cần cửa sổ >7 ngày | Chia nhỏ, giữ thứ tự và đối chiếu sau mỗi cửa sổ. Với máy đang đầy swap, chưa mở rộng; không trigger history load dài để thay thế |

Các DAG cũ không dùng advisory lock của window: giữ chúng paused khi window chạy.
Một lock ở mức ứng dụng chưa thay thế được điều phối chung cho mọi lệnh spark-submit trực tiếp.

## Kết quả đầu-cuối và chạy lại

Đây là kết quả P4 lịch sử. Bằng chứng chi tiết của phiên được giữ local trong `docs/evidence/p4/`. Xem [nghiệm thu batch mới](../../release/v1.0.0/final/README.md) để đối chiếu phạm vi hiện tại.

| Ingestion cob_dt | PostgreSQL = Bronze = Silver, số dòng | Tổng amount (VND) |
|---|---:|---:|
| 2026-11-28 | 18.387 | 6.783.252.000 |
| 2026-11-29 | 18.612 | 6.812.134.000 |
| 2026-11-30 | 14.950 | 5.572.508.000 |
| Tổng cửa sổ có ngày biên | 51.949 | 19.167.894.000 |

Không chỉ so tổng: gate đối chiếu từng trường nghiệp vụ, khóa và thời gian với PostgreSQL;
Oracle đủ 5 bảng (kể cả ngày/giờ), SFTP đủ 2 loại file × 3 ngày và toàn bộ chi tiết business.
Gold dùng ngày giao dịch, nên không so trực tiếp tổng Gold với tổng ingestion có ngày biên:

| Gold txn_date | Khóa (ngày, store) | PAYMENT/SUCCESS | Revenue (VND) | Refund (VND) | Net revenue (VND) |
|---|---:|---:|---:|---:|---:|
| 2026-11-28 | 5.054 | 17.622 | 6.464.064.000 | 82.756.000 | 6.381.308.000 |
| 2026-11-29 | 5.079 | 17.773 | 6.525.704.000 | 80.542.000 | 6.445.162.000 |
| 2026-11-30 (provisional) | 4.775 | 14.181 | 5.318.612.000 | 65.809.000 | 5.252.803.000 |

Ngày 28 và 29 khớp nguồn đầy đủ tới từng store; cả ba ngày khớp Silver đã nạp.
Nguồn/file settlement 30/11 có gross 5.339.832.000 VND: 21.220.000 VND PAYMENT của ngày 30
chưa được batch lấy vì created_at sang 01/12. Lượt nghiệm chứng cửa sổ nhỏ giữ 30/11 ở trạng thái provisional. Lượt chốt kỳ bên dưới đọc phần tail đã có sẵn trong nguồn.
Settlement 3 ngày khớp gross, phí và net sau refund tới từng merchant/ngày.

POS đối soát ngày giao dịch 28–29/11: 8.352 MATCHED, 7 MISSING_IN_SWITCH,
5 MISSING_IN_CORE, 4 AMOUNT_MISMATCH. FULL OUTER JOIN từ **hai nguồn** khớp từng giao dịch
với Silver; Gold khớp mọi nhóm ngày/merchant/trạng thái. Sai lệch cố ý không bị loại bỏ.
Trong ingestion có 744 refund, 231 refund một phần, 639 refund trễ (tối đa 7 ngày),
và 262 giao dịch late arrival. Nguồn vẫn 3.976.919 giao dịch, tổng amount
1.457.648.385.000 VND và đủ 668 file SFTP.

- `manual__p4_window_first_20261129_30`: 86 gate qua, cả batch/serving/quality success.
- `manual__p4_window_rerun_20261129_30`: 89 gate qua; fingerprint 29 bảng, nguồn core và SHA-256
  file không đổi. Không có duplicate/null business key hoặc SCD2 overlap/mất current.
- Regression: 6 unit test, Spark/Iceberg SCD2/PIT/retry, guard cùng ngày/chạy lùi,
  overwrite rỗng và giữ partition bên cạnh, SFTP sai kiểu/khóa, masking/hash ngoài plan,
  tăng trưởng D/W/M với fixture biết trước. Fixture không đổi nguồn hoặc bảng nghiệp vụ.
- 30 DAG parse không lỗi; Compose config và Python syntax qua. Hai entrypoint CLI cũ vẫn dùng được.
  Chưa chạy CI trên Git host hoặc kiểm tra từ clone sạch; phần đó thuộc quy trình PR/Giai đoạn 6.

Không mở rộng lịch sử dài trong đợt này vì máy đầy swap. SCD2 thay đổi nhiều ngày và tăng trưởng
kỳ dài được chứng minh bằng fixture riêng; **không** coi đó là nguồn master đã tiến ngày hoặc
Gold đã đủ lịch sử 30 ngày/334 ngày. Không có dashboard, release baseline hay CDC/streaming.

Bài backfill cũ `manual__p4_old_window_20261129` cũng success, 85 gate qua (phạm vi file
nhỏ hơn). Runner đã ghi nhận cần giữ mốc 30/11; cờ ops có đủ 6 báo cáo Gold cho cả
29/11 và 30/11, cộng Merchant 360 ngày 30/11. Fingerprint cả 29 bảng và Gold daily không
đổi so với lượt đầu. Chi tiết nằm trong `old_window.json` và `runtime_state.json` của phiên P4 local.

Khi kết thúc: `batch_window_dag` đã paused; không còn DagRun/Spark app hoạt động;
`spark_pool=1`; các service healthy, các service one-shot exited 0. Connection ops/SFTP
của Airflow giải mã và khớp môi trường hiện tại. Rà soát 13 task log P4 không thấy giá trị
password/secret/salt đang dùng. `docker/.env` vẫn ignored và không được commit.

Các nhánh local là chuỗi dependency `feature/p4-01-batch-correctness` (`517d237`) →
`feature/p4-02-quality-reconciliation` (`cfe6baa`) → `feature/p4-03-batch-validation`.
Không push hoặc merge main/develop; refs bảo vệ và remote heads cuối đợt được lưu trong runtime evidence.

## Nghiệm chứng kỳ đã chốt trước P5

Kỳ demo được chọn là tháng 11/2026. Nạp 01/10–30/11/2026 để có 30 ngày Merchant 360,
tuần/tháng hiện tại và kỳ trước. Snapshot dim nguồn là 30/11. Thuộc tính gắn cho dữ liệu
trước snapshot dùng version ban đầu đang có, vì nguồn đã thay thế các snapshot cũ.
Bài tích hợp fixture kiểm chứng cách giữ lịch sử từ lúc bắt đầu nhận snapshot liên tiếp.

1. Giữ các DAG batch khác paused rồi chạy `history_chunk.py` tuần tự, tối đa 7 ngày mỗi chặng.
   Job đọc PostgreSQL và file SFTP đã có, kiểm từng header, trailer, kiểu và khóa trước khi ghi.
   Kiểm cờ và tài nguyên sau mỗi chặng. Chỉ chặng cuối thêm `--cutoff-tail` khi ba nguồn vẫn
   đứng tại cutoff đã seed. Cờ `ops.sealed_cutoff_tail` phân biệt đoạn đóng ngày với ingestion ngày tiếp theo.

   ```bash
   docker compose -f docker/docker-compose.yml exec -T -w /opt/project airflow-scheduler \
     /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 512m \
     --conf spark.ui.enabled=false --conf spark.sql.codegen.cache.maxEntries=16 \
     /opt/project/code_etl/ops/history_chunk.py \
     --start 2026-10-01 --end 2026-10-07 --snapshot 2026-11-30
   ```

2. Sau khi nạp đủ daily Gold, chạy `refresh_periods.py` theo thứ tự lịch từ 01/10 đến 30/11,
   chia theo tuần ISO. Chặng đầu là 01–04/10, chặng tiếp theo 05–11/10. Chặng 30/11
   dùng `--mart`. Mỗi chặng cập nhật báo cáo D/W/M và rank sau khi tổng doanh thu đã có.
   Sau khi chạy lại một chặng Gold cũ, tính lại các chặng Gold phía sau có kỳ hiện tại hoặc
   kỳ so sánh bị ảnh hưởng. Chờ cổng nghiệm chứng trước khi dùng các view cho P5.

   ```bash
   docker compose -f docker/docker-compose.yml exec -T -w /opt/project airflow-scheduler \
     /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 512m \
     --conf spark.ui.enabled=false --conf spark.sql.codegen.cache.maxEntries=16 \
     /opt/project/code_etl/ops/refresh_periods.py --start 2026-11-30 --end 2026-11-30 --mart
   ```

3. Chạy cổng nghiệm chứng. Mã thoát 0 và `passed=true` yêu cầu có đủ coverage D/W/M/30D,
   cờ của từng ngày, và các phép đối chiếu nguồn, KPI theo grain, ranking, Merchant 360, PII.
   Khi lặp lại chặng lịch sử, lưu báo cáo ra file mới với `--previous` trỏ đến báo cáo đã qua.

   ```bash
   docker compose -f docker/docker-compose.yml exec -T -w /opt/project airflow-scheduler \
     python -m code_etl.ops.acceptance --as-of 2026-11-30 \
     --output /opt/project/artifacts/p4/acceptance.json
   ```

Nếu phiên chạy dừng, đọc bước báo lỗi, khởi động lại dịch vụ cần thiết rồi chạy lại cùng chặng.
Giữ các ngày chặng và ngày đóng kỳ cố định khi đối chiếu fingerprint. Các commit Iceberg diễn ra
theo bảng. Trino phục vụ ổn định sau khi refresh và gate cùng hoàn tất.

Bài SCD2 tích hợp dùng PostgreSQL fixture trong container tạm với tmpfs và catalog Iceberg
namespace riêng. `tests/spark_scd2_integration.py` đọc host `P4_FIXTURE_SOURCE` có tiền tố
`mp-p4-fixture-` và chạy JDBC ingest thật trên hai snapshot liên tiếp, rồi retry snapshot thứ hai.
`master` của nguồn nghiệp vụ hiện tại không tiến ngày trong bài kiểm tra.


Cổng 30/11 qua 24 kiểm tra. Có 920.894 giao dịch trong 61 ngày, tổng 339.567.408.000 VND.
POS 30/11 có 3.339 matched, 5 thiếu phía core, 3 thiếu phía switch và 4 lệch tiền.
Merchant 360 có 2.776 merchant, gồm 199 cờ khuyến nghị khoản vay, 105 tiết kiệm và 1.135 POS.
Đây là số liệu fixture nguồn giả lập. Kết quả và bước chạy lại nằm trong thư mục bằng chứng P4.
Replay 29/10–04/11 và 26–30/11 kèm cutoff tail, rồi refresh Gold qua ngày 30/11,
qua 25 kiểm tra. Cả 10 fingerprint nghiệp vụ Silver/Gold giữ nguyên. Cấu hình Compose
và 6 unit test hợp đồng cũng đã qua. Cổng chốt kỳ chỉ áp dụng cho phạm vi ngày được đối chiếu.

## P6 preflight (lịch sử, đã được lần nghiệm thu sạch thay thế) — 12/12/2026

Lần kiểm tra P6 chưa đạt cổng phát hành: clone remote tại `54e1d69` và Compose
cô lập render được, nhưng máy chỉ còn khoảng 2,9 GiB RAM khả dụng, swap 8 GiB đầy.
Chưa dựng stack mới hoặc chạy batch/backfill trên volume sạch; không bật history-load
334 ngày. Đối chiếu SELECT bổ sung trên stack hiện có qua 22 kiểm tra theo từng ngày
01/10–30/11 (920.894 giao dịch, amount 339.567.408.000 VND); Gold có đúng 61 ngày.
Đây không thay cho nghiệm thu từ volume sạch hoặc cho toàn lịch sử.
Xem [runbook P6 local](../../release/v0.1.0/README.md).
Không seed/sim-day, sửa volume, thêm CI/CD hoặc tạo release/tag trong lần này.

## Điều chỉnh tài nguyên 12/12/2026 sau preflight P6

Người dùng yêu cầu tập trung máy cho MerchantPulse: dừng CloudVault và stock pipeline,
giữ nguyên container/volume. Spark worker đổi từ trần 1800m/quảng bá 1500m sang
3584m/quảng bá 2560m, vẫn 2 cores. App batch giữ 1 core, executor 1g, driver 512m;
scheduler 2000m, Trino 1800m và spark_pool=1 không đổi. Tổng trần batch là 12,33 GiB.
Các số RAM và lỗi OOM ở phần P4 phía trên là bằng chứng lịch sử, không phải cấu hình mới.
Xem [runbook tài nguyên](../../release/v0.1.0/README.md). Chưa triển khai streaming hoặc nghiệm thu
đồng thời workload batch + stream thật.


## Nghiệm thu lại P6 trên volume sạch — 12/12/2026

Ứng viên `b81d15c`, project `mp_p6_clean_20261212` được build/bootstrap mới, không copy
source data hoặc Airflow metadata development. Window đầu qua 86, retry 89; old-window 82
và 3 previous-report comparisons kiểm riêng; 29 business fingerprint không đổi.
Nạp 01/10–30/11 theo 9 chặng <=7 ngày, refresh theo 10 chặng tuần ISO; gate chốt kỳ qua 24.
Replay 29/10–04/11 và 26–30/11 rồi refresh các kỳ sau: gate 25, 10 fingerprint không đổi.
Phạm vi 61 ngày / 920.894 giao dịch / amount 339.567.408.000 VND. Chưa chứng minh 334 ngày
hoặc master snapshots trước cutoff. Các cổng này chạy thủ công, không CI/CD/CDC.
Xem [bằng chứng P6](../../release/v0.1.0/README.md).
