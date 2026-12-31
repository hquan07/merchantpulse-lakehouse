# Vận hành

Việc hằng ngày và xử lý sự cố, cho stack đã dựng theo [cài đặt và chạy](how_to_run.md). Lệnh chạy từ thư mục gốc của repo, trừ khi mục đó ghi khác.

[Pipeline hằng ngày](#pipeline-hằng-ngày) · [CDC vào Gold](#đưa-thay-đổi-cdc-vào-gold) · [Tắt và mở lại](#tắt-và-mở-lại) · [Bộ nhớ](#bộ-nhớ) · [DBeaver](#kết-nối-bằng-dbeaver) · [Nâng cấp](#nâng-cấp-từ-bản-trước) · [Sao lưu](#sao-lưu-ngoài-máy) · [Sự cố](#sự-cố-thường-gặp)

## Pipeline hằng ngày

Bật công tắc `daily_pipeline_dag`. DAG chạy 01:00 mỗi ngày và làm trọn một ngày: chọn ngày → sinh nguồn → tải file switch → 11 bảng Bronze → 11 Silver → 7 Gold → đối soát với nguồn (`quality`) → kiểm tra độ mới.

- **Ngày do nguồn quyết định, không do đồng hồ.** Ngày đang đứng chưa xong thì chạy lại ngày đó; xong rồi thì sang ngày kế tiếp; đã tới hôm qua thì dừng. Nguồn còn chậm hơn hôm qua thì run thành công tự gọi run kế tiếp, nên **bật công tắc khi nguồn đứng ở 11-30 sẽ chạy liên tiếp từng ngày cho tới hôm qua**. Tắt công tắc để dừng sau run đang chạy.
- **Bốn task Spark** (`spark_bronze`, `spark_silver`, `spark_gold`, `spark_switch`), mỗi task tính nhiều bảng. Xem từng bảng trong log của task hoặc bảng cờ `ops.flag_job_etl`. File switch lỗi chỉ chặn `spark_switch`, không chặn doanh thu.
- **Lỗi:** mỗi task thử lại 2 lần, cách nhau 1 phút; thử lại thì tính lại cả nhóm. Hết lượt thì gửi cảnh báo và ghi cờ `F` cho các bảng chưa xong. Sửa xong thì Clear task lỗi, hoặc trigger lại DAG: ngày dở được làm lại.
- **Cảnh báo:** đặt `MP_ALERT_WEBHOOK_URL` trong `docker/.env` (webhook nhận JSON `{"text": ...}`). Bỏ trống thì cảnh báo chỉ nằm trong log của task.
- **Ngưỡng KPI:** ngưỡng merchant đã lưu trong dashboard được đánh giá sau bước `quality` và báo qua cùng webhook. Xem [cảnh báo KPI](runbooks/dashboard.md#cảnh-báo-kpi-tự-động).
- **Insights:** `merchant_insights_dag` mặc định tắt. Bật lên thì nó tính lại sau mỗi đêm nạp xong, với 61 ngày đủ dữ liệu mới nhất. Xem [điều kiện và cách bật](../tools/insights/README.md#run-after-every-nightly-load).
- **Độ mới:** `data_freshness_dag` chạy 08:00, độc lập với pipeline, báo lỗi khi Gold cũ hơn hôm qua. Môi trường demo dừng ở ngày cũ thì để DAG này tắt hoặc tăng `MP_FRESHNESS_MAX_LAG_DAYS`.

Database `ops` tạo trước bản này chưa cho phép cờ `F`. Chạy một lần, không đổi dữ liệu:

```bash
docker compose -f docker/docker-compose.yml exec postgres sh -c \
  'psql -v ON_ERROR_STOP=1 -v ops_user="$OPS_PG_USER" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /ddl/ops/10_ops.sql'
```

Không chạy DAG này song song với [cách chạy từng DAG](runbooks/dag_by_dag.md#chạy-từng-ngày-bằng-từng-dag) trên cùng một ngày.

## Đưa thay đổi CDC vào Gold

Chỉ cần khi đang chạy CDC. Pipeline ngày không biết CDC vừa sửa hoặc xóa một giao dịch cũ, nên Gold của ngày đó giữ số cũ cho tới khi được tính lại.

1. Tạo bảng mốc `ops.gold_sync`: chạy lại lệnh `10_ops.sql` ở trên.
2. Bật công tắc `gold_refresh_changes_dag`. DAG chạy 30 phút một lần, tìm các ngày có giao dịch bị sửa, xóa hoặc dời ngày rồi tính lại đúng những ngày đó cùng tuần và tháng chứa chúng. Không có gì đổi thì không ghi gì.

- **Lần đầu, hoặc khi mốc quá cũ:** job so toàn bộ `rpt_store_daily` với Silver nên lâu hơn các lần sau.
- **Pipeline ngày đang chạy dở:** job bỏ lượt, lượt sau làm tiếp. DAG xanh mà Gold chưa đổi thì xem dòng "để lượt sau" trong log.
- **Đối soát POS không đổi theo CDC**, vì đọc giao dịch từ Bronze của batch.

## Tắt và mở lại

Tắt service, **giữ** dữ liệu:

```bash
docker compose -f docker/docker-compose.yml stop
```

Mở lại các container cần cho dashboard bằng `./start.sh`, hoặc cả nhóm nạp dữ liệu bằng `./start.sh batch`. Bật nhóm batch là bật cả lịch: `daily_pipeline_dag` đang bật công tắc sẽ chạy ngay lượt đã lỡ. [Các nhóm dịch vụ](../tools/START.md).

Không dùng `down -v` hoặc xóa volume để sửa lỗi: nguồn, landing, Bronze và lịch sử dim nằm trong đó. Sửa nguyên nhân rồi chạy lại đúng ngày bị lỗi. Muốn thử trên dữ liệu trống thì dựng [stack cô lập](runbooks/isolated_stack.md).

## Bộ nhớ

Nhóm lakehouse và batch có tổng trần 13984 MiB (13,66 GiB). Dashboard dự trù thêm 256 MiB, streaming đưa tổng lên 18,41 GiB. Đây là giới hạn của container, không phải mức luôn dùng. Bảng từng service nằm ở đầu [`docker-compose.yml`](../docker/docker-compose.yml).

Dấu hiệu thiếu RAM:

- `docker ps -a` báo `Exited (137)`.
- Tiến trình đứng từng đợt vài phút, hoặc Airflow báo task đang chạy là zombie.

Đo `free -h` và `docker stats --no-stream` trước khi nạp. Thiếu thì đóng bớt ứng dụng khác, nhưng giữ Trino `healthy` khi đang nạp hoặc đối soát.

## Kết nối bằng DBeaver

**Kết nối DBeaver tới Trino** : tạo kết nối loại *Trino*, Host `localhost`, Port `8085`, Database/Catalog `lakehouse`, Username **`analyst`**, không mật khẩu. Tên khác bị từ chối: Trino chỉ cho phép các vai trò trong [architecture.md](architecture.md#quyền-truy-cập). Mỗi cửa sổ SQL nên chạy trước một lần:

```sql
SET TIME ZONE 'Asia/Ho_Chi_Minh';
```

**Kết nối DBeaver tới Postgres ops** (để xem bảng cờ `ops.flag_job_etl`): loại *PostgreSQL*, Host `localhost`, Port `5433`, Database theo `OPS_PG_DB` (hiện tại `ops`), Username và Password là `OPS_PG_USER` / `OPS_PG_PASSWORD` trong `docker/.env`.

## Nâng cấp từ bản trước

Chạy các lệnh `docker compose` của mục này trong thư mục `docker/`.

Dữ liệu trong volume giữ nguyên. Làm một lần, khi không có DAG nào đang chạy:

1. Chép các biến còn thiếu từ `docker/.env.example` sang `docker/.env` (nhóm `CORE_READER_*`, `AIRFLOW_DB_*`, `ICEBERG_DB_*`, `MINIO_ETL_*`, `MINIO_CATALOG_*`, `MINIO_TRINO_*`), mỗi tài khoản một mật khẩu riêng. Thiếu biến thì Compose dừng và nêu tên biến.
2. `docker compose build spark-master`, `docker compose build`, rồi `docker compose up -d`. Dựng Spark riêng trước vì image Airflow lấy Spark từ đó; dựng chung một lệnh thì báo `pull access denied` cho `merchant-spark`. `postgres-accounts` và `mc` tạo tài khoản mới, chuyển quyền sở hữu database `airflow` và `iceberg`; chạy lại nhiều lần không sao.
3. Cài lại thư viện dashboard. `./start.sh` yêu cầu đăng nhập, nên [tạo tài khoản](runbooks/dashboard.md#đăng-nhập) nếu chưa có.
4. DBeaver đổi username Trino sang `analyst`.
   Chạy lại [lệnh `10_ops.sql`](#pipeline-hằng-ngày) một lần: bảng cờ cũ chưa cho phép cờ `F`.
5. Kéo code mới về mà image không đổi thì vẫn phải `docker compose restart airflow-scheduler airflow-dag-processor airflow-webserver`: các tiến trình này giữ plugin cũ trong bộ nhớ, và DAG báo `could not be found` cho tới khi khởi động lại.

**Đổi sang catalog Lakekeeper.** Bản này thay `tabulario/iceberg-rest`. Dữ liệu trên MinIO không bị chép hay ghi lại, chỉ danh mục được đăng ký sang catalog mới; view được tạo lại từ định nghĩa hiện hành nên mất lịch sử phiên bản của view.

1. Đợi không còn DAG nào chạy, rồi [sao lưu](#sao-lưu-ngoài-máy).
2. Thêm `CATALOG_ENCRYPTION_KEY` vào `docker/.env` (chuỗi ngẫu nhiên dài, ví dụ từ `openssl rand -hex 32`).
3. Dựng image như bước 2 ở trên, rồi `docker compose up -d`. Kiểm tra bằng `docker compose logs catalog-setup`: phải có dòng `Đã tiếp quản N bảng và view từ catalog cũ`. Lỗi thì sửa nguyên nhân và chạy lại `up`: phần đã đăng ký được giữ.
4. `docker compose restart trino airflow-scheduler`, vì hai service này chỉ đọc địa chỉ catalog lúc khởi động.

*Quay lại catalog cũ:* chỉ an toàn khi **chưa có gì ghi qua catalog mới**, vì danh mục cũ dừng ở thời điểm chuyển. Dừng stack, đổi tên bảng về như cũ rồi chạy code bản trước:

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$ICEBERG_DB" -c "ALTER TABLE iceberg_tables_migrated RENAME TO iceberg_tables"'
```

Đã ghi qua catalog mới thì khôi phục từ bản sao lưu ở bước 1.

**Đổi sang Airflow 3.4.** Database của Airflow được nâng cấp tại chỗ, giữ lịch sử run và tài khoản.

1. Đợi không còn DAG nào chạy, rồi [sao lưu](#sao-lưu-ngoài-máy). Chép riêng database Airflow để quay lại nhanh:

   ```bash
   docker compose exec -T postgres sh -c 'pg_dump -Fc -U "$POSTGRES_USER" -d "$AIRFLOW_DB"' > airflow2.dump
   ```

2. Thêm `AIRFLOW__API_AUTH__JWT_SECRET` vào `docker/.env` (ít nhất 64 ký tự: `openssl rand -hex 32`).
3. `docker compose stop airflow-scheduler airflow-webserver`, dựng image như trên, rồi `docker compose up -d`. `airflow-init` nâng cấp database; có thêm service `airflow-dag-processor`.

Khác với bản cũ: Dataset nay gọi là Asset; task không đọc được database Airflow; chạy bù dùng `airflow backfill create` thay cho `airflow dags backfill`. Ý nghĩa của ngày dữ liệu không đổi.

*Quay lại Airflow 2.10:* dừng ba service Airflow, khôi phục database từ bản chép, rồi chạy code bản trước:

```bash
docker compose exec -T postgres sh -c 'dropdb -f -U "$POSTGRES_USER" "$AIRFLOW_DB" && createdb -U "$POSTGRES_USER" "$AIRFLOW_DB" && pg_restore --no-owner --no-acl -U "$POSTGRES_USER" -d "$AIRFLOW_DB"' < airflow2.dump
```

Lần `docker compose up -d` sau đó đặt lại chủ sở hữu cho database này.

Đổi mật khẩu một tài khoản dịch vụ: sửa `docker/.env` rồi `docker compose up -d`.

**Khóa SFTP.** Lần chạy đầu tạo khóa máy chủ và lưu trong volume; ETL chỉ nối tới đúng khóa đó. Báo lỗi khóa không khớp nghĩa là máy chủ SFTP đã khác: tìm nguyên nhân trước, không tắt kiểm tra. Chủ động đổi khóa: dừng `sftp`, xóa hai volume `sftp-host-keys` và `sftp-known-hosts`, rồi `docker compose up -d`.

## Sao lưu ngoài máy

`tools/backup.py` chép dữ liệu sang máy khác bằng [restic](https://restic.net): mã hóa trên máy này trước khi gửi, lần sau chỉ gửi phần thay đổi. Cần Docker và Python 3.11 trên máy host, stack đang chạy và **không có DAG nào đang chạy**.

**Có trong bản sao:** cờ ETL, catalog Iceberg và lịch sử Airflow; database nguồn; danh mục Oracle; bucket `lakehouse` và `landing`; file SFTP; hồ sơ xử lý và tài khoản dashboard.

**Không có:** `docker/.env` và khóa ký phiên dashboard (là bí mật, phải cất riêng); trạng thái Kafka và checkpoint CDC (xem [hướng dẫn CDC](../release/v0.2.0/OPERATIONS.md)); log Airflow và Trino.

1. Tạo kho ở nơi khác máy này: bucket S3, hoặc máy khác có SFTP. Tool từ chối kho nằm trên chính máy này.
2. Khai báo kho, rồi cất `RESTIC_PASSWORD` và `docker/.env` ở nơi khác. **Mất một trong hai thì không khôi phục được.**

   ```bash
   cp docker/backup.env.example docker/.env.backup && chmod 600 docker/.env.backup
   ```

3. Sao lưu và kiểm tra:

   ```bash
   python3.11 -m tools.backup run      # in mã bản sao, số bảng, số byte đã gửi
   python3.11 -m tools.backup check    # đọc lại toàn bộ kho, so mã băm
   ```

   `prune` giữ 7 bản ngày, 4 bản tuần, 6 bản tháng; bản chưa đạt kiểm tra thì để nguyên, muốn xóa phải xóa tay.

   Đặt lịch bằng `crontab -e`, sau giờ pipeline chạy xong. Lỗi thì gửi `MP_ALERT_WEBHOOK_URL` trong `docker/.env.backup`:

   ```cron
   0 6 * * *  cd /đường/dẫn/repo && python3.11 -m tools.backup run   >> .mp-runtime/backup.log 2>&1
   0 7 * * 0  cd /đường/dẫn/repo && python3.11 -m tools.backup check >> .mp-runtime/backup.log 2>&1
   0 8 * * 0  cd /đường/dẫn/repo && python3.11 -m tools.backup prune >> .mp-runtime/backup.log 2>&1
   ```

4. Khôi phục trên máy mới: clone đúng commit ghi trong bản sao, đặt lại `docker/.env` và `docker/.env.backup`, build image ([bước 2](how_to_run.md#2-dựng-container)), rồi chạy lệnh dưới. Tool chỉ ghi vào stack **trống**, không bao giờ ghi đè.

   ```bash
   python3.11 -m tools.backup restore
   docker compose -f docker/docker-compose.yml --env-file docker/.env up -d
   ```

   Mở dashboard và chạy lại `daily_pipeline_dag`: ngày đang đứng đã xong thì DAG sang ngày kế tiếp. Chép ra ngoài máy không thay cho diễn tập: thử khôi phục định kỳ trên một máy khác.

   Diễn tập ngày 25/12/2026, kho đặt trong container riêng trên cùng máy: bản sao 316 MB mất 40 giây, phần lớn là xuất Oracle. Khôi phục vào project trống mất 130 giây; 82/82 phép kiểm tra đạt và mã băm của 29 bảng Gold, Silver, Bronze trùng bản gốc. Đổi một byte trong kho thì `check` báo lỗi. Chưa thử trên một máy khác thật.

## Sự cố thường gặp

| Triệu chứng | Nguyên nhân và cách xử lý |
|---|---|
| DAG đã trigger nhưng không chạy | DAG đang paused: bật công tắc trên UI |
| Silver dim đứng yên, không gì chạy | Run cũ còn chờ cờ hoặc bị lỗi đang chiếm `max_active_runs=2` hay chặn `depends_on_past`: xem Browse → DAG Runs, kiểm tra `cob_dt` của run đó rồi xử lý trước khi chạy ngày mới |
| Bronze master fail "Nguồn không đứng ở cob_dt" | Ngày chạy khác ngày nguồn đang đứng; xem cờ `source.*` trong `ops.flag_job_etl` hoặc chạy `source_simulate_dag` |
| `sim_day` fail ngay, không retry, lỗi "Nguồn từ chối sinh dữ liệu. …" | Thông báo ghi ngày yêu cầu, ngày nguồn đang đứng và cách xử lý. Bốn trường hợp: nguồn đang rỗng (`source-seed` chưa chạy xong hoặc lỗi, xem [bước 3](how_to_run.md#3-kiểm-tra-dữ-liệu-nguồn)); ngày nhảy cóc hoặc lùi (chỉ sinh được ngày đang đứng hoặc ngày kế tiếp); lần sinh trước còn dở (sinh lại ngày đó); Bronze ngày D chưa xong (đủ 11 bảng Bronze của ngày D phải có cờ `S` mới sinh được D+1; với ngày cắt 2026-11-30 là sau `batch_window_dag` ở bước 4) |
| `source-seed` thoát với mã 137 hoặc không in "Đã seed 334 ngày" | Hết RAM (giới hạn 1g trong `docker-compose.yml`) hoặc seed lỗi: xem `docker compose logs source-seed`. Seed chạy trong một transaction nên chạy lại được; nếu hết RAM thì tăng `mem_limit` của `source-seed` |
| `source-seed` báo "Nguồn hoặc cờ source.* đã có dữ liệu khác" | Giữ nguyên dữ liệu; kiểm cấu hình seed và cờ nguồn. Không reset/seed lại trên stack hiện tại |
| `history_load_dag` kẹt ở `wait_silver_dim_*_cutoff` | Chưa có cờ `S` của dim ở ngày 11-30: chạy xong các DAG dim ở [từng DAG](runbooks/dag_by_dag.md#1-daily-cho-ngày-cắt-bronze-và-dim) |
| `history_load_dag` fail ở `fetch_switch_files` | Thiếu file SFTP của một ngày trong dải: lỗi ghi tên ngày thiếu. Kiểm tra `source-seed` đã `Exited (0)`, rồi Clear task |
| Task fail với log `Heartbeat recovered after ... seconds`, scheduler báo `Detected zombie job`, không có lỗi Spark | Máy đứng vài phút vì thiếu RAM (VM dùng swap). Kiểm tra [bộ nhớ](#bộ-nhớ), chỉ chạy một phiên Spark một lúc. Sửa tài nguyên rồi Clear task fail |
| `history_load_dag` fail giữa chừng ở một tầng | Clear task đó (kèm downstream) để chạy lại cả dải của tầng; idempotent nên kết quả không đổi |
| `bronze_switch_dag` kẹt ở `wait_files` | Chưa có file SFTP của ngày đó: chạy `source_simulate_dag` trước |
| Sửa plugin nhưng UI vẫn DAG cũ | `docker compose restart airflow-scheduler airflow-dag-processor airflow-webserver`, rồi `docker compose exec -T airflow-scheduler airflow dags reserialize` |
| Sửa `code_etl/shared/ops/` mà task Python (`sim_day`) vẫn chạy code cũ | Plugin nạp module này khi scheduler khởi động và LocalExecutor fork task từ scheduler: `docker compose restart airflow-scheduler`. Task spark-submit không bị, vì chạy tiến trình mới |
| Task đứng yên sau khi dừng backfill | Task mồ côi còn giữ slot `spark_pool`: trên UI chọn task đó → **Clear** |
| Mất kết nối metadata DB khi bật nhiều DAG | Bật ít DAG một lúc, từng tầng một, không bật đồng thời nhiều DAG backfill |
| `^M: bad interpreter` | File bị CRLF; dự án dùng LF (`.gitattributes`) |
