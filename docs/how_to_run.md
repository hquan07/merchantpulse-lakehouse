# Cách chạy: bản đồ từng bước

> **Baseline v0.1.0 — 12/12/2026:** P6 đã qua nghiệm thu runtime từ clone sạch và 7 volume riêng trong phạm vi **01/10–30/11/2026 (61 ngày)**. Dùng [hướng dẫn phát hành](../release/v0.1.0/README.md) để dựng mới có cô lập và xem bằng chứng. Các bước history/catchup dài bên dưới là thiết kế lịch sử; chưa nghiệm thu đủ 334 ngày và không chạy lại trên stack đang dùng.

## Dashboard P5 — mở dữ liệu P4 hiện có

Dashboard read-only tại <http://127.0.0.1:8090>, 5 tab Tổng quan / Doanh thu / Merchant / Khu vực / POS.
Nếu đã có dữ liệu P4, **không chạy lại seed/history/backfill bên dưới để mở dashboard**.
Làm theo [runbook P5](runbooks/p5_dashboard.md) để cài venv Python 3.11, tạo view freshness metadata
và chạy server local. Dashboard mở thẳng, [đăng nhập](runbooks/p5_dashboard.md#đăng-nhập) là tùy chọn, và mặc định mở tháng mới nhất có trong Gold. Browser gọi dashboard/API,
server đọc `lakehouse.serving` qua Trino. P6 clone sạch đã đạt cho 61 ngày; phạm vi và kiểm tra phát hành ở [baseline v0.1.0](../release/v0.1.0/README.md).
Filter/từ khóa và trang đang xem được giữ trong URL; CSV chỉ xuất trang hiện tại tối đa 25 dòng.
Liên kết `127.0.0.1` chỉ dùng trên máy local; xem quy trình và các giới hạn drill-down tại [runbook P5](runbooks/p5_dashboard.md#quy-trinh-nguoi-dung-nghiep-vu).


> **Tiếp tục P4 với dữ liệu đang có:** dùng [runbook P4](runbooks/p4_batch.md) và `batch_window_dag`.
> Các bước seed/history/catchup bên dưới là đường dựng ban đầu và kỳ vọng thiết kế, chưa phải bằng chứng
> toàn bộ lịch sử đã chạy. Không seed, xóa file nguồn, rebuild dim hoặc xóa volume khi tiếp tục dự án.
> Port hiệu lực lấy từ `docker/.env`; stack hiện tại dùng ops 5543, Spark UI 18080, MinIO 19000/19001.


Đích đến: cả **7 bảng Gold có dữ liệu** và truy vấn được qua Trino, với lịch sử từ 2026-01-01 tới ngày cắt 2026-11-30, rồi tiếp tục từng ngày từ 2026-12-01.
Chỉ có vài lệnh `docker` (dựng container; dữ liệu nguồn tự sinh khi dựng). Phần còn lại làm trên giao diện Airflow và kiểm tra dữ liệu
bằng câu SQL trong DBeaver.
Khái niệm nền (cob_dt, cờ, sensor): [architecture.md](architecture.md).

**Phạm vi đã nghiệm thu hiện tại:** Giai đoạn 3, một batch `cob_dt=2026-11-30` từ PostgreSQL tới
`gold.rpt_store_daily` và Trino. Xem [kết quả nghiệm thu và cách chạy lại demo P3](runbooks/p3_batch_demo.md).
Các bước lịch sử, Oracle/SFTP và toàn bộ 7 Gold bên dưới là hướng dẫn phạm vi batch đầy đủ, chưa được nghiệm thu trong P3.
Port trong các bảng là mặc định; cấu hình local hiện tại có thể đổi qua `docker/.env` (xem `docker compose ps`).

## Thuật ngữ dùng trong tài liệu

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

## Bản đồ

| Bước | Làm gì | Công cụ | Xong khi |
|---|---|---|---|
| 1 | Build image, dựng container | `docker compose` | Mọi service `healthy` |
| 2 | Tạo bảng Iceberg | `ops_create_tables_dag`, DBeaver | 11 + 11 + 7 bảng |
| 3 | Kiểm tra dữ liệu nguồn tới ngày cắt (tự sinh ở bước 1) | `docker compose logs source-seed` | Nguồn có giao dịch 2026-01-01 → 2026-11-30 |
| 4 | Chạy DAG hằng ngày cho ngày cắt: Bronze (core, mdm, switch) + 8 Silver dim | DAG hằng ngày, Trigger with config | 11 Bronze + 8 dim có dữ liệu |
| 5 | History load: giao dịch 01-01 → 11-20 | `history_load_dag` | Fact và Gold đủ 324 ngày |
| 6 | Backfill catchup: 11-21 → 11-30 (10 ngày) | 4 DAG `backfill_*` | Fact và Gold đủ 334 ngày |
| 7 | Tính Merchant 360 cho ngày cắt | `gold_mart_merchant_360_dag` | Bảng có dữ liệu |
| 8 | Kiểm tra cả 7 bảng Gold ở ngày cắt | DBeaver | Cả 7 bảng có dòng |
| 9 | Sinh và chạy từng ngày từ 2026-12-01 | `source_simulate_dag` + các DAG | Bảng Gold có thêm ngày mới |
| 10 | Kiểm tra cuối | DBeaver, truy vấn mẫu | Cả 7 bảng có ngày mới |

## Chuẩn bị máy

| Cần có | Ghi chú |
|---|---|
| RAM cho Docker | Batch có tổng trần 13,66 GiB, chưa gồm tải khởi tạo; bố trí khoảng 15 GiB khi dựng batch. Ngân sách batch + dashboard + streaming 18,41 GiB; giữ RAM cho OS và headroom. Xem [runbook tài nguyên](../release/v0.1.0/README.md) |
| Cấu hình local | Trước lần chạy đầu, tạo `docker/.env` từ `docker/.env.example`, thay placeholder và không commit tệp `.env` local |
| Git Bash | Các lệnh `bash`, `<` trong tài liệu này chạy trong Git Bash, không chạy trong PowerShell |
| DBeaver | Kiểm tra dữ liệu bằng SQL |
| Cổng trống | 1521, 2222, 5433, 5434, 7077, 8080, 8081, 8084, 8085, 8181, 9000, 9001; tắt stack Docker khác trước, hoặc đổi cổng bằng các biến `*_PORT` trong `docker/.env` |
| Đồng hồ máy từ 2026-12-01 trở đi | Airflow chỉ tạo run bù cho các ngày đã qua theo đồng hồ, nên đồng hồ sớm hơn thì bước 6 không đủ run. Kiểm tra bằng `date` |
| File giữ đuôi dòng LF | `.gitattributes` đã khai báo; đừng chuyển sang CRLF |

### Khi nào cần nâng RAM Docker

Từ khi dùng Airflow 3, profile `lakehouse + batch` có tổng trần 13984 MiB (13,66 GiB), dashboard dự trù thêm 256 MiB. Đây là tổng giới hạn container, không phải mức RAM đã được cấp hoặc luôn sử dụng. Bố trí khoảng 15 GiB cho batch cùng tải khởi tạo; cả batch, dashboard và streaming là 18,41 GiB, cộng RAM cho OS và dự phòng. Trên máy ~22,7 GiB, ưu tiên MerchantPulse và dừng có chủ đích các workload dự án khác khi cần. Đo RAM khả dụng, peak và swap trước khi nạp; không chờ tới OOM mới rà tài nguyên. Các dấu hiệu quá tải gồm:

- Container bị tắt đột ngột (`docker ps -a` báo `Exited (137)`).
- Tiến trình đứng từng đợt vài phút, hoặc Airflow đánh fail task đang chạy là zombie.

Cách nâng (Windows, WSL2):

1. Mở (hoặc tạo) `C:\Users\<tên bạn>\.wslconfig`; nếu đã có mục `[wsl2]` thì chỉ sửa hai dòng, không tạo mục thứ hai:

   ```ini
   [wsl2]
   memory=14GB
   swap=4GB
   ```

2. Chạy `docker compose down` trong thư mục `docker/` (giữ dữ liệu, **không** dùng `-v`), rồi `wsl --shutdown` trong PowerShell.
3. Mở lại Docker Desktop, đợi báo Running, rồi `docker compose up -d` trong thư mục `docker/`. Dữ liệu cũ còn nguyên trong volume. Xác nhận bằng `docker info --format '{{.MemTotal}}'`, ngân sách batch khoảng 14 GiB; số đo `MemAvailable` của host và peak thực tế vẫn phải được kiểm tra.

Docker Desktop dùng backend Hyper-V thì không có `.wslconfig`: vào Settings → Resources → Memory, bố trí khoảng 14 GiB cho batch rồi Apply & Restart. Nếu không nâng được, đóng bớt trình duyệt và ứng dụng nặng, giữ Trino healthy khi dùng batch_window_dag; không dừng Trino giữa window/gate.

## 1. Build và dựng container


Chạy trong thư mục `docker/` (nơi có `docker-compose.yml` và `.env`):

```bash
cd docker
cp .env.example .env   # chỉ chạy lần đầu; thay placeholder trước khi khởi động
docker compose build spark-master        # image Airflow lấy Spark từ image này nên phải dựng trước
docker compose build airflow-webserver
docker compose up -d
docker compose ps -a   # đợi các service "healthy" (Oracle mất 60-90 giây)
```

`airflow-init`, `mc-init`, `postgres-accounts` và `source-seed` chạy một lần rồi thoát, trạng thái đúng là `Exited (0)`. `source-seed` sinh dữ liệu nguồn (bước 3) sau khi Oracle healthy và chạy lâu hơn các service còn lại: nó sinh 334 ngày giao dịch.

| Giao diện | Địa chỉ |
|---|---|
| Airflow | http://localhost:8084 (tài khoản `AIRFLOW_ADMIN_*` trong `.env`) |
| Trino | http://localhost:8085 |
| Spark master | http://localhost:18080 |
| MinIO console | http://localhost:19001 |
| Postgres nguồn `core_db` | `localhost:5434`, schema `core` |
| Postgres ops/airflow | `localhost:5543` |
| Oracle | `localhost:1521`, service `XEPDB1` |

**Kết nối DBeaver tới Trino** (dùng cho mọi bước kiểm tra dữ liệu): tạo kết nối loại *Trino*, Host `localhost`, Port `8085`, Database/Catalog `lakehouse`, Username **`analyst`**, không mật khẩu. Tên khác bị từ chối: Trino chỉ cho phép các vai trò trong [architecture.md](architecture.md#quyền-truy-cập). Mỗi cửa sổ SQL nên chạy trước một lần:

```sql
SET TIME ZONE 'Asia/Ho_Chi_Minh';
```

**Kết nối DBeaver tới Postgres ops** (để xem bảng cờ `ops.flag_job_etl` ở bước 5, 6 và 9): loại *PostgreSQL*, Host `localhost`, Port `5433`, Database theo `OPS_PG_DB` (hiện tại `ops`), Username và Password là `OPS_PG_USER` / `OPS_PG_PASSWORD` trong `docker/.env`.

### Nâng cấp từ bản trước

Dữ liệu trong volume giữ nguyên. Làm một lần, khi không có DAG nào đang chạy:

1. Chép các biến còn thiếu từ `docker/.env.example` sang `docker/.env` (nhóm `CORE_READER_*`, `AIRFLOW_DB_*`, `ICEBERG_DB_*`, `MINIO_ETL_*`, `MINIO_CATALOG_*`, `MINIO_TRINO_*`), mỗi tài khoản một mật khẩu riêng. Thiếu biến thì Compose dừng và nêu tên biến.
2. `docker compose build spark-master`, `docker compose build`, rồi `docker compose up -d`. Dựng Spark riêng trước vì image Airflow lấy Spark từ đó; dựng chung một lệnh thì báo `pull access denied` cho `merchant-spark`. `postgres-accounts` và `mc-init` tạo tài khoản mới, chuyển quyền sở hữu database `airflow` và `iceberg`; chạy lại nhiều lần không sao.
3. Cài lại thư viện dashboard. Chỉ cần tạo tài khoản nếu [bật đăng nhập](runbooks/p5_dashboard.md#đăng-nhập).
4. DBeaver đổi username Trino sang `analyst`.
   Chạy lại [lệnh `10_ops.sql`](#cách-chính-daily_pipeline_dag) một lần: bảng cờ cũ chưa cho phép cờ `F`.
5. Kéo code mới về mà image không đổi thì vẫn phải `docker compose restart airflow-scheduler airflow-dag-processor airflow-webserver`: các tiến trình này giữ plugin cũ trong bộ nhớ, và DAG báo `could not be found` cho tới khi khởi động lại.

**Đổi sang catalog Lakekeeper.** Bản này thay `tabulario/iceberg-rest`. Dữ liệu trên MinIO không bị chép hay ghi lại, chỉ danh mục được đăng ký sang catalog mới; view được tạo lại từ định nghĩa hiện hành nên mất lịch sử phiên bản của view.

1. Đợi không còn DAG nào chạy, rồi [sao lưu](#phụ-lục-c-sao-lưu-ngoài-máy).
2. Thêm `CATALOG_ENCRYPTION_KEY` vào `docker/.env` (chuỗi ngẫu nhiên dài, ví dụ từ `openssl rand -hex 32`).
3. Dựng image như bước 2 ở trên, rồi `docker compose up -d`. Kiểm tra bằng `docker compose logs catalog-setup`: phải có dòng `Đã tiếp quản N bảng và view từ catalog cũ`. Lỗi thì sửa nguyên nhân và chạy lại `up`: phần đã đăng ký được giữ.
4. `docker compose restart trino airflow-scheduler`, vì hai service này chỉ đọc địa chỉ catalog lúc khởi động.

*Quay lại catalog cũ:* chỉ an toàn khi **chưa có gì ghi qua catalog mới**, vì danh mục cũ dừng ở thời điểm chuyển. Dừng stack, đổi tên bảng về như cũ rồi chạy code bản trước:

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$ICEBERG_DB" -c "ALTER TABLE iceberg_tables_migrated RENAME TO iceberg_tables"'
```

Đã ghi qua catalog mới thì khôi phục từ bản sao lưu ở bước 1.

**Đổi sang Airflow 3.4.** Database của Airflow được nâng cấp tại chỗ, giữ lịch sử run và tài khoản.

1. Đợi không còn DAG nào chạy, rồi [sao lưu](#phụ-lục-c-sao-lưu-ngoài-máy). Chép riêng database Airflow để quay lại nhanh:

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

## 2. Tạo bảng Iceberg

`ops_create_tables_dag` chạy các file `ddl/lakehouse/**/*.sql` (`CREATE ... IF NOT EXISTS`), chạy lại không lỗi. Mọi DAG của dự án mặc định **paused**.

Trên Airflow UI (http://localhost:8084): tìm `ops_create_tables_dag` → bật công tắc (unpause) → nút ▶ **Trigger DAG**. Đợi DAG xanh.

Kiểm tra trong DBeaver, phải ra `bronze 11`, `silver 11`, `gold 7`:

```sql
SELECT table_schema, count(*) AS so_bang
FROM lakehouse.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
GROUP BY 1 ORDER BY 1;
```

## 3. Dữ liệu ban đầu của dự án

Đây là dữ liệu ban đầu của dự án, có sẵn ở hệ thống nguồn ngay khi `docker compose up`: giao dịch và 2 file SFTP mỗi ngày từ 2026-01-01 tới **ngày cắt 2026-11-30** (334 ngày); master (merchant, store, account, danh mục) là trạng thái cuối ngày cắt. Không cần chạy lệnh sinh dữ liệu, chỉ cần kiểm tra dữ liệu đã sẵn sàng:

```bash
docker compose logs -f source-seed     # đợi dòng "Đã seed 334 ngày (2026-01-01 → 2026-11-30) và 668 file SFTP" (lần đầu) hoặc "... bỏ qua" (các lần sau)
```

Quy mô theo cấu hình mặc định (`python -m data_generator.cli expected`, không chạm database):

| Chỉ số | Giá trị |
|---|---|
| Giao dịch `core.payment_txn` | khoảng 3,98 triệu: 3,80 triệu PAYMENT/SUCCESS, 118 nghìn PAYMENT/FAILED, 57 nghìn REFUND/SUCCESS |
| Merchant và tài khoản ở ngày cắt | 2.776 |
| Cửa hàng ở ngày cắt | 11.294 |
| File SFTP | 668 (2 file mỗi ngày) |

Log của `source-seed` in thống kê từng đầu tháng và ngày cắt để đối chiếu với Bronze sau này. Mô phỏng 334 ngày mất khoảng 1,5 phút; thời gian ghi vào Postgres và SFTP chưa đo.

Seed chạy trong một transaction: hỏng giữa chừng thì `core` vẫn rỗng, chạy lại `docker compose up -d` là được. Nguồn đã có dữ liệu khác (ví dụ seed từ cấu hình ngày cũ) thì `source-seed` từ chối và không tự xóa; giữ nguyên dữ liệu, xác minh dải ngày và cấu hình trước khi xử lý; không reset stack để sửa lỗi này.

Thư mục `data_generator/out/sftp` trên máy là nơi sinh file SFTP. Với stack đã seed, giữ nguyên file và volume hiện tại; không xóa hoặc ghi đè chúng để chạy P4.

## Đọc trước khi làm tiếp: daily, history load và backfill

Từ đây tới bước 7 là phần dựng lịch sử. Hiểu vì sao phải làm như vậy trước, rồi hãy bấm nút.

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
Bước 4: daily                                                             │ Bronze, dim│
Bước 5: history_load_dag ═════════════════════                            │            │
Bước 6: backfill Bronze                       ═══════════════════════════ │            │
Bước 6: backfill Silver fact, Gold            ═════════════════════════════════════════│
Bước 7: daily                                                             │ Merchant360│
Bước 9: daily                                                             │            │ mỗi ngày một vòng
```

| Bước | Làm gì | Vì sao ở vị trí này |
|---|---|---|
| 4 | Daily ngày 11-30: Bronze và dim | Chụp master trước khi nguồn đổi. Chứng minh kết nối Postgres, Oracle, SFTP và job chạy đúng trên **một ngày** trước khi nhân lên nhiều ngày. Fact cần dim để join |
| 5 | History load 01-01 → 11-20 | Dải dài, nạp một lần. `history_load_dag` chờ cờ dim ở ngày cắt (bước 4) |
| 6 | Backfill catchup 11-21 → 11-30 | Phải sau bước 5: Gold kỳ tuần và kỳ tháng của ngày 11-21 tính lại từ các ngày trước đó, và so với kỳ trước |
| 7 | Daily Merchant 360 ngày 11-30 | Snapshot tổng hợp 30 ngày, chỉ tính khi lịch sử đã đủ |

### Quy trình backfill trên production

1. **Daily chạy đúng trước.** Lỗi cấu hình sửa trên một ngày rẻ hơn nhiều so với trên hàng trăm ngày.
2. **Chốt phạm vi**: bảng nào, từ ngày nào tới ngày nào, nguồn còn giữ dữ liệu không.
3. **Kiểm tra job idempotent.** Backfill gần như chắc chắn phải chạy lại một vài ngày.
4. **Ước lượng thời gian và tài nguyên**, chọn khung giờ không tranh tài nguyên với job daily và báo cho người dùng báo cáo.
5. **Chạy thử vài ngày đầu**, đối chiếu số dòng và tổng tiền với nguồn.
6. **Chạy cả dải theo tầng** Bronze → Silver → Gold, theo ngày tăng dần.
7. **Đối chiếu lại toàn dải** rồi mới công bố số liệu.

Hỏi trước khi sang phần thực hành: vì sao không backfill được `dim_store`? Nếu chạy lại ngày 11-25 hai lần thì số dòng có tăng không, vì sao? Vì sao bước 6 không được chạy trước bước 5?

## 4. Daily cho ngày cắt 2026-11-30: Bronze và dim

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

## 5. History load: giao dịch 2026-01-01 → 2026-11-20

`history_load_dag` nạp 324 ngày giao dịch trong một lần trigger. Mỗi tầng là một **TaskGroup**, mỗi bảng là một task con và là một spark-submit chạy **cả dải ngày** trong một SparkSession, ghi cờ R/S cho từng ngày (`job_name = 'history_load'`). Trên lưới run mở nhóm ra là thấy bảng nào xong, đang chạy hay lỗi. DAG không có lịch, nên không có run `scheduled__` nào cần xóa.

| Thứ tự | Task (nhóm.bảng) | Việc |
|---|---|---|
| 1 | `wait_silver_dim_merchant_cutoff`, `wait_silver_dim_store_cutoff` | Chờ cờ `S` của dim ở ngày cắt 11-30 (bước 4). Fact join dim as-was nên cần dim trước |
| 2 | `bronze_core.core_payment_txn` | Bronze `core_payment_txn`, từng ngày theo `created_at` |
| 3 | `fetch_switch_files` | Tải file SFTP của mọi ngày về landing. Thiếu file của ngày nào thì fail và ghi rõ ngày đó |
| 4 | `bronze_switch.switch_pos`, `bronze_switch.switch_settlement` | Bronze hai bảng switch |
| 5 | `silver_fact.fact_payment_txn`, `fact_pos_recon`, `fact_settlement` | 3 bảng fact |
| 6 | `gold_report.rpt_store_daily` → `rpt_store_period`, `rpt_merchant_period`, `rpt_region_period` → `rpt_merchant_rank_mcc`; `rpt_pos_recon_daily` | 6 báo cáo Gold, thứ tự lấy từ `source.tables` của YAML |

Mỗi bảng chạy trọn 324 ngày rồi mới tới bảng kế (Spark chỉ có 1 slot nên các bảng trong một nhóm chạy lần lượt). Mỗi bảng khởi động lại SparkSession (khoảng 40 giây) nên tổng thời gian cao hơn một chút so với chạy cả tầng một lần.

Không có Merchant 360 trong DAG này: bảng đó chạy một lần ở bước 7. Master (merchant, store, mdm) cũng không nạp ở đây vì nguồn chỉ giữ trạng thái hiện tại.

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

## 6. Backfill catchup: 2026-11-21 → 2026-11-30

Bốn DAG ở `airflow/dags/backfill/` nạp 10 ngày cuối. Cả bốn khai báo `schedule=@daily`, `catchup=True`, `start_date=2026-11-21`, `max_active_runs=2`, `max_active_tasks=2`: khi bật công tắc, Airflow **tự tạo mỗi ngày một run** và chạy lần lượt từng ngày, tối đa 2 task cùng lúc. Không cần Trigger tay. `end_date` khác nhau theo tầng: Bronze là 2026-11-29 (9 run, vì 11-30 đã nạp ở bước 4), Silver và Gold là 2026-11-30 (10 run).

Mỗi ngày có khoảng 12 lần spark-submit nên cả bốn DAG chạy mất khoảng 1–2 giờ (ước tính, chưa đo; tùy máy).

Vì Spark chỉ có 1 slot, **chạy từng DAG một, từng tầng một**, không bật đồng thời. Với mỗi DAG: bật công tắc → đợi toàn bộ lưới run xanh → sang DAG kế tiếp.

| Thứ tự | Tầng | DAG | Một run (một ngày) làm gì |
|---|---|---|---|
| 1 | Bronze | `backfill_core_dag` | Bronze `core_payment_txn` |
| 2 | Bronze | `backfill_switch_dag` | Tải file SFTP về landing, Bronze `switch_pos`, `switch_settlement` |
| 3 | Silver | `backfill_silver_dag` | 3 bảng fact: `fact_payment_txn`, `fact_settlement`, `fact_pos_recon` |
| 4 | Gold | `backfill_gold_dag` | 6 báo cáo Gold, thứ tự theo phụ thuộc |

Silver fact join được dim cho ngày cũ là nhờ bước 4. Thứ tự trên là bắt buộc: `fact_pos_recon` cần cả Bronze core lẫn Bronze switch, và Gold đọc Silver fact. Mỗi tầng chỉ chờ cờ tầng trước, không chờ dim (dim chỉ có ở ngày cắt).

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

Xong một tầng khi các bảng của tầng đó có `so_ngay_s = 334`, `tu = 2026-01-01`, `den = 2026-11-30` (với Bronze, ngày 11-30 là cờ của DAG daily ở bước 4). Một ngày fail: sửa nguyên nhân, trên UI chọn task fail → **Clear** (kèm downstream) để chạy lại. An toàn vì mọi tầng idempotent.

Xong một DAG thì pause lại nó (công tắc) trước khi sang DAG sau.

## 7. Merchant 360 cho ngày cắt

`backfill_gold_dag` và `history_load_dag` gồm 6 báo cáo, không gồm Merchant 360 vì bảng này là snapshot tổng hợp 30 ngày gần nhất. Airflow UI → `gold_mart_merchant_360_dag` → bật công tắc → ▶ **Trigger DAG w/ config** → điền config `{"cob_dt":"2026-11-30"}` → **Trigger**.

Khác với backfill, DAG hằng ngày chờ **đủ mọi cờ nguồn, kể cả dim** của cùng `cob_dt`. Mở task `check_source` để thấy từng sensor.

## 8. Kiểm tra: cả 7 bảng Gold có dữ liệu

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

Mở và chạy các truy vấn nghiệp vụ `sql/trino/01_…` đến `07_…` trong DBeaver để xem kết quả theo từng câu hỏi Q1–Q6. `05` và `06` (lịch sử SCD2, as-was so với as-is) chỉ có nhiều dòng sau bước 9, vì thay đổi cố ý của generator (`M000002` đổi ngành 12-02, `S000001` đổi chi nhánh 12-03) nằm sau ngày cắt.

### View phục vụ BI

Tạo schema `lakehouse.serving`, chạy từ thư mục gốc dự án trong Git Bash; chạy lại được:

```bash
docker compose exec -T trino trino < ddl/trino/serving_views.sql
```

Trong DBeaver mở `lakehouse` → `serving` rồi `SELECT`, ví dụ `SELECT * FROM lakehouse.serving.v_merchant_recommendation LIMIT 20`.

## 9. Từ 2026-12-01: sinh và chạy từng ngày

Mỗi ngày mới là một vòng: sinh nguồn → Bronze → Silver dim → Silver fact → Gold. Nguồn master bị ghi đè mỗi ngày nên **phải đi tuần tự từng ngày**, không nhảy cóc. Dưới đây `D` là ngày đang làm, bắt đầu từ `2026-12-01`.

### Cách chính: `daily_pipeline_dag`

Bật công tắc `daily_pipeline_dag`. DAG chạy 01:00 mỗi ngày và làm trọn một ngày: chọn ngày → sinh nguồn → tải file switch → 11 bảng Bronze → 11 Silver → 7 Gold → đối soát với nguồn (`quality`) → kiểm tra độ mới.

- **Ngày do nguồn quyết định, không do đồng hồ.** Ngày đang đứng chưa xong thì chạy lại ngày đó; xong rồi thì sang ngày kế tiếp; đã tới hôm qua thì dừng. Nguồn còn chậm hơn hôm qua thì run thành công tự gọi run kế tiếp, nên **bật công tắc khi nguồn đứng ở 11-30 sẽ chạy liên tiếp từng ngày cho tới hôm qua**. Tắt công tắc để dừng sau run đang chạy.
- **Bốn task Spark** (`spark_bronze`, `spark_silver`, `spark_gold`, `spark_switch`), mỗi task tính nhiều bảng. Xem từng bảng trong log của task hoặc bảng cờ `ops.flag_job_etl`. File switch lỗi chỉ chặn `spark_switch`, không chặn doanh thu.
- **Lỗi:** mỗi task thử lại 2 lần, cách nhau 1 phút; thử lại thì tính lại cả nhóm. Hết lượt thì gửi cảnh báo và ghi cờ `F` cho các bảng chưa xong. Sửa xong thì Clear task lỗi, hoặc trigger lại DAG: ngày dở được làm lại.
- **Cảnh báo:** đặt `MP_ALERT_WEBHOOK_URL` trong `docker/.env` (webhook nhận JSON `{"text": ...}`). Bỏ trống thì cảnh báo chỉ nằm trong log của task.
- **Ngưỡng KPI:** ngưỡng merchant đã lưu trong dashboard được đánh giá sau bước `quality` và báo qua cùng webhook. Xem [runbook P5](runbooks/p5_dashboard.md#cảnh-báo-kpi-tự-động).
- **Độ mới:** `data_freshness_dag` chạy 08:00, độc lập với pipeline, báo lỗi khi Gold cũ hơn hôm qua. Môi trường demo dừng ở ngày cũ thì để DAG này tắt hoặc tăng `MP_FRESHNESS_MAX_LAG_DAYS`.

Database `ops` tạo trước bản này chưa cho phép cờ `F`. Chạy một lần, không đổi dữ liệu:

```bash
docker compose -f docker/docker-compose.yml exec postgres sh -c \
  'psql -v ON_ERROR_STOP=1 -v ops_user="$OPS_PG_USER" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /ddl/ops/10_ops.sql'
```

Không chạy song song cách chính với cách từng DAG dưới đây trên cùng một ngày.

### Đưa thay đổi CDC vào Gold

Chỉ cần khi đang chạy CDC. Pipeline ngày không biết CDC vừa sửa hoặc xóa một giao dịch cũ, nên Gold của ngày đó giữ số cũ cho tới khi được tính lại.

1. Tạo bảng mốc `ops.gold_sync`: chạy lại lệnh `10_ops.sql` ở trên.
2. Bật công tắc `gold_refresh_changes_dag`. DAG chạy 30 phút một lần, tìm các ngày có giao dịch bị sửa, xóa hoặc dời ngày rồi tính lại đúng những ngày đó cùng tuần và tháng chứa chúng. Không có gì đổi thì không ghi gì.

- **Lần đầu, hoặc khi mốc quá cũ:** job so toàn bộ `rpt_store_daily` với Silver nên lâu hơn các lần sau.
- **Pipeline ngày đang chạy dở:** job bỏ lượt, lượt sau làm tiếp. DAG xanh mà Gold chưa đổi thì xem dòng "để lượt sau" trong log.
- **Đối soát POS không đổi theo CDC**, vì đọc giao dịch từ Bronze của batch.

### Cách từng DAG: khi học hoặc chạy lại một bảng

**9a. Sinh nguồn cho ngày D.** Airflow UI → `source_simulate_dag` → bật công tắc (lần đầu) → ▶ **Trigger DAG** → **Trigger**, không cần đổi ô Logical date hay config: DAG này không có lịch và tự sinh **ngày kế tiếp** của nguồn (nguồn đang đứng 11-30 thì sinh 12-01).

Đợi DAG xanh. Mỗi lần sinh mất khoảng 90 giây, vì generator mô phỏng lại từ 2026-01-01 để trạng thái khớp lịch sử đã seed. Nguồn master bị ghi đè, giao dịch append thêm, thêm 2 file SFTP, ghi cờ `source.*`. Chỉ đi tiến, và DAG từ chối khi Bronze ngày trước chưa đủ cờ `S`.

**9b. Chạy pipeline cho ngày D.** Với từng DAG trong bảng, theo đúng thứ tự: ▶ **Trigger DAG w/ config** → điền config `{"cob_dt":"D"}` với D dạng `YYYY-MM-DD` (vd `{"cob_dt":"2026-12-01"}`) → **Trigger** → đợi xanh rồi sang DAG kế tiếp. Lần đầu mỗi DAG cần bật công tắc (unpause) trước; các ngày sau công tắc đã bật.

| Tầng | Thứ tự DAG |
|---|---|
| Bronze | 1. `bronze_core_dag` · 2. `bronze_mdm_dag` · 3. `bronze_switch_dag` |
| Silver dim | 4. `silver_dim_merchant_dag` · 5. `silver_dim_store_dag` · 6. `silver_dim_account_dag` · 7. `silver_dim_region_dag` · 8. `silver_dim_district_dag` · 9. `silver_dim_branch_dag` · 10. `silver_dim_mcc_dag` · 11. `silver_dim_merchant_product_dag` |
| Silver fact | 12. `silver_fact_payment_txn_dag` · 13. `silver_fact_settlement_dag` · 14. `silver_fact_pos_recon_dag` |
| Gold | 15. `gold_rpt_store_daily_dag` · 16. `gold_rpt_pos_recon_daily_dag` · 17. `gold_rpt_store_period_dag` · 18. `gold_rpt_merchant_period_dag` · 19. `gold_rpt_region_period_dag` · 20. `gold_rpt_merchant_rank_mcc_dag` · 21. `gold_mart_merchant_360_dag` |

Thứ tự trên đã theo phụ thuộc (ví dụ `rpt_merchant_rank_mcc` chờ `rpt_merchant_period`). `bronze_switch_dag` có bước `wait_files`: file SFTP của ngày D chưa có thì chờ rồi fail sau timeout, nên 9a phải xong trước.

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

**9c. Ngày kế tiếp.** Đổi `D` thành `2026-12-02` rồi lặp lại 9a và 9b; cứ thế tới ngày muốn dừng. Hai thay đổi cố ý của generator xuất hiện ở 12-02 và 12-03.

**Lưu ý về lịch.** Từng DAG Bronze, Silver, Gold không có lịch (`schedule=None`), nên chỉ chạy khi được trigger và luôn cần `cob_dt`; lịch hằng ngày nằm ở `daily_pipeline_dag`. Bốn DAG `backfill_*` ở bước 6 vẫn tự tạo run cho dải 11-21 → 11-30.

## 10. Kiểm tra cuối

Chạy lại câu kiểm tra 7 bảng ở bước 8. Cột `latest` mỗi bảng tiến tới giá trị sau (D là ngày vừa chạy):

| Bảng | `latest` |
|---|---|
| `rpt_store_daily`, `mart_merchant_360` | D |
| `rpt_pos_recon_daily` | D−1 (đối soát ngày hôm trước) |
| `rpt_store_period`, `rpt_merchant_period`, `rpt_merchant_rank_mcc`, `rpt_region_period` | Ngày đầu kỳ chứa D: thứ Hai của tuần, hoặc mùng 1 của tháng |

Với D từ 2026-12-01 đến 12-03, các bảng kỳ có `latest = 2026-12-01` (kỳ tháng) và tuần bắt đầu 2026-11-30. Kỳ tháng 12 so được với cùng kỳ tháng 11 nên tăng trưởng tháng có số. Rồi mở `sql/trino/05_scd2_history.sql` và `06_point_in_time_vs_current.sql` trong DBeaver. Sau 12-03 phải thấy `S000001` có 2 version và doanh thu cũ vẫn thuộc chi nhánh cũ (as-was).

### Ánh xạ cách chạy → `cob_dt`

| Cách chạy | `cob_dt` |
|---|---|
| Trigger kèm config `{"cob_dt":"D"}` (cách dùng trong tài liệu này; khóa `logical_date` cũng được nhận) | `D`, ưu tiên hơn ô Logical date |
| Trigger tay, config trống (không nên dùng) | Ngày của ô Logical date theo giờ VN; không lùi ngày vì DAG không có lịch |
| `backfill_*` catchup, mỗi run một ngày | ngày của run đó (giờ VN) |
| `history_load_dag` | mỗi ngày trong 2026-01-01 → 2026-11-20 (khai báo trong file DAG), không phụ thuộc ô Logical date |

`{{ ds }}` là ngày UTC và bị cấm trong dự án: mọi nơi dùng chung macro `COB_DT` ([common.py](../airflow/plugins/common.py)).

## Phụ lục A. Tắt các service

Chạy từ thư mục `docker/`.

Tắt service, **giữ** dữ liệu (lần `up` sau chạy tiếp trên dữ liệu cũ):

```bash
docker compose down
```

Không dùng reset/xóa volume để xử lý lỗi trên stack hiện tại. Giữ nguyên nguồn, landing,
Bronze và lịch sử dim; sửa nguyên nhân rồi retry cùng window theo runbook P4.
Dựng từ môi trường sạch để nghiệm thu/release thuộc Giai đoạn 6, chưa thực hiện trong P4.

## Phụ lục B. Sự cố thường gặp

| Triệu chứng | Nguyên nhân và cách xử lý |
|---|---|
| DAG đã trigger nhưng không chạy | DAG đang paused: bật công tắc trên UI |
| Silver dim đứng yên, không gì chạy | Run cũ còn chờ cờ hoặc bị lỗi đang chiếm `max_active_runs=2` hay chặn `depends_on_past`: xem Browse → DAG Runs, kiểm tra `cob_dt` của run đó rồi xử lý trước khi chạy ngày mới |
| Bronze master fail "Nguồn không đứng ở cob_dt" | Ngày chạy khác ngày nguồn đang đứng; xem cờ `source.*` trong `ops.flag_job_etl` hoặc chạy lại 9a |
| `sim_day` fail ngay, không retry, lỗi "Nguồn từ chối sinh dữ liệu. …" | Thông báo ghi ngày yêu cầu, ngày nguồn đang đứng và cách xử lý. Bốn trường hợp: nguồn đang rỗng (`source-seed` chưa chạy xong hoặc lỗi, xem bước 3); ngày nhảy cóc hoặc lùi (chỉ sinh được ngày đang đứng hoặc ngày kế tiếp); lần sinh trước còn dở (sinh lại ngày đó); Bronze ngày D chưa xong (đủ 11 bảng Bronze của ngày D phải có cờ `S` mới sinh được D+1; với ngày cắt 2026-11-30 là sau bước 4) |
| `source-seed` thoát với mã 137 hoặc không in "Đã seed 334 ngày" | Hết RAM (giới hạn 1g trong `docker-compose.yml`) hoặc seed lỗi: xem `docker compose logs source-seed`. Seed chạy trong một transaction nên chạy lại được; nếu hết RAM thì tăng `mem_limit` của `source-seed` |
| `source-seed` báo "Nguồn hoặc cờ source.* đã có dữ liệu khác" | Giữ nguyên dữ liệu; kiểm cấu hình seed và cờ nguồn. Không reset/seed lại trên stack hiện tại |
| `history_load_dag` kẹt ở `wait_silver_dim_*_cutoff` | Chưa có cờ `S` của dim ở ngày 11-30: làm xong bước 4 |
| `history_load_dag` fail ở `fetch_switch_files` | Thiếu file SFTP của một ngày trong dải: lỗi ghi tên ngày thiếu. Kiểm tra `source-seed` đã `Exited (0)`, rồi Clear task |
| Task fail với log `Heartbeat recovered after ... seconds`, scheduler báo `Detected zombie job`, không có lỗi Spark | Máy đứng vài phút vì thiếu RAM (VM dùng swap). Kiểm ngân sách RAM hiện hành ở phần "Chuẩn bị máy" và runbook tài nguyên, giữ một Spark app và JVM ngắn; Trino phải healthy cho window/gate. Sửa tài nguyên rồi Clear task fail |
| `history_load_dag` fail giữa chừng ở một tầng | Clear task đó (kèm downstream) để chạy lại cả dải của tầng; idempotent nên kết quả không đổi |
| `bronze_switch_dag` kẹt ở `wait_files` | Chưa có file SFTP của ngày đó: chạy `source_simulate_dag` (hoặc bước 3) trước |
| Sửa plugin nhưng UI vẫn DAG cũ | `docker compose restart airflow-scheduler airflow-dag-processor airflow-webserver`, rồi `docker compose exec -T airflow-scheduler airflow dags reserialize` |
| Sửa `code_etl/shared/ops/` mà task Python (`sim_day`) vẫn chạy code cũ | Plugin nạp module này khi scheduler khởi động và LocalExecutor fork task từ scheduler: `docker compose restart airflow-scheduler`. Task spark-submit không bị, vì chạy tiến trình mới |
| Task đứng yên sau khi dừng backfill | Task mồ côi còn giữ slot `spark_pool`: trên UI chọn task đó → **Clear** |
| Mất kết nối metadata DB khi bật nhiều DAG | Bật ít DAG một lúc, từng tầng một, không bật đồng thời nhiều DAG backfill |
| `^M: bad interpreter` | File bị CRLF; dự án dùng LF (`.gitattributes`) |

## Phụ lục C. Sao lưu ngoài máy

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

4. Khôi phục trên máy mới: clone đúng commit ghi trong bản sao, đặt lại `docker/.env` và `docker/.env.backup`, build image (mục 1), rồi chạy lệnh dưới. Tool chỉ ghi vào stack **trống**, không bao giờ ghi đè.

   ```bash
   python3.11 -m tools.backup restore
   docker compose -f docker/docker-compose.yml --env-file docker/.env up -d
   ```

   Mở dashboard và chạy lại `daily_pipeline_dag`: ngày đang đứng đã xong thì DAG sang ngày kế tiếp. Chép ra ngoài máy không thay cho diễn tập: thử khôi phục định kỳ trên một máy khác.

   Diễn tập ngày 25/12/2026, kho đặt trong container riêng trên cùng máy: bản sao 316 MB mất 40 giây, phần lớn là xuất Oracle. Khôi phục vào project trống mất 130 giây; 82/82 phép kiểm tra đạt và mã băm của 29 bảng Gold, Silver, Bronze trùng bản gốc. Đổi một byte trong kho thì `check` báo lỗi. Chưa thử trên một máy khác thật.

## Kết quả P6 từ clone sạch — 12/12/2026

Đã nghiệm thu runtime demo 61 ngày trên clone `b81d15c` với env/image/network/7 volume riêng.
Không thực thi history-load/catchup 334 ngày ở các bước hướng dẫn lịch sử phía trên.
Window đầu/retry/old-window và gate chốt kỳ/replay đều qua; dashboard SQL/browser/read-only qua.
Stack P6 đã stop giữ volume, development compute đã mở lại. Không khởi chạy lại source-seed
chỉ để xem dữ liệu đã có. Chi tiết lệnh, evidence và giới hạn ở
[runbook P6](../release/v0.1.0/README.md) và [bằng chứng](../release/v0.1.0/README.md).
