# Cài đặt và chạy

Đi từ clone mới tới dashboard có dữ liệu trên một máy Linux. Làm lần lượt từ bước 1 tới bước 7, mọi lệnh chạy bằng Bash từ thư mục gốc của repo.

Đã có stack và dữ liệu thì không cần tài liệu này: mở lại bằng [`./start.sh`](../tools/START.md). Lịch chạy hằng ngày, nâng cấp, sao lưu và xử lý sự cố nằm ở [vận hành](operations.md).

| Bước | Việc | Xong khi |
|---|---|---|
| 1 | Clone và tạo `docker/.env` | Không còn giá trị mẫu |
| 2 | Dựng container | 12 service `healthy`, 7 service `Exited (0)` |
| 3 | Kiểm tra dữ liệu nguồn tự sinh | Log báo đã seed 334 ngày, 668 file |
| 4 | Tạo bảng, nạp hai ngày cuối | `batch_window_dag` xanh |
| 5 | Nạp lịch sử | Cả hai vòng lặp chạy hết |
| 6 | Kiểm tra số liệu | `passed: true`, đủ số ngày |
| 7 | Mở dashboard | Đăng nhập được ở cổng 8092 |

**Đã kiểm chứng tới đâu.** Chọn phạm vi ở bước 5:

| Phạm vi | Thời gian nạp | Bằng chứng |
|---|---|---|
| 61 ngày, 01/10 – 30/11/2026 | Khoảng 20 phút | [Từ clone sạch](../release/v1.0.0/final/README.md) ngày 21/12/2026, trước khi nâng Spark, Iceberg và Airflow |
| 334 ngày, 01/01 – 30/11/2026 | Ước tính 2 – 3 giờ | [Trên một stack đã nâng cấp](../release/v1.0.0/STATUS.md#334-ngày) ngày 25/12/2026, chưa chạy lại từ clone sạch |

Các bước dưới dùng đúng những công cụ của hai lần đó. Chưa có lượt cài nào chạy trọn từ clone sạch trên phiên bản hiện tại.

## Chuẩn bị máy

| Cần có | Ghi chú |
|---|---|
| Linux, Bash, Git, curl, openssl | Launcher đọc `/proc`. macOS và Windows chưa thử |
| Docker Engine và Docker Compose v2 | `docker compose version` |
| Python 3.11 | Cho API dashboard và các công cụ |
| Node 24.12 và npm 11.6.2 | Cho giao diện Next.js |
| RAM khả dụng khoảng 16 GiB | Tổng trần container là 13,66 GiB, thêm 2 GiB dự phòng. Kiểm tra bằng `free -h`, cột `available` |
| Đĩa trống từ 30 GiB | Ngưỡng dừng của công cụ nghiệm thu, kiểm tra bằng `df -h .` |
| Mạng | Tải image và package ở lần dựng đầu |
| Cổng trống trên `127.0.0.1` | 1521, 2222, 5433, 5434, 7077, 8080, 8081, 8084, 8085, 8090, 8092, 8181, 9000, 9001 |

Cổng bận thì đổi biến `*_PORT` trong `docker/.env`. Danh sách đầy đủ ở [dịch vụ và cổng](services.md).

## 1. Clone và cấu hình

```bash
git clone https://github.com/hquan07/merchantpulse-lakehouse.git
cd merchantpulse-lakehouse
```

Lệnh dưới tạo `docker/.env` từ file mẫu và thay mỗi giá trị mẫu bằng một chuỗi ngẫu nhiên riêng. Nếu `docker/.env` đã có thì giữ nguyên.

```bash
(
umask 077
[ -e docker/.env ] || while IFS= read -r line; do
  case "$line" in
    AIRFLOW__CORE__FERNET_KEY=*)     echo "${line%%=*}=$(openssl rand -base64 32 | tr '+/' '-_')" ;;
    AIRFLOW__API_AUTH__JWT_SECRET=*) echo "${line%%=*}=$(openssl rand -hex 32)" ;;
    *=replace-with-*|*=Replace-Me-*) echo "${line%%=*}=Mp$(openssl rand -hex 11)" ;;
    *)                               echo "$line" ;;
  esac
done < docker/.env.example > docker/.env
)
grep -ic '=replace' docker/.env    # phải in 0
```

File này chứa mật khẩu và đã được Git bỏ qua. Không commit, không gửi cho người khác.

Khai báo hai lệnh tắt. Terminal mới thì khai báo lại:

```bash
dc() { docker compose -f docker/docker-compose.yml "$@"; }
af() { dc exec -T airflow-scheduler airflow "$@"; }
```

## 2. Dựng container

Image Airflow lấy Spark từ image `spark-master`, nên phải dựng image đó trước:

```bash
dc build spark-master
dc build
dc up -d
dc ps -a
```

Đợi tới khi 12 service `healthy`. Bảy service sau chỉ chạy một lần, trạng thái đúng là `Exited (0)`: `mc`, `postgres-accounts`, `catalog-migrate`, `catalog-setup`, `sftp-data-init`, `airflow-init`, `source-seed`. `source-seed` chạy lâu nhất vì nó sinh cả năm giao dịch.

| Giao diện | Địa chỉ mặc định |
|---|---|
| Airflow | http://localhost:8084, tài khoản `AIRFLOW_ADMIN_USER` và `AIRFLOW_ADMIN_PASSWORD` trong `docker/.env` |
| Trino | http://localhost:8085 |
| Spark master | http://localhost:8080 |
| MinIO console | http://localhost:9001 |

## 3. Kiểm tra dữ liệu nguồn

Dữ liệu nguồn tự sinh ở bước 2: giao dịch và hai file SFTP mỗi ngày từ 01/01 tới **ngày cắt 30/11/2026**, danh mục ở trạng thái cuối ngày cắt.

```bash
dc logs source-seed | tail -5
```

Đợi dòng `Đã seed 334 ngày (2026-01-01 → 2026-11-30) và 668 file SFTP`. Nguồn có 3.976.919 giao dịch, 2.776 merchant và 11.294 cửa hàng.

Seed chạy trong một transaction. Hỏng giữa chừng thì nguồn vẫn rỗng, chạy lại `dc up -d` là được.

## 4. Tạo bảng và nạp hai ngày cuối

Bước này tạo bảng Iceberg, chụp danh mục ở ngày cắt và chạy trọn pipeline cho 29 – 30/11. Chạy **từng DAG một**, đợi DAG trước `success` rồi mới sang DAG sau:

```bash
af dags unpause ops_create_tables_dag
af dags trigger ops_create_tables_dag
af dags list-runs ops_create_tables_dag
```

```bash
af dags unpause bronze_core_dag
af dags trigger bronze_core_dag --conf '{"cob_dt":"2026-11-30"}'
af dags list-runs bronze_core_dag
```

```bash
af dags unpause batch_window_dag
af dags trigger batch_window_dag --conf '{"start":"2026-11-29","end":"2026-11-30","snapshot":"2026-11-30","bootstrap":true}'
af dags list-runs batch_window_dag
```

`list-runs` in trạng thái hiện tại, gọi lại tới khi thấy `success`. Có thể theo dõi trên giao diện Airflow. `failed` thì mở log của task đỏ rồi xem [sự cố thường gặp](operations.md#sự-cố-thường-gặp).

`batch_window_dag` tự tạo các view trong `lakehouse.serving` và đối chiếu với nguồn. Muốn xem dashboard ngay với hai ngày dữ liệu thì sang bước 7, nạp lịch sử sau cũng được.

## 5. Nạp lịch sử

Không bật thêm DAG nào trong lúc này. Chọn `START`, rồi chạy cả khối trong cùng một terminal:

```bash
START=2026-01-01    # cả năm; dùng 2026-10-01 để chỉ nạp 61 ngày
END=2026-11-30
etl() {
  dc exec -T -w /opt/project airflow-scheduler /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --driver-memory 512m \
    --conf spark.ui.enabled=false --conf spark.sql.codegen.cache.maxEntries=16 \
    "/opt/project/code_etl/ops/$1" "${@:2}"
}

# Bronze, Silver và báo cáo ngày, mỗi chặng tối đa 7 ngày
d=$START
while [[ ! $d > $END ]]; do
  e=$(date -d "$d + 6 days" +%F); extra=()
  [[ $e < $END ]] || { e=$END; extra=(--cutoff-tail); }
  etl history_chunk.py --start "$d" --end "$e" --snapshot "$END" "${extra[@]}" || { echo "DỪNG ở chặng $d"; break; }
  d=$(date -d "$e + 1 day" +%F)
done
```

Vòng lặp dừng ngay ở chặng lỗi. Sửa nguyên nhân, đặt `START` bằng ngày vừa in ra rồi chạy lại vòng lặp: chạy lại một chặng không nhân đôi dữ liệu.

Khi vòng đầu đã chạy hết, đặt lại `START` như lúc đầu và tính các báo cáo tuần, tháng cùng Merchant 360:

```bash
# Báo cáo theo kỳ, mỗi chặng nằm trọn trong một tuần
d=$START
while [[ ! $d > $END ]]; do
  e=$(date -d "$d + $((7 - $(date -d "$d" +%u))) days" +%F); extra=()
  [[ $e < $END ]] || { e=$END; extra=(--mart); }
  etl refresh_periods.py --start "$d" --end "$e" "${extra[@]}" || { echo "DỪNG ở chặng $d"; break; }
  d=$(date -d "$e + 1 day" +%F)
done
```

Vì sao nạp theo hai vòng, và cách nạp bằng DAG để học, xem [chạy từng DAG](runbooks/dag_by_dag.md).

## 6. Kiểm tra số liệu

Đếm số ngày đã có trong Gold, phải ra `334` (hoặc `61`):

```bash
dc exec -T trino trino --user analyst --execute \
  "SELECT min(txn_date), max(txn_date), count(DISTINCT txn_date) FROM lakehouse.gold.rpt_store_daily"
```

Đối chiếu tháng 11 với nguồn. Đạt khi lệnh thoát mã 0 và file kết quả có `"passed": true`:

```bash
dc exec -T -w /opt/project airflow-scheduler python -m code_etl.ops.acceptance \
  --as-of 2026-11-30 --output /opt/project/artifacts/p4/acceptance.json
```

Với 61 ngày, cổng này đã đạt 24/24 từ clone sạch. Nó chỉ dùng được khi dữ liệu dừng đúng ngày cuối tháng, nên chạy trước khi nạp tháng 12.

Truy vấn mẫu cho từng câu hỏi nghiệp vụ nằm ở [`sql/trino/`](../sql/trino).

## 7. Mở dashboard

Tạo view độ mới dữ liệu, cài thư viện, rồi tạo tài khoản đầu tiên. Lệnh cuối hỏi mật khẩu, tối thiểu 12 ký tự:

```bash
dc exec -T trino trino --user p4-quality < ddl/trino/dashboard_views.sql
python3.11 -m venv .venv
.venv/bin/python -m pip install -r dashboard/requirements.txt
(cd frontend && npm ci)
.venv/bin/python -m dashboard.auth add TEN --role operator
```

```bash
./start.sh dashboard
```

Mở [Tổng quan](http://127.0.0.1:8092/overview) và đăng nhập. Lần đầu mất thêm thời gian build giao diện. Ctrl+C để dừng dashboard, container vẫn chạy.

- **Đổi `TRINO_PORT`** thì đặt thêm `DASHBOARD_TRINO_URL=http://127.0.0.1:CỔNG` trước lệnh `./start.sh`.
- **Chỉ demo trên máy mình**, không cần tài khoản: `MP_DASHBOARD_LOGIN=0 ./start.sh dashboard`.
- **CDC và giám sát là phần tùy chọn**, có hướng dẫn riêng: [CDC](../tools/cdc/README.md), [giám sát](../tools/monitoring/README.md).
- **Trang Phân tích merchant chưa có dữ liệu** trên bản cài mới. Công cụ tạo Insights chưa chạy được từ clone mới kể từ khi nâng lên Airflow 3.4, xem [giới hạn hiện tại](../tools/insights/README.md#run-the-pipeline).

## Bước tiếp theo

- Chạy tiếp các ngày sau 30/11: [`daily_pipeline_dag`](operations.md#pipeline-hằng-ngày).
- Tắt và mở lại stack: [tắt service](operations.md#tắt-và-mở-lại).
- Truy vấn bằng DBeaver: [kết nối](operations.md#kết-nối-bằng-dbeaver).
- Dựng một bản thứ hai để thử mà không đụng bản này: [stack cô lập](runbooks/isolated_stack.md).
