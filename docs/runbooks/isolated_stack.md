# Chạy MerchantPulse trên máy local

Chạy lệnh Bash từ thư mục gốc của đúng checkout. **Chọn một luồng** theo dữ liệu đang có. Các mục bên dưới không phải một chuỗi lệnh chạy từ đầu đến cuối.

| Nhu cầu | Bắt đầu tại | Tác động |
|---|---|---|
| Mở báo cáo trên dữ liệu đã nạp | [A. Baseline](#a-baseline) | Dùng lại container và volume cũ |
| Chạy Flask và Next.js | [B. Dashboard](#b-dashboard) | Chạy trên host, chỉ đọc báo cáo |
| Thử nghiệm từ checkout sạch | [C. Batch mới](#c-batch-mới) | Tạo project và seed dữ liệu mới |
| Phát năm payment thử nghiệm | [D. CDC cô lập](#d-cdc-cô-lập) | Ghi trong phiên P9/P10 mới |
| Xem hoặc tạo kết quả ML | [E. Insights](#e-insights) | Xem qua API hoặc chạy job có ghi |

[Danh sách dịch vụ và cổng](../services.md) · [Kiến trúc](../../release/v0.3.0/ARCHITECTURE.md) · [Phạm vi nghiệm thu](../../release/v0.3.0/README.md)

## Trước khi chạy

Dùng Linux (P9 đọc `/proc/meminfo`), Docker Compose v2, Git, Python 3.11, curl và Bash. Frontend dùng Node 24.12.0, npm 11.6.2. Cài mới và cold build cần mạng. Kiểm tra máy, cổng, checkout và các project khác trước khi chọn luồng.

```bash
git status -sb
git rev-parse HEAD
docker compose version
docker compose ls -a
docker ps --format '{{.Names}}  {{.Status}}  {{.Ports}}'
free -h
df -h .
ss -ltn
python3.11 --version
node --version
npm --version
```

Batch đầy đủ có tổng giới hạn container thường trực khoảng 12,33 GiB theo [ngân sách P6](../../release/v0.1.0/README.md), chưa gồm tải khởi tạo, hệ điều hành và trình duyệt. Trước mỗi đợt nạp, dừng nếu RAM khả dụng dưới 3 GiB hoặc đĩa trống dưới 30 GiB. Đây là ngưỡng dừng, chưa đủ để kết luận có thể khởi động cả stack. Không dừng project khác để lấy cổng hoặc RAM.

## A. Baseline

Dành cho project `merchantpulse_lakehouse` đã có Gold và serving views. Không thay thế `docker/.env` của nó bằng file mẫu. Nếu thiếu cấu hình hoặc chưa xác nhận được volume, dừng ở bước kiểm kê.

```bash
mp=(docker compose -p merchantpulse_lakehouse --env-file docker/.env -f docker/docker-compose.yml)
"${mp[@]}" config --services
"${mp[@]}" ps -a
docker volume ls --filter label=com.docker.compose.project=merchantpulse_lakehouse
```

Đối chiếu tên project, mount và cổng với lần chạy trước. Nếu bốn dịch vụ đọc đã healthy, chuyển thẳng sang kiểm tra bên dưới. Nếu các container cũ đang dừng, **chỉ chạy các dòng tương ứng**. Dùng `start` để tránh tạo lại container. Chờ PostgreSQL và MinIO healthy trước khi mở REST, rồi chờ REST trước Trino.

```bash
"${mp[@]}" start postgres minio
"${mp[@]}" start iceberg-rest
"${mp[@]}" start trino
```

Không cần bật scheduler, Spark, source-seed hay Kafka để đọc Gold đã có. Xem P9 nếu cần [kiểm tra thêm nguồn và Spark](../../tools/cdc/README.md#p9-batchdashboard-baseline). Lấy cổng host thực tế thay vì giả định file mẫu khớp máy.

```bash
mp_port() { "${mp[@]}" port "$1" "$2" | awk -F: 'NR==1 {print $NF}'; }
"${mp[@]}" ps
"${mp[@]}" exec -T postgres pg_isready
curl -fsS "http://127.0.0.1:$(mp_port minio 9000)/minio/health/live" -o /dev/null -w '%{http_code}\n'
curl -fsS "http://127.0.0.1:$(mp_port iceberg-rest 8181)/v1/config" -o /dev/null -w '%{http_code}\n'
export DASHBOARD_TRINO_URL="http://127.0.0.1:$(mp_port trino 8080)"
curl -fsS "$DASHBOARD_TRINO_URL/v1/info" | python3.11 -c 'import json,sys; print("starting =",json.load(sys.stdin)["starting"])'
```

Đợi `accepting connections`, hai mã 200 và `starting = False`. Đây mới là kiểm tra hạ tầng. Kiểm tra báo cáo ở B mới xác nhận đọc được dữ liệu. Khi kết thúc, chỉ dùng `"${mp[@]}" stop tên-dịch-vụ` với dịch vụ chính bạn vừa mở và không còn ai dùng. Giữ nguyên mọi volume.

## B. Dashboard

Nếu API và UI đã hoạt động, chuyển tới bước kiểm tra ở terminal 3. Nếu cần khởi động, bảo đảm 8090 và 8092 trống. Dùng một checkout riêng cho giao diện nếu P6 còn cần kiểm tra Git sạch vì Next.js có thể tạo hoặc cập nhật file. Cài dependency lần đầu trong checkout riêng, không chạy `npm ci` trên thư mục đang phục vụ Next.js.

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r dashboard/requirements.txt
.venv/bin/python -m pip check
(cd frontend && npm ci)
```

**Terminal 1** dùng shell đã đặt `DASHBOARD_TRINO_URL` ở A. Với batch mới ở C, đặt URL theo cổng Trino của phiên. Chỉ thêm ba biến ở D trước khi khởi động Flask nếu cần kết nối CDC riêng.

```bash
: "${DASHBOARD_TRINO_URL:?Cần URL Trino batch đã kiểm tra}"
.venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 8090
```

**Terminal 2** chạy bản production trong `.next-production`. Chờ build xong và Next báo sẵn sàng. Nếu đổi cổng API, giữ cùng upstream lúc build và chạy.

```bash
cd frontend
API_INTERNAL_URL=http://127.0.0.1:8090 npm run serve
```

**Terminal 3** kiểm tra cả Flask và proxy Next.js. Ngày minh họa thuộc baseline tháng 11. Thay bằng khoảng đã nạp nếu khác.

```bash
curl -fsS http://127.0.0.1:8090/api/metadata | python3.11 -c 'import json,sys; print(list(json.load(sys.stdin)))'
curl -fsS 'http://127.0.0.1:8092/api/dashboard/overview?start=2026-11-01&end=2026-11-30' | python3.11 -c 'import json,sys; d=json.load(sys.stdin); print(d["count"],d["coverage"],list(d["summary"]))'
```

Mở [Tổng quan](http://127.0.0.1:8092/overview). Kiểm tra kỳ, coverage, dữ liệu và trạng thái nguồn. `200` kèm coverage thiếu chỉ xác nhận báo cáo một phần. Dừng từng tiến trình vừa mở bằng Ctrl+C. Xem [hướng dẫn frontend](../../frontend/README.md) để chạy development và kiểm thử.

## C. Batch mới

**Chỉ dùng clone sạch, commit đã chọn và project chưa có tài nguyên.** Giữ cùng terminal và biến `MP_P6_SESSION`. Không dùng `docker/.env` baseline. Nếu có lệnh thất bại, dừng tại đó và kiểm tra log. Không chạy lại bootstrap trên cùng metadata.

```bash
git status --porcelain
export MP_P6_SESSION="$(mktemp -d /tmp/merchantpulse-p6.XXXXXX)"
python3.11 tools/acceptance/isolated_stack.py init --project "mp_p6_$(date +%s)" --port-offset 30000
python3.11 tools/acceptance/isolated_stack.py inventory.log config --services
cat "$MP_P6_SESSION/evidence/isolation.json"
```

`init` chỉ tạo cấu hình phiên. Lưu đường dẫn phiên để dùng lại. Xác nhận mạng, volume, tag image và cổng loopback riêng. Với offset 30000, Trino dùng 38085. Đổi offset khi cổng bị chiếm. Chỉ sau khi xác nhận cô lập mới build và khởi động. **Lệnh up kích hoạt source-seed** và có thể tải image lần đầu.

```bash
python3.11 tools/acceptance/isolated_stack.py build_spark.log build --no-cache spark-master
python3.11 tools/acceptance/isolated_stack.py build_batch.log build --no-cache airflow-scheduler minio mc sftp trino
python3.11 tools/acceptance/isolated_stack.py startup.log up -d --no-build
python3.11 tools/acceptance/wait_ready.py
python3.11 tools/acceptance/capture_source.py source_seed_baseline.json
```

Chờ tối đa 15 phút ở bước readiness. Cần 11 service healthy và 4 job khởi tạo thoát mã 0. Xem `evidence/readiness.json` trong thư mục phiên. Khi đạt, kiểm tra cửa sổ 29–30/11/2026, chạy lặp và đối chiếu fingerprint.

```bash
python3.11 tools/acceptance/pipeline.py bootstrap
python3.11 tools/acceptance/pipeline.py retry
python3.11 tools/acceptance/verify_windows.py
```

Đọc `evidence/windows_summary.json`. Seed có lịch sử nguồn dài hơn cửa sổ ETL. Để kiểm tra đủ 61 ngày, tiếp tục theo [các bước history và dashboard parity của P6](../../release/v0.1.0/README.md#manual-reproduction-from-a-clean-clone) trong **chính phiên này**, bỏ qua phần init đã chạy. Parity cài metadata view trong catalog cô lập và cần venv Flask. Không kết luận parity đủ 61 ngày chỉ từ hai ngày bootstrap.

Sau khi có serving views, đặt `export DASHBOARD_TRINO_URL=http://127.0.0.1:38085` cho B nếu đúng cổng trong phiên. Nếu cổng UI bận, dùng [cặp cổng riêng](../services.md#đổi-cổng-dashboard). Chỉ khi mọi task đã kết thúc mới dừng project thử nghiệm bằng `python3.11 tools/acceptance/isolated_stack.py stop.log stop`. Giữ session và volume.

## D. CDC cô lập

Nếu đã có session P10, giữ nguyên clone và session của nó. Kiểm tra bằng `python3.11 -m tools.cdc.p9_demo status --session "$SESSION"` với đường dẫn session thật. Không chạy init hoặc provision lại. Nếu chỉ xem snapshot đã công bố, chuyển thẳng tới cấu hình Flask.

**Phiên mới có ghi** cần checkout sạch riêng, Docker còn tài nguyên và cổng 28085 trống. Kiểm tra các image trong [inventory](../services.md) và [thủ tục P9](../../tools/cdc/README.md#p9-demo-streaming-cô-lập). Không dùng lệnh probe P9 trước provision vì P10 yêu cầu nguồn rỗng.

```bash
PROJECT="merchantpulse_p9_demo_p0_$(date +%s)"
SESSION="artifacts/p9/$PROJECT/session.json"
python3.11 -m tools.cdc.p9_demo init --project "$PROJECT" --session "$SESSION"
python3.11 -m tools.cdc.p9_demo start --session "$SESSION"
python3.11 -m tools.cdc.p10_demo provision --session "$SESSION"
python3.11 -m tools.cdc.p10_demo serving --session "$SESSION"
python3.11 -m tools.cdc.p10_demo generate --session "$SESSION" --run-id p0_batch_001 --count 5
python3.11 -m tools.cdc.p10_demo publish --session "$SESSION"
curl -fsS http://127.0.0.1:28085/v1/info
```

Chờ `starting=false` trên Trino, sau đó chạy riêng bước cài view.

```bash
python3.11 -m tools.cdc.p10_trino --session "$SESSION"
```

Lệnh cuối cài view trên Trino cô lập và kiểm tra ba cửa sổ. Khi thử lại cùng lô, giữ nguyên run ID và count. Không tự tăng hạn mức. Đây là phiên một lô, xem [P10](../../tools/cdc/REALTIME.md) nếu cần danh mục nhiều merchant hoặc phát theo chu kỳ.

**Cấu hình Flask** trong terminal 1 của B, giữ URL Trino batch. Nếu Flask đã chạy, chỉ khởi động lại tiến trình mình quản lý hoặc dùng cặp cổng riêng.

```bash
export DASHBOARD_REALTIME_TRINO_URL=http://127.0.0.1:28085
export DASHBOARD_REALTIME_SOURCE_LABEL='Demo CDC cô lập'
export DASHBOARD_REALTIME_STALE_AFTER_SECONDS=180
```

Sau khi chạy B, kiểm tra panel và analytics. Chờ một chu kỳ 15 giây nếu đã bật tự làm mới trên UI.

```bash
for endpoint in realtime realtime/analytics; do
  curl -fsS "http://127.0.0.1:8092/api/dashboard/$endpoint?window_minutes=15" |
    python3.11 -c 'import json,sys; d=json.load(sys.stdin); print(d["status"],d.get("source_watermark_at"))'
done
```

`stale` có thể đúng khi publisher đã dừng. Polling không tự phát giao dịch. Khi kết thúc phiên mới, tạm dừng phát, chờ trace khớp rồi dừng riêng Trino và stack của session đó. Kiểm tra tên project trong session trước khi dừng. Không dùng các lệnh này với phiên người khác đang chạy.

```bash
python3.11 -m tools.cdc.p10_demo pause --session "$SESSION"
python3.11 -m tools.cdc.p9_demo trace --session "$SESSION" &&
  python3.11 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1]))["project"] != sys.argv[2])' "$SESSION" "${PROJECT:?Thiếu project P10}" &&
  docker stop "$PROJECT-trino-1" &&
  python3.11 -m tools.cdc.p9_demo stop --session "$SESSION"
```

## E. Insights

**Xem dữ liệu đã công bố** qua [Phân tích merchant](http://127.0.0.1:8092/insights) hoặc kiểm tra metadata. Không cần chạy model để xem báo cáo.

```bash
curl -fsS http://127.0.0.1:8090/api/insights/metadata |
  python3.11 -c 'import json,sys; d=json.load(sys.stdin); print(d["status"],d.get("data_date"),d.get("run_id"))'
```

`historical` là run lịch sử khớp đầu vào đã kiểm tra. `stale` báo đầu vào đã thay đổi. `unavailable` yêu cầu kiểm tra view và run đang active. Không suy ra tình trạng scheduler từ kết quả API.

**Kiểm thử model offline** trong môi trường Python riêng, không kích hoạt publish.

```bash
python3.11 -m venv .insights-local/venv
.insights-local/venv/bin/python -m pip install -r tools/insights/requirements.lock
.insights-local/venv/bin/python -m unittest discover -s tests -p test_insights_models.py -v
```

**Chạy pipeline có ghi** là thao tác riêng. [Launcher](../../tools/insights/airflow_launcher.py) dùng container cố định `merchantpulse_lakehouse-iceberg-rest-1`, host network và mặc định image `mp-v020-airflow:rc`. SQLite chỉ tách metadata Airflow. Đổi checkout hoặc đặt `MP_P6_SESSION` không chuyển đích ghi Insights sang P6.

Chỉ dùng `tools/insights/run_airflow.sh` theo [runbook ML](../../tools/insights/README.md#run-the-pipeline) trên máy demo dành riêng đã xác minh đúng catalog, MinIO, Trino, 61 ngày đầu vào và cho phép publish. Nếu dùng chung máy với baseline cần giữ nguyên, dừng ở bước offline. Job giới hạn 2 CPU, 1.536 MiB, tự kết thúc sau hai lần chạy DAG kiểm thử. Kiểm tra `INSIGHTS_AIRFLOW_ACCEPTANCE_PASSED`, run ID và số dòng. Đây là kiểm tra `dag.test()`, chưa xác nhận scheduler nhận Dataset thật.
