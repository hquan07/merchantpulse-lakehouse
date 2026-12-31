# Stack cô lập

Dựng một bản thứ hai của hệ thống để thử batch, CDC hoặc Insights mà không đụng tới bản đang dùng. Mỗi phiên có project, mạng, volume và cổng riêng.

Cài dự án lần đầu thì dùng [cài đặt và chạy](../how_to_run.md). Mở lại bản đã có thì dùng [`./start.sh`](../../tools/START.md).

| Nhu cầu | Phần |
|---|---|
| Nạp batch trong project mới | [Batch](#batch) |
| Phát vài payment qua Kafka, Debezium | [CDC](#cdc) |
| Thử hoặc chạy lại mô hình | [Insights](#insights) |

## Trước khi chạy

Máy cần như [phần chuẩn bị của tài liệu cài đặt](../how_to_run.md#chuẩn-bị-máy). Kiểm tra checkout, cổng, RAM và các project khác:

```bash
git status -sb
docker compose ls -a
docker ps --format '{{.Names}}  {{.Status}}  {{.Ports}}'
free -h
df -h .
ss -ltn
```

Batch đầy đủ có tổng trần container 13,66 GiB, chưa gồm tải khởi tạo, hệ điều hành và trình duyệt. Dừng nếu RAM khả dụng dưới 3 GiB hoặc đĩa trống dưới 30 GiB trước mỗi đợt nạp. Không dừng project khác để lấy cổng hoặc RAM.

## Batch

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

Chờ tối đa 15 phút ở bước readiness. Cần 12 service healthy và 7 job khởi tạo thoát mã 0. Xem `evidence/readiness.json` trong thư mục phiên. Khi đạt, kiểm tra cửa sổ 29–30/11/2026, chạy lặp và đối chiếu fingerprint.

```bash
python3.11 tools/acceptance/pipeline.py bootstrap
python3.11 tools/acceptance/pipeline.py retry
python3.11 tools/acceptance/verify_windows.py
```

Đọc `evidence/windows_summary.json`. Seed có lịch sử nguồn dài hơn cửa sổ ETL. Để nạp và đối chiếu đủ 61 ngày, chạy tiếp trong **chính phiên này**. Lệnh cuối cần `.venv` của dashboard và tự cài view độ mới trong catalog của phiên:

```bash
python3.11 tools/acceptance/history.py load
python3.11 tools/acceptance/history.py replay
python3.11 tools/acceptance/dashboard_checks.py parity
```

Mở dashboard của phiên bằng [cặp cổng riêng](../services.md#đổi-cổng-dashboard). Chỉ khi mọi task đã kết thúc mới dừng project thử nghiệm bằng `python3.11 tools/acceptance/isolated_stack.py stop.log stop`. Giữ session và volume.

## CDC

Nếu đã có session P10, giữ nguyên clone và session của nó. Kiểm tra bằng `python3.11 -m tools.cdc.demo status --session "$SESSION"` với đường dẫn session thật. Không chạy init hoặc provision lại. Nếu chỉ xem snapshot đã công bố, chuyển thẳng tới cấu hình Flask.

**Phiên mới có ghi** cần checkout sạch riêng, Docker còn tài nguyên và cổng 28085 trống. Kiểm tra các image trong [inventory](../services.md) và [thủ tục P9](../../tools/cdc/README.md#p9-demo-streaming-cô-lập). Không dùng lệnh probe P9 trước provision vì P10 yêu cầu nguồn rỗng.

```bash
PROJECT="merchantpulse_p9_demo_p0_$(date +%s)"
SESSION="artifacts/p9/$PROJECT/session.json"
python3.11 -m tools.cdc.demo init --project "$PROJECT" --session "$SESSION"
python3.11 -m tools.cdc.demo start --session "$SESSION"
python3.11 -m tools.cdc.realtime provision --session "$SESSION"
python3.11 -m tools.cdc.realtime serving --session "$SESSION"
python3.11 -m tools.cdc.realtime generate --session "$SESSION" --run-id p0_batch_001 --count 5
python3.11 -m tools.cdc.realtime publish --session "$SESSION"
curl -fsS http://127.0.0.1:28085/v1/info
```

Chờ `starting=false` trên Trino, sau đó chạy riêng bước cài view.

```bash
python3.11 -m tools.cdc.realtime_views --session "$SESSION"
```

Lệnh cuối cài view trên Trino cô lập và kiểm tra ba cửa sổ. Khi thử lại cùng lô, giữ nguyên run ID và count. Không tự tăng hạn mức. Đây là phiên một lô, xem [P10](../../tools/cdc/REALTIME.md) nếu cần danh mục nhiều merchant hoặc phát theo chu kỳ.

**Nối vào dashboard.** Đặt ba biến sau rồi chạy `./start.sh dashboard`, giữ nguyên URL Trino batch. Dashboard đang chạy thì dùng `./restart.sh dashboard` hoặc [cặp cổng riêng](../services.md#đổi-cổng-dashboard).

```bash
export DASHBOARD_REALTIME_TRINO_URL=http://127.0.0.1:28085
export DASHBOARD_REALTIME_SOURCE_LABEL='Demo CDC cô lập'
export DASHBOARD_REALTIME_STALE_AFTER_SECONDS=180
```

Sau khi dashboard chạy, kiểm tra panel và analytics. Chờ một chu kỳ 15 giây nếu đã bật tự làm mới trên UI.

```bash
for endpoint in realtime realtime/analytics; do
  curl -fsS "http://127.0.0.1:8092/api/dashboard/$endpoint?window_minutes=15" |
    python3.11 -c 'import json,sys; d=json.load(sys.stdin); print(d["status"],d.get("source_watermark_at"))'
done
```

`stale` có thể đúng khi publisher đã dừng. Polling không tự phát giao dịch. Khi kết thúc phiên mới, tạm dừng phát, chờ trace khớp rồi dừng riêng Trino và stack của session đó. Kiểm tra tên project trong session trước khi dừng. Không dùng các lệnh này với phiên người khác đang chạy.

```bash
python3.11 -m tools.cdc.realtime pause --session "$SESSION"
python3.11 -m tools.cdc.demo trace --session "$SESSION" &&
  python3.11 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1]))["project"] != sys.argv[2])' "$SESSION" "${PROJECT:?Thiếu project P10}" &&
  docker stop "$PROJECT-trino-1" &&
  python3.11 -m tools.cdc.demo stop --session "$SESSION"
```

## Insights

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

**Chạy pipeline có ghi** là thao tác riêng. [Launcher](../../tools/insights/airflow_launcher.py) dùng container cố định `merchantpulse_lakehouse-iceberg-rest-1`, host network và mặc định image `mp-v020-airflow:rc`. Từ khi nâng lên Airflow 3.4, launcher **chưa chạy được từ clone mới**; xem [giới hạn hiện tại](../../tools/insights/README.md#run-the-pipeline). SQLite chỉ tách metadata Airflow. Đổi checkout hoặc đặt `MP_P6_SESSION` không chuyển đích ghi Insights sang P6.

Chỉ dùng `tools/insights/run_airflow.sh` theo [runbook ML](../../tools/insights/README.md#run-the-pipeline) trên máy demo dành riêng đã xác minh đúng catalog, MinIO, Trino, 61 ngày đầu vào và cho phép publish. Nếu dùng chung máy với baseline cần giữ nguyên, dừng ở bước offline. Job giới hạn 2 CPU, 1.536 MiB, tự kết thúc sau hai lần chạy DAG kiểm thử. Kiểm tra `INSIGHTS_AIRFLOW_ACCEPTANCE_PASSED`, run ID và số dòng. Đây là kiểm tra `dag.test()`, chưa xác nhận scheduler nhận Dataset thật.
