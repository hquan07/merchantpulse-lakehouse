# P0.03 · Kiểm tra tích hợp ngày 20/12/2026

**Đạt trong phạm vi dữ liệu đã nạp. Chưa đủ điều kiện phát hành v0.3.0.**
Ứng dụng tại `bef32a7` được clone riêng. Python 3.11, Node 24.12.0, npm 11.6.2.
Cài dependency Flask từ requirements và frontend bằng `npm ci`, build Next production.
Dùng Flask 8096 và Next 28092 với Trino hiện có tại 8085 và 28085.
Không bật lại nguồn CDC hoặc chạy scheduler của baseline.

[Bằng chứng tổng hợp](evidence/p0-03.json) · [Quickstart](../../docs/runbooks/isolated_stack.md) · [Kiến trúc](ARCHITECTURE.md)

## Kết quả đo

| Kiểm tra | Điều kiện | Quan sát | Kết quả |
|---|---|---|---|
| Core → Bronze → Silver | Khớp số dòng và amount theo ngày giao dịch giờ Việt Nam, loại và trạng thái | 183 nhóm trong 61 ngày, 0 nhóm lệch ở mỗi tầng | PASS |
| Core → Gold | Khớp số thanh toán thành công, thất bại, số hoàn thành công, doanh thu, tiền hoàn và doanh thu ròng | 0 ngày lệch, 01/10–30/11/2026 | PASS |
| Trino → Flask | So SQL riêng với API, gồm POS, khu vực, Merchant 360, trạng thái rỗng | 266/266 kiểm tra đạt qua Flask test client | PASS |
| Trino → Flask → Next | Trình duyệt thật, giao diện không tràn ngang, không lỗi JS trên bộ ảnh | 7 route ở 1440 và 390 px, 14 ảnh local | PASS |
| CDC đã công bố | Panel và analytics cùng mốc, count và amount khớp, đủ bucket | 5/20/85 giao dịch ở cửa sổ 5/15/60 phút, cả ba stale | PASS đối chiếu snapshot cũ |
| PostgreSQL P10 | Ghi nguyên tử, retry không trùng, giới hạn và token | 2 test trước đây bị skip đều đạt trên fixture PostgreSQL 15 riêng | PASS |
| ML readiness | Lịch liên tục, đủ coverage, snapshot ổn định, grain duy nhất, Silver khớp Gold | 5/5 điều kiện đạt | PASS |
| Chấm điểm offline | So với run công bố trên cùng fingerprint | Model, alerts, daily signals, segments, forecasts trùng checksum | PASS |
| Insights API và UI | Run, filter và biểu đồ đúng phạm vi | 168 ô heatmap, 20 chuỗi dự báo, peer, phóng to và tải CSV đạt | PASS |
| Dữ liệu giữ lại | So hai lần đo quanh đợt kiểm tra bổ sung | 4 bảng Core và lịch sử snapshot của 18 bảng Silver/Gold không đổi | PASS |

Nguồn có **920.894 giao dịch, tổng amount 339.567.408.000 VND**. Doanh thu PAYMENT thành công là **325.184.120.000 VND**. Đối soát theo nhóm không chứng minh từng ID duy nhất ở mọi tầng.

Snapshot CDC được công bố lúc **00:34:45 ngày 19/12/2026** theo giờ Việt Nam. Trạng thái stale được hiển thị đúng. Chưa đo tốc độ nhận sự kiện mới. Test PostgreSQL dùng DDL nguồn của repo và hàm provision P10 trên database tạm, mạng Docker none, dữ liệu tmpfs. Hai test này không đi qua Kafka.

Đã chạy readiness, features, train, evaluate, score với môi trường ML riêng, không gọi publish. Khác biệt trong evaluation chỉ gồm thời gian train/inference của hai seed và peak RSS. Không dùng checksum evaluation để kết luận mô hình thay đổi. [Publisher](../../tools/insights/publish.py) tính run ID từ các file có cả thông tin đo hiệu năng. Phải kiểm tra riêng retry cùng bộ artifact và huấn luyện lại từ đầu. Hai test fixture mới xác minh trạng thái stale khi thay đổi Gold hoặc fingerprint nguồn.

## Chạy lại phần chỉ đọc

Từ thư mục gốc, dùng dashboard của [quickstart](../../docs/runbooks/isolated_stack.md) với Flask trên 8096, build và chạy Next với `API_INTERNAL_URL=http://127.0.0.1:8096` trên 28092. Chỉ định hai Trino như trên và ngưỡng CDC 180 giây. Script payment dùng đúng container `merchantpulse_lakehouse-postgres-core-1` và Trino 8085. Xác minh đích trước khi chạy. Các lệnh sau ghi kết quả vào thư mục local mới.

```bash
mkdir -p artifacts
export OUT="$(mktemp -d "$PWD/artifacts/p003.XXXXXX")"
export DASHBOARD_TRINO_URL=http://127.0.0.1:8085
.venv/bin/python -m tools.acceptance.check_payments --output "$OUT/payments.json"
.venv/bin/python -m tools.acceptance.check_dashboard --output "$OUT/parity.json"
.venv/bin/python -m tools.insights.readiness --output "$OUT/readiness.json"
.venv/bin/python -m tools.insights.verify_runtime --output "$OUT/insights.json"
```

Kiểm tra `passed` trong file parity. Chạy browser khi projection ổn định để tránh đọc hai lần publish khác nhau. Cần Chromium của Playwright. Test P10 so doanh thu tháng 11 với baseline cố định. Bộ ảnh dùng dữ liệu synthetic và lưu ngoài Git.

```bash
cd frontend
export INSIGHTS_BASE_URL=http://127.0.0.1:28092
export INSIGHTS_EVIDENCE="$OUT" P10_EVIDENCE="$OUT"
node tests/insights-complete-live.mjs
P10_REQUIRE_BATCH=1 node tests/realtime-live.mjs
node tests/batch-cdc-live.mjs
```

## Điều kiện còn mở tại thời điểm kết thúc P0.03

Xem [nghiệm thu P0.04](INTEGRATION.md) để biết kết quả xử lý các mục dưới đây.

| Trạng thái | Việc phải làm trước khi đề xuất release |
|---|---|
| BLOCKED tài nguyên | Dựng stack batch riêng, kiểm tra Oracle, SFTP, Bronze, POS và Gold trên cùng cửa sổ, không bật streaming hoặc ML. Máy còn khoảng 6 GiB RAM khả dụng khi kiểm tra, thấp hơn ngân sách batch đầy đủ. |
| BLOCKED phiên CDC | Cổng 28085 đang thuộc P10 cũ. Dùng host riêng hoặc phiên được phép, kiểm tra insert, update, delete, tombstone, duplicate, late event và idle qua Kafka đến browser. Đo lại Gold trước và sau. |
| BLOCKED đích ghi ML | Tách đích ghi khỏi baseline trước khi chạy publish → verify hai lần, kiểm tra số dòng, activation và run ID. Không gọi launcher trỏ tới catalog hiện có. |
| SKIP scheduler | Xác minh Airflow Scheduler cô lập chỉ tạo đúng run sau khi đủ ba Gold Dataset, giữ nguyên trạng thái DAG của baseline. |

Chạy lại các bước bắt buộc trên cùng commit ứng viên sau khi xử lý các mục này. Không dùng kết quả P0.03 thay cho nghiệm thu bản phát hành.
