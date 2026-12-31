# V1 · Nghiệm thu và demo MerchantPulse

> **v1.0.0 chưa phát hành.** Trang này là hồ sơ của lần kiểm tra 21/12/2026 trên 61 ngày dữ liệu. Tình trạng mới nhất ở [STATUS](STATUS.md). Cài dự án theo [hướng dẫn cài đặt](../../docs/how_to_run.md).

Xem [lần kiểm tra tiếp theo F1–F8](final/README.md) cho kết quả cài mới, CDC đến trình duyệt và slide. Phần dưới giữ nguyên mốc kiểm tra V1 ban đầu.

**Đạt một phần · 21/12/2026 · Chưa phát hành.** Trong 61 ngày, 880.503 khoản thanh toán thành công tạo 325.184.120.000 VND doanh thu trước hoàn tiền. Đã đối chiếu từng ngày từ Core đến bảng phục vụ dashboard. CDC chạy trong sandbox riêng. Chưa đo lại đường truyền từ nguồn CDC mới đến trình duyệt trên cùng ứng viên.

MODE IMPLEMENT · SCOPE V1 · nhánh `codex/v1-acceptance`. Ứng dụng từ clean clone `020e3c8df18ac0635a5464f56405490744c2688f`. Công cụ đối soát và test bổ sung ở PR V1, không thay đổi mã ứng dụng. Dữ liệu synthetic, một máy Docker, Python 3.11, Spark 3.5, Next.js 16.5.1. Thời gian nghiệp vụ theo Asia/Ho_Chi_Minh. So sánh khoảng thời gian trong từng phép đo riêng.

```mermaid
flowchart LR
  Core[Core và Switch] --> B[Bronze Iceberg]
  B --> S[Silver và đối soát POS]
  S --> G[Gold theo ngày và kỳ]
  G --> I[Insights đã công bố]
  G --> T[Trino serving views]
  I --> T
  T --> A[Flask]
  A <--> W[(SQLite hồ sơ)]
  A --> N[Next.js]
  P[Core sandbox] --> D[Debezium và Kafka]
  D --> K[Spark Streaming và Iceberg]
  K --> E[Cửa sổ CDC thử nghiệm]
  E -. cấu hình riêng .-> A
  M[Collector] --> R[Prometheus]
  R --> H[Alertmanager và Grafana]
```

## Ma trận nghiệm thu

| Yêu cầu | Thành phần và phép kiểm | Bằng chứng | Kết quả và giới hạn |
|---|---|---|---|
| Mở lại hệ thống | [start.sh](../../tools/START.md) trên 29290/29292 đã sẵn sàng | [D1](evidence/d1-live.json) | PASS gọi lặp. Build production mới, tái sử dụng dependencies. Chưa cold install hoặc bật mọi nhóm cùng lúc |
| Batch độc lập | Container riêng 2 GiB, driver 768 MiB, p9_baseline_check, 6 test P4 trong container offline | [Spark toàn bảng](evidence/batch.json) | PASS Spark đọc toàn Silver 920.963 dòng, 920.963 ID. Kỳ báo cáo bên dưới loại 69 dòng ngoài kỳ. SKIP backfill mới để giữ baseline |
| Tổng tiền và checksum | Core ↔ Silver từ 01/10 đến 30/11/2026, đối chiếu Gold theo ngày | [SHA-256 và snapshot](evidence/v1daily.json) | PASS 920.894 giao dịch, 339.567.408.000 VND tổng amount. Gold khớp doanh thu, số payment thành công và 4.181.957.000 VND hoàn thành công. Hash trên bộ số kiểm soát từng ngày, không kiểm từng byte giao dịch |
| Chất lượng | 11 quy tắc và so sánh baseline trước/sau | [Kiểm tra](evidence/checks.json) | PASS 0 partition cách ly, 434 POS_EXCEPTION và 702 PRE_HISTORY mức cảnh báo. 4 bảng nguồn và lịch sử snapshot 18 bảng không đổi |
| Dashboard | check_dashboard, Flask + Trino thật, Next production + Chromium | [Đối chiếu](evidence/checks.json) · [4 kích thước](evidence/d1-live.json) | PASS 266/266 kiểm tra. Batch đủ 61 ngày, Insights historical, CDC unavailable trên API này |
| D2 | workflow-live, SQLite riêng | [Lịch sử](evidence/checks.json) · [Ảnh](evidence/workflow.png) | PASS 4 mục lịch sử, xung đột hai tab, tải lại, 30 hồ sơ theo ngưỡng. [Quy tắc chạy thủ công](../../frontend/ALERT_WORKFLOW.md) |
| Insights | insights-model-live và quality.trace | [Run](evidence/checks.json) · [Lineage](evidence/trace.json) | PASS 3 biểu đồ, CSV, validation và holdout. Hai truy vấn truy vết khớp trong 10,269 giây. Run lịch sử thiếu quality_attempt, không gán ngược lần kiểm mới |
| CDC mới | p1b_acceptance và SQL độc lập theo snapshot | [Cửa sổ và latency](evidence/cdc.json) | PASS 45/45 marker, 49 dòng cuối, Kafka end 53, lag cuối 0. Cửa sổ 5/15/60 phút lần lượt 48/49/49. Một partition, 0,7127 insert/giây. Chưa xác minh tới UI trên V1 |
| Monitoring | Inject rồi bỏ lỗi qua fixture, Prometheus và Alertmanager riêng | [Timeline](evidence/timeline.json) | PASS 3/3 cảnh báo sau 50,09 giây, hết sau 14,06–14,07 giây. Grafana health OK. Một lần thử, chưa có SLA |
| Dữ liệu thiếu, export thay snapshot, Insights cũ | Flask test client và Playwright mock độc lập | [API](evidence/fixtures.json) · [UI](evidence/browser-ms.json) | PASS 59/61 ngày trả partial, CSV trả 503 không tải file, Insights stale sau 2,036 giây. UI lần lượt 169/104/423 ms từ mở hộp thoại, bấm xuất và điều hướng. Một mẫu mỗi tình huống, không cộng hai bộ thời gian |

## Chạy và kiểm tra lại

Trên máy đã có dữ liệu, xem [nhóm dịch vụ](../../tools/START.md). Máy mới xem [cài đặt và chạy](../../docs/how_to_run.md). Kích hoạt Python có dependencies dashboard, dùng Docker với Core mặc định và Trino đã có serving views. Từ gốc repo chạy như sau.

```bash
./start.sh status
./start.sh --dry-run
./start.sh
```

Mở [Tổng quan](http://127.0.0.1:8092/overview). Nếu phiên cũ đang nghe cổng, kiểm tra phiên bản trước khi demo. Script có thể dùng lại dịch vụ cũ. Dùng checkout riêng và đổi cả MP_API_PORT và MP_WEB_PORT khi cần chạy song song.

```bash
out=$(mktemp -d)
python -m tools.cdc.baseline_fingerprint "$out/before.json"
python -m tools.cdc.baseline_snapshot
python -m tools.acceptance.check_daily_totals
python -m tools.quality.gate 2026-10-01 2026-11-30 --output "$out/quality"
python -m tools.acceptance.check_dashboard --output "$out/parity.json"
python -m tools.quality.trace
python -m tools.acceptance.check_api_failures
python -m tools.cdc.baseline_fingerprint "$out/after.json" "$out/before.json"
```

Frontend đã qua 42 unit test và 42 kịch bản Playwright mock trong 58,2 giây cho bộ E2E. Thời gian UI ở bảng trên lấy từ lượt riêng trước khi chạy cả bộ. Với frontend dùng bản build production trỏ vào cổng mock trống, chạy `npm run test:e2e` trong frontend. Tách phiên thật khỏi mock. Các script live trong frontend/tests dùng Flask, Trino và Next thật. Chỉ chạy workflow-live với MP_CASE_DB mới và độc lập vì bài thử có ghi hồ sơ.

## Demo mentor trong 12 phút

Chuẩn bị trước trên clone sạch có image P9, Docker và đủ RAM. Chỉ dùng namespace mới. Chờ start xong trước khi bấm giờ. Nếu thiếu tài nguyên dùng ảnh và JSON trong ma trận.

```bash
session="artifacts/p9/mentor_$(date +%s)/session.json"
python -m tools.cdc.demo init --session "$session" &&
python -m tools.cdc.demo start --session "$session"
```

1. **0–2 phút** · Hỏi doanh thu trước hoàn tiền là bao nhiêu. Chọn 01/10–30/11, mở [Tổng quan](evidence/overview-1440.png), so số payment thành công với tổng giao dịch. Mở [độ mới trên mobile](evidence/freshness-360.png).
2. **2–4 phút** · Mở POS, chọn AMOUNT_MISMATCH, tra merchant và ngày tương ứng trong Merchant 360. Chạy `python -m tools.quality.trace` để minh họa một mẫu POS và một mẫu doanh thu do SQL chọn độc lập. Đọc run ID và snapshot trước khi so Gold, Silver, Bronze.
3. **4–7 phút** · Chạy `python -m tools.cdc.accept_live_snapshot --session "$session"` một lần trên sandbox rỗng. Quan sát marker, offset và lag. Trong lúc Spark chạy, giải thích Gold chốt theo ngày còn CDC dùng cửa sổ trượt trên nguồn riêng. Nếu chạy lâu dùng [kết quả lưu](evidence/cdc.json).
4. **7–10 phút** · Vào Insights → Cảnh báo, mở bằng chứng, giao người xử lý, ghi chú rồi tải lại. Dùng DB demo riêng. Xem trước ngưỡng doanh thu, kiểm tra số ngày ảnh hưởng trước khi lưu. So baseline với mô hình tại màn hình đánh giá.
5. **10–12 phút** · Minh họa thiếu coverage trên timeline, kiểm tra ngày, filter, trạng thái dữ liệu, run và snapshot trước khi kết luận KPI sai. Đọc kết quả CDC sau khi lệnh hoàn tất. Dừng đúng phiên bằng `python -m tools.cdc.demo stop --session "$session"`.

## Năm câu hỏi phỏng vấn

- **Retry có ghi trùng không?** Trong [P1-B](../v0.5.0/STREAMING.md), giữ cutoff theo batch trong checkpoint, kiểm prefix Kafka rồi ghi đè nguyên tử 3 cửa sổ. Retry cùng đầu vào phải cho cùng tổng. Giới hạn một writer, một partition. V1 không chạy lại lỗi giữa publish và checkpoint.
- **Chứng minh nguồn khớp dashboard thế nào?** So từng ngày bằng Decimal, khóa khoảng ngày và snapshot, kiểm 61 bộ tổng, rồi đối chiếu 266 điều kiện API với SQL. Phân biệt 339,567 tỷ tổng amount và 325,184 tỷ doanh thu.
- **Độ trễ đến dashboard bao nhiêu?** V1 đo cận trên từ trước lời gọi generator tới serving, p50 31,99 giây và p95 44,13 giây trên 45 marker. [P1-B trước đây](../v0.5.0/STREAMING.md) đo 8 đợt đến trình duyệt, p50 41,31 giây và p95 108,63 giây, có gộp mốc khi refresh. Hai lần chạy khác nhau.
- **Tăng tải nghẽn ở đâu?** [Benchmark P2-C](../v0.8.0/BENCHMARK.md) cho thấy Silver MERGE có median lớn nhất, từ 9,111 lên 46,366 giây khi tăng 1 lên 10 triệu dòng, 3 lượt mỗi mức. Cần kiểm lại plan và shuffle trên workload thực.
- **Mất bao lâu để tìm lỗi KPI?** Ba cảnh báo phát hiện sau khoảng 50 giây. Hai mẫu truy vết SQL hoàn thành trong 10,269 giây. Chưa đo thời gian con người xác định nguyên nhân và xử lý.

## Bàn giao và checklist

- [x] [Kiến trúc](../v0.3.0/ARCHITECTURE.md), [từ điển và chất lượng](../v0.6.0/DATA_QUALITY.md), [monitoring](../../tools/monitoring/README.md), [changelog](../../CHANGELOG.md).
- [x] [Báo cáo mô hình](../../tools/insights/COMPLETION.md). Giữ baseline có giải thích. Precision@20 trung bình 7 scenario synthetic của baseline/Isolation Forest/Autoencoder là 0,9143/0,8929/0,7429. ETS doanh thu WAPE holdout 1,865% so với seasonal naïve 2,806%. V1 không train lại, không suy diễn khả năng phát hiện gian lận.
- [x] Đã dừng sandbox CDC, monitoring và hai tiến trình dashboard V1. Giữ volume, checkpoint và DB thử riêng. Không đổi dịch vụ ban đầu.
- [ ] Trước phát hành cần chạy lại CDC → API → browser cùng ứng viên, kiểm tra cài mới và đánh giá backfill ở môi trường độc lập đủ RAM. Lịch sử dài hơn 61 ngày chưa nghiệm thu. Chưa tag, chưa chuyển main.

**Xử lý sự cố.** Nếu thiếu container, đối chiếu project và [cổng](../../docs/services.md) trước khi chạy. Khi CDC unavailable, kiểm tra Trino sandbox, view và ngưỡng freshness theo [P1-B](../v0.5.0/STREAMING.md). Nếu export bị từ chối, chờ snapshot ổn định rồi tải lại. Với Insights stale, kiểm tra source_matches và run đang active. Khi hồ sơ trả 409, giữ ghi chú, tải lại phiên bản rồi áp dụng thay đổi.

## Tóm tắt CV

- Xây dựng lakehouse thanh toán synthetic trên một máy bằng Spark, Iceberg và Trino, đối soát 920.894 giao dịch trong 61 ngày.
- Kiểm tra 266 điều kiện dashboard với SQL, truy vết doanh thu và chênh lệch POS tới Bronze.
- Thử nghiệm CDC bằng Debezium, Kafka và Spark Structured Streaming, xác minh 45/45 marker tới serving và 3 cửa sổ thời gian.
- Đo 3 cảnh báo qua Prometheus và Alertmanager trong môi trường cô lập, chưa kiểm chứng HA hoặc SLA sản xuất.
