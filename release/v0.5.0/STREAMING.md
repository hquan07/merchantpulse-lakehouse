# P1-B · Thử nghiệm streaming liên tục

Ngày 20/12/2026. Nhánh `codex/p1-b-continuous-streaming` dựa trên `ed4d3ff`.
Trạng thái hiện tại là **đã nghiệm thu đường thử nghiệm có giới hạn**. Các điều
kiện đưa vào đường dashboard mặc định còn được liệt kê ở cuối tài liệu.

## Thử nghiệm ban đầu trên prefix Kafka

P10 sử dụng Spark Structured Streaming 3.5 với Iceberg 1.4.3, một partition và
trigger 30 giây. `p10_demo._publish` tạm khóa generator, đối soát nguồn với Kafka,
Bronze, state, Silver và checkpoint, rồi chạy một Spark process khác để publish.
P1-B thêm tùy chọn `experimental_publish` vào consumer hiện có. Sau commit Silver,
consumer đọc snapshot Bronze/Silver cố định, parse lại raw source envelopes và
replay một prefix Kafka đầy đủ. Chỉ khi hai tập dữ liệu khớp mới overwrite nguyên
tử bảng `realtime.payment_dashboard_experimental` chứa cả ba cửa sổ 5/15/60 phút.

Bảng thử nghiệm có prefix offset, snapshot Bronze/Silver và batch ID trên từng
hàng. `P1B_PUBLICATION` ghi snapshot serving cùng các mốc thời gian. Cutoff đầu
của mỗi batch được lưu bền trong checkpoint volume và dùng lại khi retry. Thao
tác publish có thể hoàn thành trước checkpoint acknowledgement; retry cùng batch
phải tái tạo cùng ba tổng hợp tại cùng cutoff. Đây là idempotency của dữ liệu
công bố trong bộ fixture, với một writer và một partition.

```mermaid
flowchart LR
  P[PostgreSQL sandbox] --> D[Debezium]
  D --> K[Kafka partition 0]
  K --> B[Bronze CDC snapshot]
  B --> S[Ordered state and Silver snapshot]
  B --> R[Raw source prefix replay]
  S --> R
  R --> A[Bounded reference aggregates]
  A --> E[Experimental serving snapshot]
```

## Hợp đồng và giới hạn

- Nguồn test rỗng tại cutover `no_data`. Key là `txn_id`; op c/u/d và tombstone.
  Before cần cho delete, after cần cho insert/update. Amount là Decimal(18,2),
  VND, timezone UTC trong bước đối soát và aggregate.
- Receipt schema version 1. Envelope dùng hợp đồng schema-enabled P7 hiện có.
  Extra field tương thích được parser hiện có xử lý, thay đổi bắt buộc/type/nghĩa
  không hợp lệ bị giữ trong raw Bronze và làm batch thất bại trước publish.
- Chỉ nhận LSN từ boundary trở lên, bao gồm bằng boundary. Phiên bản mỗi key
  chọn bằng LSN rồi offset. Delete giữ ordering state, tombstone không hồi sinh
  row đã xóa. Topic UUID/checkpoint identity dùng kiểm tra có sẵn của P8.
- Prefix `[0,end_offset)` phải đầy đủ, duy nhất và đúng partition. Giới hạn 500
  offsets tính cả lịch sử; vượt giới hạn làm đường thử nghiệm dừng và cần điều
  tra. Không có đổi offset hay bỏ qua khoảng thiếu.
- Receipt gắn Bronze và Silver snapshot đúng phiên bản để reader có thể đọc lại
  dù writer đã đi tiếp. Đối soát cuối nguồn trực tiếp được thực hiện sau khi
  producer hữu hạn hoàn tất; trong khi chạy dùng raw WAL envelopes theo prefix.
- Các update amount/status/event time được phản ánh bằng state mới tại cutoff,
  loại bỏ đóng góp cũ. Giao dịch ngoài cửa sổ 60 phút vẫn ở Bronze/Silver và chỉ
  không đóng góp vào tổng hợp hiện tại. Future event chưa đóng góp trước event
  time. Late data không bị drop khỏi state theo watermark.
- `source_watermark_at` của bảng thử nghiệm có giá trị cutoff quan sát prefix.
  Receipt luôn ghi `source_caught_up_to_wall_clock=false`. Nó không xác nhận đã
  nhận hết mọi transaction nguồn commit trước thời điểm đó. Bảng này chưa được
  nối vào view/API hiện tại. Khi idle, publication không tự heartbeat hay dịch
  chuyển cutoff, reader cần thể hiện tuổi prefix và trạng thái stale.
- Aggregate hiện recompute toàn bộ prefix hữu hạn bằng logic P10 đã kiểm chứng.
  Đây là reference để đo và đối chiếu khi triển khai incremental aggregation.

## Chạy lại trên sandbox mới

Dùng checkout sạch của base để chạy P9 init, sau đó áp dụng đúng thay đổi P1-B và
lưu hash các file trong candidate manifest trước khi chạy code mới. P9 init yêu
cầu sạch nhằm niêm phong tài nguyên; không tạo commit để vượt kiểm tra này.
Session đặt dưới `artifacts/p9/`, namespace project mới có tiền tố P9.

```bash
python3.11 -m tools.cdc.demo init \
  --session artifacts/p9/p1b/session.json --project merchantpulse_p9_demo_p1b
# Áp dụng candidate P1-B và lưu manifest file ở thời điểm này.
python3.11 -m tools.cdc.demo start --session artifacts/p9/p1b/session.json
python3.11 -m tools.cdc.accept_live_snapshot --session artifacts/p9/p1b/session.json
python3.11 -m tools.cdc.accept_live_retry \
  --session artifacts/p9/p1b/session.json --scenario cutoff_retry
python3.11 -m tools.cdc.demo stop --session artifacts/p9/p1b/session.json
```

`accept_live_snapshot` chỉ nhận session mới có nguồn payment rỗng. Nó dùng generator
hiện có với finite budget, rate interval và token ownership. Sáu chu kỳ lần lượt
5/5/5/10/10/10 insert, nghỉ ít nhất 11 giây, đồng thời update/delete đúng ID test.
Không thay đổi guard để tăng tải. `p1b_inspect.py` chạy bằng `Demo.spark` đọc lại
snapshot serving đầu tiên để so với SQL độc lập trên snapshot Silver/cutoff đó.
Sau đó chạy `python3.11 -m tools.cdc.live_snapshot_latency --evidence-dir <session-folder>`.
Retry acceptance cố ý lỗi sau commit experimental và trước checkpoint ack,
rồi khởi động lại cùng checkpoint. Công cụ giữ nguyên dữ liệu và volume.

## Kết quả đo

| Phép đo | Kết quả |
|---|---|
| P10 đối chứng, một lần publish gồm generate + audit + Spark projection | 67,862 giây, 5 insert, nguồn tạm khóa trong audit |
| Đường Spark đang chạy | 4 publication trong khi producer tiếp tục ghi |
| Nguồn active test | 45 insert trong 59,763 giây, trung bình 0,753 insert/giây |
| Tải theo chu kỳ | 5 insert/11 giây rồi burst 10 insert/11 giây, trong guard demo |
| Marker nguồn đến serving, cận trên | n=45; p50 28,1524 s; p95/p99 34,1038 s |
| Marker nguồn đến serving, cận dưới | n=45; p50 27,1248 s; p95/p99 33,3960 s |
| Độ rộng khoảng bracket commit proxy | p50 0,7077 s; p95 1,0829 s |
| Debezium source timestamp đến Kafka timestamp | n=45; p50 0,466 s; p95 0,578 s |
| Kafka timestamp đến Bronze ingest timestamp | n=45; p50 19,090 s; p95 27,2245 s |
| Audit + experimental publish trong callback | n=4; p50 920 ms; p95 2.090 ms |
| Marker chưa thấy trong prefix serving | 0/45 |
| Đối soát cuối active-source test | 53 offsets, 49 rows, raw Kafka/Bronze hash và source/Silver khớp |
| Ba cửa sổ tại snapshot active test | SQL độc lập khớp count, amount, success, failed |

Các thời điểm commit nguồn thật, commit Bronze/Silver chính xác, API và browser
chưa được đo. Bracket nguồn là trước và sau lời gọi generator. Kafka timestamp,
Bronze ingest timestamp và Debezium source timestamp là các proxy đã nêu. Các
process Docker dùng clock cùng host; chưa đo skew với host ngoài. Percentile dùng
nearest rank trên fixture hữu hạn. Đối chứng chỉ có một mẫu và có chi phí Spark
startup nên chưa đủ để quy đổi thành phần trăm cải thiện steady-state.

Mẫu tài nguyên khi audit/retry gồm consumer khoảng 660 MiB, Spark audit khoảng
588 MiB, Connect 487 MiB, Kafka 427 MiB, Iceberg REST 231 MiB, MinIO 143 MiB và
hai PostgreSQL tổng 71 MiB. Đây là một mẫu ngắn trong sandbox, có tổng RSS khoảng
2,6 GiB. Các limit và image được giữ trong Compose manifest của session.

Bài thử crash sau publication trên code cuối cùng đã chạy lại batch 7 với
63 offsets và 59 rows. Cutoff được giữ nguyên và cả ba cửa sổ giống nhau trước
và sau retry. Checkpoint query identity giữ nguyên, không có Bronze duplicate.
165 host tests có 163 PASS và 2 SKIP theo điều kiện môi trường, trong đó sáu test
prefix/cutoff mới đều đạt. Ruff và diff check đạt. Fingerprint 4 bảng Core và
18 bảng Silver/Gold khớp baseline P1-A. Sandbox đã dừng, volume/checkpoint
được giữ lại. Overview API và Next.js gốc đều trả HTTP 200 sau kiểm thử.

## Đường đối soát qua API và Next.js

Phiên thứ hai chạy trên sandbox mới, dùng consumer P8 mặc định và một publisher
Spark riêng. Tùy chọn `--p1b` giới hạn view phục vụ ở project tiền tố
`merchantpulse_p9_demo_p1blive`, Trino loopback 28485. P10 thông thường dùng 28085.

1. Một câu SQL PostgreSQL lấy dữ liệu, `pg_current_snapshot()` và
   `statement_timestamp()` trong cùng statement. Thời gian bắt đầu câu lệnh
   là cận dưới của thời điểm lấy snapshot. Chỉ số này đo độ cũ của lần quan sát
   nguồn đã đối soát. Transaction đang mở có thể commit sau lần quan sát.
2. Publisher đọc offset đã commit, ghim hai snapshot Iceberg Bronze và Silver,
   kiểm tra liên tục offset từ 0 rồi parse lại raw envelopes. Tất cả các trường
   nguồn trong hợp đồng phải khớp với Silver và một snapshot PostgreSQL đang chờ.
   Publisher chọn snapshot mới nhất khớp và kiểm tra lại checkpoint trước khi ghi.
   Snapshot có cùng nội dung sau nhiều thay đổi chỉ chứng minh tương đương trạng
   thái. Lịch sử Kafka được đối chiếu độc lập khi kết thúc bài test.
3. Mỗi cửa sổ giữ đóng góp theo khóa giao dịch. Publisher trừ đóng góp cũ, cộng
   đóng góp mới và loại sự kiện hết hạn khi cutoff tiến lên. Trạng thái được lưu
   trên volume checkpoint, liên kết query ID và cutover. Kết quả phải khớp với
   phép tính lại độc lập trước khi ghi. Bucket biểu đồ và analytics vẫn được
   tính lại trên tập hữu hạn. Đường này vẫn đọc lại prefix để audit.
4. Một lệnh overwrite Iceberg công bố cả ba cửa sổ và metadata. View chỉ đọc
   của Trino phục vụ API Flask và Next.js có sẵn. Hàng đợi tối đa 64 snapshot.
   Nếu chưa khớp, publisher giữ bản đã công bố. Khi nguồn idle, observer có thể
   tiếp tục lấy snapshot 10 giây/lần để đẩy cutoff và hết hạn giao dịch. Nếu
   observer dừng, tuổi dữ liệu tiếp tục tăng. Phiên này đặt ngưỡng stale 75 giây.

### Tái hiện

Từ checkout đã chuẩn bị như phần trên, dùng namespace mới. Các lệnh dài chạy ở
terminal riêng. Chờ consumer có metadata checkpoint, sau đó chờ worker tạo bảng
`p1b_verified` trước khi tạo view. Trino batch hiện có chỉ phục vụ các truy vấn
đọc của trang Overview. Phiên Next.js cần dependencies cài sẵn và Chromium Playwright.

```bash
session=artifacts/p9/live/session.json
python3.11 -m tools.cdc.demo init --session "$session" --project merchantpulse_p9_demo_p1blive_new
python3.11 -m tools.cdc.demo start --session "$session"
python3.11 -m tools.cdc.live_snapshot --session "$session" --action prepare
python3.11 -m tools.cdc.live_snapshot --session "$session" --action worker
python3.11 -m tools.cdc.realtime_views --session "$session" --p1b
DASHBOARD_REALTIME_TRINO_URL=http://127.0.0.1:28485 DASHBOARD_REALTIME_STALE_AFTER_SECONDS=75 \
  python -m flask --app dashboard.app run --host 127.0.0.1 --port 28490
(cd frontend && API_INTERNAL_URL=http://127.0.0.1:28490 node_modules/.bin/next dev --webpack -H 127.0.0.1 -p 28492)
node tools/cdc/live_snapshot_browser.cjs artifacts/browser.jsonl
python3.11 -m tools.cdc.live_snapshot --session "$session" --action backlog --cycles 17 > artifacts/backlog.jsonl
python3.11 -m tools.cdc.live_snapshot --session "$session" --prefix steady --cycles 8 > artifacts/source.log
python3.11 -m tools.cdc.accept_live_parity --session "$session"
python3.11 -m tools.cdc.live_snapshot_report artifacts --prefix steady --output artifacts/live-report.json
```

Đợi ít nhất 75 giây và một chu kỳ refresh để thấy stale khi producer đã kết thúc.
Để quan sát nguồn idle dài hơn, chạy `--action observe` sau khi producer nhả lock.
Dừng observer và worker bằng `--action stop-worker`. Dừng Flask/Next riêng bằng
Ctrl+C, dừng container Trino đúng project và chạy `demo stop` với cùng session.
Chỉ dùng một producer cho phép đo insert-only, với tổng số dòng nằm trong guard.

### Kết quả end-to-end ngày 20/12/2026

8 lần gọi generator gồm 4 đợt 5 dòng và 4 đợt 10 dòng, nghỉ 20 giây giữa các đợt.
60 dòng trong khoảng 149 giây tương ứng 0,4033 dòng/giây. Lag lấy mẫu từ broker
và progress Spark có đỉnh 20 offsets rồi về 0. Trace cuối kiểm tra 60 offsets,
60 giao dịch, hash raw Kafka/Bronze, checkpoint và Silver. Hai lần SQL PostgreSQL
đều khớp API tại cùng cutoff với series và analytics hợp lệ.

| Mốc | 5 phút | 15 phút | 60 phút |
|---|---:|---:|---:|
| Sau khi bắt kịp | 60 / 14.858.290,44 | 60 / 14.858.290,44 | 60 / 14.858.290,44 |
| Sau idle và cập nhật cutoff | 55 / 13.812.128,60 | 60 / 14.858.290,44 | 60 / 14.858.290,44 |

Mỗi ô ghi số PAYMENT và tổng VND gồm cả FAILED. API chuyển sang stale lúc
14:45:12 UTC, trình duyệt hiện “Đang cũ” lúc 14:45:14 UTC và giữ 60 giao dịch.
Sau lần lấy snapshot mới, API trở lại fresh. Các giao dịch hết hạn rời cửa sổ
5 phút khi Kafka vẫn ở offset 60.

| Từ trước lời gọi generator | n | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| Đến API | 8 | 38,10 s | 105,16 s | 105,16 s |
| Đến trình duyệt | 8 | 41,31 s | 108,63 s | 108,63 s |

Bài đo gồm thời gian khởi động và một lần đổi worker sang bản có hàng đợi khi
nguồn đang chạy. API được lấy mẫu khoảng 1,5 giây/lần cộng thời gian truy vấn,
Next.js tự làm mới mỗi 15 giây. Phép đo lấy lần đầu thấy số tích lũy đạt hoặc
vượt số dòng của từng đợt insert. UI hiện trực tiếp 3 trong 8 mốc (30, 40, 60).
5 mốc còn lại được gộp vào snapshot sau. Không thiếu dòng trong đối soát cuối.
Tổng tiền từng snapshot được kiểm tra lại bằng giá trị xác định của generator.
Cỡ mẫu nhỏ và thời gian khởi động ảnh hưởng mạnh tới đuôi phân phối.

[Lần đo trước, theo từng đợt phát có tạm dừng nguồn](evidence/p1-b.json) được giữ để so sánh.
[Timeline và kết quả đối soát](evidence/p1-b-live.json) lưu các lần đọc nguồn,
Kafka timestamp cuối prefix, commit Bronze/Silver/serving và thời điểm quan sát
API/UI. Bộ kiểm thử gồm 164 host test đạt, 2 skip và 6 test Spark P4 đạt.

### Phạm vi áp dụng

Đây là đường tùy chọn cho sandbox một partition, tối đa 500 offsets từ cutover.
Kết quả hiện có bao phủ tải ổn định và burst hữu hạn, cùng idle, stale và retry.
Chưa có soak nhiều giờ, benchmark steady-state lặp lại hay chứng minh đa partition.
Khi tăng partition cần dừng writer tại biên đã đối soát, lưu vector offset theo
partition và topic ID, giữ định tuyến theo key, khởi tạo checkpoint mới rồi đối
chiếu song song trước khi chuyển reader. Đường P10 hiện có tiếp tục làm mặc định.
