# P2-C · Benchmark và tối ưu dashboard

Đo ngày 21/12/2026 theo Asia/Ho_Chi_Minh, base `75eb88c`. Hai thay đổi áp dụng vào dashboard là đọc CSV theo lô lớn hơn và bỏ một lần sao chép khi cache hit. Các thử nghiệm bố trí file và join chỉ chạy trong container dùng một lần.

## Cách chạy lại

Từ gốc repo, dùng Python 3.11 có dependencies dashboard, Docker cục bộ với cgroup v2, image Spark có sẵn và Trino 8085 đã có các view batch và Insights. Kiểm tra dung lượng filesystem Docker theo lệnh dưới đây. Không chạy scale nếu nó khác filesystem đang kiểm tra ở thư mục làm việc hoặc không đủ chỗ.

```bash
free -h
df -h .
docker run --rm --network none --entrypoint df merchant-spark:3.5.0-py311 -h /tmp
out=$(mktemp -d)
python -m tools.benchmark.scale 1 --output "$out"
python -m tools.benchmark.scale 10 --output "$out"
python -m tools.benchmark.serving "$out/serving.json"
python -m tools.benchmark.cache_hit
python -m tools.benchmark.inventory > "$out/inventory.json"
python -m tools.acceptance.check_dashboard --output "$out/parity-local.json"
docker run --rm --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 \
  --cpus 2 --memory 3g --memory-swap 3g -v "$PWD/tools/benchmark/layout.py:/tmp/layout.py:ro" \
  --entrypoint /opt/spark/bin/spark-submit merchant-spark:3.5.0-py311 \
  --master 'local[2]' --driver-memory 1152m /tmp/layout.py
```

Giữ log và parity-local ngoài Git. Để đo đồng thời, chạy serving ở terminal thứ hai trong lúc scale 10 chạy và dùng đường dẫn kết quả mới. Chạy mỗi phép đo API trong process mới. Cache hit dùng cùng fixture và script, so sánh với dashboard/cache.py tại base. Benchmark dừng ở lỗi đầu tiên, không tổng hợp kết quả thiếu. p50/p95/p99 dùng nearest rank khi có ít nhất 100 mẫu. Thời gian tính bằng ms, throughput là lượt hoàn tất/giây theo đồng hồ thực.

## Điều kiện

- Host i5-12500H, 16 CPU khả dụng, 22 GiB RAM tổng, khoảng 8,6 GiB khả dụng lúc đầu, 158 GiB đĩa trống. Spark 3.5.0, Iceberg 1.4.3, local[2] trong JVM driver 1152 MiB, 8 shuffle partitions, 2 CPU và 3 GiB cả container, không swap bổ sung. Mỗi trial chỉ gắn file Python read-only, không mạng, Hadoop catalog trong thư mục tạm ở lớp ghi riêng. Không dùng MinIO hoặc catalog thật.
- Bắt đầu khi còn ít nhất 6 GiB RAM. Dừng nếu dưới 3 GiB, dưới 20 GiB đĩa hoặc vượt 900 giây. Chỉ tăng mức khi báo cáo trước đạt và memory.peak không quá 90% giới hạn. Dự toán thận trọng 512 byte/dòng × 6 cho dữ liệu, ba bản ghi lịch sử, retry và shuffle, cộng 20 GiB dự phòng. Mức 1/10/50/100 triệu lần lượt cần khoảng 22,9/48,6/163,1/306,1 GiB. Không chạy 50 và 100 triệu trên máy này. Đây là ngân sách trước thử nghiệm, không phải dung lượng đo được.
- Fixture Spark seed 712, id duy nhất, bảy partition ngày, 10.000 merchant, 32 MCC, một merchant chiếm khoảng 20%, REFUND khoảng 1,5%, FAILED khoảng 3% số còn lại, cờ late khoảng 0,5%. Dùng hash xác định, tiền DECIMAL(18,2). Cờ late chỉ mô phỏng phân bố. Đây là workload vật lý rút gọn, không đo vận chuyển sự kiện trễ hay chạy toàn DAG Oracle, SFTP, Airflow. Dữ liệu dashboard là lịch sử riêng tháng 11 thuộc baseline 61 ngày.
- Trino 481 single-node, container 1.800 MiB, query.max-memory-per-node 512 MiB, image merchant-trino:481-v0.2.0 (ed8b8a7df66a). Flask test client gọi Trino thật, pool 4 worker SQL, tải hỗn hợp 2 client, burst 4 yêu cầu giống nhau. Cold là lần đầu mỗi route trong process, giữ nguyên cache Trino, OS và dịch vụ khác. Không tính browser, Next.js hoặc mạng người dùng.
- [SQL và generator](../../tools/benchmark/spark_trial.py) ghi plan trước mỗi biến thể. [Workload API](../../tools/benchmark/serving.py) dùng SQL thực của dashboard. Để xem plan export, lấy SQL từ `queries._build("merchant", queries.parse("merchant", {"mcc_code":"5812"}), page_size=25)["rows"]` rồi chạy EXPLAIN trong Trino CLI với user merchantpulse_dashboard. Plan trước thay đổi có TopN 25, ScanFilter theo period_type và period_start, join dim_merchant và kiểm kỳ qua rpt_merchant_period. Phân vùng đã được lọc. Chi phí lặp join và TopN tăng theo số trang.

## Tối ưu giữ lại

- CSV dùng 500 dòng/lượt trong giới hạn client Trino thay vì 25. UI vẫn phân trang 25. Kiểm tra snapshot đầu/cuối, lọc, thứ tự, NULL khi thiếu coverage, tiền chính xác và escape CSV giữ nguyên. Cho phép đúng 50.000 dòng bằng cách kiểm tra thêm một trang, từ 50.001 trả lỗi.
- Cache hit trả đối tượng nội bộ cho SingleFlight sao chép riêng sau khi nhả khóa. Mỗi caller vẫn có bản độc lập. [Trước](evidence/cache-original.json) và [sau](evidence/cache-new.json) trên 500 lượt × 500 dòng lồng nhau có NULL, median 2,886 → 1,517 ms, giảm 47,4%. Đây là microbenchmark. TTL, token snapshot, gộp request và hành vi khi lỗi không đổi.

## Retention chỉ đọc

[Inventory](evidence/inventory.json) đếm 10 bảng, 169 snapshot, 547 file hiện hành, 51.487.671 byte và 539 partition. Với giả định 7 ngày và luôn giữ 3 bản mới nhất mỗi bảng, 139 snapshot ngoài cửa sổ. Không thấy truy vấn Trino khác trong phạm vi quan sát ở hai đầu. Chưa xác minh reader ngoài Trino hoặc mọi reference lịch sử. Không coi 139 bản này là có thể xóa. Không liệt kê object mồ côi, expire snapshot hoặc xóa file. Bản ghi thời gian là tuổi snapshot, không phải tuổi từng object.

## Kết quả Spark

[1 triệu](evidence/spark-1m.json) và [10 triệu](evidence/spark-10m.json) gồm số mẫu, plan, snapshot, checksum, min/max và thời gian từng lần. Lượt đầu ghi vào bảng rỗng, hai lượt sau ghi đè hoặc MERGE cập nhật toàn bộ cùng khóa. Không diễn giải khác biệt này là hiệu ứng cache thuần. Mức 10 triệu có giai đoạn chạy đồng thời với API và kiểm tra parity.

| Workload | 1 triệu, median [min–max] ms | 10 triệu, median [min–max] ms | Số mẫu mỗi mức |
|---|---:|---:|---:|
| Ingest một ngày | 729 [481–2.236] | 1.902 [1.866–5.405] | 3 |
| Backfill bảy ngày | 1.552 [1.049–1.724] | 7.473 [6.446–7.709] | 3 |
| Silver MERGE | 9.111 [3.608–15.024] | 46.366 [16.012–56.649] | 3 |
| Gold refresh | 2.030 [1.857–2.201] | 3.721 [2.409–4.376] | 3 |

| Thử nghiệm 10 triệu, median 3 lượt sau lần đầu | Trước (ms) | Sau (ms) | Thay đổi | Kiểm chứng |
|---|---:|---:|---:|---|
| Điều kiện ngày trong SUM → WHERE | 730 | 555 | −24,1% | Cùng tổng, plan lọc d=6 |
| Sort merge → bật AQE | 11.508 | 7.179 | −37,6% | Cùng 32 nhóm MCC |
| AQE → broadcast giới hạn 1 MiB | 7.179 | 2.214 | −69,2% | Cùng tổng và count |
| AQE → gộp merchant trước join, tắt broadcast như đối chứng | 7.179 | 1.614 | −77,5% | Cùng kết quả cả merchant chiếm 20% |

[File sizing](evidence/layout.json) trên một triệu dòng Parquet độc lập, 32 → 2 file, 8.445.961 → 7.110.282 byte. Median bốn lượt đọc sau warm-up giảm từ 1.007 xuống 504 ms. Tổng tiền, số dòng và checksum khớp. Không compact Iceberg thật. Các biến thể chạy tuần tự, có thể hưởng lợi từ JVM warm-up. Không áp dụng gộp trước join vào SCD2 vì phải giữ ngữ nghĩa as-was.

**Nút thắt đầu tiên là Silver MERGE** khi phát lại toàn bộ bảng. Hai lần cập nhật ở 10 triệu mất 46,4 và 56,6 giây so với 16 giây nạp ban đầu. Toàn trial 1 → 10 triệu mất 72,64 → 295,35 giây, đỉnh cgroup 1,71 → 2,89 GiB, shuffle ghi 323 MB → 3,05 GB và spill 0 → 793 MB. Cgroup tính cả cache file. Mức 10 triệu đạt 96,3% giới hạn, vượt ngưỡng tăng tải. Warehouse cuối trial 30 → 277 MB, không dùng số này thay dung lượng đỉnh. Dữ liệu Silver khớp nguồn theo count, tổng VND và tổng xxhash64 trên mọi cột. Gold khớp truy vấn độc lập theo ngày và merchant.

Ưu tiên kiểm tra MERGE với tập thay đổi nhỏ và giới hạn partition trước khi tăng máy. Nếu giữ nguyên lượng shuffle mỗi dòng như 10 triệu, riêng shuffle ghi tại 50 triệu có thể khoảng 15,3 GB. Đây chỉ là dự toán tuyến tính. Chưa đo latency 50 hoặc 100 triệu, chưa xác định ngưỡng spill chính xác giữa 1 và 10 triệu.

## API và kiểm tra tính đúng

[Đo riêng export trước khi sửa cache](evidence/serving.json) cho MCC 5812 tháng 11, 197 dòng. Sau mỗi lần đầu, đo 5 lần cho từng kích thước. Median 2.325 → 750 ms (−67,7%), 11 → 4 truy vấn/lượt, tổng physical input 120.471.970 → 103.486.435 byte trong 5 lượt. [Đo cùng Spark](evidence/concurrent.json) với cache mới cho kết quả 2.911 → 830 ms. SHA-256 CSV giữ nguyên. Không gán toàn bộ chênh lệch giữa hai môi trường cho Spark vì cache cũng đã thay đổi.

[266 kiểm tra dashboard/Trino](evidence/parity.json) khớp, gồm các bộ lọc, tiền, xếp hạng, lịch sử, NULL và kỳ không đầy đủ. Test cache xác minh hết TTL, snapshot đổi giữa truy vấn, không giữ lỗi và tách bản sao từng request. CDC chỉ đo projection 500 event giả lập, ba cửa sổ 5/15/60 phút, không đo độ trễ Kafka hoặc Debezium.

[Bản cuối khi Spark đã dừng](evidence/final.json). Mỗi route có một lần đầu và 120 lượt warm. Số liệu CPU, byte đọc, spill và bộ nhớ truy vấn lấy từ Trino StatementStats. Giá trị null nghĩa là không có thống kê, ví dụ khi cache trả kết quả mà không chạy SQL.

| Route | Lần đầu ms | p50 ms | p95 ms | p99 ms | Lượt/s | SQL warm |
|---|---:|---:|---:|---:|---:|---:|
| overview | 2041.57 | 0.857 | 1.546 | 1.796 | 1027.27 | 0 |
| mcc | 1154.29 | 1.236 | 2.179 | 2.463 | 711.13 | 0 |
| regions | 606.89 | 1.145 | 1.782 | 2.127 | 798.21 | 0 |
| pos | 744.38 | 1.923 | 2.642 | 3.197 | 511.08 | 0 |
| merchant360 | 742.09 | 0.795 | 1.351 | 1.455 | 1045.47 | 0 |
| insights | 1201.36 | 3.275 | 4.508 | 6.941 | 283.7 | 0 |

Không ghi nhận lỗi trong các lượt hoàn tất. Bốn request Overview đồng thời sau khi bỏ cache dùng 10 truy vấn so với 10 cho một lần đầu. Tải hỗn hợp 120 request có p95 293.736 ms. Thời gian này bao gồm các lần hết TTL và đọc lại snapshot.

Lần đo cuối cùng trên cùng bản cache, 5 mẫu mỗi cấu hình, CSV 25 → 500 dòng giảm từ 2.530 xuống 914 ms (−63,9%). Cả ba lần đo serving giữ nguyên checksum và 10 snapshot. Đối chiếu trước và sau bằng tools.cdc.baseline_fingerprint cho kết quả khớp 4 bảng Core và 18 bảng snapshot. Chưa có bằng chứng hiệu năng trên cluster phân tán hoặc tải CDC liên tục.
