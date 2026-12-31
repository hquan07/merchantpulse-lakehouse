# P0.04 · Nghiệm thu tích hợp ngày 20/12/2026

**Đạt các kiểm tra bổ sung trong phạm vi bên dưới. Chưa phát hành v0.3.0.**

Ứng dụng được kiểm tra tại `cf67e49208e549c2ea06f673369746c56072dc03` trong clone sạch. Các công cụ đọc bằng chứng và fixture sự kiện trùng của PR này được chạy riêng. Dữ liệu synthetic, máy đơn 22 GiB RAM, mẫu RAM khả dụng thấp nhất trong lúc theo dõi các DAG là 5,33 GiB, múi giờ nghiệp vụ Asia/Ho_Chi_Minh. Xem [bằng chứng đã lược bỏ dữ liệu thô](evidence/p0-04.json), [quickstart](../../docs/runbooks/isolated_stack.md) và [đợt trước](ACCEPTANCE.md).

## Kết quả runtime

| Luồng | Kỳ vọng | Thực tế | Kết quả |
|---|---|---|---|
| Batch riêng | 11 dịch vụ healthy, 4 job khởi tạo thành công và 3 DAG thành công | Đủ 11/4/3, không lỗi import DAG, 86/86 kiểm tra chất lượng đạt | PASS |
| Core, Oracle và SFTP | Chi tiết giao dịch, 5 bảng tham chiếu và file Switch khớp nguồn | 51.949 dòng khớp ở cả Bronze và Silver, đủ 5 bảng Oracle. Tổng nguồn và checksum 668 file ổn định | PASS |
| Gold → serving | Số thanh toán, thất bại, hoàn, revenue và tiền hoàn khớp Core khi đủ ngày nạp | 28 và 29/11 khớp cả 5 chỉ số. 30/11 hiển thị coverage 1/2 | PASS |
| POS | Kết quả theo trạng thái khớp phép nối đầy đủ hai nguồn | 8.352 khớp, 7 thiếu ở Switch, 5 thiếu ở Core, 4 lệch tiền | PASS |
| CDC live | Mutation qua Kafka, retry không tăng số dòng, tiền theo event time khớp SQL | 7 insert, 6 update, 1 delete, 1 tombstone. Mỗi cửa sổ 5/15/60 có 4 PAYMENT, tổng 982.237,28 đồng, gồm 1 thất bại. Loại REFUND và PAYMENT đến muộn ngoài cửa sổ | PASS |
| CDC idle | Watermark tiến, offset giữ nguyên, lag 0 và browser cùng mốc | Offset 15, watermark tiến 64,75 giây. Panel 15 phút fresh cả hai lần ở desktop và mobile | PASS |
| Duplicate tại Spark | Cùng payload ở hai offset và xử lý lại nguyên batch | Hai lần đều có 2 dòng Bronze, 1 state, 1 dòng Silver, amount 1,00. Dùng Spark và Iceberg thật với DataFrame mô phỏng đầu vào Kafka | PASS |
| Airflow Scheduler | Chưa đủ ba Dataset thì chưa tạo run mới. Đủ ba thì tạo đúng một run | Hai bộ 3 event khác nhau, hai run dataset_triggered, 14/14 task thành công. Metadata ghi nhận đúng ba URI mỗi lượt | PASS |
| ML publish → verify | Run active khớp snapshot, lặp không nhân đôi dữ liệu | Run `4f219544be27faa7265d5188`, 15.430 dòng, 1 manifest và 1 activation. Lần sau trả already_published | PASS |
| Dữ liệu 61 ngày giữ lại | Nguồn ổn định, không lệch nhóm theo ngày, loại và trạng thái tại Bronze/Silver hoặc KPI ngày tại Gold | 01/10–30/11/2026, 183 nhóm, 920.894 giao dịch, amount 339.567.408.000 đồng, không có chênh lệch | PASS |
| Dashboard và Insights trên dữ liệu giữ lại | API khớp SQL, không lỗi JS hoặc tràn ngang, panel và analytics cùng mốc | 266/266 phép so khớp, 5/5 điều kiện readiness, 7 route ở 1440 và 390 px, 168 ô heatmap, 20 chuỗi dự báo, CSV và so sánh peer đạt | PASS |
| Bảo toàn baseline | Cùng danh sách container và fingerprint trước/sau | Bật lại đúng 9 container, tất cả healthy. 4 bảng Core và lịch sử 18 bảng Silver/Gold khớp sau khi bật lại và sau kiểm tra browser | PASS |

**Quan sát khi bật lại.** Lượt đầu trên baseline trả `unavailable` và data null. Lượt sau đọc được snapshot cũ ngày 19/12 và hiển thị `stale` với 5/20/85 giao dịch ở cửa sổ 5/15/60 phút. Chưa xác định nguyên nhân của lần đọc đầu. Không coi kiểm tra container healthy là bằng chứng truy vấn đã sẵn sàng.

**Giới hạn ngày cuối.** Seed từ 01/01 đến 30/11 có 3.976.919 giao dịch. Bootstrap 29–30/11 nạp thêm ngày biên 28/11. Ngày 30/11 có 49 PAYMENT thành công và 6 thất bại được tạo trong ngày 01/12. Doanh thu serving 5.318.612.000 đồng thấp hơn nguồn 5.339.832.000 đồng đúng 21.220.000 đồng. Đây là phần đến muộn chưa được nạp. Không dùng cửa sổ này để kết luận đủ tháng.

Xem [kiểm tra bổ sung P0.04](INTEGRATION_FOLLOWUP.md) để biết kết quả chẩn đoán CDC và xác minh Dataset bằng DAG Gold thật.

## Giới hạn nghiệm thu

- Chưa chạy lại backfill 61 ngày từ đầu, retry toàn bộ cửa sổ batch hay backfill một ngày cũ trong phiên này. Chỉ đối soát 61 ngày trên dữ liệu giữ lại. Chưa đo tải dài hạn hoặc SLA.
- Cùng payload tại hai offset, sau đó gửi lại cả hai offset, được kiểm tra ở sink bằng Spark cục bộ. Lượt live qua Kafka kiểm tra retry của generator và projection. Chưa phát lại một bản tin trùng qua broker để đo trên trình duyệt.
- Sau khi phiên làm việc bị ngắt, các dịch vụ thử nghiệm đã dừng. Kết quả CDC và Scheduler lấy từ các lượt đã kết thúc trước đó. Bản sao catalog ML được mở lại để đếm trực tiếp qua Trino. Batch chạy sau đó trên cùng commit.
- Đây là kết quả nghiệm thu từng phạm vi của nhánh tích hợp. Chưa tạo nhánh release hoặc tag. Trước khi phát hành cần chốt commit phát hành và kiểm tra lại trên đúng mốc đó.

## Cách đọc kết quả

- Cửa sổ batch mới, dữ liệu giữ lại 61 ngày, CDC sau cutover và bản sao để publish ML là bốn phạm vi riêng. Tổng amount gồm các trạng thái và loại giao dịch khác nhau. Doanh thu tính PAYMENT thành công.
- Build mới image Spark, Airflow, MinIO, mc, SFTP và Trino với tag theo commit. Dùng image nền đã có cho các dịch vụ khác. Chạy batch bằng profile riêng, không kết nối tới Kafka, Connect hoặc ML. Không có writer chung giữa Silver batch và Silver CDC.
- CDC dùng Trino 28085, Flask 28090 và Next 28092. Trong phép đo chỉ có CDC, API metadata batch trả 503 vì catalog này không chứa Gold. Panel CDC vẫn đọc được API realtime. Kiểm tra kết hợp với Gold dùng phiên khác.
- Scheduler Airflow 2.10 dùng SQLite riêng, SequentialExecutor và bản sao nguyên vẹn của DAG Insights. Ba DAG fixture phát Dataset bằng EmptyOperator. Việc này kiểm tra điều kiện lập lịch với event thật trong Airflow. Chưa kiểm tra ba DAG sản xuất Gold tự phát event sau ETL trong cùng phiên.
- Kết quả publish lặp áp dụng cho cùng bộ artifact. Huấn luyện mới có thể thay đổi số đo hiệu năng trong file evaluation và do đó thay đổi run ID.

## Kiểm thử bổ sung

| Kiểm tra | Kỳ vọng | Thực tế | Kết quả |
|---|---|---|---|
| Frontend với dữ liệu mô phỏng | Build, lint, typecheck, lọc, sort, phân trang, drill-down, export, trạng thái thiếu và lỗi | 34 test Vitest và 36 test Playwright đạt | PASS |
| Python dashboard và CDC | Phân biệt stale, unavailable, cache hết hạn, đổi snapshot giữa truy vấn và export theo filter | 34 test dashboard, 11 test CDC và 40 test P10 chạy trực tiếp | PASS |
| PostgreSQL 15 | Hai test P10 yêu cầu DB riêng phải thực thi | 6/6 test generator đạt trên tmpfs, trong đó có 2 test DB đã skip ở lượt Python và 4 test trùng lượt trước | PASS |
| Insights | Phát hiện Gold thay đổi hoặc fingerprint khác, kiểm tra dữ liệu thiếu và model | 21 test trong venv dashboard và 4 test model trong venv ML | PASS |
| Công cụ P0.04 | Từ chối trường hợp sai offset, thiếu cửa sổ, lệch KPI, dùng lại event Dataset, trùng activation và thiếu task | 18 test fixture đạt, Ruff check và format đạt | PASS |

Các test đổi snapshot và điều kiện lỗi dùng fixture. Hai lỗi thiết lập ban đầu đã được sửa trong môi trường thử. PostgreSQL cần đúng cặp `p8_test/core_db`, Spark cần LSN cutover đúng với fixture. Không sửa generator hay sink để vượt qua kiểm tra.

## Kiểm tra dữ liệu giữ lại

Chạy lại [các bước chỉ đọc của P0.03](ACCEPTANCE.md#chạy-lại-phần-chỉ-đọc) khi cả hai Trino đã healthy. Phiên này dùng Flask 8096 cho verify_runtime và Flask 28090 cho Next production 28092, cùng trỏ đến Trino 8085 và 28085. Kiểm tra 266 phép so sánh qua Flask test client và 5 điều kiện readiness riêng với kiểm tra trình duyệt.

## Tái kiểm tra

### Batch

Dùng [hướng dẫn stack cô lập](../../docs/runbooks/isolated_stack.md#batch) đến hết `bootstrap`. Phiên này dùng offset 30000 và Trino 38085. Đọc `evidence/readiness.json`, `evidence/pipeline_observations.jsonl` trong phiên và `artifacts/p4/manual__p6_window_first/quality.json` trong clone. Kiểm tra các so sánh theo chi tiết giao dịch, Oracle, file Switch, POS, khoá, rollup và serving. So với nguồn tại thời điểm seed và sau bootstrap.

### CDC

Dùng một phiên mới theo [P10](../../tools/cdc/REALTIME.md). Sau khi tạo 5 dòng với run ID `p10_first` và publish, chạy `python3.11 -m tools.cdc.accept_realtime --session "$SESSION" --projection-only`. Dùng file `p10-projection-acceptance.json` làm `MUTATIONS`. Cờ mới dừng tại cùng điểm với đoạn [kịch bản P10](../../tools/cdc/accept_realtime.py) đã chạy trên ứng viên. Chạy `tests/realtime-live.mjs` trong frontend ở trạng thái fresh. Không thêm giao dịch, publish lại rồi lưu báo cáo browser thứ hai trong thư mục khác. Cả hai lần phải giữ nguyên tập PAYMENT trong cửa sổ 15 phút.

Chạy từ thư mục gốc. Truyền đúng trace ứng với lần mutation và proof ứng với lần idle. File gốc chỉ giữ local vì chứa định danh phiên. Công cụ kiểm tra dùng khoảng thời gian trái đóng, phải mở và Decimal.

```bash
python3.11 -m tools.acceptance.check_cdc_publications "$MUTATIONS" "$TRACE" "$IDLE_PROOF" "$FIRST_BROWSER" "$IDLE_BROWSER"
```

Kiểm tra thêm cùng payload Debezium tại hai offset khác nhau rồi gửi lại nguyên micro-batch. Dùng image Spark của phiên batch, mount mã nguồn chỉ đọc và warehouse Hadoop tạm riêng.

```bash
docker run --rm --network none --hostname localhost --memory 1536m --cpus 2 \
  --entrypoint /opt/spark/bin/spark-submit -w /tmp -e SPARK_LOCAL_IP=127.0.0.1 \
  -v "$PWD:/opt/project:ro" "${SPARK_IMAGE:?}" --driver-memory 640m /opt/project/tools/acceptance/check_cdc_duplicates.py
```

### Scheduler và publish

1. Khi các nguồn đã dừng, sao chép PostgreSQL catalog và MinIO từ mount chỉ đọc sang hai volume trống riêng. Kiểm tra tên project và đích mount. Khởi động bản sao PostgreSQL, MinIO, Iceberg REST và Trino trên mạng Docker internal riêng, không publish cổng. Không chạy seed.
2. Trong worker cùng mạng, dùng cấu hình của [launcher](../../tools/insights/airflow_launcher.py) với môi trường ML đã cài. Thay host network và đích catalog bằng bản sao. Đặt `DASHBOARD_TRINO_URL=http://trino:8080`, `INSIGHTS_ICEBERG_URI=http://iceberg-rest:8181` và `INSIGHTS_S3_ENDPOINT=http://minio:9000`. Kiểm tra alias trước khi cho phép ghi. Launcher mặc định trỏ vào baseline nên không dùng trực tiếp.
3. Dùng AIRFLOW_HOME, SQLite và thư mục DAG mới. Chỉ nạp [DAG Insights](../../airflow/dags/insights/merchant_insights_dag.py) cùng ba DAG thủ công, mỗi DAG có một outlet theo danh sách GOLD_DATASETS. Chạy migrate và scheduler. Xác nhận Insights ban đầu paused, chỉ unpause bản sao. Phát lần lượt từng Dataset, kiểm tra số run sau mỗi event. Chờ cả bảy task thành công trước khi lặp lại với cùng thư mục output.
4. Đối chiếu metadata với Trino ở chế độ chỉ đọc. Kiểm tra log publish của hai lượt có cùng run ID và lần lượt trả `PUBLISHED`, `already_published`.

```bash
python3.11 -m tools.acceptance.check_scheduler "$AIRFLOW_HOME/airflow.db" "$PUBLISHED_JSON" --url "$DASHBOARD_TRINO_URL"
python3.11 -m unittest discover -s tests -p test_acceptance.py
```
