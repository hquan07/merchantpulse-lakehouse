# P0.04 · Xác minh bổ sung trước khi chốt P0

Ngày 20/12/2026, tiếp tục các điều kiện còn mở trong [P0.04](INTEGRATION.md) trên nhánh `develop` tại `668464f`. Batch kiểm tra lại ba DAG Gold trên phiên `mp_p004_1220` đã dựng trong P0.04, có các cờ nguồn thành công và dữ liệu ingestion 28–30/11/2026. Code của các DAG Gold, plugin và DAG Insights giống bản ứng viên đã kiểm tra ở P0.04.

[Bằng chứng tổng hợp](evidence/p0-04-followup.json)

## Chẩn đoán CDC khi khởi động

Trong log Trino giữ lại của phiên CDC, hai truy vấn đầu tiên lúc 10:16:55 và 10:16:56 (giờ Việt Nam) bị hủy với `USER_CANCELED`. Chúng lần lượt chờ 4.843 ms và 5.000 ms, chưa bắt đầu planning. Truy vấn lúc 10:17:03 hoàn tất trong 3.118 ms, các truy vấn tiếp theo hoàn tất trong dưới một giây. Quan sát này phù hợp giới hạn truy vấn CDC 5 giây của Flask. Nguyên nhân sâu hơn của việc chờ coordinator chưa được xác định.

Bổ sung chẩn đoán có mã lỗi, query ID khi nhận được từ Trino, cửa sổ và thời gian truy vấn vào log server. Các lỗi HTTP, timeout, kết nối và lỗi engine có mã riêng. JSON API và ngưỡng freshness giữ theo hợp đồng hiện tại. Test client trên baseline thật trả `stale` và số giao dịch 5, 20, 85 cho ba cửa sổ 5, 15, 60 phút.

## Xác minh Dataset bằng DAG Gold thật

Lần kiểm tra dùng Scheduler Airflow 2.10 và PostgreSQL metadata của phiên batch cô lập. Chỉ chạy các DAG Gold sau khi đối chiếu cờ phụ thuộc cùng ngày, dùng Spark và Iceberg thật. Các task `end_flag` thành công mới phát event.

| DAG | Dataset |
|---|---|
| gold_rpt_store_daily_dag | merchantpulse://gold/rpt_store_daily |
| gold_rpt_pos_recon_daily_dag | merchantpulse://gold/rpt_pos_recon_daily |
| gold_mart_merchant_360_dag | merchantpulse://gold/mart_merchant_360 |

Bật riêng DAG Insights trong Scheduler thử nghiệm. Sau mỗi lượt Gold, đối chiếu `dataset_event`, `dag_run`, `task_instance` và các event được liên kết với Insights run bằng bảng `dagrun_dataset_event`. Hai event đầu chưa tạo run. Event thứ ba tạo đúng một lượt `dataset_triggered`.

Readiness đọc Trino của phiên thử nghiệm. Dữ liệu 3 ngày có ngày cuối chưa nhận đủ giao dịch ngày 01/12, do đó kiểm tra daily coverage phải từ chối pipeline. Thực tế 4/5 gate đạt, riêng daily coverage sai. Task readiness thất bại sau 2 lượt thử, cả 6 task sau ở trạng thái upstream_failed và chưa thực thi, gồm publish. Đây là kết quả mong đợi cho đầu vào thiếu coverage. Kết quả publish đầy đủ trên bản sao Gold 61 ngày đã được trình bày ở P0.04.

## Kết quả kiểm thử

| Kiểm tra | Thực tế | Kết quả |
|---|---|---|
| Gold → Dataset | 3/3 DAG thành công, 3 event từ end_flag | PASS |
| Điều kiện lập lịch | 0, 0, 1 run sau mỗi event, liên kết 3 URI riêng | PASS |
| Readiness với cửa sổ thiếu | 4/5 gate, daily coverage false, publish chưa chạy | PASS đối với kiểm tra từ chối |
| CDC trên baseline | 5/15/60 phút đều stale, 5/20/85 giao dịch | PASS |
| Kiểm thử Python | 36 dashboard, 40 P10, 18 P0 acceptance, 11 CDC, 21 Insights | PASS |
| PostgreSQL và model | 2 test PostgreSQL P10 và module test model cần môi trường riêng | SKIP trong lượt này, có kết quả P0.04 |

Sau kiểm tra, đã dừng 7 container thuộc phiên thử nghiệm, giữ toàn bộ volume. 9 container MerchantPulse ban đầu vẫn healthy, fingerprint 4 bảng Core và lịch sử snapshot 18 bảng Silver/Gold khớp trước và sau.

## Phạm vi còn lại của ứng viên

- Full backfill 61 ngày từ đầu trên ứng viên vẫn chưa được thực hiện. Kết quả 61 ngày là đối soát dữ liệu giữ lại, còn bootstrap mới và Gold producer dùng cửa sổ giới hạn.
- Chưa chạy liền mạch Gold producer đến ML publish trên một phiên 61 ngày mới. Đã có bằng chứng cho hai phần và kiểm tra readiness chặn dữ liệu thiếu.
- Khi chọn commit phát hành, chạy các test bắt buộc theo phạm vi demo đã thống nhất.
