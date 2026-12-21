# Nghiệm thu MerchantPulse ML/DL

Ngày bàn giao 17/12/2026. Branch `feature/dashboard-ml-dl` dựa trên baseline `8b01ccc`.
Phạm vi dữ liệu gồm 61 ngày từ 01/10 đến 30/11/2026. Đây là dữ liệu synthetic.

## Kết quả theo giai đoạn

| Giai đoạn | Kết quả bàn giao |
|---|---|
| I0 | Xác minh coverage liên tục, độ thưa, merchant/MCC, đối chiếu Silver–Gold và fingerprint 10 bảng đầu vào |
| I1 | Feature merchant × ngày v3, cửa sổ prior 7/30 ngày, baseline cùng thứ, tỷ lệ và cờ thiếu dữ liệu, provenance/checksum |
| I2 | Bảy nhóm tín hiệu nghiệp vụ và ngoại lệ POS, đánh giá baseline/Isolation Forest, audit mẫu bằng SQL độc lập và gom sự kiện liên tiếp |
| I3 | K-Means 4 cụm, đánh giá k=3..6, seed stability, profile median/IQR có support, peer comparison theo cụm |
| I4 | Serving riêng, API read-only có filter/sort/pagination/freshness, Alert Center, heatmap, Merchant 360 và export/zoom |
| I5 | Forecast 7 ngày cho hệ thống và MCC đạt gate, so seasonal naïve/ETS bằng temporal validation và holdout |
| I6 | Dense Autoencoder CPU có early stopping, hai seed, benchmark cùng tập tình huống và báo cáo quyết định giữ baseline |

## Quyết định model

| Hạng mục | Kết quả đo | Quyết định |
|---|---|---|
| Baseline anomaly | Mean precision@20 trên 7 scenario holdout khoảng 0,9143 | Phục vụ baseline có bằng chứng giải thích |
| Isolation Forest | Mean precision@20 khoảng 0,8929 trên cùng scenario | Giữ ứng viên offline |
| Dense Autoencoder | Mean precision@20 khoảng 0,7429, top-20 seed Jaccard 0,3333 | Không promote DL |
| Forecast doanh thu hệ thống | WAPE holdout ETS 1,86497%, seasonal naïve 2,80585% | Chọn ETS theo validation, xác minh trên holdout |
| Forecast giao dịch thành công | WAPE holdout ETS 0,58555%, seasonal naïve 1,29331% | Chọn ETS |
| HistGradientBoosting | 47 mẫu ngày sau tạo lag, dưới ngưỡng khởi đầu 100 | Không huấn luyện trong cửa sổ này |
| LSTM/N-BEATS và prediction interval | Chưa có căn cứ dữ liệu/hiệu chỉnh phù hợp | Không đưa vào phục vụ |

Precision ở đây là kết quả xếp hạng trên fixture feature có kiểm soát với ngân sách
review cố định. Không diễn giải thành fraud probability, fraud accuracy hoặc precision
trên dữ liệu giao dịch gốc. Các scenario dùng seed khác nhau cho validation và holdout.
Audit 20 mẫu xác minh aggregate Gold thực tế, không tạo nhãn fraud được con người xác nhận.

K-Means đạt silhouette 0,2441, cụm nhỏ nhất 50 merchant và ARI giữa hai seed 0,9555.
Profile thống kê dùng giá trị quan sát gốc, bỏ null và giữ số 0 thực. Cluster mô tả
hành vi tại snapshot, không dự báo khả năng trả nợ hay churn. Peer là merchant trong
cùng cluster, không phải một mô hình credit scoring.

## Dữ liệu và vận hành

Có 164.790 dòng feature, 59.713 dòng đủ điều kiện chấm điểm và 1.865 assignment
merchant tại snapshot cuối. Nguồn tạo 5.761 tín hiệu ngày, gồm 433 ngoại lệ POS.
Gom cùng merchant, loại tín hiệu và các ngày liên tiếp còn 5.008 sự kiện. API vẫn giữ
đầu ra ngày để drill-down. Có 20 đầu ra series × metric forecast đạt điều kiện.

DAG thực hiện `readiness → features → train → evaluate → score → publish → verify`.
Hai lần chạy cuối đều thành công cả bảy task, lần lặp giữ nguyên published run và
không ghi trùng score. Native Spark ghi kết quả ML trong một append Iceberg, sau đó
publisher đối chiếu số dòng và snapshot trước khi công bố manifest/activation.
Các bảng nguồn, Bronze/Silver/Gold, slot, offset và checkpoint CDC không thuộc phạm vi ghi.

Worker ML đo khoảng 566–576 MiB peak RSS. Airflow one-shot được giới hạn 2 CPU và
1.536 MiB, Spark driver 512 MiB. Một lỗi heap Trino đã xuất hiện khi thử publisher
SQL VALUES lớn. Đã khởi động lại Trino và thay đường ghi lớn bằng Spark, rồi chạy lại
nghiệm thu thành công. Không reset database, volume hoặc dữ liệu baseline.

DAG có Dataset dependency với ba Gold producer. Định nghĩa producer đã được parse
và xác minh. Nghiệm thu runtime dùng `dag.test()` và metadata SQLite cô lập. DAG vẫn
paused mặc định, chưa chạy scheduler thường trực để tiêu thụ live Dataset events.
Không bổ sung GPU hoặc dịch vụ model thường trực.

## Kiểm chứng và bàn giao

- 17 unit tests insights trong môi trường nhẹ đạt. Module ML được skip ở môi trường này.
- 4 tests ML chạy riêng trong môi trường dependency cô lập đạt.
- 26 tests dashboard hiện có và 31 frontend unit tests đạt.
- Ruff, TypeScript, ESLint và production build đạt.
- Browser desktop/mobile xác minh phân trang, filter, heatmap, forecast, peer comparison và export.
- Runtime API/ACL, retry, rollback/restore, snapshot đầu vào và summary batch tháng 11 đạt.
- Không chạy lại toàn bộ cold batch/CDC acceptance vì không thay đổi các pipeline đó.

Run ID và checksum nằm trong `evidence/published-complete.json`. Kết quả chi tiết nằm
trong `evidence/evaluation-complete.json`, `evidence/airflow-complete.json`,
`evidence/completion-runtime.json` và `evidence/completion-browser.json`.
Cách chạy, khôi phục và các giới hạn nằm trong `README.md` cùng thư mục.

Các thay đổi chưa commit có sẵn ở `frontend/next-env.d.ts` và `frontend/AGENTS.md`
được giữ ngoài commit triển khai. Không push hoặc merge vào main.
