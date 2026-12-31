# MerchantPulse | Tài liệu nội dung cho PowerPoint

**Đồ án Data Engineering · Dữ liệu thanh toán giả lập · Mốc nghiệm thu 21/12/2026**

[Bộ slide hiện tại](MerchantPulse_Mentor_Review.pptx) · [Bộ slide 21/12/2026 trong lịch sử git](https://github.com/hquan07/merchantpulse-lakehouse/blob/89e7147f3ae25d2cccd94e6e6bc5b6faf7513bf7/docs/slides/MerchantPulse.pptx) · [Kịch bản nói ngắn](DEMO.md) · [Báo cáo nghiệm thu](../../release/v1.0.0/final/README.md)

Tài liệu này đi theo 11 trang của bộ slide ngày 21/12/2026, nay đã gỡ khỏi thư mục. Số trang và số liệu không khớp với bộ slide hiện tại. Mỗi trang có phần chữ có thể đưa thẳng lên màn hình, gợi ý hình và lời thuyết trình. Phần B cung cấp 12 trang mở rộng để chọn theo chủ đề. Phần C tập hợp số liệu, cách demo và câu hỏi phản biện.

**Câu hỏi xuyên suốt bài bảo vệ** — Khi cửa hàng báo doanh thu giảm, làm thế nào để phân biệt biến động kinh doanh với giao dịch đến muộn hoặc báo cáo chưa đủ dữ liệu?

| Thời gian được giao | Cách chọn nội dung |
|---|---|
| 5 phút | Dùng trang 1, 2, 3, 5, 7 và 11. Dành khoảng một phút cho sơ đồ và một phút cho đối soát POS. |
| 12 phút | Dùng đủ 11 trang. Phần nói và thao tác dự kiến 11 phút 20 giây, còn 40 giây chuyển màn hình. |
| 15 phút | Thêm B2 sau trang 3, B5 sau trang 5 và B9 sau trang 8. Mỗi trang thêm khoảng một phút. |
| 20 phút | Bổ sung B1, B3, B6, B8 và B10 vào bản 15 phút. Để bảng kiểm thử và câu hỏi ở cuối để tra cứu. |

## A. Nội dung cho 11 trang chính

### 01 · MerchantPulse — Đối soát thanh toán và theo dõi giao dịch POS

**Trên slide · 30 giây**

> MerchantPulse
>
> Đối soát thanh toán và theo dõi giao dịch tại điểm bán
>
> Đồ án Data Engineering

Thêm họ tên, mã sinh viên, lớp, giảng viên hướng dẫn và ngày bảo vệ theo mẫu của trường. Nếu làm nhóm, đưa bảng phân công đã xác nhận vào phụ lục.

**Hình đề xuất** — Dùng nền xanh đậm, tiêu đề trắng. Nếu muốn minh họa, đặt một phần ảnh biểu đồ doanh thu bên phải và giữ vùng tiêu đề thoáng.

**Lời nói** — “Một cửa hàng vừa báo doanh thu giảm. Trước khi gọi cho cửa hàng, em cần biết báo cáo đã đủ ngày chưa và số giao dịch có khớp với nguồn hay không. Em sẽ dùng MerchantPulse để đi từ con số trên màn hình về giao dịch gốc, rồi chỉ ra cách ghi nhận kết quả điều tra.”

### 02 · Doanh thu nào cần đối soát?

**Trên slide · 50 giây**

> **325,184 tỷ đồng doanh thu trước hoàn tiền**
>
> 880.503 khoản thanh toán thành công trong 920.894 giao dịch.
>
> Dữ liệu giả lập từ 01/10 đến 30/11/2026, theo giờ Việt Nam.

**Hình đề xuất** — Đặt doanh thu ở vị trí lớn nhất. Nếu cần giải thích tiền hoàn, dùng biểu đồ thác nước với ba mốc trong bảng dưới. Giữ số nguyên đồng trong ghi chú.

| Thành phần | Số tiền (VND) | Cách tính |
|---|---:|---|
| Doanh thu trước hoàn | 325.184.120.000 | Tổng tiền PAYMENT có trạng thái SUCCESS |
| Trừ tiền hoàn | −4.181.957.000 | Tổng tiền REFUND có trạng thái SUCCESS |
| Doanh thu sau hoàn | 321.002.163.000 | Hiệu của hai dòng trên, chưa xét phí |

**Lời nói** — “Nếu cộng tất cả bản ghi, em được 339.567.408.000 đồng. Con số này còn chứa nhiều loại giao dịch và trạng thái. Để trả lời câu hỏi về doanh thu, em lọc các khoản thanh toán thành công và theo dõi tiền hoàn riêng. Sau đó em kiểm tra từng ngày để tránh trường hợp sai lệch của hai ngày bù trừ nhau.”

**Lưu ý** — 880.503 chia cho 920.894 chỉ cho biết tỷ trọng thanh toán thành công trong toàn bộ bản ghi. Muốn tính tỷ lệ thành công của thanh toán, mẫu số phải là tổng số PAYMENT trong cùng phạm vi.

[Nguồn đối soát](../../release/v1.0.0/final/evidence/fresh-daily.json) · [Câu lệnh tính chỉ số](../../tools/acceptance/check_daily_totals.py)

### 03 · Dữ liệu đi từ điểm bán đến báo cáo ra sao?

**Trên slide · 75 giây**

> Core ghi nhận giao dịch. Oracle cung cấp danh mục tham chiếu. Switch gửi tệp POS qua SFTP.
>
> Airflow điều phối Spark xử lý dữ liệu qua Bronze, Silver và Gold.
>
> Trino đọc bảng Iceberg trên MinIO. Flask phục vụ dữ liệu cho Next.js.

**Sơ đồ để dựng lại trong PowerPoint** — Đặt nguồn bên trái, ba lớp dữ liệu ở giữa và ứng dụng bên phải. Dùng nét đứt cho tác vụ điều phối. Khi giới thiệu CDC ở trang 6, thêm luồng phía dưới.

~~~mermaid
flowchart LR
  C[PostgreSQL Core] --> B[Bronze]
  O[Oracle] --> B
  S[Switch qua SFTP] --> B
  B --> V[Silver] --> G[Gold] --> T[Trino batch]
  V --> I[Insights]
  G --> I --> T
  A[Airflow] -.-> B
  A -.-> V
  A -.-> G
  A -.-> I
  T --> F[Flask] --> N[Next.js]
  F <--> H[(SQLite hồ sơ)]
  P[Core thử nghiệm] --> D[Debezium] --> K[Kafka] --> R[Spark Streaming]
  R --> W[Iceberg CDC] --> U[Trino CDC] --> F
~~~

**Lời nói** — “Giả sử một giao dịch POS xuất hiện ở cả Core và Switch. Bronze giữ dữ liệu tiếp nhận từ từng nguồn. Ở Silver, em ghép theo mã giao dịch để so tiền và xác định bên nào thiếu bản ghi. Gold tổng hợp kết quả cho người vận hành. Khi họ chọn một ngày, Flask truy vấn các view đã chuẩn bị trong Trino để hiển thị lên Next.js.”

**Khi cần nói sâu** — Spark thực thi phép biến đổi. Iceberg quản lý bảng và các phiên bản dữ liệu. MinIO lưu tệp. Trino thực thi SQL. Airflow quản lý thứ tự và trạng thái tác vụ.

[Kiến trúc chi tiết](../../release/v0.3.0/ARCHITECTURE.md) · [Danh mục Oracle](../../ddl/source/oracle/01_ref.sql)

### 04 · Từ doanh thu toàn hệ thống đến một cửa hàng

**Trên slide · 90 giây**

> Kiểm tra độ mới và số ngày có dữ liệu.
>
> Thu hẹp theo vùng, đơn vị bán hàng và cửa hàng.
>
> Mở Merchant 360 để xem ngày bắt đầu biến động.

**Hình đề xuất** — Dùng [ảnh Tổng quan](../../release/v1.0.0/evidence/overview-1440.png) chiếm khoảng hai phần ba trang. Chỉ đánh dấu khu vực chọn kỳ và chỉ số cần giải thích. [Ảnh độ mới trên điện thoại](../../release/v1.0.0/evidence/freshness-360.png) dành cho phụ lục.

**Lời nói và thao tác** — “Em chọn kỳ 01/10–30/11 và xác nhận đủ 61 ngày. Tiếp theo em thu hẹp phạm vi theo vùng. Số tổng sẽ thay đổi theo bộ lọc nên em đọc lại phạm vi trước khi so sánh. Ở Merchant 360, em tìm ngày doanh thu giảm và xem số giao dịch thành công có giảm cùng chiều hay không.”

**Câu chuyển** — “Nếu doanh thu và số giao dịch không giải thích được chênh lệch, em sẽ kiểm tra bản ghi của hai hệ thống.”

[Kiểm tra giao diện ở bốn độ rộng](../../release/v1.0.0/final/evidence/d1-live.json) · [Dữ liệu của phiên cài mới](../../release/v1.0.0/final/evidence/fresh-ui.json)

### 05 · Khi số tiền Core và Switch khác nhau

**Trên slide · 65 giây**

> **434 ngoại lệ POS trong 61 ngày**
>
> Tháng 10 có 212 ngoại lệ. Tháng 11 có 222 ngoại lệ.
>
> Người vận hành có thể tra giao dịch lệch tiền hoặc thiếu ở một bên.

**Hình đề xuất** — Dùng bảng hai nguồn dưới đây để giải thích quy tắc. Đây là ví dụ minh họa tự tạo, không phải giao dịch trích từ hệ thống.

| Core (VND) | Switch (VND) | Kết quả |
|---:|---:|---|
| 250.000 | 250.000 | MATCHED · Khớp |
| 250.000 | 245.000 | AMOUNT_MISMATCH · Lệch 5.000 đồng |
| 250.000 | Thiếu bản ghi | MISSING_IN_SWITCH |
| Thiếu bản ghi | 250.000 | MISSING_IN_CORE |

**Lời nói** — “Em lọc AMOUNT_MISMATCH và chọn một trường hợp. Với ví dụ trên, cả hai bên có cùng mã giao dịch nhưng chênh nhau 5.000 đồng. Em cần kiểm tra chứng từ và thời điểm nhận dữ liệu trước khi kết luận. Trong phiên nghiệm thu, nhóm chất lượng ghi nhận 434 ngoại lệ thuộc nhiều loại. Con số này chưa cho biết có bao nhiêu trường hợp gian lận.”

**Phân biệt hai phép đo** — 434 là tổng ngoại lệ từ quy tắc POS_EXCEPTION. 266 là số điều kiện đối chiếu API dashboard với Trino trên nhiều màn hình. Hai số đo trả lời hai câu hỏi khác nhau. Muốn so tỷ lệ ngoại lệ giữa hai tháng còn cần số giao dịch POS của từng tháng.

[Đếm theo ngày](../../release/v1.0.0/final/evidence/quality.json) · [Định nghĩa bảng POS](../../ddl/lakehouse/silver/fact_pos_recon.sql) · [266 phép đối chiếu](../../release/v1.0.0/final/evidence/parity.json)

### 06 · Theo dõi giao dịch mới trong 5, 15 và 60 phút

**Trên slide · 60 giây**

> Debezium đọc thay đổi từ PostgreSQL và chuyển sự kiện vào Kafka.
>
> Spark Structured Streaming xử lý từng lô nhỏ và lưu tiến độ.
>
> Dashboard cho phép chuyển giữa ba cửa sổ thời gian.

**Hình đề xuất** — Vẽ ba đoạn thời gian có chung điểm kết thúc. Đoạn 5 phút nằm trọn trong đoạn 15 phút, đoạn 15 phút nằm trong đoạn 60 phút. Ghi rõ cùng mốc chốt.

**Lời nói** — “Cửa sổ 5 phút giúp phát hiện thay đổi gần đây. Hai khoảng dài hơn cung cấp bối cảnh. Trong lần thử, toàn bộ 45 giao dịch đều nằm trong 5 phút cuối nên cả ba cửa sổ trả về 45. Cộng ba số này sẽ đếm trùng. Nguồn CDC thử nghiệm cũng độc lập với dữ liệu báo cáo 61 ngày.”

**Kết quả tại mốc chốt** — 38 thành công, 7 thất bại, tổng giá trị của 45 bản ghi là 10.655.885,92 đồng. Tổng này bao gồm cả giao dịch thất bại.

[Thiết kế streaming](../../release/v0.5.0/STREAMING.md) · [Đối chiếu cửa sổ với nguồn](../../release/v1.0.0/final/evidence/cdc.json)

### 07 · Mất bao lâu để thấy giao dịch trên dashboard?

**Trên slide · 60 giây**

> **43,09 giây** là trung vị thời gian quan sát đến trình duyệt.
>
> API đạt trung vị 41,46 giây. Mốc chậm nhất trên trình duyệt là 63,68 giây.
>
> Phép đo gồm 6 đợt phát, 45 giao dịch và một phân vùng Kafka.

**Dữ liệu để vẽ biểu đồ bậc thang**

| Đợt | 1 | 2 | 3 | 4 | 5 | 6 |
|---|---:|---:|---:|---:|---:|---:|
| Số giao dịch phát thêm | 5 | 5 | 5 | 10 | 10 | 10 |
| Số tích lũy tại nguồn | 5 | 10 | 15 | 25 | 35 | 45 |
| Mốc đếm trình duyệt thấy riêng | 5 | — | 15 | 25 | 35 | 45 |

**Lời nói** — “Em bắt đầu tính giờ ngay trước khi gọi bộ tạo giao dịch. Em dừng khi trình duyệt hiển thị ít nhất số dòng tích lũy mong đợi. Vì vậy đây là cận trên bao gồm cả thời gian tạo dữ liệu và chờ làm mới. Màn hình nhảy từ 5 lên 15, nên em kiểm tra lại số cuối với nguồn. Kết quả là đủ 45 giao dịch, lag cuối bằng 0.”

**Khi bị hỏi về hiệu năng** — Sáu mẫu chưa đủ để cam kết SLA. Hiệu của hai trung vị cũng chưa cho biết thời gian riêng của frontend. Muốn đo phần đó, cần ghép thời điểm API và trình duyệt của từng đợt.

[Nhật ký phát, quan sát, checkpoint và độ trễ](../../release/v1.0.0/final/evidence/cdc.json)

### 08 · Mô hình nào ưu tiên đúng cảnh báo cần xem?

**Trên slide · 60 giây**

> Quy tắc nghiệp vụ xếp đúng nhiều trường hợp nhất trong 20 cảnh báo ưu tiên.
>
> Ba phương pháp được đánh giá trên cùng 7 kịch bản giả lập.

| Phương pháp | Precision@20 trung bình | Vai trò |
|---|---:|---|
| Quy tắc nghiệp vụ | 91,43% | Phương án đang dùng cho cảnh báo |
| Isolation Forest | 89,29% | Mô hình máy học để so sánh |
| Dense Autoencoder | 74,29% | Mô hình học sâu để so sánh |

**Hình đề xuất** — Vẽ ba thanh ngang trên trục 0–100%. Dùng xanh ngọc cho quy tắc và xám xanh cho hai mô hình. Đặt số ở đầu mỗi thanh.

**Lời nói** — “Mỗi kịch bản gồm 100 mẫu đối chứng và 30 trường hợp được tạo biến động. Nếu chỉ có thời gian kiểm tra 20 hồ sơ, bao nhiêu hồ sơ trong số đó chứa tín hiệu đã cài vào? Precision@20 trả lời câu hỏi này. Quy tắc đạt kết quả trung bình cao nhất và cho phép giải thích lý do cảnh báo. Em giữ quy tắc làm phương án vận hành và dùng hai mô hình để so sánh.”

**Giới hạn** — Nhãn đến từ kịch bản tác động lên đặc trưng tổng hợp. Các tỷ lệ này chưa đo khả năng phát hiện gian lận trên giao dịch thật.

[Thiết kế đánh giá](../../tools/insights/README.md) · [Số liệu đánh giá dùng trong bài trình chiếu](../../tools/insights/evidence/evaluation-complete.json)

### 09 · Cảnh báo trở thành hồ sơ điều tra như thế nào?

**Trên slide · 90 giây**

> Mở bằng chứng, nhận xử lý và ghi chú.
>
> Mỗi lần cập nhật đều lưu phiên bản và lịch sử.
>
> Người dùng xem trước tác động của ngưỡng KPI trước khi lưu.

**Hình đề xuất** — Dùng [ảnh hồ sơ xử lý](../../release/v1.0.0/evidence/workflow.png). Phóng to người phụ trách, trạng thái và lịch sử. Khi demo, dùng SQLite riêng cho buổi trình bày.

**Lời nói và thao tác** — “Em mở một cảnh báo trong Insights và kiểm tra ngày dữ liệu, lý do cùng phiên bản mô hình. Em nhận xử lý, ghi chú ‘Đã đối chiếu Core, chờ kiểm tra Switch’ rồi tải lại trang. Ghi chú vẫn còn. Nếu hai người cùng sửa, bản ghi cũ sẽ nhận lỗi 409. Em giữ lại nội dung đang soạn, tải phiên bản mới rồi mới cập nhật tiếp.”

**Ví dụ ngưỡng** — Giả sử cửa hàng cần được kiểm tra nếu doanh thu ngày dưới 2 triệu đồng. Chọn merchant, kỳ hiệu lực và ngưỡng. Nhấn xem trước rồi đọc số ngày bị ảnh hưởng. Ngày thiếu dữ liệu được phân biệt với ngày có doanh thu bằng 0. Mức 2 triệu chỉ dùng để minh họa.

[Quy tắc phiên bản và xử lý hồ sơ](../../frontend/ALERT_WORKFLOW.md) · [Kết quả thử hai phiên bản dữ liệu](../../release/v1.0.0/final/evidence/tests.json)

### 10 · Khi dữ liệu ngừng cập nhật

**Trên slide · 55 giây**

> Cả ba cảnh báo xuất hiện sau khoảng **48,49 giây**.
>
> Sau khi gỡ lỗi giả lập, cả ba trở về bình thường trong **27,47 giây**.

| Tình huống giả lập | Tên cảnh báo | Việc cần kiểm tra đầu tiên |
|---|---|---|
| Không đọc được nguồn | SourceProbeFailed | Kết nối và kết quả thăm dò nguồn |
| Dữ liệu giao dịch ngừng cập nhật | CDCPipelineStale | Thời điểm sự kiện gần nhất và tiến độ đọc |
| Báo cáo thiếu ngày | BatchCoverageIncomplete | Lịch ngày dự kiến và ngày đã xử lý |

**Hình đề xuất** — Dùng một trục thời gian gồm bốn mốc. Tính từ lúc tạo lỗi, các mốc lần lượt là 0 giây, 48,49 giây khi phát cảnh báo, 51,04 giây khi gỡ lỗi và 78,51 giây khi cảnh báo kết thúc. Làm tròn từng mốc độc lập.

**Lời nói** — “Collector cung cấp chỉ số để Prometheus đánh giá quy tắc. Alertmanager tiếp nhận cảnh báo, còn Grafana giúp theo dõi diễn biến. Mốc 48,49 giây cho biết hệ thống phát hiện tình huống trong bao lâu. Mốc 27,47 giây bắt đầu sau khi em đã gỡ lỗi. Hai số này đo hai khoảng thời gian khác nhau trong một lần thử.”

[Nhật ký thời gian](../../release/v1.0.0/final/evidence/timeline.json) · [Hướng dẫn monitoring](../../tools/monitoring/README.md)

### 11 · Phạm vi đã kiểm chứng và giới hạn của đồ án

**Trên slide · 45 giây**

> **61 ngày** có số liệu khớp từ Core đến báo cáo.
>
> **45 giao dịch CDC** khớp nguồn ở cả ba cửa sổ thử nghiệm.
>
> **Hai lượt chạy Insights** đều hoàn thành đủ bảy tác vụ.
>
> Bước tiếp theo là đo tải kéo dài, nhiều phân vùng và dữ liệu ngoài tập giả lập.

**Lời kết** — “Quay lại câu hỏi ban đầu, em sẽ kiểm tra kỳ báo cáo và độ mới trước. Nếu dữ liệu đầy đủ, em xem số thanh toán thành công, tiền hoàn và ngoại lệ POS của cửa hàng. Sau cùng, em lưu bằng chứng cùng người phụ trách để có thể tiếp tục điều tra. Em xin mời hội đồng chọn một chỉ số để em minh họa cách truy vết.”

**Hình đề xuất** — Chia trang thành hai vùng, một bên là ba kết quả đã đo, bên còn lại là giới hạn. Nếu cần trang cảm ơn riêng, dùng một câu ngắn và thông tin liên hệ đã xác nhận.

[Đối soát batch](../../release/v1.0.0/final/evidence/sealed_november.json) · [Hai lần chạy Airflow](../../release/v1.0.0/final/evidence/airflow.json) · [Truy vết phiên mới](../../release/v1.0.0/final/evidence/fresh-trace.json)

## B. Mười hai trang mở rộng để lựa chọn

Mỗi mục dưới đây đủ nội dung cho một slide độc lập. Chọn theo câu hỏi cần giải thích. Giữ ký hiệu B1–B12 trong ghi chú để tra cứu khi thay đổi thứ tự.

### B1 · Ai sử dụng MerchantPulse?

| Người sử dụng | Câu hỏi | Màn hình hoặc kết quả |
|---|---|---|
| Quản lý kinh doanh | Vùng nào đóng góp nhiều nhất vào biến động doanh thu? | Tổng quan, Doanh số, Khu vực |
| Nhân viên đối soát | Core và Switch lệch ở giao dịch nào? | Đối soát POS và chi tiết merchant |
| Chuyên viên phân tích | Merchant nào khác nhóm có hành vi tương tự? | Insights, phân nhóm và Merchant 360 |
| Người tiếp nhận cảnh báo | Ai đang xử lý và lần gần nhất đã làm gì? | Hồ sơ xử lý và nhật ký |
| Kỹ sư dữ liệu | Ngày nào chưa đủ dữ liệu và luồng nào đang chậm? | Độ mới, Airflow và Grafana |

Đây là các tình huống sử dụng để giải thích thiết kế. Khi thuyết trình, chọn một người xuyên suốt câu chuyện, chẳng hạn nhân viên đối soát nhận yêu cầu từ cửa hàng.

### B2 · Dữ liệu nguồn lớn đến đâu?

> Nguồn giả lập có 3.976.919 giao dịch trong 334 ngày, từ 01/01 đến 30/11/2026.
>
> Hệ thống ghi nhận 668 tệp SFTP.
>
> Phần nghiệm thu tập trung vào 920.894 giao dịch trong 61 ngày cuối.

**Hình** — Vẽ thanh thời gian từ tháng 1 đến tháng 11, tô đậm tháng 10 và 11. Dùng một chú thích riêng cho 2.776 merchant trong Merchant 360 tại ngày chốt 30/11.

**Điểm cần giải thích** — Ngày giao dịch và ngày hệ thống nhận dữ liệu có thể khác nhau. Có 55 giao dịch tạo ngày 01/12 phục vụ việc chốt ngày 30/11. Phạm vi nghiệm thu vẫn kết thúc vào 30/11. Đếm toàn bộ bảng vật lý có thể cho kết quả khác truy vấn theo ngày sự kiện.

[Nguồn ban đầu](../../release/v1.0.0/final/evidence/bootstrap.json) · [Phạm vi và thời điểm chốt](../../release/v0.1.0/README.md) · [Merchant 360](../../release/v1.0.0/final/evidence/sealed_november.json)

### B3 · Một dòng trong mỗi bảng đại diện cho điều gì?

| Bảng | Đơn vị của một dòng | Câu hỏi phục vụ |
|---|---|---|
| silver.fact_payment_txn | Một giao dịch | Loại, trạng thái và số tiền là gì? |
| silver.fact_pos_recon | Một mã giao dịch POS | Hai bên khớp hay lệch? |
| gold.rpt_store_daily | Một cửa hàng trong một ngày | Doanh thu ngày của cửa hàng là bao nhiêu? |
| gold.rpt_merchant_period | Một merchant trong một kỳ | Merchant tăng hay giảm so với kỳ trước? |
| gold.mart_merchant_360 | Hồ sơ merchant tại ngày chốt | Có dấu hiệu nào cần xem cùng nhau? |

**Ví dụ để nói** — Một merchant có ba cửa hàng. Nếu nối doanh thu cả merchant vào ba dòng cửa hàng rồi cộng lại, doanh thu bị nhân ba. Hãy tổng hợp về cùng đơn vị trước khi so sánh. Với tỷ lệ thành công, cộng tử số và mẫu số trước khi chia.

[DDL Silver](../../ddl/lakehouse/silver) · [DDL Gold](../../ddl/lakehouse/gold) · [Các view phục vụ báo cáo](../../ddl/trino/serving_views.sql)

### B4 · Khi thông tin cửa hàng thay đổi

> SCD Type 2 giữ nhiều phiên bản của cùng một đối tượng.
>
> Phép nối theo thời điểm chọn phiên bản có hiệu lực khi giao dịch xảy ra.

**Ví dụ giả định** — Một cửa hàng thuộc chi nhánh A đến hết 14/11, sau đó chuyển sang B. Nếu đã có đủ hai phiên bản, giao dịch 12/11 thuộc A và giao dịch 18/11 thuộc B. Dùng hai thanh thời gian và đánh dấu hai ngày giao dịch.

**Giới hạn quan trọng** — Cơ chế nhiều phiên bản đã được kiểm tra bằng dữ liệu thử có các snapshot kế tiếp. Bộ lịch sử đang trình bày khởi tạo từ snapshot danh mục ngày 30/11. Không thể suy ra mọi lần thay đổi danh mục thực tế trước snapshot đó.

[Phạm vi SCD2 và phép nối theo thời điểm](../../release/v0.1.0/README.md)

### B5 · Cách chứng minh một con số có thể truy vết

> Chọn chỉ số, ngày và tập lọc. Xác định lần công bố. Đọc mã kiểm tra chất lượng và phiên bản bảng. Đối chiếu mẫu về Bronze.

1. Mở phiên Insights mới có mã `96e28a2b45aeb8e6b80423e0`.
2. Xác nhận `source_matches = true` và tìm lần kiểm tra trong trường `quality_attempt`.
3. Kiểm tra 10 snapshot đầu vào và hai phép truy vấn mẫu doanh thu, POS ngày 30/11.
4. So sánh mã SHA-256 của chuỗi tổng kiểm soát từng ngày trước và sau công bố. Hai mã trùng nhau.

**Cách diễn giải** — Hai truy vấn mẫu chứng minh có thể đi theo dấu vết của các trường hợp đã chọn. Đối soát tổng theo ngày kiểm tra phạm vi rộng hơn. Hai cách bổ sung cho nhau. Phiên lưu sẵn cũ thiếu mã kiểm tra chất lượng, vì vậy nên dùng bằng chứng phiên mới khi trình bày bước này.

[Trước công bố](../../release/v1.0.0/final/evidence/fresh-daily.json) · [Sau công bố](../../release/v1.0.0/final/evidence/after-ml.json) · [Mẫu truy vết](../../release/v1.0.0/final/evidence/fresh-trace.json) · [Quy tắc chất lượng](../../release/v0.6.0/DATA_QUALITY.md)

### B6 · Điều gì xảy ra nếu xử lý lại một lô CDC?

> Kafka offset cho biết vị trí đọc. Checkpoint lưu tiến độ của truy vấn. Mốc chốt xác định dữ liệu được tính vào từng cửa sổ.

**Hình** — Vẽ ba hàng cùng kết thúc tại 45. Hàng thứ nhất là số bản ghi nguồn, hàng thứ hai là offset kết thúc của checkpoint và hàng thứ ba là số bản ghi trong cửa sổ tại thời điểm đối chiếu. Các giá trị bằng nhau trong bài thử này vì phiên bắt đầu từ nguồn thử riêng và mọi giao dịch còn trong cửa sổ.

**Lời giải thích** — Khi chạy lại, cần giữ cùng mốc chốt và đối chiếu đầu vào trước khi công bố lại kết quả. Phiên F5 ghi nhận sáu lô đã commit và dữ liệu thô có mã kiểm tra khớp. Chỉ một writer và một phân vùng được thử. Chưa có cơ sở khẳng định bảo đảm exactly-once cho mọi lỗi, mọi nguồn và mọi cấu hình.

[Thiết kế và giới hạn P1-B](../../release/v0.5.0/STREAMING.md) · [Kết quả F5](../../release/v1.0.0/final/evidence/cdc.json)

### B7 · Chuẩn bị dữ liệu cho mô hình

> Một dòng đặc trưng ứng với một merchant trong một ngày. Cửa sổ lịch sử dùng dữ liệu có trước ngày chấm điểm. Trạng thái thiếu dữ liệu được giữ riêng.

| Trạng thái trong bộ đặc trưng merchant_daily_v3 | Số dòng |
|---|---:|
| Đủ điều kiện chấm điểm | 59.713 |
| Khối lượng thấp | 5.106 |
| Không hoạt động | 42.745 |
| Chưa đủ lịch sử | 57.226 |
| **Tổng** | **164.790** |

**Hình** — Vẽ một thanh xếp chồng theo bốn trạng thái. Ghi rõ đơn vị là merchant-ngày. Một merchant có thể đóng góp nhiều dòng qua nhiều ngày.

**Khi hỏi về rò rỉ dữ liệu** — Với bài phát hiện bất thường, tập huấn luyện kết thúc ngày 31/10, tập xác thực kết thúc ngày 21/11 và tập kiểm tra cuối là 24–30/11. Bộ chuẩn hóa chỉ học trên tập huấn luyện. Loại mã merchant khỏi vector mô hình.

[Nguồn đặc trưng và cách chia tập](../../tools/insights/README.md)

### B8 · Phân nhóm merchant và phát hiện bất thường khác nhau thế nào?

| Phương pháp | Câu hỏi | Dùng kết quả thế nào? |
|---|---|---|
| K-Means | Merchant nào có hành vi tương tự? | So sánh merchant với các thành viên cùng cụm |
| Isolation Forest | Mẫu nào dễ bị tách khỏi phần còn lại? | Xếp hạng bất thường để đánh giá ngoại tuyến |
| Dense Autoencoder | Mẫu nào có sai số tái tạo lớn? | So sánh với quy tắc và Isolation Forest |

**Hình** — Một nửa trang là biểu đồ phân nhóm trong Insights. Nửa còn lại là cấu trúc Autoencoder 9 → 16 → 4 → 16 → 9. Giải thích lớp giữa nén chín đầu vào xuống bốn giá trị rồi mô hình tái tạo đầu vào.

**Chi tiết dự phòng** — K-Means thử từ 3 đến 6 cụm với hai seed 42 và 43, xem xét silhouette, quy mô và độ ổn định. Bộ lọc giao diện chỉ thay đổi đối tượng đang xem. Autoencoder dùng Adam, tối đa 80 epoch và dừng sớm theo tập xác thực. Điểm cụm chưa thể dùng để đánh giá tín dụng.

[Hồ sơ đánh giá mô hình](../../tools/insights/README.md)

### B9 · Dự báo doanh thu bảy ngày

> Trên tập kiểm tra cuối, ETS đạt WAPE doanh thu 1,865%. Phương pháp lấy cùng thứ tuần trước đạt 2,806%. WAPE càng thấp càng tốt.

**Biểu đồ** — Hai cột cùng bắt đầu từ 0, đơn vị phần trăm. Ghi chênh lệch là 0,941 điểm phần trăm. Tách biểu đồ này khỏi Precision@20 vì hai thước đo có hướng tốt khác nhau.

**Công thức** — WAPE = tổng trị tuyệt đối của sai số dự báo chia cho tổng trị tuyệt đối của giá trị thực, rồi nhân 100%. Chỉ tính khi mẫu số khác 0.

**Lời nói** — “Em so ETS với cách lấy giá trị của cùng thứ tuần trước. Em dùng ba thời điểm xác thực theo thứ tự thời gian để chọn phương án, yêu cầu MAE cải thiện ít nhất 5%, rồi mới báo cáo trên tập kiểm tra cuối. Dữ liệu lịch sử ngắn nên em chưa kết luận kết quả này sẽ giữ nguyên qua mùa lễ hoặc khi hành vi khách hàng thay đổi.”

[Đánh giá dự báo](../../tools/insights/evidence/evaluation-complete.json) · [Quy trình chọn mô hình](../../tools/insights/README.md)

### B10 · Điểm nghẽn khi tăng khối lượng dữ liệu

**Biểu đồ đề xuất** — Dùng thanh ngang theo nhóm, đơn vị giây. Các giá trị dưới đây là trung vị của ba lượt cho mỗi mức trong phép thử Spark riêng.

| Tác vụ | 1 triệu dòng | 10 triệu dòng |
|---|---:|---:|
| Nạp một ngày | 0,729 | 1,902 |
| Nạp lại bảy ngày | 1,552 | 7,473 |
| MERGE tại Silver | 9,111 | 46,366 |
| Tính lại Gold | 2,030 | 3,721 |

**Nhận xét** — MERGE tại Silver tốn nhiều thời gian nhất trong bốn tác vụ ở cả hai mức. Thử nghiệm dùng Spark local với 2 CPU, 3 GiB bộ nhớ container và danh mục Hadoop tạm. Không suy rộng đây là tốc độ của toàn bộ pipeline trên MinIO. Mức 50 và 100 triệu chưa chạy.

**Nếu muốn nói về dashboard** — Lượt đọc khi xuất CSV tăng từ 25 lên 500 dòng, còn giao diện vẫn phân trang 25 dòng. Trong bài đo riêng cho cache hit, trung vị giảm từ 2,886 xuống 1,517 mili giây. Mức giảm 47,4% chỉ áp dụng cho thao tác cache được đo.

[Báo cáo benchmark, điều kiện máy và thời gian từng lần](../../release/v0.8.0/BENCHMARK.md)

### B11 · Hệ thống được kiểm chứng như thế nào?

| Phạm vi | Kết quả ghi nhận | Điều được kiểm tra |
|---|---:|---|
| Python | 198/198 | Logic, luồng xử lý và thử ghi PostgreSQL riêng |
| Vitest | 42/42 | Hành vi thành phần frontend |
| Playwright | 42/42 | Tương tác trình duyệt theo kịch bản |
| Batch | 24/24 | Điều kiện nghiệm thu kỳ báo cáo |
| API so với SQL | 266/266 | Các giá trị, bộ lọc và trạng thái đã chọn |
| Airflow Insights | 2 lượt × 7 tác vụ | Từ kiểm tra dữ liệu đến xác nhận phiên công bố |
| Giao diện trực tiếp | 360, 768, 1280, 1440 px | Hiển thị, bộ lọc và điều hướng bàn phím |

**Điểm nhấn kỹ thuật** — Trino thử nghiệm bị Docker dừng khi vượt giới hạn 1.800 MiB. Sau khi nâng giới hạn lên 3.200 MiB, nhóm kiểm tra chạy lại bước đối soát trên dữ liệu đã nạp và đạt đủ 24 điều kiện. Đây là một tình huống thực tế để giải thích cách đọc trạng thái container và tách lỗi tài nguyên khỏi lỗi dữ liệu.

**Giới hạn** — Các nhóm kiểm tra có mục tiêu khác nhau, không cộng thành một tỷ lệ bao phủ mã nguồn. Hai lượt Insights dùng dag.test với cơ sở dữ liệu metadata riêng. Lịch chạy tự động vẫn cần kiểm chứng.

[Kết quả ứng dụng](../../release/v1.0.0/final/evidence/tests.json) · [DAG](../../release/v1.0.0/final/evidence/airflow.json) · [Batch](../../release/v1.0.0/final/evidence/sealed_november.json) · [Báo cáo cài mới](../../release/v1.0.0/final/README.md)

### B12 · Đóng góp, giới hạn và hướng phát triển

| Kết quả đã có | Giới hạn còn lại | Thử nghiệm tiếp theo đề xuất |
|---|---|---|
| Đối soát từng ngày và truy vết theo snapshot | 61 ngày dữ liệu giả lập | Mở rộng cửa sổ, kiểm tra thêm dữ liệu đến muộn |
| CDC tới trình duyệt | 6 đợt phát trên một phân vùng | Tăng số phân vùng, đo tải kéo dài và độ trễ theo từng chặng |
| So sánh quy tắc, ML và DL | Kịch bản tổng hợp, ít lịch sử | Thu thập nhãn đã thẩm định và kiểm tra theo nhiều mùa |
| Hồ sơ có phiên bản và nhật ký | SQLite dùng trên một máy | Đo cạnh tranh cập nhật khi nhiều người cùng xử lý |
| Giám sát ba tình huống và một lần chạy 24 giờ, không cảnh báo sai | Một máy, không có sự cố mới trong 24 giờ | Theo dõi nhiều ngày và gây lỗi có chủ đích trong lúc chạy |

Nếu hội đồng yêu cầu nêu đóng góp cá nhân, chọn hai hoặc ba phần mình trực tiếp làm. Với mỗi phần, nêu vấn đề đã gặp, quyết định kỹ thuật, bằng chứng kiểm thử và điều còn hạn chế. Khi làm nhóm, ghi đúng người phụ trách từng phần.

## C. Tài liệu dùng khi chuẩn bị và trả lời phản biện

### C1 · Mẫu thiết kế thống nhất

- **Khung hình** dùng tỷ lệ 16:9, phông Arial. Gợi ý cỡ chữ cho trang mới là 32–38 pt cho tiêu đề, 20–24 pt cho nội dung và 44–60 pt cho số nổi bật.
- **Màu sắc** dùng xanh đậm `#102E43` cho nền bìa và chữ chính, xanh ngọc `#00786E` cho kết quả trọng tâm, nền sáng `#F7FAF9` cho trang nội dung. Thêm nhãn chữ để phân biệt trạng thái ngay cả khi chiếu màu kém.
- **Bốn bố cục có thể nhân bản** gồm bìa trang 1, số liệu lớn trang 2, quy trình trang 3 và ảnh kèm diễn giải trang 4. Dùng trang 8 khi cần so sánh phương pháp.
- **Chân trang mẫu** — “MerchantPulse · Dữ liệu giả lập · 01/10–30/11/2026 · Đối soát Core và Gold”. Với CDC và benchmark, thay khoảng ngày bằng điều kiện thử tương ứng.
- **Ảnh minh họa** nên cắt tập trung vào chỉ số hoặc thao tác được nói đến. Giữ bộ lọc và ngày dữ liệu khi đưa ảnh dashboard lên màn hình. Đặt công thức dài, mã phiên và đường dẫn nguồn trong Notes.

### C2 · Bản đồ demo trực tiếp

Các đường dẫn sau dùng cổng mặc định 8092. Nếu launcher đang dùng cổng khác, thay 8092 bằng cổng web của phiên đó. Dùng [hướng dẫn chuẩn bị](../../release/v1.0.0/final/README.md) khi cần mở một phiên có hồ sơ riêng.

| Thứ tự | Màn hình | Điều cần chỉ cho người xem | Khi không thể demo trực tiếp |
|---|---|---|---|
| 1 | [Tổng quan](http://127.0.0.1:8092/overview) | Kỳ, độ mới và doanh thu | [Ảnh Tổng quan](../../release/v1.0.0/evidence/overview-1440.png) |
| 2 | [Khu vực](http://127.0.0.1:8092/regions) và [Merchant](http://127.0.0.1:8092/merchants) | Chọn vùng, mở chi tiết một merchant | Dùng trang 4 và giải thích phạm vi |
| 3 | [Đối soát POS](http://127.0.0.1:8092/pos-reconciliation) | Lọc AMOUNT_MISMATCH và đọc hai số tiền | Bảng minh họa trang 5 |
| 4 | Tổng quan → Trạng thái CDC | Cửa sổ, thời điểm cập nhật, trạng thái mới hoặc cũ | [Kết quả ghi nhận](../../release/v1.0.0/final/evidence/cdc.json) và trang 7 |
| 5 | [Insights](http://127.0.0.1:8092/insights), [Phân nhóm](http://127.0.0.1:8092/insights?view=segments), [Dự báo](http://127.0.0.1:8092/insights?view=forecasts) | Phân biệt cảnh báo, cụm và dự báo | Dùng trang 8, B8 và B9 |
| 6 | Insights → Hồ sơ xử lý | Nhận xử lý, ghi chú, tải lại và xem lịch sử | [Ảnh workflow](../../release/v1.0.0/evidence/workflow.png) |

**Hai phiên demo cần phân biệt** — Phiên F5 có CDC mới cùng dữ liệu batch lưu sẵn. Phiên cài mới kiểm tra lại batch và Insights sau khi CDC đã dừng, nên giao diện hiển thị “Không khả dụng”. Nếu không có nguồn CDC đang phát, hãy giới thiệu số liệu trang 7 là kết quả đo đã lưu.

### C3 · Mười câu hỏi phản biện thường gặp

**1. Vì sao phải dùng cả batch và streaming?**

Batch xây dựng báo cáo theo kỳ có thể đối soát lại. Streaming cho biết tình hình trong vài phút gần nhất. Hai đường có thời điểm chốt và phạm vi nguồn riêng.

**2. Vì sao cần cả Spark và Trino?**

Spark điều phối công việc tính toán trên các phân vùng và ghi bảng kết quả. Trino phục vụ truy vấn SQL tương tác. Tách hai loại công việc giúp dashboard đọc bảng đã chuẩn bị thay vì khởi chạy một tác vụ Spark cho mỗi lần lọc.

**3. Vì sao dùng Iceberg khi đã có MinIO?**

MinIO lưu các tệp đối tượng. Iceberg quản lý metadata, tập tệp thuộc mỗi phiên bản bảng và snapshot. Nhờ vậy có thể ghi nhận chính xác phiên bản mà lần chạy Insights đã sử dụng.

**4. Đối soát tổng tiền đã đủ chứng minh dữ liệu đúng chưa?**

Chưa. Hai sai lệch trái dấu có thể bù nhau. Hệ thống còn kiểm tra số dòng, số mã giao dịch khác nhau, số khoản thành công, hoàn tiền theo ngày và truy vết một số giao dịch cụ thể.

**5. Nếu dashboard hiện doanh thu bằng 0 thì xử lý thế nào?**

Kiểm tra coverage, ngày báo cáo và bộ lọc. Khi ngày chưa đủ dữ liệu, giữ trạng thái thiếu. Chỉ diễn giải số 0 sau khi xác nhận ngày có dữ liệu hợp lệ.

**6. Vì sao báo cáo POS và số tín hiệu Insights có thể khác nhau?**

Bảng đối soát đếm giao dịch. Insights có điều kiện chọn tín hiệu và có thể gộp nhiều ngày thành một hồ sơ. Cần so cùng khóa, cùng phiên dữ liệu và cùng khoảng thời gian trước khi kết luận có lỗi.

**7. Lag bằng 0 có đồng nghĩa với hiển thị tức thời?**

Lag bằng 0 cho biết bên đọc đã bắt kịp vị trí nguồn tại thời điểm đo. Quá trình ghi bảng, truy vấn API và chu kỳ làm mới của trình duyệt vẫn mất thời gian.

**8. Vì sao mô hình học sâu chưa được chọn?**

Với cùng ngân sách xem xét 20 hồ sơ, Autoencoder có Precision@20 thấp hơn quy tắc trên các kịch bản đã thử. Cần thêm dữ liệu và nhãn độc lập để đánh giá khả năng tổng quát hóa.

**9. Nếu hai người cùng cập nhật một hồ sơ thì sao?**

Máy chủ kiểm tra phiên bản hồ sơ. Yêu cầu dùng phiên bản cũ nhận HTTP 409. Gửi lại cùng mã yêu cầu và cùng nội dung sau khi mất phản hồi sẽ nhận kết quả đã lưu.

**10. Có thể triển khai ngay cho ngân hàng thật chưa?**

Phạm vi đã chứng minh là một đồ án trên dữ liệu giả lập và một máy. Muốn đánh giá khả năng vận hành thực tế cần dữ liệu đại diện, tải đồng thời, phép đo dài hạn và tiêu chí chất lượng được đơn vị sử dụng chấp thuận.

### C4 · Kiểm tra trước khi trình chiếu

- [ ] Điền thông tin người trình bày và phân công thực tế. Chọn phiên bản theo thời lượng.
- [ ] Đối chiếu ngày, đơn vị tiền và cách làm tròn. Ghi rõ biểu đồ dùng dữ liệu đo hay ví dụ tự tạo.
- [ ] Kiểm tra trang 2 dùng doanh thu trước hoàn và trang 5 dùng ngoại lệ POS. Đừng dùng hai số này thay cho tổng tiền mọi giao dịch hoặc số vụ gian lận.
- [ ] Mở sẵn các tab cần thiết, xác nhận trạng thái CDC, chọn đúng cơ sở dữ liệu hồ sơ demo.
- [ ] Kiểm tra lại phông tiếng Việt, ảnh dashboard và kích thước chữ trên màn hình trình chiếu.
- [ ] Mở thử [bản PDF](MerchantPulse_Mentor_Review.pdf) ngoại tuyến. Nếu sửa slide, xuất lại PDF để hai bản khớp nhau.
- [ ] Tập nói một lượt có bấm giờ. Khi thiếu thời gian, giữ câu hỏi mở đầu, sơ đồ, một phép đối soát, kết quả và giới hạn.
