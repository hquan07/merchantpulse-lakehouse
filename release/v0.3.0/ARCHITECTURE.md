# Kiến trúc MerchantPulse · Ứng viên v0.3.0

[Phạm vi nghiệm thu](README.md) · [Cấu hình dịch vụ](../../docker/docker-compose.yml) · [Serving views batch](../../ddl/trino/serving_views.sql)

## Dữ liệu đi từ đâu đến màn hình nào?

Các mũi tên liền biểu diễn chiều dữ liệu. Mũi tên nét đứt biểu diễn điều phối. Hai khối Iceberg sử dụng môi trường riêng trong demo P10. Mã merchant trùng nhau chỉ giúp tra cứu hồ sơ tương ứng.

```mermaid
flowchart TB
    subgraph Batch["Batch · Spark và Iceberg trên MinIO"]
        Core["PostgreSQL Core"] --> B["Bronze theo cob_dt"]
        MDM["Oracle MDM"] --> B
        Switch["SFTP Switch"] --> B
        B --> S["Silver · dimension và fact"]
        S --> G["Gold · báo cáo và Merchant 360"]
        G --> T["Trino batch"]
        S --> ML["Insights · feature và đánh giá"]
        G --> ML
        ML --> Pub["Công bố run Insights"]
        Pub --> T
    end
    AF["Airflow"] -.-> B
    AF -.-> S
    AF -.-> G
    AF -.-> ML
    subgraph P10["CDC · môi trường P10 cô lập"]
        Src["Core demo"] --> D["Debezium và Kafka"]
        D --> C["Spark Structured Streaming"]
        C --> Br["Bronze CDC"]
        Br --> St["State và Silver"]
        St --> P["Đối soát và công bố snapshot"]
        P --> R["Trino CDC"]
    end
    T --> F["Flask API · 8090"]
    R --> F
    F --> N["Next.js · 8092"]
```

Iceberg REST quản lý catalog. MinIO lưu dữ liệu và metadata của bảng. Trino đọc các view phục vụ báo cáo. Flask chọn kết nối batch hoặc CDC theo endpoint. Trình duyệt gọi API cùng origin qua [cấu hình Next.js](../../frontend/next.config.ts).

## Batch · từ ngày nạp đến ngày giao dịch

1. [Các DAG Airflow](../../airflow/dags/) điều phối nguồn và từng tầng. Bronze kiểm tra mốc nghiệp vụ của nguồn trước khi nạp. Một ngày nạp có thể chứa giao dịch của ngày trước.
2. Silver chuẩn hóa dữ liệu. Dimension SCD1 giữ giá trị hiện tại. Với SCD2, một phiên bản có hiệu lực khi `effective_from <= txn_date < effective_to`. Mỗi đích Silver chỉ có một writer.
3. [Báo cáo cửa hàng theo ngày](../../code_etl/gold/report/rpt_store_daily.yml) tính lại ngày hiện tại và ngày trước để nhận giao dịch đến trễ. Grain là một cửa hàng trong một ngày giao dịch. Xem [định nghĩa KPI dùng chung](../../code_etl/shared/business/definitions.py).
4. Các bảng commit riêng. [Kiểm tra batch](../../code_etl/ops/validate_batch.py) đối soát cửa sổ trước khi sử dụng kết quả. Freshness cho biết thời điểm cập nhật. Coverage cho biết kỳ báo cáo có đủ dữ liệu hay chưa.

## CDC · từ lúc ghi giao dịch đến trình duyệt

```mermaid
sequenceDiagram
    participant Src as Core demo
    participant K as Debezium và Kafka
    participant S as Spark CDC
    participant I as Iceberg P10
    participant P as Publisher P10
    participant T as Trino CDC
    participant F as Flask
    participant N as Next.js
    Src->>K: Commit thay đổi payment sau cutover
    K->>S: Sự kiện kèm LSN và offset
    S->>I: Ghi Bronze CDC, state và Silver
    S->>S: Hoàn tất micro-batch và checkpoint
    P->>Src: Tạm dừng generator của phiên demo
    P->>K: Đọc offset cuối
    P->>I: Đối chiếu nguồn, Bronze, state, Silver và checkpoint
    alt Đối soát đạt
        P->>I: Công bố 3 cửa sổ trong một snapshot
    else Dữ liệu chưa khớp
        P->>P: Không nâng watermark đã xác minh
    end
    P->>Src: Trả generator về trạng thái trước đó
    N->>F: Yêu cầu KPI theo cửa sổ
    F->>T: Đọc serving view
    T->>I: Đọc projection đã commit
    I-->>T: Dữ liệu và mốc cập nhật
    T-->>F: Kết quả truy vấn
    F-->>N: KPI và trạng thái dữ liệu
```

- [Consumer Spark](../../code_etl/streaming/payment_txn.py) đọc Kafka theo micro-batch. Cutover dùng `no_data`, nhận thay đổi hợp lệ từ LSN biên trở đi. Thứ tự LSN và offset xác định trạng thái mới nhất. Thời điểm nghiệp vụ xác định giao dịch thuộc cửa sổ nào.
- [Publisher](../../tools/cdc/realtime.py) kiểm tra tiến độ và snapshot trước khi [ghi projection](../../tools/cdc/realtime_projection_job.py). Ba cửa sổ 5/15/60 phút cùng một lần công bố. Bronze, state, Silver và checkpoint vẫn là các bước độc lập.
- [API Flask](../../dashboard/app.py) đọc `lakehouse.serving.v_realtime_payment_dashboard` qua kết nối CDC riêng. Tuổi watermark đo thời gian từ lần đối soát đã xác minh. Để đo độ trễ từng giao dịch cần thêm mốc commit và thời điểm browser nhận dữ liệu.
- Khi bật tự làm mới, trình duyệt đọc lại sau mỗi 15 giây. Thao tác này không khởi động generator. Nếu dữ liệu quá hạn, UI ghi rõ `stale`. Nếu không xác minh được kết quả, API trả `unavailable` và dữ liệu null. Chỉ cửa sổ hợp lệ rỗng mới có tổng bằng 0.

<a id="vi-du-cdc"></a>

### Ví dụ tính KPI CDC

Giả sử cửa sổ 15 phút từ 10:00 đến trước 10:15 theo giờ Việt Nam có một PAYMENT thành công 100.000 VND, một PAYMENT thất bại 40.000 VND và một REFUND thành công 20.000 VND.

| Chỉ số | Phép tính | Kết quả |
|---|---|---:|
| Tổng amount trên panel kỹ thuật | 100.000 + 40.000 | 140.000 VND |
| Doanh thu CDC | PAYMENT thành công | 100.000 VND |
| Doanh thu ròng CDC | 100.000 − 20.000 | 80.000 VND |

Panel dùng `/api/dashboard/realtime`. Các màn hình phân tích dùng `/api/dashboard/realtime/analytics` với [quy tắc P10](../../tools/cdc/REALTIME.md#cdc-as-the-source-of-the-existing-analytical-screens). Giao dịch lúc 10:15 nằm ngoài cửa sổ minh họa. Tiền được truyền dưới dạng chuỗi thập phân để giữ độ chính xác.

## Insights · từ đầu vào đến run được hiển thị

[DAG Insights](../../airflow/dags/insights/merchant_insights_dag.py) khai báo ba Dataset kích hoạt là `rpt_store_daily`, `rpt_pos_recon_daily` và `mart_merchant_360`. Đây là điều kiện lập lịch. Bước readiness còn kiểm tra snapshot đầu vào của pipeline. DAG mặc định paused khi tạo mới.

| Bước | Kết quả cần theo dõi |
|---|---|
| readiness → features | Coverage, fingerprint và feature merchant theo ngày với dữ liệu có trước thời điểm đánh giá |
| train → evaluate | So sánh baseline với Isolation Forest và Autoencoder, đánh giá phân cụm và dự báo 7 ngày |
| score → publish → verify | Kiểm tra số dòng, snapshot và run đã công bố trước khi sử dụng kết quả |

[API Insights](../../dashboard/insights.py) đọc `v_insights_runs` và `v_insights_results` trên Trino batch. Cảnh báo dùng baseline có thể giải thích. Isolation Forest và Autoencoder được đánh giá offline. K-Means mô tả nhóm tương đồng. Dự báo dùng ETS cho các chuỗi được chọn. Xem [kết quả theo mô hình và giới hạn](../../tools/insights/COMPLETION.md).

## Truy vết khi số liệu khác nhau

| Triệu chứng | Kiểm tra đầu tiên |
|---|---|
| Tổng tiền CDC lớn hơn doanh thu | Kiểm tra PAYMENT thất bại, REFUND, bộ lọc và biên cửa sổ theo ví dụ trên. |
| Doanh thu của ngày cũ thay đổi | So ngày nạp với ngày giao dịch và khoảng tính lại của Gold. |
| Merchant 360 khác kỳ xếp hạng | So snapshot mới nhất với thuộc tính SCD2 tại thời điểm giao dịch. |
| Insights chưa phản ánh Gold mới | So snapshot trong manifest của run với nguồn hiện tại. Kiểm tra trạng thái DAG và ba Dataset. |
