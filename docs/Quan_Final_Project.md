# Kế hoạch khởi tạo dự án và repository mới

> **Trạng thái cập nhật 13/12/2026:** repo chính nằm tại `/home/hquan07/Desktop/merchantpulse-lakehouse`.
> Batch và dashboard đã phát hành `v0.1.0` (`35e5baf`), đồng bộ về develop tại `485126c`.
> P7 tại `f5733b9` đã bổ sung PostgreSQL `core.payment_txn` → Debezium/Connect → Kafka;
> xem [hướng dẫn P7](../tools/cdc/README.md) và [bằng chứng nghiệm thu](../tools/cdc/evidence/acceptance-2026-12-13.json).
> P7 chưa có Spark consumer hoặc sink Iceberg. Chưa nghiệm thu đủ 334 ngày hoặc tải batch + stream nặng đồng thời.
> Các mục kế hoạch và biên bản bên dưới giữ bối cảnh tại thời điểm viết; trạng thái tổng hợp này là mốc mới nhất.
> Kế hoạch [Next.js](plans/dashboard_nextjs_migration.md) và [ML/DL](plans/dashboard_ml_dl_ideas.md) chưa được triển khai.


## Tên đề xuất

- **Tên dự án:** **MerchantPulse Lakehouse**
- **Tên repository:** **merchantpulse-lakehouse**
- **Mô tả ngắn:** Nền tảng lakehouse giả lập cho dữ liệu thanh toán merchant, hỗ trợ batch hiện có và mở rộng CDC/streaming từ PostgreSQL.

Tên này giữ được miền nghiệp vụ merchant, gợi ý khả năng theo dõi dữ liệu gần thời gian thực, và phân biệt dự án mới với codebase hiện tại. Trước khi tạo repository công khai, nên kiểm tra tên còn trống trên Git host dự kiến.

**Mục dashboard:** [Dashboard MVP — UI/UX, các tab, API và lộ trình CDC](#dashboard-mvp).

## 1. Mục tiêu và nguyên tắc

Tạo một repository sạch từ đầu, có tài liệu và cấu trúc dễ mở rộng, dùng dữ liệu giả lập để trình diễn luồng thanh toán merchant. Giữ nguyên các công nghệ chính đang có: PostgreSQL, Oracle, SFTP, Spark, Iceberg, Airflow, MinIO, Trino và Docker Compose. **Ưu tiên hoàn thiện và nghiệm thu batch trước; chỉ sau khi batch đạt các điều kiện hoàn thành mới bắt đầu bổ sung Kafka/Debezium/streaming.**

Nguyên tắc thiết kế:

1. Repo mới độc lập; code cũ là tài liệu tham chiếu, không sao chép nguyên trạng toàn bộ.
2. Batch là sản phẩm MVP đầu tiên; hoàn thiện nghiệp vụ, backfill/đối chiếu, sau đó làm dashboard là hạng mục cuối và nghiệm thu batch baseline.
3. Chỉ sau khi batch và dashboard được nghiệm thu mới triển khai streaming trong phase riêng; CDC đầu tiên chỉ cho giao dịch core.payment_txn. CDC master, Oracle và SFTP để sau.
4. Dữ liệu giả lập, seed và kết quả có thể tái tạo; không dùng dữ liệu hoặc credential thật.
5. Trước khi khóa phiên bản Kafka/Debezium/connector, kiểm tra tương thích với Spark 3.5.0, Iceberg 1.4.3 và runtime hiện có.

## 2. Thông tin cần thu thập và chốt từ dự án ban đầu

Dùng danh sách này để lập baseline trước khi bắt đầu code. Mục tiêu là chuyển đúng quy tắc nghiệp vụ và quyết định kiến trúc, không mang theo các chi tiết ngẫu nhiên của môi trường cũ.

### A. Mục tiêu nghiệp vụ và phạm vi

- Người dùng chính của demo và câu hỏi nghiệp vụ cần trả lời.
- Báo cáo cần giữ: doanh thu theo ngày/kỳ, xếp hạng merchant theo MCC, tăng trưởng vùng, Merchant 360, lịch sử thay đổi và đối soát POS.
- Phạm vi MVP: bảng nguồn, bảng Bronze/Silver/Gold và truy vấn Trino nào phải có trong phiên bản đầu.
- Dashboard được làm ở hạng mục cuối của batch, sau khi Gold/serving views ổn định; có thể hoãn framework/UI chi tiết tới phase đó. Những phần để sau gồm CDC master, Oracle CDC, metrics stack bổ sung và đồng bộ dữ liệu ra ứng dụng khác.

### B. Hợp đồng dữ liệu nguồn

- DDL, khóa chính, kiểu dữ liệu và ý nghĩa của từng bảng PostgreSQL/Oracle; định dạng file SFTP, header/trailer và quy tắc tổng tiền.
- Quy tắc generator: seed, khoảng ngày, ngày cắt, mức tăng trưởng, giao dịch đến trễ, refund, dữ liệu POS sai lệch và các thay đổi master có chủ đích.
- Bảng nào append-only, bảng nào là snapshot hiện tại; quan hệ khóa giữa giao dịch, merchant, store và danh mục.
- Khối lượng seed kỳ vọng, thời gian tạo/nạp dữ liệu và cách kiểm tra nguồn đã seed hay chưa.
- Dữ liệu nhạy cảm giả lập nào có trong nguồn; quy tắc masking/hashing và nơi lưu salt.

### C. Quy tắc mô hình hóa và nghiệp vụ

- Định nghĩa cob_dt, múi giờ Asia/Ho_Chi_Minh, ngày giao dịch và thời gian ghi vào nguồn.
- Quy tắc Bronze idempotency/overwrite, Silver MERGE, SCD1/SCD2, point-in-time join và xử lý late-arriving data.
- Công thức KPI: giao dịch hợp lệ, doanh thu, refund, tăng trưởng, xếp hạng và đối soát.
- Danh sách cột được phép ra Gold; quy tắc PII và quyền truy cập mong muốn.

### D. Kiến trúc, phiên bản và vận hành hiện tại

- Phiên bản/image thực tế và connector/JAR đang đóng gói, nhất là Spark, Scala, Iceberg, JDBC drivers, Airflow providers, Trino và catalog.
- Các profile Compose, port host, healthcheck, volume, memory limit và yêu cầu RAM tối thiểu đã quan sát được.
- Thứ tự chạy DAG, phụ thuộc bảng, backfill/history load, bảng cờ ops, cách retry và runbook khôi phục.
- Các lỗi đã biết, giới hạn đã biết và phần nào từng chạy thực tế so với phần chỉ mới được mô tả.
- Kết quả baseline: count/sum theo ngày, số bảng từng tầng, thời gian chạy, điểm kiểm tra SQL và output được coi là đúng.

### E. CDC và các quyết định cần chủ động chốt

- Git host (GitHub/GitLab/khác), namespace/organization, repository public hay private và người có quyền truy cập.
- License nếu repo được chia sẻ; nếu chưa quyết định thì để repo private hoặc chưa gắn license.
- Mốc cutover batch → CDC, cách nạp lịch sử hiện có, retention Kafka, checkpoint bền vững và chính sách replay.
- Kafka/Debezium có được chấp nhận là thành phần mới hay không; loại triển khai broker local và ngân sách RAM dành cho streaming.
- Độ trễ mục tiêu, tiêu chí chống trùng, xử lý schema lỗi/dead-letter và cách đối chiếu CDC với nguồn.
- Có cho phép thay generator master từ xóa/nạp lại toàn bảng sang UPSERT từng khóa trong giai đoạn sau không.

## 3. Những gì kế thừa và những gì dựng mới

| Nhóm | Kế thừa về mặt thiết kế | Dựng lại trong repo mới |
|---|---|---|
| Nghiệp vụ | Merchant payment, QR/POS, refund, settlement, POS reconciliation và báo cáo hiện có | README, business overview, data dictionary và KPI glossary gọn, cập nhật |
| Dữ liệu giả lập | Seed tất định, giao dịch append-only, dữ liệu master có thay đổi theo thời gian | Generator có CLI/config rõ ràng, idempotent, kịch bản demo và fixture nhỏ để phát triển |
| Lakehouse | Bronze → Silver → Gold, Iceberg, point-in-time, SCD2, PII masking | DDL/YAML/job layout có hợp đồng nhất quán; tách riêng batch và CDC Bronze |
| Orchestration | Airflow cho daily/backfill/maintenance; Spark xử lý | DAG tối thiểu theo dependency thực; không dùng DAG để giữ stream chạy vô hạn |
| CDC | Ý tưởng PostgreSQL WAL → Debezium → Kafka → Spark Structured Streaming | Cấu hình logical replication, connector, topics, checkpoint, idempotent sink, runbook/replay |
| Triển khai | Docker Compose và các profile bật/tắt | Compose tối giản, .env.example, secret hygiene, resource budget và hướng dẫn khởi động sạch |
| Truy vấn | Trino và SQL mẫu | Bộ truy vấn demo và truy vấn đối chiếu batch/CDC được cập nhật theo schema mới |

**Không chuyển sang repo mới:** .git, .env, mật khẩu, khóa/salt, dữ liệu sinh sẵn, volume database/MinIO, log, checkpoint, cache, file IDE và artifact build. Không dùng lại nguyên docker-compose.yml nếu chưa rà service, port và resource budget.

## 4. Cấu trúc repository dự kiến

    merchantpulse-lakehouse/
    ├── README.md
    ├── .gitignore
    ├── .env.example
    ├── pyproject.toml
    ├── docker/
    │   ├── docker-compose.yml
    │   ├── airflow/
    │   ├── spark/
    │   └── kafka-connect/             # cấu hình connector, không chứa secret
    ├── docs/
    │   ├── business_overview.md
    │   ├── architecture.md
    │   ├── data_contracts.md
    │   ├── decisions/                 # ADR cho quyết định kiến trúc
    │   ├── runbooks/
    │   └── how_to_run.md
    ├── data_generator/
    ├── ddl/
    │   ├── source/
    │   ├── lakehouse/{bronze,silver,gold}/
    │   ├── ops/
    │   └── trino/
    ├── code_etl/
    │   ├── batch/
    │   ├── streaming/
    │   └── shared/
    ├── dashboard/                  # web UI read-only; framework chốt trước phase dashboard
    ├── airflow/{dags,plugins}/
    ├── sql/trino/
    └── scripts/

Có thể điều chỉnh cấu trúc sau khi xác nhận generator và ETL có nên ở cùng một Python package hay không. Mục tiêu là giữ DDL/hợp đồng dữ liệu và cấu hình triển khai ở nơi dễ tìm, đồng thời tách rõ stream consumer khỏi batch jobs.

## 5. Kế hoạch thiết lập theo giai đoạn

| Giai đoạn | Công việc | Sản phẩm bàn giao / điều kiện qua giai đoạn |
|---|---|---|
| 0. Chốt baseline | Thu thập thông tin ở mục 2; phân loại quyết định đã chốt/chưa chốt; xác nhận tên repo, Git host và visibility | Tài liệu yêu cầu, data contracts ban đầu, phạm vi MVP và ADR các lựa chọn quan trọng |
| 1. Khởi tạo repo | Tạo repo merchantpulse-lakehouse, README, .gitignore, .env.example, cấu trúc thư mục, quy ước secret và hướng dẫn local | Clone sạch; không có dữ liệu/secret; lệnh kiểm tra cấu hình Compose hoạt động |
| 2. Nền tảng tối thiểu | Dựng Compose profile cho Postgres nguồn, Postgres ops/catalog, MinIO, Iceberg REST, Spark, Airflow, Trino; chốt Oracle/SFTP bật ở profile phù hợp | Toàn bộ service cần cho batch khởi động được; healthcheck và ports ghi trong docs |
| 3. Batch vertical slice | Generator giả lập tối thiểu → PostgreSQL → Bronze Iceberg → Silver fact/dim → Gold báo cáo → Trino | Một ngày demo chạy từ đầu tới cuối; count/sum có đối chiếu; chạy lại không nhân đôi |
| 4. Hoàn thiện batch | Thêm Oracle/SFTP, SCD2, refund, settlement, POS reconciliation, backfill, PII masking, data quality và đối chiếu | Đủ nghiệp vụ batch, job chạy lại/backfill đúng; Gold và serving views ổn định |
| 5. Dashboard — hạng mục cuối của batch | Làm dashboard read-only, truy vấn các view `lakehouse.serving` qua Trino; ưu tiên tổng quan, ranking merchant, tăng trưởng vùng và POS reconciliation | KPI/filter khớp SQL; hiển thị thời điểm dữ liệu Gold cập nhật; trình duyệt không đọc Iceberg/MinIO trực tiếp |
| 6. Nghiệm thu và phát hành batch baseline | Dựng từ clone sạch, chạy batch/backfill, đối chiếu Gold và nghiệm thu dashboard; cập nhật runbook và gắn tag release | Batch + dashboard thành baseline độc lập, được đóng băng trước khi viết streaming |
| 7. CDC nền (chỉ sau batch baseline) | Bật logical replication ở PostgreSQL; thêm Kafka + Kafka Connect/Debezium trong profile `streaming`; giới hạn connector vào `payment_txn` | Connector healthy, topic nhận event; resource được đo; batch/dashboard baseline vẫn chạy như trước |
| 8. CDC tới Iceberg và hợp nhất phân tích | Spark Structured Streaming đọc Kafka, ghi Bronze CDC append-only; chọn cutover rồi MERGE giao dịch mới vào Silver fact | Restart/replay không mất hoặc nhân đôi event; Gold/dashboard chỉ nhận dữ liệu mới sau khi có cơ chế cập nhật Gold |
| 9. Hoàn thiện demo streaming | Runbook start/stop/replay, quan sát lag/WAL/checkpoint, sơ đồ, dữ liệu demo và hướng dẫn reset an toàn | Có thể dựng batch/dashboard baseline hoặc bật thêm streaming từ README và truy vết một giao dịch |

### Trạng thái nghiệm thu Giai đoạn 3 (2026-12-11)

Đã đạt slice PostgreSQL → Bronze → Silver dim/fact → `gold.rpt_store_daily` → Trino cho
`cob_dt=2026-11-30`, sử dụng seed generator có sẵn. PostgreSQL, Bronze và Silver khớp 14.950 giao dịch,
tổng amount 5.572.508.000,00 VND. Chạy lại Bronze, hai dim, fact và Gold không tăng duplicate hoặc đổi count/sum.
Chi tiết kết quả, giới hạn cửa sổ ngày và hướng dẫn chạy lại: [runbook P3](runbooks/p3_batch_demo.md).

Nhánh `feature/3-batch-vertical-slice` dựa trên `cdc1c79` của feature hạ tầng vì develop còn thiếu
`4e99bbb`, `cdc1c79` tại thời điểm tạo nhánh. Commit sửa driver RAM merchant dim: `587e193`.
Chưa merge vào develop/main. Các nghiệp vụ và mở rộng Giai đoạn 4 trở đi vẫn chưa được nghiệm thu.

### Trạng thái triển khai Giai đoạn 4 (11–12/12/2026)

Đã hoàn thiện đường chạy batch có giới hạn `batch_window_dag`: Oracle/SFTP, 6 dim SCD2,
refund/settlement/POS, masking, data quality và đối chiếu, Gold/serving. Nghiệm chứng trên
`start=2026-11-29`, `end=2026-11-30`, thêm ingestion boundary 28/11: nguồn/Bronze/Silver
khớp 51.949 giao dịch, amount 19.167.894.000 VND. Lượt đầu qua 86 gate; rerun cùng window
qua 89 gate; backfill cũ riêng 29/11 qua 85 gate, tự giữ mốc Gold 30/11. Cả 29 fingerprint
nghiệp vụ không đổi ở hai bài chạy lại; 3 DagRun success. Nguồn vẫn 3.976.919 giao dịch và
668 file SFTP, không seed/sim-day/rebuild hoặc xóa volume.

Đây là nghiệm chứng **cửa sổ nhỏ**, chưa phải nghiệm thu toàn lịch sử 334 ngày. Gold 28–29/11
khớp nguồn đầy đủ; 30/11 còn provisional vì chưa ingest 01/12. SCD2 thay đổi đa ngày và tăng
trưởng D/W/M có fixture riêng; nguồn master vẫn đứng 30/11, không giả định đã tái dựng các
thay đổi trước snapshot. `serving.v_batch_coverage` công bố kỳ chưa đủ dữ liệu. Chưa mở rộng
backfill dài trên máy đầy swap. Dashboard (Giai đoạn 5), nghiệm thu/release (6) và CDC (7+)
chưa triển khai.

Chi tiết phân loại đã có/thiếu/cần sửa, dependency Gitflow, vận hành và giới hạn:
[runbook P4](runbooks/p4_batch.md). Bằng chứng máy đọc được và metadata thực tế:
[docs/evidence/p4](evidence/p4/README.md). Các feature P4 xếp chồng trên P3/hạ tầng;
chưa push hoặc merge main/develop. Kết thúc với DAG window paused, không còn Spark app/DagRun chạy.

### Phạm vi chốt P4 trước P5 (12/12/2026)

Chọn ngày báo cáo 30/11/2026, dùng dữ liệu giao dịch 01/10–30/11 làm hai tháng đối chiếu.
Replay từ nguồn hiện có theo từng chặng tối đa 7 ngày, khớp 920.894 giao dịch với tổng
339.567.408.000 VND. Ngày 30/11 được chốt bằng 55 giao dịch vốn đã ghi vào PostgreSQL
sang 01/12, giới hạn theo ngày giao dịch. Đây là phần dữ liệu đến trễ của cutoff, không phải
ingestion đầy đủ 01/12. Mốc cả ba nguồn vẫn là 30/11.

Cổng chốt P4 kiểm đủ dữ liệu D/W/M/30D và kỳ so sánh, đối chiếu theo grain của từng báo cáo,
rank kỳ trước và biến động hạng, tăng trưởng vùng, Merchant 360, settlement, POS và PII.
Bài SCD2 dùng nguồn PostgreSQL và namespace Iceberg cô lập, qua JDBC → Bronze → Silver → Gold
khi đổi MCC/chi nhánh và khi retry. Các giao dịch đến muộn vẫn lấy version theo ngày giao dịch.

Cổng chốt kỳ qua 24 kiểm tra. Replay chặng qua biên tháng và chặng cutoff qua 25 kiểm tra,
giữ nguyên 10 fingerprint nghiệp vụ của Silver/Gold. Cửa sổ phục vụ demo P5 đã có phạm vi xác định. Với dữ liệu trước snapshot master 30/11,
các báo cáo dùng version ban đầu còn lưu được. Bằng chứng nhiều phiên bản từ fixture chỉ xác nhận
hành vi từ ngày bắt đầu nhận snapshot liên tiếp. Nạp toàn bộ 334 ngày và dựng từ clone sạch
không thuộc lần chốt kỳ này. Xem [runbook](runbooks/p4_batch.md) và
[bằng chứng P4](evidence/p4/README.md).

<a id="dashboard-mvp"></a>

### Dashboard MVP: UI/UX, các tab, API và lộ trình CDC

**Hướng sản phẩm đã chốt:** quản lý xem nhanh KPI trước; RM/analyst drill-down sau. Dashboard là hạng mục cuối của batch, trước tag baseline và trước streaming. Chưa khóa framework, màu sắc hay API service riêng. Nguồn đọc là các view `lakehouse.serving`; không để trình duyệt kết nối trực tiếp tới Trino, Iceberg hoặc MinIO.

#### Khung UI/UX

- **Desktop-first, management-first:** landing page cho quản lý xem KPI/trend; RM/analyst mở chi tiết qua drill-down. Responsive xuống tablet; sidebar hoặc thanh điều hướng trái cho 5 tab; tiêu đề trang có mô tả ngắn và `data as of`.
- **Bộ lọc theo ngữ cảnh:** kỳ/ngày, tỉnh/vùng, MCC, merchant/store. Chỉ hiển thị filter mà view hiện tại hỗ trợ; không giả vờ áp một filter toàn cục nếu chỉ một số bảng Gold có trường đó.
- **Định dạng rõ:** tiền VND có dấu phân tách hàng nghìn, tỷ lệ hiển thị %, tăng/giảm có nhãn và màu nhưng vẫn có dấu/giá trị số; tooltip định nghĩa revenue/net revenue/refund rate.
- **Tổng hợp KPI đúng trọng số:** không lấy trung bình đơn giản của `avg_ticket`, `success_rate` hay `refund_rate` khi gộp nhiều store/merchant; tính từ numerator/denominator theo định nghĩa nghiệp vụ dùng chung hoặc query đúng grain tổng hợp.
- **PII:** không hiển thị tên/số điện thoại chủ merchant trong dashboard tổng quan; chỉ đưa trường đã mask vào trang chi tiết nếu nghiệp vụ cần, và vẫn giữ truy cập read-only.
- **Trạng thái dữ liệu:** ghi ngày `cob_dt`/kỳ mới nhất, thời điểm Gold được cập nhật nếu pipeline cung cấp được, trạng thái đang tải, không có dữ liệu và lỗi truy vấn. Kỳ chưa đủ dữ liệu so sánh phải hiện “chưa đủ kỳ”, không vẽ tăng trưởng như 0%.
- **Drill-down có giới hạn:** click KPI/chart mở bảng chi tiết có sort, phân trang và export có kiểm soát; không tải hàng trăm nghìn dòng về browser.

#### Các tab MVP đã thống nhất

| Tab | Nội dung chính | Biểu đồ/bảng đề xuất | View dữ liệu gợi ý |
|---|---|---|---|
| **Tổng quan** | Cho quản lý thấy nhanh doanh thu ròng, số giao dịch, ticket trung bình, tỷ lệ thành công/hoàn tiền và kỳ đang xem | KPI cards; trend revenue/net revenue; POS vs QR; top merchant/khu vực; click-through sang chi tiết; freshness | `v_store_sales_daily`, `v_merchant_sales_period`, `v_store_sales_period`, `v_region_sales_period` |
| **Doanh thu** | Phân tích ngày/tuần/tháng, merchant/store, refund và phương thức thanh toán | Line chart theo ngày; grouped bar theo tuần/tháng; bảng merchant/store sortable; bar POS/QR; success/refund rate trend; so sánh kỳ trước/cùng kỳ | `v_store_sales_daily`, `v_store_sales_period`, `v_merchant_sales_period` |
| **Merchant** | So sánh merchant trong MCC và xem hồ sơ Merchant 360/recommendation | Ranking table theo MCC với rank/growth/rank change; scatter revenue-vs-growth; merchant detail cards (30d/15d/MTD); bảng gợi ý sản phẩm kèm lý do | `v_merchant_rank_mcc`, `v_merchant_sales_period`, `v_merchant_360_latest`, `v_merchant_recommendation` |
| **Khu vực** | So sánh vùng/tỉnh/quận/chi nhánh và drill từ cấp lớn xuống cấp nhỏ | Horizontal bar revenue theo `geo_level`; bar/rank tăng trưởng; bảng merchant/store count; drill-down theo cấp | `v_region_sales_period` |
| **Đối soát POS** | Theo dõi sai lệch Core–Switch và tìm merchant/ngày cần xử lý | KPI số tiền chênh và giao dịch lệch; stacked bar theo `recon_status`; trend theo `txn_date`; bảng ngoại lệ merchant/core amount/switch amount/diff amount | `v_pos_recon_daily` |

**Không đưa bản đồ vào MVP**: dữ liệu Gold hiện có mã/tên địa lý nhưng không thấy tọa độ hay ranh giới bản đồ. Có thể thêm bản đồ sau khi quyết định nguồn geo boundary và kiểm tra quyền dùng dữ liệu đó. Lịch sử SCD2 có thể là trang chi tiết trong tab Merchant ở phiên bản sau; không cần thêm tab vận hành riêng vào dashboard nghiệp vụ đầu tiên. **MVP chưa cần phân quyền theo vai trò**; dashboard chỉ đọc. Nếu chia sẻ ngoài máy cá nhân thì phải chốt authentication/access boundary trước khi mở truy cập.

#### API: có nên dùng không?

**Đã chốt: có lớp API/server-side; chưa tách thành một microservice riêng ở MVP.** Server của dashboard gọi Trino và trả dữ liệu cho UI. Browser không nhận credential Trino và không gửi SQL tùy ý.

- Định nghĩa một contract nhỏ cho overview, sales, merchant ranking/360, region, POS reconciliation và freshness.
- Chỉ cho query tới danh sách view đã duyệt; dùng parameter binding/validate filter, giới hạn thời gian/kết quả, pagination và query timeout.
- Dùng Trino principal read-only; cất credential phía server; bật cache ngắn theo filter/kỳ và invalidation khi Gold refresh.
- Tách API thành service riêng sau này khi cần nhiều client, auth/authorization tập trung, cache/quotas độc lập hoặc deploy UI/API riêng.
- Chưa chọn framework. Đây là quyết định riêng của phase dashboard sau khi batch/Gold ổn định; mọi thư viện/service mới phải được ghi vào compatibility/resource plan.

#### Giữ sẵn đường tích hợp CDC

- Dashboard luôn đọc **Gold/serving qua API**, không đọc Kafka, Bronze CDC hay Silver trực tiếp; nhờ vậy không đổi UI khi nguồn dữ liệu chuyển từ batch sang CDC.
- Sau CDC, Bronze/Silver có thể cập nhật nhanh hơn nhưng dashboard chỉ mới hơn khi Gold được refresh. Cần chọn nhịp Gold riêng (batch trước; micro-batch/incremental ở phase sau) và hiển thị freshness theo commit Gold, không lấy Kafka lag làm thời điểm dữ liệu báo cáo.
- Hiển thị riêng `Gold last updated` và `stream lag`; không gộp thành một chỉ báo “real-time”. UI chỉ tăng nhịp refresh sau khi Gold refresh và API/cache được đo ổn định.
- Giữ endpoint/query contract ổn định; phía API quyết định cache TTL theo Gold snapshot/cob_dt và đo query latency. Khi Gold refresh thường xuyên hơn, rút TTL sau khi đo, không giả định cache tự invalidates.
- CDC không được làm thay định nghĩa KPI: revenue, refund, success và point-in-time phải giữ cùng contract với dashboard baseline; mọi thay đổi cần đối chiếu lại batch release `v0.1.0`.

### Gitflow và quy trình triển khai

Dùng Gitflow theo **hai phase có cổng**: phase đầu chỉ phát triển và phát hành batch; chỉ sau khi batch được nghiệm thu và gắn tag baseline mới mở nhánh CDC/streaming. Remote origin hiện ở GitHub; quy trình dưới đây vẫn tách CI khỏi thao tác deploy. Đợt P4 này kiểm tra local/runtime, chưa chạy CI trên Git host.

| Nhánh | Tạo từ | Mục đích | Merge vào |
|---|---|---|---|
| `main` | Nhánh khởi tạo | Bản ổn định, có thể dựng/demo; mỗi lần phát hành được gắn tag phiên bản | Nhận `release/*` và `hotfix/*` |
| `develop` | `main` | Tích hợp các thay đổi cho phiên bản kế tiếp | Nhận `feature/*` và `bugfix/*` |
| `feature/<issue>-<slug>` | `develop` | Phase batch: generator, Bronze/Silver/Gold, DAG, backfill, data quality. Sau khi batch gate đạt mới tạo nhánh cho Kafka/Debezium/CDC | PR vào `develop` |
| `bugfix/<issue>-<slug>` | `develop` | Sửa lỗi thông thường trong nhánh phát triển | PR vào `develop` |
| `release/<version>` | `develop` | Ổn định phiên bản, cập nhật changelog/docs, kiểm tra tương thích và chạy acceptance checklist | Merge vào `main`, sau đó merge ngược về `develop` |
| `hotfix/<version>-<slug>` | `main` | Sửa lỗi ảnh hưởng bản ổn định đã phát hành | Merge vào `main`, gắn patch tag, rồi merge ngược về `develop` |

#### Luồng làm việc

1. **Phase batch:** tạo issue và nhánh `feature/*` hoặc `bugfix/*` từ `develop`; chưa tạo nhánh/tích hợp CDC. Mọi thay đổi tập trung hoàn thiện batch end-to-end.
2. Commit theo nhóm thay đổi nhỏ, mô tả hành động rõ ràng; có thể dùng tiền tố `feat:`, `fix:`, `docs:`, `chore:` để dễ đọc lịch sử.
3. Mở Pull Request về `develop`, ghi phạm vi, cách kiểm tra, ảnh hưởng cấu hình/schema và tài liệu cần cập nhật. Không commit `.env`, secret, dữ liệu sinh sẵn, volume hay checkpoint.
4. Kiểm tra phù hợp với thay đổi phải đạt trước khi merge (syntax, Compose, hợp đồng, runtime và dashboard). **Ngoại lệ đã chốt cho P6/v0.1.0:** chạy và lưu bằng chứng thủ công; chưa tích hợp CI/CD, không thêm workflow/pipeline. CI trong roadmap chỉ áp dụng khi được yêu cầu ở giai đoạn sau.
5. **Release batch + dashboard:** chỉ khi batch và dashboard đạt cổng nghiệm thu, tạo `release/0.1.0-batch` từ `develop`; đóng băng tính năng, cập nhật README/runbook/version pin và sửa lỗi trên release branch.
6. Khi cả batch và dashboard checklist đạt, merge release branch vào `main`, tạo tag baseline bất biến `v0.1.0`, rồi merge sửa lỗi release về `develop`. Tag này bao gồm dashboard và là mốc tham chiếu trước streaming.
7. **Chỉ sau tag `v0.1.0`:** bắt đầu phase CDC bằng các nhánh `feature/cdc-<issue>-<slug>` từ `develop`. CI vẫn chạy toàn bộ batch + dashboard gate; thêm kiểm tra connector, offset/checkpoint, replay, dedupe và đối chiếu CDC.
8. Khi CDC đạt điều kiện phát hành, tạo `release/0.2.0-streaming` từ `develop`; streaming phải nằm trong Compose profile tùy chọn và không đổi hành vi batch mặc định. Merge vào `main`, tạo tag `v0.2.0`, rồi merge release fixes về `develop`.
9. Hotfix bắt đầu từ tag/`main` ổn định; sửa đúng phạm vi release đang lỗi, phát hành patch tag (ví dụ `v0.1.1` nếu sửa baseline batch), rồi merge ngược về `develop`. Không đưa feature CDC vào hotfix batch.

#### Gắn Gitflow với triển khai demo

- **Local development:** chạy Docker Compose từ nhánh feature/develop với dữ liệu giả lập riêng; không dùng volume hoặc credential của môi trường khác.
- **Release candidate batch (`v0.1.0`):** bật batch và dashboard; xác nhận dựng từ clone sạch, daily/backfill, count/sum, Trino views, dashboard KPI/filter/freshness và reset. Không cần Kafka/Debezium.
- **Release candidate CDC (`v0.2.0` trở đi):** bật thêm profile `streaming`; kiểm tra restart/replay, offset/checkpoint, lag, đối chiếu với tag batch baseline và xác nhận batch vẫn chạy được độc lập.
- **Bản ổn định:** chỉ dùng source/tag trên `main`; pin image/dependency theo version, không dùng `latest`. Tag ghi nhận đúng commit dùng cho demo/release.
- **Triển khai tự động:** ở giai đoạn repo đầu tiên, CI chỉ cần kiểm tra và build artifact/image nếu có; chưa tự động deploy ra môi trường bên ngoài. Khi Git host và môi trường đích được chốt, mới thêm job deploy tương ứng. Mọi secret deploy nằm trong secret store của Git host hoặc môi trường triển khai, không lưu trong repo.
- **Compose profiles:** batch là profile mặc định; dashboard là hạng mục cuối của batch baseline. Profile `streaming` chỉ bật sau tag batch + dashboard `v0.1.0`, không làm thay đổi cách dựng batch/dashboard mặc định.

#### Quy tắc bảo vệ nhánh đề xuất

- Không commit trực tiếp lên `main`; mọi thay đổi đi qua PR.
- Bật branch protection cho `main` và `develop` nếu Git host hỗ trợ; mọi PR phải giữ batch checks xanh. Sau khi mở phase CDC, PR CDC phải chạy thêm CDC checks; tag batch baseline không bị di chuyển hoặc ghi đè.
- Không bắt buộc hai người review cho repo cá nhân; có thể yêu cầu một approval khi repo có cộng tác viên.
- Không force-push hoặc rebase các nhánh release đã chia sẻ; chỉ xóa nhánh feature/bugfix sau khi merge.
- Ghi rõ trong release notes các thay đổi schema, migration, biến môi trường mới, thao tác reset có thể xóa volume và giới hạn tương thích.

### Cấu hình cài đặt khởi điểm cho Kafka, Spark và các service

Các giá trị dưới đây là **baseline cho demo local**, không phải sizing production. Chốt con số cuối sau khi chọn Git/Compose image, kiểm tra compatibility matrix và đo trên máy chạy dự án. Giữ cùng một nguồn cấu hình có kiểm soát; tránh cấu hình lệch giữa file Compose, biến môi trường và connector JSON.

| Thành phần | Cấu hình khởi điểm đề xuất | Lưu ý |
|---|---|---|
| Kafka broker | Một broker KRaft, một node, replication factor 1; bật healthcheck; không coi là HA | Chỉ phù hợp local/demo; dùng image/version pin, không dùng `latest` |
| Topic CDC giao dịch | Tên `cdc.core.payment_txn`; bắt đầu 1 partition, replication factor 1, `cleanup.policy=delete`, retention khởi điểm 3 ngày | Key theo `txn_id`; một partition đủ cho demo nhỏ và giữ thứ tự toàn topic. Tăng partition chỉ khi đo thấy cần throughput/parallelism; thay partition có thể ảnh hưởng phân bố key và thứ tự giữa partition |
| Topic nội bộ Kafka Connect | Tạo riêng topic config, offset và status; mỗi topic 1 partition trong môi trường một broker; đặt cleanup compact | Đây là metadata của Connect, không dùng chung với topic dữ liệu; tạo trước với cấu hình phù hợp thay vì để auto-create theo default broker |
| Kafka Connect + Debezium | Một worker cho local demo; connector PostgreSQL chỉ include bảng `core.payment_txn`; đặt tên slot/publication riêng, cấu hình restart và log rõ | Pin Debezium plugin cùng version Connect; cấu hình topic key/value rõ. Bắt đầu JSON có schema theo khả năng tương thích đã kiểm tra; chưa thêm Schema Registry vào MVP |
| PostgreSQL nguồn | Bật `wal_level=logical`; đặt `max_replication_slots` và `max_wal_senders` ít nhất theo số connector cộng dự phòng; tạo user connector quyền tối thiểu | Hiện nguồn là Postgres 15; restart container nếu cần để áp dụng tham số. Mặc định PK `txn_id` phù hợp delete/update metadata nếu sau này capture chúng. Theo dõi WAL/slot khi connector dừng |
| Spark batch | `spark.cores.max=1`, executor 1g/1 core, driver 512m; worker quảng bá 2560m/2 cores, container 3584m (điều chỉnh 12/12/2026) | Batch giữ `spark_pool=1`; sức chứa worker dành chỗ cho executor streaming tương lai. Executor đã nằm trong RAM worker, không cộng hai lần. Chưa chứng minh peak batch + stream |
| Spark streaming | Sau tag batch baseline: dự trù 1 app/1 executor 1g/1 core trên worker chung; driver riêng trần 1024m, heap 512m | Chưa triển khai trong P6. Khởi điểm `processingTime=30 seconds`, `maxOffsetsPerTrigger=1000`; đo lag/batch duration trước khi tăng. Pin connector khớp Spark/Scala |
| Spark session / Iceberg | Tạo một SparkSession dài hạn cho streaming với cùng Iceberg REST catalog, MinIO endpoint, credentials qua environment và timezone `Asia/Ho_Chi_Minh`; checkpoint riêng theo query | Dùng `foreachBatch` + `MERGE`/dedupe theo event key để sink chịu được replay. Không nhầm checkpoint của Spark với Kafka consumer offset do Spark quản lý |
| Checkpoint | Gắn Docker named volume bền vững cho driver stream trong demo một máy; ví dụ mount tới `/opt/checkpoints/payment_txn` | Không xóa volume khi restart bình thường; muốn replay từ đầu thì tạo checkpoint mới có chủ đích. Nếu chuyển sang driver/worker nhiều node hoặc môi trường phân tán, chuyển checkpoint sang storage dùng chung đã kiểm chứng |
| Iceberg/MinIO/REST catalog | Giữ catalog và bucket hiện hữu; tạo bảng Bronze CDC riêng dạng append-only, không ghi stream vào Bronze batch đang overwrite theo `cob_dt` | Theo dõi file nhỏ/snapshot do micro-batch tạo; maintenance chỉ xóa dữ liệu sau khi xác nhận còn trong recovery/replay window |
| Airflow | Tiếp tục điều phối batch, backfill, source simulator và maintenance; stream app quản lý như service riêng trong Compose profile `streaming` | Có thể thêm DAG giám sát freshness/lag hoặc báo lỗi; không để task Airflow chạy vô hạn thay process supervisor |
| Trino | Giữ trần 1800m, heap 768m; dashboard dự trù 256 MiB | Trino phải healthy trong batch_window/quality và khi phục vụ dashboard. Lên lịch backfill nặng riêng, giữ định nghĩa KPI/serving ổn định |
| Resource cho Docker | Batch hiện tại: 12624 MiB (12,33 GiB); cộng dashboard dự trù 256 MiB thành 12,58 GiB. Sau baseline, Kafka 1536 MiB + Connect 1024 MiB + stream driver 1024 MiB đưa tổng lên 16464 MiB (16,08 GiB) | Đây là tổng trần/ngân sách, chưa phải benchmark thực dùng. Máy ~22,7 GiB dành ~5 GiB cho OS/apps và ~1,5 GiB dự phòng. Source-seed/airflow-init là tải khởi tạo riêng. Xem [runbook tài nguyên](../release/v0.1.0/README.md) |

#### Thứ tự cài đặt và cấu hình

1. Chốt version pin cho Kafka broker, Kafka Connect/Debezium, Spark Kafka connector, Spark 3.5.0 và Iceberg 1.4.3; kiểm tra artifact Spark/Scala trước khi build image.
2. Cấu hình Postgres logical replication, tạo connector user, sau đó xác nhận `wal_level`, slot capacity và quyền truy cập từ network Compose.
3. Khởi động profile nền tảng, chờ Postgres/Kafka healthcheck; tạo ba internal topics của Connect và topic CDC với partitions/retention đã thống nhất.
4. Khởi động Connect, đăng ký connector chỉ cho `core.payment_txn`, kiểm tra snapshot/cutover để không replay mù toàn bộ lịch sử hoặc tạo khoảng trống giữa batch và CDC.
5. Khởi động stream consumer với checkpoint mới và riêng biệt; theo dõi Kafka lag, tốc độ xử lý, batch duration, lỗi parse, WAL retained và commit Iceberg.
6. Chạy giao dịch giả lập mới; đối chiếu `txn_id`/count/amount từ nguồn tới topic, Bronze CDC, Silver fact và truy vấn Trino.
7. Restart broker/Connect/consumer theo từng bước để xác nhận connector offset và checkpoint được giữ. Không xóa replication slot/checkpoint như thao tác dọn dẹp thông thường.

#### Thông số cần đo trước khi tăng partitions hoặc RAM

- Throughput và kích thước event khi `source_simulate_dag` ghi một ngày; Kafka lag tăng hay giảm khi consumer chạy.
- Thời gian mỗi micro-batch, executor/driver memory, GC, CPU, kích thước file Iceberg và tốc độ commit.
- Mức RAM thực tế của Docker khi bật đồng thời Kafka, Connect, Spark streaming, Airflow và Trino.
- Thời gian phục hồi sau consumer restart, connector restart và replay; tốc độ WAL được giải phóng sau khi slot bắt kịp.

MVP nên bắt đầu 1 partition, 1 connector và 1 stream consumer. Chỉ tăng partition khi cần tăng parallelism và có tiêu chí ordering rõ ràng; chỉ tăng RAM/cores sau khi quan sát được bottleneck. Các tham số Kafka topic/Connect được đối chiếu với [Kafka topic configuration](https://kafka.apache.org/42/configuration/topic-configs/) và [Kafka Connect user guide](https://kafka.apache.org/26/kafka-connect/user-guide/); yêu cầu logical replication và rủi ro WAL dựa trên [Debezium PostgreSQL connector documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html). Spark Kafka source có option giới hạn tốc độ `maxOffsetsPerTrigger`, theo [Spark Structured Streaming Kafka integration](https://spark.apache.org/docs/3.5.0/structured-streaming-kafka-integration.html).

### Rà soát tương thích phiên bản hiện có

Đây là đối chiếu tĩnh các version/config đang ghi trong codebase, không phải xác nhận runtime. Docker API hiện không truy cập được trong phiên rà soát nên chưa thể chạy stack để xác nhận integration.

| Cặp/thành phần | Kết quả | Nhận xét và việc cần làm |
|---|---|---|
| Spark 3.5.0 + Scala 2.12 + Iceberg Spark runtime 1.4.3 | **Khớp** | Code tải đúng artifact `iceberg-spark-runtime-3.5_2.12`; Iceberg 1.4.3 có hỗ trợ Spark 3.5. Bộ này cũ hơn các bản đang được duy trì, nhưng không thấy xung đột theo dòng version |
| Spark worker/master Java + Airflow Spark driver Java | **Đồng bộ, image đã kiểm tra** | Spark base `apache/spark:3.5.0-python3` dùng Java 11; Airflow image copy cùng Java runtime từ Spark stage. Hai image đã build; Airflow `spark-submit --version` xác nhận Spark 3.5.0 và Java 11 |
| Airflow 2.10.0 + Python 3.11 | **Image đã build, smoke check đạt** | Python 3.11.9, Airflow 2.10.0, `SparkSubmitOperator` và PySpark 3.5.0 import được. Spark provider dùng PySpark đã đóng gói trong Spark thay vì tải bản PyPI độc lập |
| Airflow 2.10.0 + Postgres 15 metadata | **Khớp về major version** | Không thấy xung đột giữa hai version đã pin; giữ DB riêng cho Airflow/ops/catalog như hiện tại |
| Trino 481 + Iceberg REST + MinIO S3 | **Khớp theo cấu hình** | Trino config đang dùng REST catalog và native S3 (`fs.native-s3.enabled=true`), phù hợp hướng cấu hình Trino 481. Vẫn cần smoke test đọc Iceberg table trên MinIO sau khi build image |
| Iceberg REST server 1.6.0 + Iceberg client 1.4.3 | **Cần kiểm chứng giao thức** | REST catalog là giao thức dùng chung giữa engine/catalog, nên không cần số version trùng nhau; tuy vậy chưa có compatibility matrix xác nhận chính xác cặp image này. Giữ nguyên chỉ khi Spark tạo/ghi bảng và Trino đọc được cùng bảng trong smoke test |
| PostgreSQL 15 + Debezium PostgreSQL connector | **Tương thích có điều kiện** | PostgreSQL 15 hỗ trợ logical decoding; phải bật `wal_level=logical`, cấp quyền replication và đủ slot/sender. Phải theo dõi slot vì slot có thể giữ WAL khi connector dừng |
| Kafka broker + Kafka Connect/Debezium + Spark Kafka connector | **Chưa thể xác nhận** | Repo chưa có version Kafka, Connect, Debezium hay Spark Kafka artifact. Cần chốt chúng cùng một compatibility set; artifact Spark phải theo đúng Spark 3.5.x và Scala 2.12, ví dụ artifact dòng `spark-sql-kafka-0-10_2.12` với version khớp Spark |
| Các tag base và Python package khác | **Pin chưa đủ chặt** | `postgres:15-alpine`, `gvenzl/oracle-xe:21-slim`, `atmoz/sftp:alpine` là tag dạng major/floating; `boto3` chưa pin version. Với repo mới nên pin tag patch hoặc digest, đồng thời dùng constraints cho Airflow để build tái lập |

#### Khuyến nghị chốt version cho repo mới

- **Giữ nguyên dòng công nghệ**, chưa đổi Airflow major version để tránh kéo theo thay đổi DAG/provider.
- **Python baseline: 3.11.x cho project code** (venv PyCharm, generator, Airflow, Spark driver/executors và CLI); đặt `requires-python = ">=3.11,<3.12"` và Ruff target `py311`. Airflow 2.10 và Spark 3.5 hỗ trợ Python 3.11; provider set vẫn cần xác nhận qua image build.
- Pin Airflow image thành `apache/airflow:2.10.0-python3.11`. Spark upstream base có alias `python3` không nêu minor, vì vậy custom Spark image cung cấp Python 3.11 tường minh và đặt `PYSPARK_PYTHON` cùng `PYSPARK_DRIVER_PYTHON` cho driver/executors.
- Cấu hình hiện tại dùng base `apache/spark:3.5.0-python3` (Java 11); custom image nâng Python lên 3.11 và Airflow copy cùng Java runtime. Khi cần tái lập build chặt hơn, pin digest base image sau khi hoàn tất kiểm chứng cả stack.
- Nếu ưu tiên bám code hiện có, giữ Spark 3.5.0 + Iceberg 1.4.3 cho baseline đầu tiên. Nếu ưu tiên repo mới có thời hạn duy trì dài hơn, cân nhắc nâng đồng bộ trong cùng dòng Spark 3.5 lên patch hiện hành và Iceberg 1.12.x; Iceberg công bố hỗ trợ Spark 3.5, nhưng cần build và kiểm tra tất cả thao tác đang dùng (`MERGE`, S3FileIO, REST catalog, Trino read) trước khi chốt.
- Giữ Trino 481 nếu bộ query hiện tại đã chạy; khi nâng Trino, xác minh lại property REST catalog và native S3 của đúng version mới.
- Chưa gắn version cụ thể cho Kafka/Debezium trong tài liệu vì phải chốt đồng thời broker, Connect runtime, plugin Debezium và Spark Kafka connector. Pin tất cả bằng tag/digest và dependency artifact, không để floating tag.
- Với Iceberg REST server, không cố ép version số phải bằng Iceberg client; chốt theo giao thức và smoke test đa engine.

Tài liệu chính thức đối chiếu: [Airflow 2.10 prerequisites](https://airflow.apache.org/docs/apache-airflow/2.10.0/installation/prerequisites.html) liệt kê Python 3.11/3.12; [PySpark 3.5 installation](https://spark.apache.org/docs/3.5.0/api/python/getting_started/install.html) liệt kê Python 3.8 trở lên; [Airflow Docker image changelog](https://airflow.apache.org/docs/docker-stack/changelog.html) ghi thay đổi default Python/image tags; [Iceberg release notes 1.4.3](https://github.com/apache/iceberg/blob/main/site/docs/releases.md) nêu Spark 3.5 support; [Iceberg multi-engine support](https://iceberg.apache.org/multi-engine-support/) liệt kê runtime Spark 3.5; [Spark 3.5.0 release notes](https://spark.apache.org/releases/spark-release-3-5-0.html) và [Spark Docker tags](https://github.com/apache/spark-docker/blob/master/versions.json) cho thấy Java 11/17 variants; [Airflow 2.10 release notes](https://airflow.apache.org/docs/apache-airflow/2.10.0/release_notes.html) ghi Python 3.12 support; [Trino 481 release notes](https://trino.io/docs/current/release/release-481.html) ghi thay đổi sang native object storage support.

## 6. Tiêu chí repo mới sẵn sàng cho MVP

- Một người mới clone repo có thể khởi động profile batch theo hướng dẫn, seed dữ liệu giả lập và xem được ít nhất một báo cáo qua Trino.
- Batch baseline release cần bao gồm dashboard read-only đã nghiệm thu; đây là hạng mục cuối sau khi batch/Gold ổn định và trước phase streaming.
- Có lệnh reset demo được mô tả rõ và cảnh báo chính xác dữ liệu volume nào bị xóa.
- DDL, generator, YAML, DAG, cấu hình connector và tài liệu dùng cùng tên bảng/cột.
- Secret chỉ nằm trong môi trường local; .env.example chỉ chứa placeholder.
- Batch có đối chiếu count/sum; CDC có replay/restart, event identity và consumer lag.
- Compose profile streaming tùy chọn; batch vẫn chạy nếu không bật Kafka/Debezium.
- Phiên bản Spark/Iceberg/Kafka connector được pin và ghi trong compatibility note sau khi kiểm tra thực tế.
- README phân biệt rõ demo local với triển khai production; không tuyên bố HA hoặc exactly-once toàn tuyến nếu chưa có bằng chứng.

## 7. Rủi ro cần tránh khi bắt đầu mới

- Chép nguyên repo cũ khiến cấu hình cũ, workaround và tài liệu dài không còn đúng với kiến trúc mới.
- Bật CDC cho master trước khi sửa generator: xóa/nạp lại toàn bảng có thể tạo lượng event giả và lịch sử SCD2 sai ý nghĩa.
- Chạy Debezium lần đầu trên toàn bộ lịch sử mà không tính dung lượng/time: dùng batch làm baseline rồi chốt mốc cutover rõ ràng.
- Tin checkpoint đồng nghĩa không có duplicate: sink cần khóa event ổn định và xử lý idempotent.
- Chạy đồng thời batch Spark và stream Spark trên laptop mà chưa ước lượng RAM/CPU; profile lakehouse + batch sau điều chỉnh có trần 12,33 GiB, ngân sách đầy đủ sau streaming khoảng 16,08 GiB.
- Khóa version connector theo ví dụ trên mạng mà chưa xác nhận phiên bản Scala/Spark/Iceberg và image thực tế.
- Đưa .env, dữ liệu generated, dump database, MinIO data hoặc checkpoint vào Git.

## 8. Đề xuất chốt ban đầu

Để bắt đầu repo mới mà vẫn giữ phạm vi kiểm soát được, đề xuất:

1. Tên dự án **MerchantPulse Lakehouse**, repo **merchantpulse-lakehouse**.
2. Dữ liệu giả lập; business scope giữ merchant payment và các báo cáo hiện có.
3. Hoàn thiện batch trước; dashboard read-only qua Trino là hạng mục cuối để đóng băng batch baseline.
4. Sau khi batch + dashboard được phát hành, chỉ thêm Kafka và Debezium cho CDC.
5. MVP CDC chỉ gồm PostgreSQL core.payment_txn; master, Oracle và SFTP giữ batch.
6. Dùng Compose profile riêng streaming; lịch sử được batch load, CDC bắt đầu sau mốc cutover.
7. Trước khi tạo repo từ xa, chốt Git host, namespace, visibility, license, dung lượng RAM khả dụng và mục tiêu latency.

Đây là kế hoạch thiết lập, chưa tạo repository hay triển khai service. Sau khi chốt các thông tin ở mục 2E, có thể chuyển từng giai đoạn thành checklist thực thi.

## 9. Checklist trước khi khởi tạo repository

Chỉ cần chốt các mục có dấu **Bắt buộc trước khi tạo repo** trước; các thông số vận hành có thể ghi thành quyết định tạm thời và cập nhật khi dựng vertical slice.

| Nhóm | Cần quyết định/kiểm tra | Mức độ |
|---|---|---|
| Mục tiêu | Một câu mô tả dự án, người xem demo, 3–5 kết quả MVP phải chạy được; ghi rõ phần không nằm trong MVP | Bắt buộc trước khi tạo repo |
| Dashboard | Chốt nhóm người dùng, 3–4 màn hình/kịch bản demo và KPI; chọn framework trước khi bắt đầu dashboard (không cần chốt trước `git init`) | Bắt buộc trước phase dashboard |
| Truy cập dashboard | Quyết định local-only hay chia sẻ; dùng Trino account read-only và giữ credential phía server; nếu chia sẻ thì xác định auth/access boundary | Bắt buộc trước khi mở dashboard ngoài máy cá nhân |
| Tên và quyền sở hữu | Tên dự án/repo còn trống; Git host/namespace; người sở hữu và cộng tác viên | Bắt buộc trước khi tạo repo |
| Public/private và license | Chọn visibility; xác nhận quyền tái sử dụng code/tài liệu; thêm license chỉ khi đã xác định quyền phát hành | Bắt buộc trước khi public |
| Nền tảng máy | OS, Docker/Compose version, CPU architecture (amd64/arm64), RAM Docker được cấp, dung lượng đĩa khả dụng, ports có thể dùng | Bắt buộc trước khi chốt image và sizing |
| Tương thích kiến trúc | Kiểm tra image Oracle XE hiện ép `linux/amd64`; nếu máy ARM cần đánh giá emulation hoặc chọn môi trường chạy phù hợp trước khi hứa chạy local | Bắt buộc nếu dùng ARM |
| Version baseline | Python 3.11, Spark/Iceberg/Trino/Airflow, Java/Scala, JDBC và Kafka/Connect/Debezium; ghi version và compatibility evidence vào bảng | Bắt buộc trước khi build image đầu tiên |
| Secrets | Chốt cách cấp `.env` local, danh sách secret cần thiết, `.gitignore`/`.dockerignore`, quy trình rotate và secret scanning; không đưa giá trị thật vào ví dụ | Bắt buộc trước commit đầu tiên |
| Dữ liệu giả lập | Chốt seed/cutoff/quy mô, dữ liệu deterministic, không dùng dữ liệu khách hàng thật; xác định file sinh ra và volume nào không được commit | Bắt buộc trước khi viết generator |
| Reset và lưu trữ | Viết mô tả lệnh reset, xác định chính xác volume sẽ xóa; phân biệt restart bình thường với reset/replay CDC; quyết định có cần export/backup demo không | Bắt buộc trước khi đưa hướng dẫn chạy |
| Cutover CDC | Quyết định batch baseline, mốc LSN/offset, snapshot mode, topic retention, checkpoint, dedupe key và xử lý slot/WAL | Bắt buộc trước khi bật connector |
| Vận hành local | Chốt profile `batch`/`streaming`, thứ tự startup/shutdown, healthcheck/readiness, port map, resource budget và cách giảm tải khi thiếu RAM | Bắt buộc trước khi hoàn tất Compose |
| Chất lượng và phát hành | Chốt kiểm tra CI tối thiểu, PR policy/Gitflow, Semantic Versioning, changelog và điều kiện gắn tag release | Bắt buộc trước MVP đầu tiên |
| Quan sát và recovery | Chọn tối thiểu cách xem Airflow/Spark logs, Kafka lag, connector status, PostgreSQL replication slot/WAL, Iceberg commit và cách replay lỗi | Chốt trước khi demo CDC |

### Các cổng quyết định

1. **Trước `git init`:** chốt tên, host/namespace, visibility, license/ownership và mục tiêu MVP.
2. **Trước commit đầu tiên:** tạo `.gitignore`, `.dockerignore`, `.env.example`, secret rules và version baseline; kiểm tra không có dữ liệu/credential bị staged.
3. **Trước build toàn stack:** kiểm tra CPU architecture, Docker RAM/disk, port map và pin image tags.
4. **Trước bật CDC:** chốt compatibility set Kafka/Connect/Debezium/Spark connector, cutover/snapshot, replication slot và checkpoint retention.
5. **Trước tag release:** chạy hướng dẫn từ clone sạch, xác nhận batch/CDC acceptance criteria, ghi version/config và known limitations.

## Cổng hoàn thành batch trước khi bắt đầu streaming

Không triển khai Kafka, Debezium hay Spark Structured Streaming cho tới khi batch đạt các điều kiện sau và có baseline kết quả lưu trong repo:

- **Dựng từ đầu:** clone sạch, tạo cấu hình local từ `.env.example`, khởi động các profile batch và tạo schema theo README mà không cần trạng thái ẩn từ máy phát triển.
- **Luồng dữ liệu đầy đủ:** generator → Postgres/Oracle/SFTP → Bronze → Silver → Gold → Trino chạy được theo hướng dẫn.
- **Nghiệp vụ:** báo cáo doanh thu/kỳ, ranking MCC, tăng trưởng vùng, Merchant 360, lịch sử SCD2/point-in-time, settlement và POS reconciliation có query mẫu cùng kết quả mong đợi.
- **Tính đúng và chạy lại:** count/sum đối chiếu với nguồn; late-arriving/refund xử lý đúng; chạy lại job/backfill không tạo duplicate hoặc làm sai lịch sử.
- **Backfill và phục hồi:** history load/backfill chạy được theo từng tầng; có hướng dẫn xử lý job fail, chạy lại một ngày và reset dữ liệu giả lập.
- **Chất lượng và riêng tư:** có kiểm tra tối thiểu cho null/duplicate/key, các hợp đồng file nguồn và masking PII trước khi ra Gold.
- **Dashboard batch:** làm dashboard sau khi Gold/serving views ổn định và trước khi đóng băng batch baseline. Dashboard read-only qua Trino; có tổng quan doanh thu, ranking merchant, tăng trưởng vùng, POS reconciliation, bộ lọc và thời điểm refresh Gold. Framework giao diện cần chốt riêng trước khi code; dùng service account read-only, giữ credential phía server và chỉ bind localhost trong demo cá nhân (nếu chia sẻ dashboard thì chốt xác thực trước).
- **Vận hành và tài liệu:** DAG dependencies, timezone/cob_dt, RAM/ports, startup/shutdown, known limitations và runbook được cập nhật; có thể dựng demo từ clone sạch.
- **Release batch + dashboard:** gắn tag baseline ổn định có cả batch và dashboard trước khi mở nhánh streaming. CDC phát triển sau đó trên nhánh riêng và không đổi behavior batch/dashboard mặc định.

Sau khi batch và dashboard đạt cổng này, khóa kết quả làm baseline; CDC phải được đối chiếu với baseline và không được làm hỏng batch/dashboard. Nếu cổng chưa đạt, tiếp tục sửa batch/dashboard trong Gitflow hiện tại, chưa mở phase CDC.

## 10. Tài liệu nguồn đã rà soát

- lakehouse_101/README.md
- lakehouse_101/docs/architecture.md
- lakehouse_101/docs/business_overview.md
- lakehouse_101/docs/how_to_run.md
- lakehouse_101/docker/docker-compose.yml
- lakehouse_101/docker/spark/conf/spark-defaults.conf
- lakehouse_101/data_generator/simulate.py và config.yml
- lakehouse_101/code_etl/bronze/core/payment_txn.yml
- lakehouse_101/code_etl/silver/fact/fact_payment_txn.yml
- Final_project_new.md — đề xuất streaming/CDC của dự án hiện tại


### Cập nhật P6 từ clone sạch — 12/12/2026

Commit RAM `b81d15c` dựa trên P5 `54e1d69` đã qua nghiệm thu runtime từ clone sạch,
project/volume/image/env mới trong phạm vi **01/10–30/11/2026, 61 ngày**,
920.894 giao dịch, amount 339.567.408.000 VND. Window/retry/backfill ngày cũ, chốt kỳ và replay
giữ fingerprint; dashboard qua 213 SQL check và browser thực. Không gọi đây là backfill đủ 334 ngày
hoặc phục hồi lịch sử master trước snapshot.

Theo yêu cầu phát hành ngày 12/12/2026, đóng gói bằng chứng/hướng dẫn tại
[baseline v0.1.0](../release/v0.1.0/README.md), tích hợp chuỗi P3/P4/P5/P6 qua PR vào develop,
tạo release từ develop đã tích hợp, kiểm tra lại ứng viên rồi PR vào main và gắn tag bất biến.
Kiểm tra thủ công thay CI/CD trong đợt này; CDC vẫn nằm ngoài phạm vi. Các thay đổi local
có sẵn của tài liệu được giữ nguyên ở checkout phát triển, không đưa phần kế hoạch dashboard
chưa yêu cầu vào commit phát hành. /docs/ vẫn ignore; tài liệu mới của release nằm ngoài /docs/.


### P9 operator demo — 13/12/2026

Nhánh local `codex/p9-streaming-demo` từ P8 `3073d18`, chưa merge vào develop.
Runbook tracked tại [tools/cdc/README.md](../tools/cdc/README.md#p9-demo-streaming-cô-lập):
baseline độc lập, daemon CDC trên project/source/REST-S3/checkpoint riêng, trace,
restart từng service, replay có chủ đích và reset guard theo từng volume test.
Giữ tag `v0.1.0`, `/docs/` ignored; không CI/CD, Gold refresh CDC hoặc ML/DL.
Thông số P8 thực tế thay dự trù P6: stream local[1], heap 768 MiB/cap 2048 MiB,
256 offsets/trigger, 30 giây; tổng caps batch/dashboard/stream 17.078 GiB.
Kết quả runtime và giới hạn P9 được cập nhật ở runbook, không suy ra đạt từ kiểm tra tĩnh.

P9 đã qua demo runtime local cô lập ngày 13/12/2026: cold start mã `8caa2fc`,
trace thực, broker/Connect/consumer outage + restart, stop/start checkpoint,
replay và destructive reset đúng 8 volume test. Source baseline, slot LSN,
Silver và 7 Gold snapshot histories được giữ nguyên; 40 unit/contract và 213
API/SQL dashboard checks qua. Đây không phải full P6 backfill/cold image build,
benchmark tải dài hoặc release streaming. Chi tiết/số đo/evidence ở runbook P9.
