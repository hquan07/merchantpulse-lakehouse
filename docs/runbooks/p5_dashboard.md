# P5-01 — Dashboard read-only

## Phạm vi và base Git

Feature `feature/p5-01-readonly-dashboard` xếp trên `9bf516d` (P4-04). Remote và local
`develop` vẫn ở `a57db86`, thiếu P3/P4. Base của feature đã chứa cả `a57db86`, `517d237`,
`cfe6baa`, `abf6111`, `ffa8418`, `9bf516d`. Không merge vào develop/main.
`docs/Quan_Final_Project.md` có thay đổi dashboard do người dùng để lại trước P5; giữ nguyên,
không đưa phần diff đó vào commit P5. P5-01 là feature có phạm vi hữu hạn, không phải nhánh phase dài hạn.

MD chưa khóa framework và repository chưa có dashboard. Chọn **Flask 3.1.3 + HTML/CSS/JS**:
Python 3.11 cùng baseline ETL, không cần Node/build frontend, server/API trong cùng process.
Trino dùng HTTP JSON protocol qua thư viện chuẩn, không thêm driver Iceberg/MinIO.
Dependencies được pin trong `dashboard/requirements.txt`. Chạy local bằng Flask dev server,
loopback, không debug; không coi đây là cấu hình hosting công khai.

## Chạy trên dữ liệu P4 hiện có (không seed/backfill)

Từ root repository, giữ nguyên `docker/.env`, project Compose và volumes hiện tại.
Các service P4 phải đã healthy, đặc biệt Trino ở port 8085. Không chạy lại phần khởi tạo
nguồn/history trong how_to_run chỉ để mở dashboard.

```bash
cd /home/hquan07/Desktop/merchantpulse-lakehouse
# Nếu chưa có venv Python 3.11; bỏ qua lệnh này nếu .venv đã tồn tại đúng phiên bản:
python3.11 -m venv .venv
.venv/bin/python -m pip install -r dashboard/requirements.txt
# Chỉ lần đầu áp dụng P5: đọc access-control.properties từ bind mount /etc/trino.
# Không restart Trino khi batch/query khác đang chạy.
docker compose --env-file docker/.env -f docker/docker-compose.yml restart trino
# Chỉ tạo thêm view metadata; không cài lại serving_views.sql của P4.
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T trino \
  trino --user p4-quality < ddl/trino/dashboard_views.sql
DASHBOARD_TRINO_URL=http://127.0.0.1:8085 \
  .venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 8090
```

Mở <http://127.0.0.1:8090>. `DASHBOARD_TRINO_URL` là cấu hình phía server, đổi port nếu
`TRINO_PORT` trong `.env` khác mặc định. Browser chỉ tải `/`, `/static/*`, `/api/*` cùng origin;
CSP `connect-src 'self'` chặn truy cập Trino/storage trực tiếp. Không có credential storage
trong UI hoặc API response. `Ctrl+C` dừng riêng dashboard, giữ nguyên stack/dữ liệu P4.

### Đăng nhập

Chạy `./start.sh dashboard` mặc định yêu cầu đăng nhập và tự dùng `.dashboard/auth.sqlite3` khi kho này đã có. Launcher giữ nguyên tài khoản và vai trò; không chạy lại migrate. Mở giao diện Next.js tại cổng 8092.

Nếu chạy Flask trực tiếp, mặc định vẫn là demo không cần đăng nhập. Có thể chọn rõ demo qua launcher bằng `MP_DASHBOARD_LOGIN=0 ./start.sh dashboard`. Nhật ký ghi tên `demo`; chế độ này chỉ nhận trình duyệt trên chính máy đang chạy, máy khác nhận 403.

Muốn mở qua mạng hoặc phân biệt người dùng thì bật đăng nhập. Không có tài khoản mặc định; tạo tài khoản trên máy chạy Flask, lệnh hỏi mật khẩu:

```bash
.venv/bin/python -m dashboard.auth add TEN --role operator
MP_DASHBOARD_LOGIN=1 ./start.sh dashboard
```

Khi bật đăng nhập:

- `viewer` xem báo cáo; `operator` thêm quyền xử lý hồ sơ và đặt ngưỡng KPI. Nhật ký hồ sơ ghi tên người đang đăng nhập.
- Phiên kéo dài 12 giờ. Sai 5 lần thì tài khoản bị khóa 60 giây.
- Tài khoản nằm trong SQLite đã cấu hình hoặc `.dashboard/users.json` (mật khẩu đã băm). Git bỏ qua thư mục `.dashboard/`.
- Máy gọi máy (giám sát, script): đặt `MP_DASHBOARD_SERVICE_TOKEN` khi chạy Flask và gửi `Authorization: Bearer ...`. Token chỉ có quyền đọc.

Không cần service Compose mới: thêm **một process Python**, không JVM/Node; cache tối đa
64 bộ kết quả, mỗi bộ bảng 25 dòng, metadata/chart tối đa 500 dòng; cache 30 giây.
Đây là giới hạn cấu hình, không phải benchmark RAM production. Query Trino tối đa 45 giây,
client deadline 50 giây/request query, HTTP timeout tối đa 10 giây. Một màn hình có vài query
chạy tuần tự để tránh tăng áp lực Trino trên laptop. Refresh thủ công.

## Quy trình người dùng nghiệp vụ

- Bộ lọc ngày/kỳ, mã nghiệp vụ, từ khóa tên, sắp xếp, tab và trang được ghi vào URL sau khi
  bấm **Áp dụng** hoặc chuyển tab. **Sao chép liên kết** chia sẻ đúng trạng thái bộ lọc trên
  máy đang chạy; do server chỉ bind `127.0.0.1`, URL này không dùng để chia sẻ cho máy khác.
- Tab Tổng quan và POS nhận khoảng ngày tùy chọn. Doanh thu, Merchant và Khu vực dùng kỳ Gold
  đã tổng hợp (ngày/tuần/tháng). Khi chuyển từ khoảng tùy chọn không có kỳ tương ứng, giao diện
  chọn kỳ Gold sẵn có và hiện cảnh báo để người dùng kiểm tra trước khi dùng số liệu.
- **Tìm theo tên** hỗ trợ chuỗi con tối đa 64 ký tự trong tên merchant, store, MCC, tỉnh/vùng
  hoặc địa danh tùy màn hình. Từ khóa được kết hợp với ngày/kỳ và các filter hiện có ở backend;
  chỉ truy vấn các cột allowlist trong `lakehouse.serving`, không nhận SQL từ browser.
- Từ bảng doanh thu có thể mở Merchant 360 hoặc sang POS với merchant đã chọn. Ở cấp tỉnh trong
  tab Khu vực, **Xem quận / huyện** lọc xuống cấp DISTRICT theo province_code. Schema Gold hiện
  không giữ khóa cha quận cho từng chi nhánh nên không cung cấp drill-down chi nhánh theo quận.
- **CSV trang này** chỉ xuất tối đa 25 dòng đang hiển thị sau filter/sort; chuyển trang để xuất
  nhóm kế tiếp. Không tải toàn bộ kết quả bằng một truy vấn. Liên kết URL là cách chia sẻ toàn bộ
  tiêu chí; CSV lưu dữ liệu của trang hiện tại.
- Lỗi truy vấn Trino trả 503 có thể thử lại; lỗi nội bộ ngoài dự kiến trả thông báo chung 500.
  Chi tiết exception không được gửi về browser. Tải lại dữ liệu chỉ đọc Gold, không chạy DAG,
  không refresh Gold và không ghi lakehouse.

Khoảng ngày và trạng thái coverage/freshness vẫn là nguồn quyết định phạm vi sử dụng số liệu.
Merchant 360 là snapshot mới nhất (as-is), độc lập với kỳ của bảng. Các liên kết trên chỉ dẫn
đến nhóm dữ liệu đã aggregate; serving hiện không cung cấp transaction-level detail.

## KPI và biểu đồ tương tác

- KPI là nút có thể chọn bằng chuột hoặc Tab + Enter/Space, có trạng thái được chọn và giải thích phép tính.
  Tổng quan có nhóm hoạt động thanh toán (doanh thu, GD thành công, tỷ lệ thành công, GD thất bại)
  và nhóm kênh POS/QR. Doanh thu có nhóm giá trị bán hàng (doanh thu, ròng, ticket TB) và nhóm
  hoàn tiền (tiền hoàn, số GD hoàn, tỷ lệ tiền hoàn). Hai tab dùng bộ KPI và bố cục riêng; Merchant dùng 2 cột, Khu vực và POS dùng 3 cột
  trên laptop và giảm cột ở màn hình hẹp. Các chỉ số cần kiểm tra có dấu nhấn màu hổ phách.
- Chọn KPI doanh thu/doanh thu ròng/giao dịch ở Tổng quan hoặc Doanh thu để đổi chuỗi xu hướng.
  Các tỷ lệ chỉ mở giải thích vì API hiện không cung cấp chuỗi tỷ lệ theo ngày.
- Chọn điểm biểu đồ bằng chuột hoặc Tab + Enter/Space để lọc một ngày. Tooltip và dòng mô tả
  hiển thị ngày, chỉ số và giá trị chính xác. Tab Doanh thu chỉ chuyển khi kỳ Gold D tương ứng tồn tại.
- Chọn cột merchant để đánh dấu hàng ở trang hiện tại, rồi mở Merchant 360. Biểu đồ này chỉ gồm
  10 merchant đầu của **trang hiện tại**, không khẳng định top toàn bộ dữ liệu.
- Chọn cột tỉnh để drill xuống quận, chọn cột quận/chi nhánh để lọc theo mã khu vực.
  KPI giao dịch đổi giá trị cột sang số giao dịch; tập 12 vùng vẫn được chọn theo doanh thu và ghi rõ ở tiêu đề.
- POS: chọn cột trạng thái để lọc; chọn KPI **GD sai lệch** áp dụng lựa chọn **Tất cả sai lệch**
  (`recon_status=EXCEPTIONS` ở API, backend dùng cố định `recon_status <> 'MATCHED'`).
  Chọn Core/Switch/chênh lệch/tổng lệch nhóm để xem chuỗi ngày tương ứng và đánh dấu cột bảng nếu có.
- Drill-down ghi filter và trang vào URL; nút Back của trình duyệt quay lại phạm vi trước đó.
  Chọn KPI chỉ đổi cách xem, không ghi dữ liệu và không thay đổi định nghĩa SQL.

### Cảnh báo KPI tự động

Ngưỡng lưu ở **Ngưỡng KPI theo merchant** được đánh giá lại mỗi ngày, không cần mở dashboard. Trong `daily_pipeline_dag`, bước `kpi_alerts` chạy sau khi đối soát (`quality`) đạt.

- **Ngày nào được xét:** ngày đã đủ dữ liệu trong 7 ngày gần nhất và sau ngày cuối của khoảng đã chọn khi lưu ngưỡng. Ngày đủ dữ liệu mà merchant không bán gì tính là 0.
- **Kết quả:** mỗi ngưỡng tạo tối đa một hồ sơ cho một ngày, người tạo ghi là `pipeline`. Một tin gộp gửi tới `MP_ALERT_WEBHOOK_URL`; tin có mã merchant và ngưỡng, không có số thực tế.
- **Tắt một ngưỡng:** lưu lại ngưỡng đó với giá trị 0.
- **Gửi tin lỗi:** bước này thử lại và báo lỗi, nhưng ngày dữ liệu vẫn hoàn tất và hồ sơ vẫn có trong dashboard. Chạy lại không gửi lần hai.

Pipeline chỉ đọc `artifacts/workflow/cases.sqlite3` và ghi sự cố vào `artifacts/kpi_alerts/`; dashboard tự nhập khi có người mở. Đặt `MP_CASE_DB` ở nơi khác thì pipeline không thấy ngưỡng.

### Kiểm tra thay đổi giao diện

Chạy unit bằng `.venv/bin/python -m unittest discover -s tests -p test_dashboard.py`.
Đối chiếu API với SQL Trino bằng `.venv/bin/python -m tools.acceptance.check_dashboard --output /tmp/dashboard-parity.json`.
Browser runtime cần một process Flask chạy code mới. Nếu đã có process cũ, dừng bằng Ctrl+C và chạy lại;
trang mở trực tiếp bằng `file://` không hoạt động.

`tests/dashboard_browser.cjs` dùng Playwright có sẵn, không thêm dependency runtime cho dashboard:

```bash
PLAYWRIGHT_MODULE_PATH=/absolute/path/to/node_modules/playwright \
  DASHBOARD_TEST_URL=http://127.0.0.1:8090 \
  CHROME_PATH=/absolute/path/to/chrome node tests/dashboard_browser.cjs
```

Bộ browser test chỉ đọc dữ liệu, kiểm tra 5 tab, bàn phím, drill-down, URL reload, CSV trang hiện tại,
lỗi JS/CSP và chiều rộng KPI ở viewport tablet. Chưa phải bộ audit accessibility đầy đủ hay benchmark tải.

## Ma trận màn hình, KPI và filter

| Tab / API GET | Serving views | Filter thực sự áp dụng | KPI / hành vi |
|---|---|---|---|
| Tổng quan `/api/dashboard/overview` | `v_store_sales_daily`, `v_batch_coverage` | start/end, province_code, mcc_code, merchant_id, store_id | sum revenue/net/refund/count; ticket và tỷ lệ từ tổng numerator/denominator; trend ngày; POS/QR count; bảng merchant |
| Doanh thu `/api/dashboard/sales` | `v_store_sales_period`, `v_store_sales_daily`, `v_batch_coverage` | period_type + start/end chính xác, province_code, mcc_code, merchant_id, store_id | KPI store kỳ; trend ngày cùng kỳ; growth từng store, không lấy trung bình growth |
| Merchant `/api/dashboard/merchant` | `v_merchant_rank_mcc`, `v_batch_coverage` | period_type + start/end, mcc_code, merchant_id | hạng MCC tính sẵn, prev_rank/rank_change/growth; lọc không tính lại hạng |
| Merchant detail `/api/merchant/<id>` | `v_merchant_360_latest`, `v_merchant_recommendation`, `v_batch_coverage` | merchant_id; snapshot latest độc lập kỳ bảng | 30d/15d/MTD, settlement, gợi ý và lý do; không xuất PII/owner_key |
| Khu vực `/api/dashboard/region` | `v_region_sales_period`, `v_batch_coverage` | period_type + start/end, geo_level, geo_code, province_code, area | revenue, count, growth/rank; luôn một cấp PROVINCE/DISTRICT/BRANCH; không cộng distinct merchant/store giữa vùng |
| POS `/api/dashboard/pos` | `v_pos_recon_daily` | start/end, merchant_id, recon_status | tiền Core/Switch, diff có dấu, exception count, tổng abs(diff) ở grain view; trạng thái và trend ngày |
| Metadata `/api/metadata` | các view trên | không nhận SQL | kỳ thực có, MCC/tỉnh/vùng/trạng thái; input merchant/store dùng mã |
| Freshness (kèm mọi response) | **mới** `v_gold_freshness` | 7 bảng Gold cố định | max Iceberg snapshot committed_at mỗi bảng, timezone VN; không lấy cob_dt làm timestamp |

SQL thực thi cố định trong `dashboard/queries.py`, endpoint không nhận SQL hoặc tên bảng.
Các ví dụ đối chiếu độc lập có trong `tools/acceptance/check_dashboard.py` và SQL mẫu Q1/Q2/Q3/Q6
trong `sql/trino/`. Money giữ dạng decimal string từ Trino tới API; UI format VND theo vi-VN.
Tỷ lệ gộp không dùng AVG(rate). Refund rate là **tiền hoàn / doanh thu**, không phải count refund / count payment.
POS `txn_count` là số record đối soát, bao gồm ngoại lệ; không phải count payment thành công.

Sort allowlist, tie-break theo khóa, pagination server 25 dòng, CSV chỉ xuất trang đang xem.
Click mã merchant ở bảng để xem 360; không tải hàng trăm nghìn dòng về browser. Filter
province/store không xuất hiện ở ranking/POS vì view không hỗ trợ. Nhãn tên là hiện hành,
mã và số liệu báo cáo giữ as-was của P4.

## Coverage, freshness và read-only

- Coverage đọc nguyên `v_batch_coverage` của P4. Không suy diễn dữ liệu đầy đủ từ việc có dòng Gold.
- Growth/rank change chỉ hiển thị nếu kỳ hiện tại và toàn bộ kỳ trước được chứng minh đầy đủ;
  kiểm tra toàn kỳ trước là bảo thủ cho kỳ-to-date. Tháng 10 không có kỳ tháng 9 đầy đủ:
  hiện “Chưa đủ kỳ”, growth/rank change là null/“—”. Không đổi thành 0%.
- Overview kiểm đủ từng ngày trong range. Merchant 360 dùng coverage 30D và kỳ M liên quan;
  ngày snapshot hiển thị riêng, không giả vờ theo filter ranking.
- `v_gold_freshness` chỉ đọc metadata `$snapshots`, tạo thêm một view SECURITY DEFINER;
  không đổi bảng, Gold SQL hoặc serving views P4. Chi tiết mỗi bảng mở từ header.
- Server đọc freshness trước/sau truy vấn. Commit thay đổi làm vô hiệu cache, hoặc trả 503
  để yêu cầu tải lại nếu Gold thay đổi giữa lần đọc. Đây **không** phải transaction xuyên 7 bảng;
  các commit ETL liên tiếp có thể có khoảng đang refresh. Header công bố thời gian từng bảng.
- Trino `merchantpulse_dashboard` chỉ được SELECT 10 view serving được duyệt; không được
  đọc Gold/Silver/Bronze trực tiếp, tạo schema, DML, impersonate. Quyền principal P4 khác
  giữ như trước. File ACL áp dụng cho Trino 481 thực tế, kiểm chứng qua query thành công/denied.
- Trino local P4 chưa có authentication/TLS; username header không phải xác thực danh tính.
  Giữ dashboard trên loopback, không đưa cấu hình này ra ngoài máy cá nhân. Authentication
  và role-based access cho hosting ngoài máy không nằm trong P5.

## Kịch bản demo không tạo dữ liệu

Dữ liệu có sẵn: 01/10–30/11/2026; kỳ chuẩn demo tháng 11, cutoff 30/11.

1. Tổng quan 01/11–30/11: revenue 165.520.930.000 VND, net 163.423.566.000 VND,
   447.483 GD thành công, 13.723 GD thất bại, refund 2.097.364.000 VND.
   Lọc tỉnh HCM / MCC 5812; bỏ filter để trở về tổng. Đối chiếu script SQL.
2. Doanh thu: chọn tháng 11, sau đó ngày 30/11 và tuần bắt đầu 30/11 (kỳ-to-date một ngày).
   Lọc store/merchant; sort và sang trang 2; CSV xuất tối đa 25 dòng.
3. Merchant: tháng 11, MCC 5812, sort hạng; nhấn mã merchant mở 360/gợi ý.
   Đổi sang tháng 10 để thấy thiếu kỳ so sánh.
4. Khu vực: tháng 11; đổi PROVINCE → DISTRICT → BRANCH; lọc tỉnh hoặc vùng.
   Không cộng đồng thời ba cấp. Tháng 10 hiện thiếu kỳ.
5. POS: tháng 11; thử MATCHED, AMOUNT_MISMATCH, MISSING_IN_CORE, MISSING_IN_SWITCH;
   kiểm core − switch và count ngoại lệ; bỏ trạng thái rồi lọc merchant.
6. Nhập merchant `NO_SUCH_MERCHANT` để kiểm tra empty state. Mở “Chi tiết cập nhật”
   để xem 7 thời điểm commit Gold. API trả 503 và UI báo lỗi có thể thử lại khi Trino unavailable.

## Kiểm tra tự động

```bash
.venv/bin/python -m unittest discover -s tests -p test_dashboard.py -v
.venv/bin/python -m tools.acceptance.check_dashboard --output artifacts/p5-sql-parity.json
```

Script đối chiếu dùng Flask test client gọi cùng handlers API và SQL độc lập trên Trino thực,
bao gồm KPI có trọng số, chart total, filters, pagination, D/W/M, ranking, 3 cấp địa lý,
POS bốn trạng thái, profile, coverage và principal denied. Không thực thi seed/backfill/DML.
Browser được kiểm tra riêng để xác nhận hiển thị/render, navigation, filter, phân trang,
CSV, empty state, warning và network boundary. Bằng chứng ở `docs/evidence/p5/`.

Tại mốc hoàn thành P5, P6/release và CDC chưa thực hiện; kết quả P6 sau đó được ghi bên dưới.

## P6 preflight trên development (lịch sử, đã được lần nghiệm thu sạch thay thế) — 12/12/2026

Source/venv dashboard từ clone remote mới tại `54e1d69` qua 11 unit test của repo,
213 SQL parity check và kiểm trình duyệt thực (KPI/filter/freshness, 5 tab, Merchant 360,
POS, pagination/CSV, empty/thiếu kỳ). Process loopback riêng 28090 đọc Trino **của
stack phát triển**; process lỗi riêng 28091 trỏ port không có listener, xác nhận 503
và thông báo UI mà không dừng Trino hiện có. Quyền Gold/Silver SELECT và EXPLAIN INSERT
bị từ chối. Dữ liệu nguồn và SHA-256 của 668 file SFTP không đổi trước/sau.

Tại preflight này P6 **chưa đạt**: chưa dựng stack/batch trên volume mới do thiếu RAM; các kiểm tra trên
dữ liệu phát triển không thay cổng đó. Xem [runbook P6 local](../../release/v0.1.0/README.md).
Bằng chứng local: `/home/hquan07/Desktop/Final_Project/p6_acceptance_20261212/evidence/`.
Không có profile Compose dashboard riêng; Flask là process server-side như hướng dẫn trên.

## Ngân sách process dashboard

Theo điều chỉnh tài nguyên 12/12/2026, dự trù 256 MiB cho process Flask dashboard
chạy trên host. Đây là ngân sách để đo, chưa phải hard limit được áp bằng Compose/systemd.
Trino khi đó giữ trần 1800m/heap 768m; từ 25/12/2026 là 2560m/heap 1024m. Cấu hình Spark worker mới và ngân sách streaming
tương lai ở [runbook tài nguyên](../../release/v0.1.0/README.md); không thêm service dashboard/CDC ở lần này.


## Nghiệm thu P6 trên dữ liệu clone sạch — 12/12/2026

Dashboard từ clone/venv mới `b81d15c`, loopback 28090, đọc **Trino P6 28085** trên 7 volume
riêng; 213 SQL checks và browser thực đều qua. KPI tháng 11, HCM/MCC5812, 5 tab, Merchant 360,
coverage tháng 10, freshness snapshot, POS filter, pagination/CSV 9 dòng/4 cột, empty/error đã kiểm.
Process lỗi riêng 28091 trả 503; không dừng Trino P6 để tạo lỗi. Gold/Silver SELECT và EXPLAIN INSERT
bị từ chối cho principal dashboard; không thực thi DML. Source/storage credential không đưa ra browser.
Đây là lần kiểm trên dữ liệu P6 mới, khác kiểm bổ sung trên development ở mục trước.
Hai process nghiệm thu đã dừng, P6 stop giữ volume, development compute restored.
Xem [bằng chứng P6](../../release/v0.1.0/README.md); hướng dẫn đóng gói/phát hành và phạm vi ở baseline. Dashboard vẫn chỉ bind loopback.
