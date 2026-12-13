# P5-01 — Dashboard read-only

## Phạm vi và base Git

Feature `feature/p5-01-readonly-dashboard` xếp trên `9bf516d` (P4-04). Remote và local
`develop` vẫn ở `a57db86`, thiếu P3/P4. Base của feature đã chứa cả `a57db86`, `517d237`,
`cfe6baa`, `abf6111`, `ffa8418`, `9bf516d`. Không merge vào develop/main.
`docs/Quan_Final_Project.md` có thay đổi dashboard do người dùng để lại trước P5; giữ nguyên,
không đưa phần diff đó vào commit P5. P5-01 là feature có phạm vi hữu hạn, không phải nhánh phase dài hạn.

MD chưa khóa framework và repository chưa có dashboard. Chọn **Flask 3.1.2 + HTML/CSS/JS**:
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

Không cần service Compose mới: thêm **một process Python**, không JVM/Node; cache tối đa
64 bộ kết quả, mỗi bộ bảng 25 dòng, metadata/chart tối đa 500 dòng; cache 30 giây.
Đây là giới hạn cấu hình, không phải benchmark RAM production. Query Trino tối đa 45 giây,
client deadline 50 giây/request query, HTTP timeout tối đa 10 giây. Một màn hình có vài query
chạy tuần tự để tránh tăng áp lực Trino trên laptop. Refresh thủ công.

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
Trino giữ trần 1800m/heap 768m. Cấu hình Spark worker mới và ngân sách streaming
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
