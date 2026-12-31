# MerchantPulse Next.js dashboard

[Quy trình điều tra và ngưỡng KPI D2](ALERT_WORKFLOW.md) · Trạng thái xử lý lưu riêng trong SQLite của Flask.
Frontend App Router/React/TypeScript thay thế phần hiển thị dashboard Flask. Flask tiếp tục sở hữu SQL, validation, coverage, freshness và quyền SELECT Trino.

## Phạm vi giao diện

Giao diện đã tích hợp vào `develop` trong [ứng viên v0.3.0](../release/v0.3.0/README.md). Next.js chạy tại 8092, Flask phục vụ API và giao diện P5 tại 8090.

| Route                               | Phạm vi                                                                |
| ----------------------------------- | ---------------------------------------------------------------------- |
| `/overview`, `/sales`, `/merchants` | Batch Gold hoặc CDC cô lập theo cửa sổ 5/15/60 phút                    |
| `/regions`, `/pos-reconciliation`   | Báo cáo batch theo phạm vi đã chọn                                     |
| `/merchants/[merchantId]`           | Hồ sơ mới nhất và tín hiệu Insights nếu có                             |
| `/insights`                         | Cảnh báo, nhóm merchant, dự báo và đánh giá mô hình của run đã công bố |

Xem [luồng dữ liệu và cách tính KPI](../release/v0.3.0/ARCHITECTURE.md) trước khi so sánh panel CDC với báo cáo doanh thu.

## Chạy local

Để mở dashboard đầy đủ trên máy đã có dữ liệu và tài khoản, chạy `./start.sh dashboard`
từ repository root. Launcher yêu cầu đăng nhập, tự chọn `.dashboard/auth.sqlite3` khi
đã có và kiểm tra build production. Xem [hướng dẫn launcher](../tools/START.md).
Các lệnh bên dưới là cách chạy thủ công cho phát triển; Flask chạy trực tiếp vẫn
cần đặt rõ cấu hình đăng nhập nếu không muốn demo local.

Node **24.12.0** (`.nvmrc`), npm **11.6.2**. Dependencies trực tiếp được pin chính xác trong `package.json`, dependency tree trong `package-lock.json`.

Từ repository root:

```bash
# API: dùng Python/Flask đã cài theo dashboard/requirements.txt.
# Trino và serving views phải có sẵn; lệnh này không khởi tạo lakehouse.
DASHBOARD_TRINO_URL=http://127.0.0.1:8085 \
  .venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 8090
```

Terminal thứ hai:

```bash
cd frontend
npm ci
npm run dev
```

Mở http://127.0.0.1:8092. Bản demo không cần đăng nhập; cách bật ở [runbook P5](../docs/runbooks/dashboard.md#đăng-nhập). Browser chỉ gọi API cùng origin. `API_INTERNAL_URL` mặc định `http://127.0.0.1:8090`; nếu đổi, đặt biến đó cho cả build/config load và quá trình chạy. Không dùng `NEXT_PUBLIC_` cho upstream.

Bản production:

```bash
cd frontend
npm run build
npm run start
```

Build không gọi Flask/Trino, không nhúng dữ liệu báo cáo. `next build --webpack` được dùng để giữ đường build đã kiểm chứng. Không cần Docker profile cho cách chạy trên host này.

## Tương tác và quy tắc dữ liệu

- **Độ mới dữ liệu** trên header mở trang tổng hợp trạng thái Batch Gold, CDC 15 phút và Insights. Batch đo coverage của các ngày trong khoảng báo cáo đã công bố và commit Iceberg từng bảng. CDC dùng watermark và ngưỡng hiện có. Insights dùng snapshot input của run đã công bố. Lần mở đầu đọc ba nguồn độc lập, nút Kiểm tra lại cập nhật kết quả. Thời điểm kiểm tra được hiển thị riêng với thời điểm dữ liệu.
- **Bộ lọc đã lưu** lưu phạm vi đang áp dụng trong localStorage theo route và nguồn phân tích. Có thể lưu, đổi tên, áp dụng, xóa, đặt lại mặc định. Khi mở URL có bộ lọc, URL xác định phạm vi đang xem. Phát hiện kỳ Gold hoặc lựa chọn danh mục không còn hợp lệ trước khi áp dụng preset.
- CDC đưa cửa sổ, sort và trang vào URL bằng các trường riêng `window_minutes`, `cdc_sort`, `cdc_page`. Insights đọc phạm vi và view từ URL. Bộ lọc đã lưu chỉ chứa tiêu chí phân tích, bỏ qua trang, sort và cài đặt tự làm mới.

[Báo cáo kiểm tra D1](FILTERS_AND_FRESHNESS.md).

- Nhấn tiêu đề cột số để đổi tăng/giảm; mũi tên và `aria-sort` thể hiện hướng hiện tại. Backend sắp xếp toàn bộ kết quả trước khi phân trang; null luôn ở cuối, các hạng MCC vẫn là hạng Gold đã tính. Dropdown Sắp xếp cũng có đủ 2 chiều cho từng cột. Bảng dữ liệu biểu đồ sắp xếp trên vùng đang xem mà không đổi đường biểu đồ.
- Filter theo ngữ cảnh, tìm tên, sort, page nằm trong URL; Back/Forward/reload khôi phục phạm vi. Đổi filter/sort trở lại trang 1. Chuyển route chỉ mang filter được route đích hỗ trợ.
- Nút **Ẩn bộ lọc / Hiện bộ lọc** thu gọn phần Phạm vi báo cáo ở cả 5 tab; tiêu đề và nút mở lại luôn hiển thị. Ẩn/hiện giữ nguyên giá trị đang nhập, không áp dụng bộ lọc và không gọi lại API. Bộ lọc đã áp dụng tiếp tục có hiệu lực; trạng thái thu gọn được giữ khi đổi sort/trang/phạm vi ngay trên tab đó, và được lưu trong sessionStorage theo tab, mặc định thu gọn ở màn hình nhỏ.
- Các màn hình theo kỳ chỉ chọn period thật từ metadata. Nếu khoảng ngày không khớp, UI chọn kỳ có sẵn và hiện thông báo.
- KPI mở native dialog ở giữa viewport, cuộn nội dung khi cần; Escape đóng và trả focus. Chọn KPI có chuỗi ngày tương ứng thay biểu đồ; hộp chi tiết KPI sai lệch POS có nút **Xem nhóm sai lệch** để lọc `EXCEPTIONS`.
- Click điểm/cột biểu đồ để lọc ngày/trạng thái/khu vực. Bảng dữ liệu biểu đồ là đường tương tác bằng bàn phím tương đương.
- Doanh thu dùng xanh ngọc, nét liền; doanh thu ròng dùng vàng, nét đứt, ký hiệu chú giải hình thoi. Màu gắn với chỉ số nên không đổi khi chọn riêng một KPI. Core/Switch cũng dùng xanh ngọc/vàng và nét liền/nét đứt.
- Mỗi biểu đồ có nút tải **PNG**, **SVG** và **CSV**. PNG độ phân giải 2× và SVG tự chứa màu/phông cơ bản, tiêu đề, kỳ, bộ lọc, vùng xem và chú giải; CSV chỉ chứa trục X và các chuỗi đang vẽ trong vùng xem, giữ giá trị gốc và bảo vệ formula injection như CSV bảng. Xuất hoàn toàn trên trình duyệt, không gọi thêm API hoặc thư viện bên ngoài.
- Nút **+/−**, thanh **Từ điểm/Đến điểm** đổi vùng dữ liệu đang xem; **Trục Y** chọn gồm mốc 0 hoặc tự động theo dữ liệu. **Khôi phục** trả về toàn bộ vùng và mốc 0. **Phóng to** mở biểu đồ giữa màn hình, giữ vùng xem; Escape/Thu nhỏ đóng và trả focus. Các công cụ này không đổi bộ lọc hoặc KPI tổng; chọn điểm/dòng dữ liệu vẫn lọc báo cáo. Đổi dữ liệu, bộ lọc hoặc chuỗi chỉ số khôi phục vùng xem.
- Bảng merchant/chart merchant giữ ranking API. Chart merchant chỉ gồm 10 dòng đầu của trang hiện tại. Region chỉ một cấp địa lý; từ tỉnh drill xuống quận/huyện.
- Merchant 360 là snapshot latest/as-is, độc lập với kỳ ranking. Gợi ý sản phẩm lấy reason từ API.
- KPI và bảng xử lý decimal string không qua số thực gây mất chính xác; Ticket TB/30 ngày hiển thị tối đa 2 chữ số thập phân, hover và chi tiết giữ giá trị chưa làm tròn. API/CSV giữ giá trị gốc. Null là `—` và ô so sánh thiếu dữ liệu dùng màu trung tính. Số thực chỉ dùng để vẽ chart; tiêu đề biểu đồ đi theo chuỗi KPI đang chọn. CSV chỉ xuất trang hiện tại và bảo vệ formula injection.
- Các component chia sẻ request đang xử lý theo URL + refresh identity, kể cả React Strict Mode. Khi subscriber cuối rời scope, request được hủy sau một event-loop tick; response cũ không được hiện cho filter mới. Không lưu business response đã hoàn tất ở frontend.
- Freshness của bảng liên quan màn hình hiển thị riêng với `data_cob_dt` và ngày báo cáo; mở chi tiết xem toàn bộ bảng.
- CSP cho local Next cho phép inline hydration/style, giữ `connect-src 'self'`, chặn object/frame embedding. Không tải font/CDN bên ngoài.

## Panel CDC gần realtime — hợp đồng code hiện tại

Tổng quan có panel riêng gọi `GET /api/dashboard/realtime?window_minutes=15` cùng origin.
Trình duyệt không gọi Trino. Flask chỉ dùng `SELECT` trên
`lakehouse.serving.v_realtime_payment_dashboard`, timeout 5 giây và nhận tối đa 2 dòng
để xác nhận duy nhất một tổng hợp. Cửa sổ API được giới hạn ở 5, 15 hoặc 60 phút; mặc
định là 15 phút. API không trả transaction ID hay trường PII. Amount đi qua JSON dạng
decimal string để giữ chính xác.

View phải trả đúng một dòng cho mỗi `window_minutes`, gồm `transaction_count`,
`amount_total`, `success_count`, `failed_count`, `latest_event_at`,
`source_watermark_at`, `projection_updated_at` và `cutover_at`. View không tồn tại,
không có quyền, không có đúng một dòng, sai schema hoặc thiếu ngưỡng freshness đều trả
`status: unavailable` và `data: null`; không thay dữ liệu thiếu bằng số 0. Dòng hợp lệ
có tất cả bộ đếm bằng 0 biểu thị cửa sổ rỗng. `status: stale` vẫn giữ số liệu nhưng panel
cảnh báo rõ và ghi nhãn stale. Timestamp trong API/UI dùng `Asia/Ho_Chi_Minh`.

Khi chưa cấu hình ngưỡng freshness, API trả unavailable mà không truy vấn Trino.

Panel cộng PAYMENT thành công và thất bại, loại REFUND. Cửa sổ theo thời điểm
giao dịch gồm mốc đầu và loại mốc cuối. Publisher xác minh tiến độ của nguồn,
Kafka, Bronze, Silver và checkpoint trước khi ghi snapshot tổng hợp trong môi trường
P10 cô lập. Xem [hợp đồng P10](../tools/cdc/REALTIME.md). Cấu hình Flask với
`DASHBOARD_REALTIME_TRINO_URL` trỏ đến Trino cô lập và
`DASHBOARD_REALTIME_STALE_AFTER_SECONDS` từ 1 đến 86400 giây. Ngưỡng này
không có giá trị mặc định. Panel chỉ đọc serving view.

Tự làm mới trên panel mặc định tắt. Người vận hành có thể bật polling 15 giây trong UI
để demo rồi tạm dừng; nhịp này là giả thuyết thử nghiệm, không phải cấu hình dịch vụ hay
SLA. Endpoint, UI states và decimal có unit/fixture checks; CDC end-to-end, API/ACL
Trino thật và browser cùng origin được kiểm riêng trong session P10 cô lập. Bằng chứng
và giới hạn nằm trong [P10 runbook](../tools/cdc/REALTIME.md).

- `fresh`: cả watermark và projection vừa cập nhật theo ngưỡng cấu hình.
- `stale`: projection có số liệu nhưng watermark hoặc `projection_updated_at` vượt ngưỡng.
- `unavailable`: projection/ACL/config/contract chưa sẵn sàng; API không công bố số liệu.

Tự làm mới trên trình duyệt chỉ đọc snapshot mới nhất. Khi nguồn không có giao dịch
mới và chưa có giao dịch rời cửa sổ, các chỉ số có thể giữ nguyên dù trạng thái là
fresh. Để xem số liệu demo thay đổi theo giao dịch thật, dùng `realtime_service` liên tục
hoặc phiên `realtime live` hữu hạn trong [P10 runbook](../tools/cdc/REALTIME.md); chế độ
`watch` chỉ đối soát/publish và không phát thêm payment. Phiên cô lập hiện dùng 5
payment/lô, cách ít nhất 60 giây, tối đa 300 payment/giờ, có pause/resume/stop; chu kỳ
đối soát thực có thể lâu hơn một phút. Các tỷ lệ và số đếm trong cửa sổ trượt vẫn có
thể giữ nguyên. Nguồn demo và KPI Gold batch có phạm vi riêng.

Nếu API được cấu hình `DASHBOARD_CDC_STATE_FILE`, UI hiển thị riêng trạng thái nguồn
phát đang chạy/tạm dừng/đã dừng/lỗi/đạt hạn mức. Bật polling không khởi động nguồn phát.
Trạng thái này chỉ đọc, không lộ token/path/PID và không thêm quyền ghi từ browser.

Biểu đồ CDC hiển thị riêng số giao dịch (tổng/thành công/thất bại) và amount theo
bucket 60 giây. Bộ chọn 5/15/60 phút chỉ đổi phạm vi CDC; pause/refresh áp dụng cùng
panel. API trả số tổng và series từ cùng snapshot, kiểm tổng bucket khớp KPI trước
khi vẽ. Series thiếu/sai được báo chưa sẵn sàng; không biến thành đường số 0. Bảng
biểu đồ, tooltip và CSV giữ decimal string chính xác. Có zoom, mở rộng và xuất ảnh.

Trên Tổng quan, Doanh thu và Merchant, chọn **Nguồn phân tích → CDC gần realtime**
để dùng chính các KPI/biểu đồ/bảng phân tích với cửa sổ 5/15/60 phút. Doanh thu CDC
chỉ tính PAYMENT thành công; net trừ hoàn thành công. Bộ lọc merchant/store và tùy chọn
làm mới được giữ khi đổi tab CDC. Chuyển lại Batch Gold sẽ bỏ ID merchant/store demo.
Tăng trưởng kỳ trước, hạng MCC Gold và Merchant360 vẫn thuộc batch. Xem chi tiết trong
[P10 business analytics](../tools/cdc/REALTIME.md). Ví dụ: `/overview?source=cdc&window_minutes=15`.

## Tổ chức mã nguồn

- `src/app/globals.css` chỉ liệt kê các file trong `src/app/styles/`. Thứ tự import quyết định luật nào thắng, nên thêm luật vào
  đúng file và giữ nguyên thứ tự.
- Trang Insights: `insights.tsx` giữ trạng thái và ghép màn hình; `insights-header`, `insights-filters`, `insights-segments`,
  `insights-table` là từng phần; `use-insight-report`, `use-insight-cohort`, `use-insight-export` gọi API.
- Múi giờ hiển thị lấy từ `TIME_ZONE` trong `src/lib/format.ts`.

## Cache và refresh

- `npm run serve` build và chạy Next production tại 8092 bằng thư mục riêng `.next-production`. Chờ build hoàn tất trước khi chuyển từ tiến trình development. `npm run dev` vẫn dùng `.next`. Dừng tiến trình production hiện tại trước khi build lại cùng `.next-production`. Dùng `fuser -v -n tcp 8092` để kiểm tra các phiên Next cũ đã thoát trước khi chạy bản mới. Đặt `API_INTERNAL_URL` giống nhau khi build và chạy nếu đổi API upstream.
- Metadata bộ lọc được tái sử dụng trong bộ nhớ trình duyệt tối đa 60 giây khi chuyển tab. Tải lại chủ động vẫn lấy metadata mới và giữ bộ tùy chọn cũ trong lúc chờ, để báo cáo bắt đầu tải đồng thời. Reload toàn trang sẽ tải metadata lại.
- Backend chạy tối đa 4 truy vấn dữ liệu đồng thời trên một pool dùng chung trong mỗi tiến trình API. Single-flight gộp các request/SQL trùng nhau đang xử lý. Lỗi không được cache và các task được chờ kết thúc trước khi trả lỗi.
- Cache từng SQL có TTL 300 giây cho báo cáo/merchant profile, 900 giây cho metadata. Khóa chứa fingerprint Gold và SQL, nên đổi trang/sort tái sử dụng KPI/chart/coverage phù hợp.
- Phản hồi batch đã xác minh được giữ tối đa 3 giây. Cấu hình `DASHBOARD_FRESHNESS_CACHE_SECONDS` nhận số nguyên 0–5, mặc định 3. Giá trị 0 khôi phục kiểm tra Gold ở mọi request. `freshness_cache_seconds` trong JSON cho biết cửa sổ này.
- Trong cửa sổ ngắn, cùng báo cáo có thể trả snapshot vừa được kiểm tra mà không gọi Trino. Hết hạn hoặc đổi bộ lọc, API kiểm tra Gold trước và sau khi dựng báo cáo. Nếu Gold đổi giữa hai lần, API trả 503 để thử lại. Không phục vụ phản hồi cũ sau khi hết hạn nếu kiểm tra Gold thất bại.
- Cache phản hồi và SQL đều LRU, tối đa 256 entry mỗi loại, process-local. CDC/realtime và CSV export không dùng cache phản hồi 3 giây. Chính sách Insights hiện tại giữ nguyên. Refresh không chạy ETL hoặc tạo giao dịch.
- Redis chưa được thêm. Cân nhắc cache dùng chung khi có nhiều API worker/instance, sau khi đo hit rate và tải thực tế.

## Kiểm tra

```bash
cd frontend
npm run lint
npm run typecheck
npm run test:unit
npm run build
npx playwright install chromium
npm run test:e2e
```

E2E chạy **Next production thật và proxy thật**, với **API fixture synthetic** trên 8090. Hai port 8090/8092 phải trống trước test. Có thể chọn cặp cổng riêng qua `MP_TEST_API_PORT` và `MP_TEST_UI_PORT`, đồng thời đặt `API_INTERNAL_URL` cho build và test. Test không tái sử dụng API có sẵn. Fixture không được import vào application, không tự fallback vào UI. Playwright tự dừng các server test. Screenshot nằm trong `frontend/test-results/` (ignored).

E2E kiểm mã lỗi 400/503 xuyên proxy, decimal, CSV, filter/page/history, 5 routes, latest profile, region drill-down, POS, coverage/null, empty/error, menu bàn phím, không tràn viewport tablet và request cùng origin. Kiểm biểu đồ gồm màu/nét nhất quán, tải PNG/SVG/CSV ở cả 6 biểu đồ, zoom/khôi phục, thang Y, mở rộng/đóng/focus, độ chính xác CSV vùng xem và giao diện mobile. Unit kiểm precision, CSV, route filters/period fallback và cuộc đua response.

Backend regression từ root:

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_dashboard*.py'
```

Khi MerchantPulse Trino/API có sẵn, còn phải chạy parity SQL/API và browser với dữ liệu thật theo kế hoạch migration:

```bash
.venv/bin/python -m tools.acceptance.check_dashboard --output /tmp/dashboard-nextjs-parity.json
```

Không dùng fixture E2E làm bằng chứng SQL đúng. Chưa thay UI Flask làm đường demo mặc định cho tới khi gate dữ liệu thật và fingerprint trước/sau đạt.

## Ghi nhận lịch sử tại ngày 14/12/2026

Code frontend đã có đủ màn hình và workflow; lint/typecheck/unit/build/backend regression được kiểm tại máy. Browser test dùng fixture vì tại thời điểm đó chưa có MerchantPulse Trino/API ở 8085/8090. SQL parity, browser real-data, fingerprints và benchmark tải thực còn chờ runtime phù hợp. Các dịch vụ Docker khác đang chạy không được dùng thay cho MerchantPulse.

## Quay lại UI Flask

Dừng riêng Next bằng Ctrl+C, mở http://127.0.0.1:8090 khi API Flask đang chạy. Không cần thay SQL, nguồn hoặc volume.

## Danh mục merchant CDC

CDC hiện dùng danh mục chọn lọc từ baseline, giữ ID và tên gốc, ví dụ
**Tạp hóa An Khang · M000001**. Bộ lọc dùng ID; bảng và CSV chứa riêng tên/mã,
biểu đồ hiện tên và tooltip kèm ID. Link **Hồ sơ batch** chỉ có cho các mã đã
đối chiếu, mở trang Gold tương ứng. Tên danh mục được chụp theo thời điểm ghi rõ
trên UI; giao dịch CDC vẫn là dữ liệu demo độc lập, không cộng vào KPI batch.
Các giao dịch P8/P10 cũ được giữ nguyên và tự rời cửa sổ; generator chỉ phát cho
5 merchant/10 store gốc đã chọn. Xem [original catalog runbook](../tools/cdc/REALTIME.md).

## Luồng sử dụng dashboard

Phạm vi báo cáo hiển thị thẻ điều kiện đã áp dụng và báo các thay đổi chưa áp dụng. Mã merchant/cửa hàng cùng các điều kiện ít dùng nằm trong **Bộ lọc nâng cao**. Xóa từng thẻ giữ các điều kiện còn lại. **Đặt lại bộ lọc** khôi phục kỳ mặc định từ metadata. Trạng thái thu gọn lưu trong sessionStorage theo trang, mặc định thu gọn trên màn hình nhỏ.

Trang Tổng quan đặt badge cảnh báo merchant cạnh tiêu đề KPI. Liên kết kiểm tra sai lệch POS nằm trong chi tiết KPI GD POS và giữ ngày/merchant đang lọc. Độ đầy đủ dữ liệu nằm trong Thông tin báo cáo; coverage thiếu vẫn hiện cảnh báo trên trang. Liên kết xem toàn bộ merchant nằm cạnh tiêu đề bảng. Bảng merchant ban đầu hiển thị 5 dòng, có thể mở thêm các dòng thuộc trang hiện tại và phân trang đầy đủ. Trang Doanh thu giữ xu hướng tiền hoàn cạnh phần phân tích doanh thu. Đối soát POS hiển thị trực tiếp 7 thẻ. Hàng đầu là tỷ lệ khớp và số giao dịch. Tiền Core, Tiền Switch, chênh lệch có dấu và tổng lệch tuyệt đối nằm cạnh nhau trên màn hình rộng, tự chia cặp khi thu hẹp. Đường dẫn Khu vực nằm cùng bộ chọn chỉ số ở đầu biểu đồ, ẩn ở cấp tổng quan. Khi đi sâu, các cấp cha có thể bấm để quay lại, cấp hiện tại hiển thị bằng chữ; mobile xuống dòng trong cùng phần đầu biểu đồ.

Trang Merchant gom ba chế độ doanh thu/tăng trưởng/suy giảm vào khối biểu đồ và lấy chế độ từ sort trên URL, giữ đúng trạng thái khi reload hoặc Back/Forward. Dropdown chỉ số trùng chức năng đã bỏ. Sắp xếp các cột khác chỉ đổi bảng và có ghi chú cạnh biểu đồ. Phần so sánh 2–4 merchant nằm ngay trên các dòng bảng, chỉ mở kết quả khi chọn đủ hai merchant. Tên và mã merchant được giữ cùng lựa chọn qua phân trang/reload. Trên mobile, checkbox và ô tên/mã nằm cố định cạnh nhau khi cuộn ngang. Lựa chọn lưu trong phiên trình duyệt. Bảng so sánh lấy summary từ API Sales hiện có trong cùng kỳ và các điều kiện chung. Chỉ hiển thị khi kỳ và fingerprint freshness khớp giữa các kết quả. Chỉ số chưa được API công bố hoặc thiếu dữ liệu hiển thị “—”.

Phân tích merchant ưu tiên bảng cảnh báo trước biểu đồ và heatmap thu gọn. **Cảnh báo đang xử lý** đọc các sự kiện Đã xác nhận/Đang xử lý của run hiện tại từ localStorage. Ghi chú cũ vẫn đọc được. Dữ liệu này chỉ tồn tại trên trình duyệt đã lưu. Bộ lọc, chế độ, sort và trang insight đồng bộ URL và hỗ trợ Back/Forward. Merchant 360 đặt cảnh báo và xu hướng trước phần chỉ số bổ sung.

Công cụ trục Y và phạm vi nằm trong **Tùy chỉnh biểu đồ**. Zoom, khôi phục, tải PNG/SVG/CSV và phóng to tiếp tục sử dụng chung cho các biểu đồ.

## Đăng nhập và đăng ký bằng mã mời

Flask chạy trực tiếp mặc định mở demo local; đặt `MP_DASHBOARD_LOGIN=1` để yêu cầu
đăng nhập. `start.sh` và `restart.sh` mặc định đã bật đăng nhập, tự dùng SQLite nếu
`.dashboard/auth.sqlite3` tồn tại. Với cách chạy thủ công, chỉ bật đăng nhập thì
Flask tiếp tục dùng JSON; cấu hình thêm SQLite để bật đăng ký.

Chạy từ thư mục gốc, trong môi trường Python của dự án. Tạm dừng Flask và các lệnh
quản lý tài khoản trước khi chuyển đổi. Dùng cùng cấu hình cho CLI và Flask.

```bash
export MP_DASHBOARD_LOGIN=1
export MP_DASHBOARD_AUTH_DB="$PWD/.dashboard/auth.sqlite3"
export MP_DASHBOARD_ORIGIN=http://127.0.0.1:8092
python -m dashboard.auth migrate
python -m dashboard.auth list
python -m dashboard.auth invite --hours 24
```

- `migrate` tạo DB mới, từ chối ghi đè và sao lưu JSON cạnh file gốc. Nguồn mặc định là
  `.dashboard/users.json`, tùy chỉnh bằng `MP_DASHBOARD_USERS`. Kiểm tra số lượng và
  vai trò trước khi mở Flask. Với hệ thống mới, lệnh tạo DB rỗng.
- Khởi động lại Flask với các biến trên. Mở dashboard Next.js, chọn **Đăng ký**.
  Mã mời chỉ hiển thị khi tạo, dùng một lần, hiệu lực 1–168 giờ. Gửi riêng cho người nhận.
  Đăng ký thành công tạo tài khoản `viewer`. Sau đó đăng nhập bằng tên và mật khẩu.
- Quản trị viên dùng `.venv/bin/python -m dashboard.auth add TEN --role operator`
  từ thư mục gốc để tạo hoặc thay mật khẩu. Đổi riêng quyền bằng
  `.venv/bin/python -m dashboard.auth role TEN operator` hoặc `role TEN viewer`,
  giữ nguyên mật khẩu. Dùng cùng `MP_DASHBOARD_AUTH_DB` với Flask để cập nhật đúng
  kho tài khoản. Lệnh `remove TEN` xóa tài khoản. Thay mật khẩu, đổi vai trò hoặc
  xóa tài khoản làm phiên cũ hết hiệu lực, cần đăng nhập lại.
- Khi dùng HTTPS, đặt `MP_DASHBOARD_HTTPS=1` và đổi `MP_DASHBOARD_ORIGIN` thành
  origin HTTPS của dashboard. Proxy cần giữ nguyên Origin và giới hạn truy cập trực
  tiếp Flask. Giới hạn tần suất hiện áp dụng trong từng tiến trình Flask.
- Sao lưu SQLite khi Flask đã dừng, cùng `session.key` cạnh JSON hoặc khóa cấu hình
  `MP_DASHBOARD_SECRET_KEY`. Khôi phục vào thư mục riêng, kiểm tra bằng `list` rồi
  trỏ cấu hình về bản đã kiểm tra. Bản JSON cũ chỉ chứa tài khoản trước chuyển đổi.
- Kiểm thử trình duyệt trên DB riêng bằng `node tests/auth-live.mjs` từ `frontend`,
  với `MP_AUTH_TEST_ORIGIN` và `MP_AUTH_TEST_INVITE` (mã mời mới cho từng lần chạy).
  Bài kiểm thử tạo tài khoản và sử dụng mã mời.

### Quyền trên giao diện

Nhãn trên đầu mỗi trang lấy từ phiên API, hiển thị **Chỉ xem**, **Vận hành** hoặc
**Demo local**. Vai trò được quản lý bằng CLI trên máy chạy Flask. Người dùng không
chuyển quyền bằng cách bấm nhãn hoặc gửi vai trò trong yêu cầu đăng ký.

| Thao tác                                             | Chỉ xem (`viewer`) | Vận hành (`operator`) |
| ---------------------------------------------------- | ------------------ | --------------------- |
| Xem báo cáo, lọc, sắp xếp, tải dữ liệu đang xem      | Có                 | Có                    |
| Xem cảnh báo, hồ sơ, ghi chú và lịch sử              | Có                 | Có                    |
| Nhận xử lý, đổi trạng thái, phụ trách và lưu ghi chú | Không              | Có                    |
| Đọc ngưỡng KPI đã lưu                                | Có                 | Có                    |
| Xem trước tác động, tạo hoặc cập nhật ngưỡng KPI     | Không              | Có                    |

Với `viewer`, nội dung hồ sơ chỉ cho đọc và không hiển thị nút ghi, phần ngưỡng
chỉ hiện các bản đã lưu. API vẫn kiểm tra quyền cho mọi yêu cầu ghi và trả 403
khi tài khoản không đủ quyền. Phiên hết hiệu lực trả 401 và giao diện quay về đăng nhập.
Demo local có quyền vận hành và ghi nhật ký dưới tên `demo`, chỉ dùng khi tắt yêu
cầu đăng nhập trên máy local. Các bộ lọc đã lưu, watchlist và lựa chọn biểu đồ vẫn
là tùy chọn cá nhân trên trình duyệt, không ghi vào hồ sơ nghiệp vụ trên máy chủ.

Giữ cấu hình khi khởi động lại phiên bản có đăng nhập và SQLite đã chuyển đổi.
Không chạy lại `migrate` trên DB đang dùng.

```bash
export MP_DASHBOARD_LOGIN=1
export MP_DASHBOARD_AUTH_DB="$PWD/.dashboard/auth.sqlite3"
export MP_DASHBOARD_ORIGIN=http://127.0.0.1:8092
./start.sh dashboard
```
