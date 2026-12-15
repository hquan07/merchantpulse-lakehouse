# MerchantPulse Next.js dashboard

Frontend App Router/React/TypeScript thay thế phần hiển thị dashboard Flask. Flask tiếp tục sở hữu SQL, validation, coverage, freshness và quyền SELECT Trino.

## Nhánh và phạm vi

- Nhánh triển khai: `feature/dashboard-nextjs-migration`.
- Base: `4bc5eaf` trên `feature/dashboard-operations-mvp`, gồm KPI tương tác và drill-down mới hơn `main`.
- Routes: `/overview`, `/sales`, `/merchants`, `/merchants/[merchantId]`, `/regions`, `/pos-reconciliation`.
- Giữ UI/API Flask tại 8090 để đối chiếu; Next tại 8092.
- Migration giữ bộ KPI của operations MVP: 6 Tổng quan, 6 Doanh thu, 2 Merchant, 3 Khu vực, 6 POS; các KPI khác vẫn có ở bảng/profile khi API cung cấp.

## Chạy local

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

Mở http://127.0.0.1:8092. Browser chỉ gọi API cùng origin. `API_INTERNAL_URL` mặc định `http://127.0.0.1:8090`; nếu đổi, đặt biến đó cho cả build/config load và quá trình chạy. Không dùng `NEXT_PUBLIC_` cho upstream.

Bản production:

```bash
cd frontend
npm run build
npm run start
```

Build không gọi Flask/Trino, không nhúng dữ liệu báo cáo. `next build --webpack` được dùng để giữ đường build đã kiểm chứng. Không cần Docker profile cho cách chạy trên host này.

## Tương tác và quy tắc dữ liệu

- Nhấn tiêu đề cột số để đổi tăng/giảm; mũi tên và `aria-sort` thể hiện hướng hiện tại. Backend sắp xếp toàn bộ kết quả trước khi phân trang; null luôn ở cuối, các hạng MCC vẫn là hạng Gold đã tính. Dropdown Sắp xếp cũng có đủ 2 chiều cho từng cột. Bảng dữ liệu biểu đồ sắp xếp trên vùng đang xem mà không đổi đường biểu đồ.
- Filter theo ngữ cảnh, tìm tên, sort, page nằm trong URL; Back/Forward/reload khôi phục phạm vi. Đổi filter/sort trở lại trang 1. Chuyển route chỉ mang filter được route đích hỗ trợ.
- Nút **Ẩn bộ lọc / Hiện bộ lọc** thu gọn phần Phạm vi báo cáo ở cả 5 tab; tiêu đề và nút mở lại luôn hiển thị. Ẩn/hiện giữ nguyên giá trị đang nhập, không áp dụng bộ lọc và không gọi lại API. Bộ lọc đã áp dụng tiếp tục có hiệu lực; trạng thái thu gọn được giữ khi đổi sort/trang/phạm vi ngay trên tab đó, và mặc định mở khi tải lại trang.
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

- Menu **Thao tác ⋯ → Sao chép liên kết bộ lọc** lưu tab, kỳ, filter đã áp dụng, sort và trang bảng. Thay đổi chưa bấm Áp dụng không được đưa vào liên kết. Thông báo “Đã sao chép” ở góc màn hình tự ẩn sau 3 giây; nếu clipboard lỗi thì hướng dẫn sao chép từ thanh địa chỉ, tự ẩn sau 5 giây. Menu hỗ trợ Escape, phím mũi tên và click ngoài; link localhost dùng trên cùng máy.

## Cache và refresh

- Backend cache từng kết quả SQL theo phiên Gold, không cache nguyên báo cáo theo sort/page. Với cùng bộ lọc, đổi trang hoặc sắp xếp chỉ chạy lại query dòng bảng; KPI/chart/count/coverage được tái dùng.
- Báo cáo và Merchant 360 có TTL dự phòng 300 giây; metadata 900 giây. TTL bắt đầu sau khi query hoàn tất. Snapshot token đổi thì dùng phiên cache mới ngay, không chờ TTL.
- Mọi request vẫn đọc freshness trước và sau khi dựng response; Gold đổi giữa chừng trả 503 để thử lại. Freshness chỉ được gộp khi các lần kiểm tra đang chạy đồng thời, không có TTL cho freshness.
- Tối đa 256 kết quả SQL theo LRU, process-local. Mỗi WSGI worker có cache riêng. Không thêm Redis hoặc thay quyền Trino.
- Single-flight ở backend gộp cả request giống nhau và SQL giống nhau đang xử lý. Lỗi không được cache; dữ liệu trả về là bản sao riêng để việc che growth/null không sửa cache gốc.
- Vì kiểm freshness hai lần cả khi mọi data query đã cache, warm request có thể thêm một lượt kiểm so với bản cũ. Lợi ích chính ở đổi trang/sort và refresh sau mốc cache 30 giây trước đây. Refresh không chạy ETL hoặc làm mới Gold.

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

E2E chạy **Next production thật và proxy thật**, với **API fixture synthetic** trên 8090. Hai port 8090/8092 phải trống trước test; test không tái sử dụng API có sẵn. Fixture không được import vào application, không tự fallback vào UI. Playwright tự dừng các server test. Screenshot nằm trong `frontend/test-results/` (ignored).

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

## Trạng thái bàn giao 14/12/2026

Code frontend đã có đủ màn hình và workflow; lint/typecheck/unit/build/backend regression được kiểm tại máy. Browser test dùng fixture vì runtime hiện tại không có MerchantPulse Trino/API ở 8085/8090. SQL parity, browser real-data, fingerprints và benchmark tải thực còn chờ runtime phù hợp. Các dịch vụ Docker khác đang chạy không được dùng thay cho MerchantPulse.

## Quay lại UI Flask

Dừng riêng Next bằng Ctrl+C, mở http://127.0.0.1:8090 khi API Flask đang chạy. Không cần thay SQL, nguồn hoặc volume. Không có merge/release do bước chạy frontend này.
