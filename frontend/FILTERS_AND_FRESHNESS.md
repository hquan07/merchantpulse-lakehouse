# D1 · Dashboard phân tích và khả năng bảo trì

Mốc ứng dụng bắt đầu từ `develop` tại `d42eeb9`. Phạm vi D1 gồm trải nghiệm bộ lọc, Freshness Center dựa trên các contract hiện có, URL và refactor có kiểm soát. Data layer, công thức KPI và các tác vụ ETL vẫn theo hợp đồng đã nghiệm thu P0.

## Bản đồ hành trình

| Màn hình     | Nguồn, phạm vi và hành động                                                                                                                                                      |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Tổng quan    | Gold theo ngày hoặc CDC 5/15/60 phút. KPI hoạt động thanh toán, xu hướng và merchant theo doanh thu. Chọn ngày từ biểu đồ, lọc tên và ngành, sang doanh thu hoặc hồ sơ merchant. |
| Doanh thu    | Gold theo kỳ hoặc CDC. KPI doanh thu, ròng, ticket, hoàn tiền và tỷ lệ. Bảng store, lọc ngày/ngành/tỉnh/merchant/store, biểu đồ và CSV.                                          |
| Merchant     | Gold theo kỳ hoặc CDC. Hạng MCC và tăng trưởng theo Gold, so sánh merchant, liên kết Merchant 360 đối với hồ sơ batch có thật.                                                   |
| Khu vực      | Gold theo kỳ, vùng/tỉnh/cấp địa lý. Drill-down, breadcrumb, biểu đồ khu vực, phân trang và export.                                                                               |
| Đối soát POS | Gold theo ngày, merchant và recon_status. Tổng lệch tuyệt đối, thao tác xem nhóm sai lệch, biểu đồ xu hướng và file export.                                                      |
| Merchant 360 | Snapshot hồ sơ mới nhất, coverage và sản phẩm đề xuất, tín hiệu và kết quả Insights nếu đã công bố.                                                                              |
| Insights     | Snapshot run đã publish. View cảnh báo, phân nhóm, dự báo, đánh giá. Bộ lọc, heatmap, đối chiếu peer, forecast và điều tra cảnh báo gắn với run.                                 |

Các KPI Gold và CDC vẫn có phạm vi và định nghĩa riêng. Chart data, CSV, zoom, modal chi tiết và grid so sánh sử dụng kết quả hiện có.

## Triển khai D1

- Freshness Center ở header, trạng thái độc lập theo nguồn, truy vấn chỉ đọc lúc mở đầu tiên và kiểm tra lại theo thao tác. Batch dùng `/api/freshness/batch`, bao gồm `checked_at`, khoảng ngày có báo cáo, số ngày mong đợi, số ngày hiện diện và số ngày đủ, cùng commit từng bảng. Gap trong khoảng ngày được tính thiếu. API kiểm snapshot trước/sau và trả 503 nếu thay đổi giữa lượt đọc. CDC dùng timestamp nguồn và ngưỡng 180 giây khi cấu hình demo đặt giá trị đó. Insights dùng status, thời điểm publish, ngày input và lần kiểm tra.
- Preset local theo route/nguồn, schema version 1, giới hạn 20 mục mỗi scope. Lưu giá trị đã áp dụng, đổi tên, xóa, áp dụng, reset. Không lưu page/sort, tự làm mới hoặc dữ liệu báo cáo. URL đang mở được ưu tiên. Từ chối kỳ Gold đã lưu không còn trong metadata, giá trị chọn không còn trong danh mục và ngày/cửa sổ không hợp lệ. ID dạng text vẫn do API và kết quả trả về xác minh.
- Insights đọc scope/view/page/sort trực tiếp từ URL, giữ draft riêng, dùng hook `useInsightReport` để pin run và bỏ qua response muộn. CDC dùng URL window/sort/page và giữ bộ lọc nguồn khi Back/Forward. Scope hoặc sort đổi thì về trang 1.
- Tách parser và kiểu dữ liệu Insights, logic tải report, formatter timestamp, thành phần freshness báo cáo và phép tính phạm vi zoom khỏi component hiển thị. Các test hồi quy giữ hành vi API, precision tiền, chart controls và định nghĩa KPI.

| Component         | Số dòng trước | Số dòng sau |
| ----------------- | ------------: | ----------: |
| dashboard.tsx     |           751 |         708 |
| charts.tsx        |           668 |         656 |
| insights.tsx      |          1097 |         990 |
| cdc-analytics.tsx |           554 |         566 |

Số dòng dùng để xác định phần trách nhiệm đã tách. Hook tải Insights và các component mới có test riêng theo hành vi.

## Giới hạn

- Batch freshness hiện dùng ngày bao phủ có báo cáo và snapshot Iceberg. Chưa có schedule/SLA vận hành cho batch để phân loại chậm theo lịch. P1-A bổ sung metric, ngưỡng và trạng thái vận hành chi tiết.
- CDC center xem cửa sổ 15 phút, hiển thị tuổi watermark và mốc projection đã công bố. Insights status theo input snapshot, không phải ngưỡng thời gian browser.
- Preset local theo trình duyệt. Hành động điều tra cảnh báo D2 và datastore ứng dụng nằm ở giai đoạn khác.

## Cách chạy lại

Từ một bản sao frontend có dependency đã cài, có thể chạy test trên port khác với dashboard đang phục vụ.

```bash
export MP_TEST_API_PORT=28190 MP_TEST_UI_PORT=28192
export API_INTERNAL_URL=http://127.0.0.1:28190
npm run lint
npm run typecheck
npm run test:unit
npm run build
npm run test:e2e
```

Dùng cặp Flask/Next riêng với Trino thực để kiểm tra lại `tests/filters-freshness-live.mjs`, đặt `D1_BASE_URL` theo Next và `D1_EVIDENCE` theo thư mục bằng chứng local. Script kiểm phạm vi synthetic 61 ngày đã công bố, trạng thái ba nguồn, request lúc mở modal, focus, preset và độ rộng 360/768/1280/1440 px. Có thể chạy cùng `tests/batch-cdc-live.mjs` và `tests/insights-complete-live.mjs` như P0.

## Kết quả nghiệm thu 20/12/2026

[Bằng chứng tổng hợp](../release/v0.3.0/evidence/dashboard.json).

| Phép kiểm tra                   | Kết quả                                                                                                |
| ------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Build Next, TypeScript, ESLint  | PASS                                                                                                   |
| Vitest                          | 42/42                                                                                                  |
| Playwright với API fixture      | 41/41, gồm 5 ca D1 mới                                                                                 |
| Python dashboard                | 38/38                                                                                                  |
| CDC / P10 / P0                  | 11, 40, 18 test đạt, 2 test DB P10 skip trong lượt này                                                 |
| Insights Python và model riêng  | 21 + 4 test đạt                                                                                        |
| SQL ↔ Flask trên Trino thật     | 266/266                                                                                                |
| Flask ↔ Next ↔ browser thật     | 7 route tại 1440/390 px, 168 ô heatmap, 20 chuỗi forecast, filter, CSV, peer comparison đạt            |
| Freshness Center và preset thật | 61/61 ngày Gold, CDC stale, Insights historical, 360/768/1280/1440 px, focus Escape và áp dụng URL đạt |
| Baseline                        | Fingerprint 4 bảng Core và 18 bảng Silver/Gold khớp, 9 container healthy                               |

Đo mở Overview trên dashboard gốc đang chạy ghi 5 API request. Bản D1 production riêng ghi 4 request, Freshness Center không gọi endpoint batch trước khi mở. Mở lại giữ kết quả, Kiểm tra lại gọi đúng một lượt mới. Hai phép đo dùng môi trường phục vụ khác nhau, chưa đủ để kết luận thay đổi latency. Màu chữ trạng thái mới kết hợp nhãn văn bản, tỷ lệ contrast tính từ màu CSS của các nhãn trên nền card từ 7,5 trở lên. Chưa kiểm thử đầy đủ với screen reader thật.

Ảnh trước và sau, log build, browser và parity giữ local. Chỉ file tổng hợp không chứa raw transaction hoặc thông tin kết nối được đưa vào Git. CDC thật dùng snapshot đã công bố ở trạng thái stale, không phát thêm giao dịch trong kiểm tra UI. Các ca unavailable và coverage thiếu trong Playwright dùng API mô phỏng.
