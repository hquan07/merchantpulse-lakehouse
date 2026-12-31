# Bài toán nghiệp vụ, đầu vào và đầu ra

Tài liệu này trả lời ba câu hỏi: dự án giải bài toán gì cho ai, nhận dữ liệu gì vào, và trả ra những gì.
Kiến trúc và công nghệ: [architecture.md](architecture.md).

## 1. Bài toán

Ngân hàng cung cấp dịch vụ nhận thanh toán **QR và POS** cho merchant (cửa hàng, hộ kinh doanh, chuỗi bán lẻ). Dữ liệu
liên quan nằm rải ở ba hệ thống khác loại: giao dịch ở Postgres, danh mục (khu vực, chi nhánh, ngành hàng, sản phẩm đang
dùng) ở Oracle, file đối soát của đơn vị chuyển mạch (switch) trên SFTP. Không hệ thống nào đơn lẻ trả lời được các câu hỏi
quản lý đặt ra, vì mỗi câu cần ghép ít nhất hai nguồn và cần biết **thuộc tính của merchant, cửa hàng tại thời điểm giao dịch**.

Dự án dựng một **lakehouse batch** chạy mỗi ngày: gom ba nguồn, giữ lịch sử thay đổi, tính các báo cáo, và cho phép truy vấn
bằng SQL. Mục tiêu nghiệp vụ là **báo cáo, so sánh merchant, phân tích khu vực và tư vấn sản phẩm**.

## 2. Ai dùng và họ hỏi gì

| # | Người dùng | Câu hỏi | Bảng trả lời | Truy vấn mẫu |
|---|---|---|---|---|
| Q1 | Quản lý sản phẩm thanh toán, Khối KHDN/SME | Doanh thu, số giao dịch, giá trị trung bình, tỷ lệ hoàn tiền theo ngày, tuần, tháng của từng merchant và từng cửa hàng? | `rpt_store_daily`, `rpt_store_period`, `rpt_merchant_period` | `sql/trino/01_sales_by_period.sql` |
| Q2 | Quản lý sản phẩm, RM | Merchant đứng thứ mấy trong cùng ngành (MCC)? Tăng trưởng bao nhiêu so với kỳ trước? | `rpt_merchant_rank_mcc` | `02_rank_in_mcc.sql` |
| Q3 | Giám đốc vùng, chi nhánh | Doanh thu theo tỉnh, quận, chi nhánh; khu vực nào tăng trưởng nhanh? | `rpt_region_period` | `03_region_growth.sql` |
| Q4 | RM, Khối bán chéo | Merchant nào nên được mời vay vốn lưu động, gửi tiết kiệm, lắp thêm POS, và vì sao? | `mart_merchant_360` | `04_merchant_360_reco.sql` |
| Q5 | Kiểm soát, quản lý rủi ro | Lịch sử đổi địa chỉ, ngành hàng, chi nhánh quản lý? Báo cáo quá khứ có bị kéo theo thuộc tính mới không? | `silver.dim_merchant`, `silver.dim_store` | `05_scd2_history.sql`, `06_point_in_time_vs_current.sql` |
| Q6 | Vận hành thẻ, POS | Giao dịch POS lệch giữa core và switch hôm qua? | `rpt_pos_recon_daily` | `07_pos_recon.sql` |

## 3. Đầu vào

### 3.1 Ba hệ thống nguồn

Quan hệ giữa các bảng nguồn: [ERD nguồn](data_model.md#2-erd-nguồn).

Dữ liệu là **giả lập**, do `data_generator` sinh tất định theo (seed, ngày) và đóng vai hệ thống nguồn.

| Nguồn | Hệ thống | Bảng / file | Hạt dữ liệu | Cách nguồn thay đổi | Khối lượng demo |
|---|---|---|---|---|---|
| `core` | Postgres | `merchant` | 1 dòng / merchant | Trạng thái hiện tại, **ghi đè mỗi ngày** | 2.776 |
| | | `store` | 1 dòng / cửa hàng | như trên | 11.294 |
| | | `account` | 1 dòng / tài khoản | như trên | 2.776 |
| | | `payment_txn` | 1 dòng / giao dịch | **Chỉ thêm** (append-only); hoàn tiền là dòng riêng | 3.976.919 (2026-01-01 → 11-30) |
| `mdm` | Oracle | `REGION`, `DISTRICT`, `BRANCH`, `MCC`, `MERCHANT_PRODUCT` | tỉnh; quận; chi nhánh; mã ngành; (merchant, sản phẩm) | Trạng thái hiện tại, ghi đè mỗi ngày | 12; 96; 24; 12; 3.310 |
| `switch` | SFTP | `pos_switch_YYYYMMDD.csv` | 1 dòng / giao dịch POS phía switch | Mỗi ngày một file mới | 334 ngày × 2 loại file (668 file) |
| | | `settlement_YYYYMMDD.csv` | 1 dòng / merchant / ngày (gross, phí, net) | như trên | |

Mỗi file switch có dòng đầu `H|<nguồn>|<yyyymmdd>` và dòng cuối `T|<số dòng>|<tổng tiền>`; pipeline kiểm hai dòng này trước khi nạp.

Thông tin nhạy cảm: `merchant.owner_name` và `owner_phone` là PII. Chúng bị che trước khi ra lớp Gold.

### 3.2 Những đặc điểm của dữ liệu mà pipeline phải xử lý

Generator cố ý tạo các tình huống thật để pipeline chứng minh được từng kỹ thuật:

| Tình huống | Pipeline xử lý bằng |
|---|---|
| Hoàn tiền là giao dịch riêng, đến trễ 0–7 ngày | Tính vào **ngày hoàn** |
| 20% giao dịch lúc 23h có `created_at` sang hôm sau | Bronze lọc theo `created_at`; fact `MERGE` theo `txn_id` |
| Thuộc tính đổi theo thời gian (merchant đổi ngành, cửa hàng `S000001` đổi chi nhánh) | SCD2 + join tại ngày giao dịch |
| Lệch core ↔ switch khoảng 0,2% | `fact_pos_recon`, `rpt_pos_recon_daily` |
| Nguồn master ghi đè mỗi ngày, không đọc lại được ngày cũ | Lịch sử giữ ở Bronze và dim SCD2 |

### 3.3 Cửa sổ dữ liệu

Nguồn có giao dịch từ 2026-01-01 đến **ngày cắt 2026-11-30**. Master data (merchant, store, account, danh mục) chỉ ở trạng thái cuối
ngày cắt. Các ngày sau ngày cắt sinh thêm từng ngày bằng `source_simulate_dag` (xem [how_to_run.md](how_to_run.md)).

Nguồn có lịch sử 334 ngày. Đã nạp và đối chiếu đủ cả 334 ngày (xem [trạng thái v1.0](../release/v1.0.0/STATUS.md#334-ngày)).
Một bản cài có thể mới nạp một phần: kiểm tra `serving.v_batch_coverage` trước khi dùng MTD, tăng trưởng hoặc Merchant 360.
Merchant 360 tính trên 30 ngày gần nhất từ dữ liệu đã nạp; ngày chưa nạp không phải ngày đã xác nhận không có giao dịch.

## 4. Đầu ra

### 4.1 Bảng Gold

Gold không chứa PII rõ. Truy vấn qua Trino, catalog `lakehouse`, schema `gold`.

| Bảng | Hạt dữ liệu | Nội dung chính |
|---|---|---|
| `rpt_store_daily` | cửa hàng × ngày | doanh thu, số giao dịch, giá trị trung bình, giao dịch lỗi, hoàn tiền, doanh thu ròng |
| `rpt_store_period` | cửa hàng × kỳ (D/W/M) | KPI trên + tăng trưởng so cùng kỳ trước |
| `rpt_merchant_period` | merchant × kỳ | như trên, kèm số ngày hoạt động, tỷ lệ thành công |
| `rpt_merchant_rank_mcc` | merchant × kỳ, trong MCC | hạng, phân vị, thay đổi hạng so kỳ trước |
| `rpt_region_period` | (cấp địa lý, mã) × kỳ | `PROVINCE`/`DISTRICT`/`BRANCH`, vùng, doanh thu, tăng trưởng, cờ `is_fast_growing` |
| `rpt_pos_recon_daily` | (ngày, merchant, trạng thái đối soát) | số giao dịch và chênh lệch tiền |
| `mart_merchant_360` | merchant × ngày xử lý | hồ sơ đã che, quy mô, tăng trưởng, ổn định dòng tiền, sản phẩm đang dùng, 3 cờ gợi ý kèm lý do |

Hai cách nhìn thuộc tính lịch sử:
- Báo cáo doanh thu, xếp hạng, khu vực là **as-was**: dùng thuộc tính tại ngày giao dịch. Cửa hàng đổi chi nhánh thì doanh thu cũ
  vẫn ở chi nhánh cũ.
- `mart_merchant_360` là **as-is**: dùng trạng thái hiện tại để tư vấn.

Kỳ báo cáo: ngày, tuần ISO (bắt đầu thứ Hai), tháng lịch. Tuần và tháng là *period-to-date* tại ngày xử lý; `growth_pct` so với **cùng
số ngày** của kỳ trước để kỳ đang chạy so công bằng với kỳ đã đủ.

Người dùng BI đọc qua view `lakehouse.serving.*` (đã ghép sẵn tên cửa hàng, merchant, ngành, khu vực).

### 4.2 Kết quả xem được ở ngày cắt (cob_dt 2026-11-30)

Chạy các truy vấn trong `sql/trino/` bằng DBeaver (cách nạp dữ liệu: [how_to_run.md](how_to_run.md)).

| Câu hỏi | Thấy gì |
|---|---|
| Q1 | Doanh thu, số giao dịch, giá trị trung bình, tỷ lệ hoàn theo ngày, tuần, tháng |
| Q2 | Ba merchant đứng đầu mỗi ngành trong tháng 11 |
| Q3 | Khu vực doanh thu lớn nhất và tăng trưởng nhanh nhất mỗi cấp, theo tuần |
| Q4 | Số merchant đạt từng cờ gợi ý, kèm chuỗi `*_reason` giải thích điều kiện đạt |
| Q6 | Số giao dịch `MATCHED`, `MISSING_IN_CORE`, `MISSING_IN_SWITCH`, `AMOUNT_MISMATCH` và chênh lệch tiền |

### 4.3 Dim lịch sử (Q5)

`silver.dim_merchant`, `dim_store` (cùng `dim_account`, `dim_branch`, `dim_mcc`, `dim_merchant_product`) lưu mỗi thay đổi thuộc tính
thành một version `[effective_from, effective_to)`. Ở ngày cắt mỗi khóa có một version hiện hành; thay đổi cố ý của generator
(`M000002` đổi ngành 2026-12-02, `S000001` đổi chi nhánh 2026-12-03) nằm sau ngày cắt, nên chỉ thấy version thứ hai sau khi chạy tới các ngày đó.

## 5. KPI và quy tắc nghiệp vụ chính

| KPI | Công thức |
|---|---|
| `revenue` | tổng tiền giao dịch `PAYMENT` + `SUCCESS` (không trừ hoàn) |
| `txn_count` | số giao dịch cùng bộ lọc |
| `avg_ticket` | `revenue / txn_count`, rỗng nếu không có giao dịch |
| `refund_rate` | `refund_amount / revenue` cùng kỳ; có thể vượt 100% trong một ngày nếu hoàn giao dịch cũ |
| `growth_pct` | `(kỳ này − cùng kỳ trước) / cùng kỳ trước`, rỗng nếu mẫu bằng 0 |

`txn_date` là ngày theo giờ Việt Nam của `event_time`. Tiền dùng `DECIMAL(18,2)`, không dùng số thực. Bộ lọc KPI được cố định trong
code (`code_etl/shared/business/definitions.py`).

## 6. Cách kiểm chứng kết quả

| Điều cần chứng minh | Cách làm |
|---|---|
| Fact giao dịch khớp Bronze | So `count(*)`, `sum(amount)` của `silver.fact_payment_txn` và `bronze.core_payment_txn` cùng dải `cob_dt` |
| Mỗi cờ gợi ý có merchant đạt, lý do đọc hiểu được | `sql/trino/04_merchant_360_reco.sql` |
| Gold không có PII rõ | Gold chỉ có `owner_name_masked`, `owner_phone_masked`, `owner_key` |
| SCD2 giữ lịch sử, báo cáo cũ không bị kéo theo | `sql/trino/05_scd2_history.sql`, `sql/trino/06_point_in_time_vs_current.sql` (cần đã chạy tới 2026-12-03) |
| Chạy lại một ngày không đổi số liệu | Ghi `count(*)`, `sum(revenue)` của `gold.rpt_store_daily` cho một ngày, Clear rồi chạy lại DAG của ngày đó, so lại hai số |
| Bảo trì giảm số file nhỏ | `ops_iceberg_maintenance_dag`, xem số file trước/sau trong log |

## 7. Ngoài phạm vi và giới hạn

- Chỉ batch (Phase 1). Không streaming, CDC, dashboard Grafana, đồng bộ Gold về database ứng dụng.
- Dữ liệu giả lập; các con số trên chỉ có ý nghĩa để kiểm chứng pipeline, không phải số thật của ngân hàng.
- Gợi ý sản phẩm dựa trên luật và ngưỡng cấu hình trong YAML, không phải mô hình học máy.
- Có guard khóa/null và gate đối chiếu ba nguồn, SCD2, Gold/serving và PII; chưa dùng framework bên ngoài.
- Lịch sử master trước cutoff là xấp xỉ theo snapshot đầu, không phải bằng chứng point-in-time của các thay đổi đã mất ở nguồn.
