# Mô hình dữ liệu

Các bảng nối với nhau thế nào từ hệ thống nguồn tới báo cáo, mỗi dòng của bảng là gì, và vì sao thiết kế như vậy.

- Bài toán, nguồn dữ liệu và công thức KPI: [business_overview.md](business_overview.md)
- Cách ghi từng tầng và công nghệ: [architecture.md](architecture.md#3-ba-tầng-dữ-liệu)
- Kiểu dữ liệu đầy đủ của từng cột: `ddl/source/` và `ddl/lakehouse/`

## 1. Từ nguồn tới báo cáo

```mermaid
flowchart LR
    core["PostgreSQL Core<br>4 bảng"] --> bronze
    mdm["Oracle MDM<br>5 bảng"] --> bronze
    switch["SFTP Switch<br>2 loại file"] --> bronze
    bronze["Bronze<br>11 bảng<br>bản gốc theo ngày"] --> silver["Silver<br>8 dim, 3 fact<br>sạch, có lịch sử"]
    silver --> gold["Gold<br>7 bảng báo cáo"]
    gold --> serving["View serving<br>cho dashboard và BI"]
```

Bronze giữ nguyên cột của nguồn, một bảng cho một bảng hoặc một loại file, thêm `cob_dt` (ngày xử lý), `_ingested_at` và `_source`. Vì vậy phần dưới chỉ vẽ nguồn, Silver và Gold.

## 2. ERD nguồn

Nét liền là khóa ngoại khai báo trong cơ sở dữ liệu, nét đứt là liên kết bằng mã.

```mermaid
erDiagram
    merchant ||..o{ store : "có"
    merchant ||..o{ account : "nhận tiền qua"
    merchant ||..o{ payment_txn : "nhận"
    store ||..o{ payment_txn : "phát sinh tại"
    payment_txn |o..o{ payment_txn : "được hoàn bởi"
    payment_txn |o..o| pos_switch : "đối soát theo txn_id"
    merchant ||..o{ settlement : "được quyết toán"
    merchant ||..o{ MERCHANT_PRODUCT : "đang dùng"
    MCC ||..o{ merchant : "phân ngành"
    MCC ||..o{ store : "phân ngành"
    BRANCH ||..o{ merchant : "quản lý"
    BRANCH ||..o{ store : "quản lý"
    DISTRICT ||..o{ store : "đặt tại"
    REGION ||..o{ store : "đặt tại"
    REGION ||--o{ DISTRICT : "gồm"
    REGION ||--o{ BRANCH : "gồm"

    merchant {
        varchar merchant_id PK
        varchar owner_name "PII"
        varchar owner_phone "PII"
        varchar mcc_code FK
        varchar branch_code FK
        varchar status
        date onboard_date
    }
    store {
        varchar store_id PK
        varchar merchant_id FK
        varchar district_code FK
        varchar province_code FK "REGION_CODE bên Oracle"
        varchar mcc_code FK
        varchar branch_code FK
        varchar status
        date open_date
    }
    account {
        varchar account_id PK
        varchar merchant_id FK
        varchar account_no
        varchar bank_code
        varchar status
    }
    payment_txn {
        varchar txn_id PK
        varchar merchant_id FK
        varchar store_id FK
        varchar channel "QR, POS"
        varchar txn_type "PAYMENT, REFUND"
        varchar status "SUCCESS, FAILED"
        numeric amount
        varchar original_txn_id FK "chỉ có ở REFUND"
        timestamptz event_time "lúc giao dịch"
        timestamptz created_at "lúc vào hệ thống"
    }
    pos_switch {
        string txn_id PK
        string merchant_id FK
        string store_id FK
        decimal amount
        timestamp event_time
        string switch_ref
    }
    settlement {
        string merchant_id PK,FK
        date settle_date PK
        decimal gross
        decimal fee
        decimal net
    }
    REGION {
        varchar2 REGION_CODE PK
        varchar2 REGION_NAME
        varchar2 AREA
    }
    DISTRICT {
        varchar2 DISTRICT_CODE PK
        varchar2 DISTRICT_NAME
        varchar2 REGION_CODE FK
    }
    BRANCH {
        varchar2 BRANCH_CODE PK
        varchar2 BRANCH_NAME
        varchar2 REGION_CODE FK
    }
    MCC {
        varchar2 MCC_CODE PK
        varchar2 MCC_NAME
        varchar2 MCC_GROUP
    }
    MERCHANT_PRODUCT {
        varchar2 MERCHANT_ID PK,FK
        varchar2 PRODUCT_CODE PK
        varchar2 STATUS
        date START_DATE
    }
```

- **Chữ thường** là PostgreSQL Core và file Switch, **chữ hoa** là Oracle MDM.
- **Khóa ngoại thật chỉ có hai:** `DISTRICT` và `BRANCH` trỏ tới `REGION`. `payment_txn` cố ý không có khóa ngoại để nguồn ghi nhanh. Các liên kết giữa ba hệ thống không thể khai báo trong cơ sở dữ liệu.
- **Nguồn danh mục chỉ giữ trạng thái hiện tại.** Lịch sử được dựng từ bản chụp mỗi ngày ở Bronze.

## 3. Mô hình Silver

Đây là mô hình dùng để phân tích: ba bảng fact dùng chung tám bảng dim.

```mermaid
erDiagram
    dim_store |o..o{ fact_payment_txn : "theo ngày giao dịch"
    dim_merchant |o..o{ fact_payment_txn : "theo ngày giao dịch"
    fact_payment_txn |o..o{ fact_payment_txn : "được hoàn bởi"
    fact_payment_txn |o..o| fact_pos_recon : "cùng txn_id"
    dim_store |o..o{ fact_pos_recon : "store_id"
    dim_merchant |o..o{ fact_pos_recon : "merchant_id"
    dim_merchant |o..o{ fact_settlement : "merchant_id"
    dim_merchant ||..o{ dim_store : "có"
    dim_merchant ||..o{ dim_account : "nhận tiền qua"
    dim_merchant ||..o{ dim_merchant_product : "đang dùng"
    dim_mcc ||..o{ dim_store : "phân ngành"
    dim_mcc ||..o{ dim_merchant : "phân ngành"
    dim_branch ||..o{ dim_store : "quản lý"
    dim_branch ||..o{ dim_merchant : "quản lý"
    dim_district ||..o{ dim_store : "đặt tại"
    dim_region ||..o{ dim_store : "đặt tại"
    dim_region ||..o{ dim_branch : "gồm"
    dim_region ||..o{ dim_district : "gồm"

    fact_payment_txn {
        string txn_id PK
        date txn_date "partition"
        string merchant_id FK
        string store_id FK
        string channel
        string txn_type
        string status
        decimal amount
        string original_txn_id FK
        string store_mcc_code "ghi sẵn"
        string store_branch_code "ghi sẵn"
        string store_province_code "ghi sẵn"
        string store_district_code "ghi sẵn"
        string merchant_mcc_code "ghi sẵn"
    }
    fact_pos_recon {
        string txn_id PK
        date txn_date "partition"
        string merchant_id FK
        string store_id FK
        decimal core_amount
        decimal switch_amount
        string recon_status
    }
    fact_settlement {
        string merchant_id PK,FK
        date settle_date PK "partition"
        decimal gross
        decimal fee
        decimal net
    }
    dim_merchant {
        string merchant_id PK
        date effective_from PK
        date effective_to
        boolean is_current
        string mcc_code FK
        string branch_code FK
        string status
    }
    dim_store {
        string store_id PK
        date effective_from PK
        date effective_to
        boolean is_current
        string merchant_id FK
        string district_code FK
        string province_code FK
        string mcc_code FK
        string branch_code FK
    }
    dim_account {
        string account_id PK
        date effective_from PK
        string merchant_id FK
        string bank_code
        string status
    }
    dim_merchant_product {
        string merchant_id PK,FK
        string product_code PK
        date effective_from PK
        string status
        date start_date
    }
    dim_mcc {
        string mcc_code PK
        date effective_from PK
        string mcc_name
        string mcc_group
    }
    dim_branch {
        string branch_code PK
        date effective_from PK
        string branch_name
        string region_code FK
    }
    dim_district {
        string district_code PK
        string district_name
        string region_code FK
    }
    dim_region {
        string region_code PK
        string region_name
        string area
    }
```

Iceberg không ép buộc khóa. PK và FK ở đây là khóa logic: cách ghi giữ cho khóa không trùng, và bước kiểm chất lượng (`code_etl/ops/validate_batch.py`) kiểm lại khóa trùng, khóa trống và các phiên bản SCD2 của từng bảng.

### Bảng fact

| Bảng | Một dòng là | Khóa | Cách ghi |
|---|---|---|---|
| `fact_payment_txn` | Một giao dịch thanh toán hoặc hoàn tiền | `txn_id` | `MERGE` theo `txn_id`, `txn_date` |
| `fact_pos_recon` | Một giao dịch POS được đối soát giữa Core và Switch | `txn_id` | Thay trọn ngày được đối soát |
| `fact_settlement` | Một merchant trong một ngày quyết toán | `merchant_id`, `settle_date` | `MERGE` theo khóa |

### Bảng dim

| Bảng | Khóa nghiệp vụ | Lịch sử | Cột đổi thì sinh phiên bản mới |
|---|---|---|---|
| `dim_merchant` | `merchant_id` | SCD2 | ngành, chi nhánh, trạng thái, tên merchant, tên và số điện thoại chủ |
| `dim_store` | `store_id` | SCD2 | merchant sở hữu, địa chỉ, quận, tỉnh, ngành, chi nhánh, trạng thái |
| `dim_account` | `account_id` | SCD2 | số tài khoản, ngân hàng, trạng thái |
| `dim_merchant_product` | `merchant_id`, `product_code` | SCD2 | trạng thái, ngày bắt đầu |
| `dim_mcc` | `mcc_code` | SCD2 | tên ngành, nhóm ngành |
| `dim_branch` | `branch_code` | SCD2 | tên chi nhánh, tỉnh quản lý |
| `dim_district` | `district_code` | SCD1 | không giữ lịch sử, ghi đè |
| `dim_region` | `region_code` | SCD1 | không giữ lịch sử, ghi đè |

Dim SCD2 có thêm `effective_from`, `effective_to` và `is_current`. Khoảng hiệu lực tính cả ngày đầu, không tính ngày cuối; phiên bản hiện hành có `effective_to = 9999-12-31`.

## 4. Bảng Gold

```mermaid
flowchart LR
    pay[fact_payment_txn] --> daily[rpt_store_daily]
    daily --> storeperiod[rpt_store_period]
    daily --> merchantperiod[rpt_merchant_period]
    daily --> region[rpt_region_period]
    geo["dim_region, dim_district,<br>dim_branch"] --> region
    merchantperiod --> rank[rpt_merchant_rank_mcc]
    mcc[dim_mcc] --> rank
    daily --> m360[mart_merchant_360]
    settle[fact_settlement] --> m360
    dims["dim_merchant, dim_store, dim_account,<br>dim_merchant_product, dim_mcc, dim_branch"] --> m360
    recon[fact_pos_recon] --> posrecon[rpt_pos_recon_daily]
```

| Bảng | Khóa | Thuộc tính lấy theo |
|---|---|---|
| `rpt_store_daily` | `txn_date`, `store_id` | Ngày giao dịch |
| `rpt_store_period` | `period_type`, `period_start`, `store_id` | Ngày giao dịch |
| `rpt_merchant_period` | `period_type`, `period_start`, `merchant_id` | Ngày giao dịch |
| `rpt_merchant_rank_mcc` | `period_type`, `period_start`, `merchant_id` | Ngày giao dịch |
| `rpt_region_period` | `period_type`, `period_start`, `geo_level`, `geo_code` | Ngày giao dịch |
| `rpt_pos_recon_daily` | `txn_date`, `merchant_id`, `recon_status` | Không gắn thuộc tính |
| `mart_merchant_360` | `cob_dt`, `merchant_id` | Hiện tại, để tư vấn merchant |

Nội dung từng báo cáo: [bảng Gold](business_overview.md#41-bảng-gold). `period_type` là ngày (`D`), tuần (`W`) hoặc tháng (`M`).

## 5. Quyết định thiết kế

| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| **Ghi sẵn ngành, chi nhánh, tỉnh, quận vào giao dịch** theo ngày phát sinh | Cửa hàng chuyển chi nhánh thì doanh thu cũ vẫn ở chi nhánh cũ; báo cáo không phải nối lại dim theo thời gian | Sửa lịch sử dim thì phải tính lại fact của những ngày liên quan |
| **Dùng mã nghiệp vụ, không có khóa thay thế** (surrogate key) | Nguồn đã có mã riêng cho từng đối tượng, `merchant_id` có ở cả ba hệ thống; dễ truy vết ngược về nguồn | Lấy thuộc tính chưa ghi sẵn thì phải nối theo cả mã và khoảng hiệu lực |
| **SCD2 cho sáu dim, SCD1 cho tỉnh và quận** | Ngành, chi nhánh và trạng thái có thể đổi và làm đổi báo cáo; tỉnh, quận chỉ dùng làm nhãn địa lý | Tên tỉnh hoặc quận đổi thì báo cáo cũ hiển thị tên mới khi tính lại |
| **Hoàn tiền là một dòng riêng**, tính vào ngày hoàn | Khớp cách nguồn ghi; ngày cũ không đổi khi có hoàn trễ | `refund_rate` một ngày có thể vượt 100% |
| **Giao dịch không khớp dim vẫn được giữ**, thuộc tính để trống | Không âm thầm làm mất doanh thu khi dim thiếu cửa hàng hoặc merchant | Bước kiểm chất lượng dừng khi giao dịch thiếu ngành hoặc chi nhánh, phải bổ sung dữ liệu rồi chạy lại |
| **Tách đối soát POS thành một fact riêng** | Giao dịch chỉ có ở Switch không có dòng nào trong `fact_payment_txn` để gắn vào | Phải chờ thêm một ngày để Core và Switch cùng đủ dữ liệu |

Khi truy vấn dim SCD2, luôn thêm điều kiện thời gian để không nhân đôi doanh thu:

```sql
SELECT m.status, sum(f.amount) AS revenue
FROM lakehouse.silver.fact_payment_txn f
JOIN lakehouse.silver.dim_merchant m
  ON  m.merchant_id = f.merchant_id
  AND f.txn_date >= m.effective_from
  AND f.txn_date <  m.effective_to
WHERE f.txn_type = 'PAYMENT' AND f.status = 'SUCCESS'
GROUP BY m.status;
```

## 6. Ngoài phạm vi trang này

- Bảng CDC có mô hình riêng, tách khỏi báo cáo batch: [tools/cdc/README.md](../tools/cdc/README.md).
- Kết quả Insights nằm ở schema `ml`: [tools/insights/README.md](../tools/insights/README.md#storage-publication-and-recovery).
- Bảng cờ điều phối ở PostgreSQL `ops`: [architecture.md](architecture.md#cờ-etl-và-sensor).
