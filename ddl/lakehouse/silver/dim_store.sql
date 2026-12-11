-- silver.dim_store (SCD2). Dim nhỏ nên không partition.
-- Cột SCD2: [effective_from, effective_to) là khoảng hiệu lực nửa mở của version (hiện hành: effective_to =
-- 9999-12-31, is_current = true); row_hash băm các cột tracked để biết version có đổi; _updated_at lần ghi cuối.
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_store (
    store_id       STRING,
    merchant_id    STRING,
    store_name     STRING,
    address        STRING,
    district_code  STRING,
    province_code  STRING,
    mcc_code       STRING,
    branch_code    STRING,
    status         STRING,
    open_date      DATE,
    effective_from DATE,
    effective_to   DATE,
    is_current     BOOLEAN,
    row_hash       STRING,
    _updated_at    TIMESTAMP
) USING iceberg
COMMENT 'grain: 1 dong / (store, version SCD2), effective_to nua mo, hien hanh = 9999-12-31'
TBLPROPERTIES ('format-version' = '2');
