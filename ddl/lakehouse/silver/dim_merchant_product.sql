-- silver.dim_merchant_product (SCD2, D19). Dim nhỏ nên không partition.
-- Cột SCD2: [effective_from, effective_to) là khoảng hiệu lực nửa mở của version (hiện hành: effective_to =
-- 9999-12-31, is_current = true); row_hash băm các cột tracked để biết version có đổi; _updated_at lần ghi cuối.
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_merchant_product (
    merchant_id    STRING,
    product_code   STRING,
    status         STRING,
    start_date     DATE,
    updated_at     TIMESTAMP,
    effective_from DATE,
    effective_to   DATE,
    is_current     BOOLEAN,
    row_hash       STRING,
    _updated_at    TIMESTAMP
) USING iceberg
COMMENT 'grain: 1 dong / ((merchant, san pham), version SCD2), effective_to nua mo, hien hanh = 9999-12-31'
TBLPROPERTIES ('format-version' = '2');
