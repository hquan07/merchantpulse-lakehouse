-- bronze.mdm_merchant_product: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.mdm_merchant_product (
    merchant_id  STRING,
    product_code STRING,
    status       STRING,
    start_date   TIMESTAMP,
    updated_at   TIMESTAMP,
    cob_dt       DATE,
    _ingested_at TIMESTAMP,
    _source      STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / (merchant, san pham), snapshot ngay'
TBLPROPERTIES ('format-version' = '2');
