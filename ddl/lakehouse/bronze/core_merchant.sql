-- bronze.core_merchant: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.core_merchant (
    merchant_id   STRING,
    merchant_name STRING,
    owner_name    STRING,
    owner_phone   STRING,
    tax_code      STRING,
    mcc_code      STRING,
    branch_code   STRING,
    status        STRING,
    onboard_date  DATE,
    updated_at    TIMESTAMP,
    cob_dt        DATE,
    _ingested_at  TIMESTAMP,
    _source       STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / (merchant, cob_dt), snapshot ngay cua core.merchant'
TBLPROPERTIES ('format-version' = '2');
