-- bronze.core_store: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.core_store (
    store_id      STRING,
    merchant_id   STRING,
    store_name    STRING,
    address       STRING,
    district_code STRING,
    province_code STRING,
    mcc_code      STRING,
    branch_code   STRING,
    status        STRING,
    open_date     DATE,
    updated_at    TIMESTAMP,
    cob_dt        DATE,
    _ingested_at  TIMESTAMP,
    _source       STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / (store, cob_dt), snapshot ngay cua core.store'
TBLPROPERTIES ('format-version' = '2');
