-- bronze.core_account: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.core_account (
    account_id   STRING,
    merchant_id  STRING,
    account_no   STRING,
    bank_code    STRING,
    status       STRING,
    opened_date  DATE,
    updated_at   TIMESTAMP,
    cob_dt       DATE,
    _ingested_at TIMESTAMP,
    _source      STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / tai khoan nhan tien, snapshot day du moi ngay'
TBLPROPERTIES ('format-version' = '2');
