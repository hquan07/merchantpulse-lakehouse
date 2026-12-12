-- bronze.switch_settlement: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.switch_settlement (
    merchant_id  STRING,
    settle_date  DATE,
    gross        DECIMAL(18,2),
    fee          DECIMAL(18,2),
    net          DECIMAL(18,2),
    _source_file STRING,
    cob_dt       DATE,
    _ingested_at TIMESTAMP,
    _source      STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / (merchant, ngay thanh toan) trong file settlement cua cob_dt'
TBLPROPERTIES ('format-version' = '2');
