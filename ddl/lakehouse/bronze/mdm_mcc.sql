-- bronze.mdm_mcc: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.mdm_mcc (
    mcc_code     STRING,
    mcc_name     STRING,
    mcc_group    STRING,
    cob_dt       DATE,
    _ingested_at TIMESTAMP,
    _source      STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / ma nganh MCC, snapshot ngay'
TBLPROPERTIES ('format-version' = '2');
