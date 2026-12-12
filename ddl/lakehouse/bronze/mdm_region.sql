-- bronze.mdm_region: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.mdm_region (
    region_code  STRING,
    region_name  STRING,
    area         STRING,
    cob_dt       DATE,
    _ingested_at TIMESTAMP,
    _source      STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / tinh-thanh, snapshot ngay'
TBLPROPERTIES ('format-version' = '2');
