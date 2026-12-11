-- bronze.mdm_branch: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.mdm_branch (
    branch_code  STRING,
    branch_name  STRING,
    region_code  STRING,
    cob_dt       DATE,
    _ingested_at TIMESTAMP,
    _source      STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / chi nhanh, snapshot ngay'
TBLPROPERTIES ('format-version' = '2');
