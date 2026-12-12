-- silver.dim_district (SCD1, D11). Dim nhỏ nên không partition.
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_district (
    district_code STRING,
    district_name STRING,
    region_code   STRING,
    row_hash      STRING,
    _updated_at   TIMESTAMP
) USING iceberg
COMMENT 'grain: 1 dong / quan-huyen (SCD1)'
TBLPROPERTIES ('format-version' = '2');
