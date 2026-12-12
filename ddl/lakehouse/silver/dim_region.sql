-- silver.dim_region (SCD1). Dim nhỏ nên không partition.
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_region (
    region_code STRING,
    region_name STRING,
    area        STRING,
    row_hash    STRING,
    _updated_at TIMESTAMP
) USING iceberg
COMMENT 'grain: 1 dong / tinh-thanh (SCD1)'
TBLPROPERTIES ('format-version' = '2');
