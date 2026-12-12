-- gold.rpt_region_period (Q3, D11). Không chứa PII (D5).
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

CREATE TABLE IF NOT EXISTS lakehouse.gold.rpt_region_period (
    period_type              STRING,
    period_start             DATE,
    period_end               DATE,
    geo_level                STRING,
    geo_code                 STRING,
    geo_name                 STRING,
    province_code            STRING,
    area                     STRING,
    revenue                  DECIMAL(18,2),
    txn_count                BIGINT,
    merchant_count           BIGINT,
    store_count              BIGINT,
    prev_period_revenue      DECIMAL(18,2),
    same_period_prev_revenue DECIMAL(18,2),
    growth_pct               DOUBLE,
    growth_rank              INT,
    is_fast_growing          BOOLEAN,
    cob_dt                   DATE
) USING iceberg
PARTITIONED BY (period_type, period_start)
COMMENT 'grain: (cap dia ly, ma) x ky, khu vuc as-was tai thoi diem giao dich (D11)'
TBLPROPERTIES ('format-version' = '2');
