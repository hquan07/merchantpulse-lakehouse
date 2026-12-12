-- gold.rpt_store_period (Q1, D15). Không chứa PII (D5).
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

CREATE TABLE IF NOT EXISTS lakehouse.gold.rpt_store_period (
    period_type              STRING,
    period_start             DATE,
    period_end               DATE,
    store_id                 STRING,
    merchant_id              STRING,
    mcc_code                 STRING,
    branch_code              STRING,
    district_code            STRING,
    province_code            STRING,
    revenue                  DECIMAL(18,2),
    txn_count                BIGINT,
    failed_txn_count         BIGINT,
    refund_amount            DECIMAL(18,2),
    refund_count             BIGINT,
    net_revenue              DECIMAL(18,2),
    avg_ticket               DECIMAL(18,2),
    refund_rate              DOUBLE,
    success_rate             DOUBLE,
    active_days              INT,
    prev_period_revenue      DECIMAL(18,2),
    same_period_prev_revenue DECIMAL(18,2),
    growth_pct               DOUBLE,
    cob_dt                   DATE
) USING iceberg
PARTITIONED BY (period_type, period_start)
COMMENT 'grain: store x ky (D/W/M), period-to-date tai cob_dt, growth so voi cung ky (D7)'
TBLPROPERTIES ('format-version' = '2');
