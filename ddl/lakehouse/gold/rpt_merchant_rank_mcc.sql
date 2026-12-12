-- gold.rpt_merchant_rank_mcc (Q2). Không chứa PII (D5).
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

CREATE TABLE IF NOT EXISTS lakehouse.gold.rpt_merchant_rank_mcc (
    period_type      STRING,
    period_start     DATE,
    mcc_code         STRING,
    mcc_name         STRING,
    merchant_id      STRING,
    revenue          DECIMAL(18,2),
    growth_pct       DOUBLE,
    rank             INT,
    percentile       DOUBLE,
    merchants_in_mcc BIGINT,
    prev_rank        INT,
    rank_change      INT,
    cob_dt           DATE
) USING iceberg
PARTITIONED BY (period_type, period_start)
COMMENT 'grain: merchant x ky, xep hang theo doanh thu trong cung MCC as-was, doanh thu 0 thi rank NULL'
TBLPROPERTIES ('format-version' = '2');
