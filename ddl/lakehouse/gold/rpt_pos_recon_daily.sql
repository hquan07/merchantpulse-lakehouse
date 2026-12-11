-- gold.rpt_pos_recon_daily (Q6). Không chứa PII (D5).
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

CREATE TABLE IF NOT EXISTS lakehouse.gold.rpt_pos_recon_daily (
    txn_date      DATE,
    merchant_id   STRING,
    recon_status  STRING,
    txn_count     BIGINT,
    core_amount   DECIMAL(18,2),
    switch_amount DECIMAL(18,2),
    diff_amount   DECIMAL(18,2),
    cob_dt        DATE
) USING iceberg
PARTITIONED BY (days(txn_date))
COMMENT 'grain: (ngay giao dich, merchant, recon_status)'
TBLPROPERTIES ('format-version' = '2');
