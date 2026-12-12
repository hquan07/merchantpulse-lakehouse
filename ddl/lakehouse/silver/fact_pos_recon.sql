-- silver.fact_pos_recon (D16): đối soát giao dịch POS giữa Core và Switch.
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.fact_pos_recon (
    txn_id        STRING,
    txn_date      DATE,
    merchant_id   STRING,
    store_id      STRING,
    core_amount   DECIMAL(18,2),
    switch_amount DECIMAL(18,2),
    recon_status  STRING,
    cob_dt        DATE
) USING iceberg
PARTITIONED BY (days(txn_date))
COMMENT 'grain: 1 dong / txn_id POS, recon_status MATCHED|MISSING_IN_CORE|MISSING_IN_SWITCH|AMOUNT_MISMATCH'
TBLPROPERTIES ('format-version' = '2');
