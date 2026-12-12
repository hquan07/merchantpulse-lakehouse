-- silver.fact_payment_txn. Partition theo ngày giao dịch để báo cáo prune được.
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.fact_payment_txn (
    txn_id              STRING,
    txn_date            DATE,
    txn_hour            INT,
    merchant_id         STRING,
    store_id            STRING,
    channel             STRING,
    txn_type            STRING,
    status              STRING,
    amount              DECIMAL(18,2),
    original_txn_id     STRING,
    terminal_id         STRING,
    event_time          TIMESTAMP,
    created_at          TIMESTAMP,
    store_mcc_code      STRING,
    store_branch_code   STRING,
    store_province_code STRING,
    store_district_code STRING,
    merchant_mcc_code   STRING,
    cob_dt              DATE
) USING iceberg
PARTITIONED BY (days(txn_date))
COMMENT 'grain: 1 dong / txn_id, thuoc tinh store/merchant la AS-WAS tai txn_date'
TBLPROPERTIES ('format-version' = '2');
