-- bronze.core_payment_txn: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.core_payment_txn (
    txn_id          STRING,
    merchant_id     STRING,
    store_id        STRING,
    channel         STRING,
    txn_type        STRING,
    status          STRING,
    amount          DECIMAL(18,2),
    currency        STRING,
    original_txn_id STRING,
    terminal_id     STRING,
    event_time      TIMESTAMP,
    created_at      TIMESTAMP,
    cob_dt          DATE,
    _ingested_at    TIMESTAMP,
    _source         STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / giao dich, incremental theo created_at trong [cob_dt, cob_dt+1) gio VN'
TBLPROPERTIES ('format-version' = '2');
