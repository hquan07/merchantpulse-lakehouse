-- bronze.switch_pos: bản sao as-is của nguồn + cột kiểm soát. Ghi bằng overwrite theo cob_dt.
CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

CREATE TABLE IF NOT EXISTS lakehouse.bronze.switch_pos (
    txn_id       STRING,
    merchant_id  STRING,
    store_id     STRING,
    amount       DECIMAL(18,2),
    event_time   TIMESTAMP,
    switch_ref   STRING,
    _source_file STRING,
    cob_dt       DATE,
    _ingested_at TIMESTAMP,
    _source      STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: 1 dong / giao dich POS phia switch trong file pos_switch cua cob_dt'
TBLPROPERTIES ('format-version' = '2');
