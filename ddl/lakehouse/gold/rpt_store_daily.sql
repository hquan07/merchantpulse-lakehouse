-- gold.rpt_store_daily (Q1). Không chứa PII (D5).
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

CREATE TABLE IF NOT EXISTS lakehouse.gold.rpt_store_daily (
    txn_date            DATE,
    store_id            STRING,
    merchant_id         STRING,
    mcc_code            STRING,
    merchant_mcc_code   STRING,
    branch_code         STRING,
    district_code       STRING,
    province_code       STRING,
    revenue             DECIMAL(18,2),
    txn_count           BIGINT,
    failed_txn_count    BIGINT,
    refund_amount       DECIMAL(18,2),
    refund_count        BIGINT,
    net_revenue         DECIMAL(18,2),
    avg_ticket          DECIMAL(18,2),
    success_rate        DOUBLE,
    refund_rate         DOUBLE,
    pos_txn_count       BIGINT,
    qr_txn_count        BIGINT,
    peak_hour           INT,
    peak_hour_txn_count BIGINT,
    cob_dt              DATE
) USING iceberg
PARTITIONED BY (days(txn_date))
COMMENT 'grain: store x txn_date, thuoc tinh as-was, hoan tien tinh vao ngay hoan (D1)'
TBLPROPERTIES ('format-version' = '2');
