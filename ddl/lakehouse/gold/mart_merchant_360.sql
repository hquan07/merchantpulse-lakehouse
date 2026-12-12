-- gold.mart_merchant_360 (Q4, D6, D17). Chỉ cột PII đã mask hoặc hash (D5).
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

CREATE TABLE IF NOT EXISTS lakehouse.gold.mart_merchant_360 (
    cob_dt                          DATE,
    merchant_id                     STRING,
    merchant_name                   STRING,
    owner_name_masked               STRING,
    owner_phone_masked              STRING,
    owner_key                       STRING,
    mcc_code                        STRING,
    mcc_name                        STRING,
    mcc_group                       STRING,
    branch_code                     STRING,
    province_code                   STRING,
    status                          STRING,
    onboard_date                    DATE,
    tenure_days                     INT,
    revenue_30d                     DECIMAL(18,2),
    txn_count_30d                   BIGINT,
    avg_ticket_30d                  DECIMAL(18,2),
    active_store_count              INT,
    pos_store_count                 INT,
    size_tier                       STRING,
    revenue_15d                     DECIMAL(18,2),
    revenue_15d_prev                DECIMAL(18,2),
    growth_15d                      DOUBLE,
    revenue_mtd                     DECIMAL(18,2),
    growth_mtd                      DOUBLE,
    cv_30d                          DOUBLE,
    zero_days_30d                   INT,
    active_days_30d                 INT,
    net_settlement_30d              DECIMAL(18,2),
    fee_30d                         DECIMAL(18,2),
    has_working_capital_loan        BOOLEAN,
    has_savings                     BOOLEAN,
    has_pos_terminal                BOOLEAN,
    active_account_count            INT,
    rec_working_capital_loan        BOOLEAN,
    rec_working_capital_loan_reason STRING,
    rec_savings                     BOOLEAN,
    rec_savings_reason              STRING,
    rec_additional_pos              BOOLEAN,
    rec_additional_pos_reason       STRING
) USING iceberg
PARTITIONED BY (cob_dt)
COMMENT 'grain: merchant x cob_dt, thuoc tinh hien tai (as-is), chi cot PII da mask/hash (D5)'
TBLPROPERTIES ('format-version' = '2');
