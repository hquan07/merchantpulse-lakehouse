-- silver.fact_settlement. Mỗi ngày chỉ ~2 nghìn dòng nên partition theo tháng.
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.fact_settlement (
    merchant_id STRING,
    settle_date DATE,
    gross       DECIMAL(18,2),
    fee         DECIMAL(18,2),
    net         DECIMAL(18,2),
    cob_dt      DATE
) USING iceberg
PARTITIONED BY (months(settle_date))
COMMENT 'grain: 1 dong / (merchant, ngay thanh toan) tu file settlement'
TBLPROPERTIES ('format-version' = '2');
