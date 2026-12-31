-- View phục vụ BI trên schema lakehouse.serving (D23). Người dùng chỉ cần SELECT, không phải tự join.
-- batch_window_dag và daily_pipeline_dag tự chạy file này. Chạy tay từ thư mục gốc, chạy lại được (CREATE OR REPLACE):
--   docker compose -f docker/docker-compose.yml exec -T trino trino --user p4-quality < ddl/trino/serving_views.sql
--
-- Quy ước: số liệu và MÃ thuộc tính (ngành, chi nhánh, quận, tỉnh) giữ nguyên as-was của Gold;
-- TÊN đi kèm là nhãn hiện hành của mã đó. Không view nào đưa ra PII chưa mask.

CREATE SCHEMA IF NOT EXISTS lakehouse.serving;

-- Q1. grain: store x txn_date
CREATE OR REPLACE VIEW lakehouse.serving.v_store_sales_daily AS
SELECT f.txn_date,
       f.store_id,
       s.store_name,
       f.merchant_id,
       m.merchant_name,
       f.mcc_code,
       c.mcc_name,
       f.branch_code,
       b.branch_name,
       f.district_code,
       d.district_name,
       f.province_code,
       r.region_name AS province_name,
       r.area,
       f.revenue,
       f.txn_count,
       f.failed_txn_count,
       f.refund_amount,
       f.refund_count,
       f.net_revenue,
       f.avg_ticket,
       f.success_rate,
       f.refund_rate,
       f.pos_txn_count,
       f.qr_txn_count,
       f.peak_hour,
       f.peak_hour_txn_count,
       f.cob_dt
FROM lakehouse.gold.rpt_store_daily f
LEFT JOIN lakehouse.silver.dim_store s ON s.store_id = f.store_id AND s.is_current
LEFT JOIN lakehouse.silver.dim_merchant m ON m.merchant_id = f.merchant_id AND m.is_current
LEFT JOIN lakehouse.silver.dim_mcc c ON c.mcc_code = f.mcc_code AND c.is_current
LEFT JOIN lakehouse.silver.dim_branch b ON b.branch_code = f.branch_code AND b.is_current
LEFT JOIN lakehouse.silver.dim_district d ON d.district_code = f.district_code
LEFT JOIN lakehouse.silver.dim_region r ON r.region_code = f.province_code;

-- Q1. grain: store x (period_type, period_start)
CREATE OR REPLACE VIEW lakehouse.serving.v_store_sales_period AS
SELECT p.period_type,
       p.period_start,
       p.period_end,
       p.store_id,
       s.store_name,
       p.merchant_id,
       m.merchant_name,
       p.mcc_code,
       c.mcc_name,
       p.branch_code,
       b.branch_name,
       p.district_code,
       d.district_name,
       p.province_code,
       r.region_name AS province_name,
       r.area,
       p.revenue,
       p.txn_count,
       p.failed_txn_count,
       p.refund_amount,
       p.refund_count,
       p.net_revenue,
       p.avg_ticket,
       p.refund_rate,
       p.success_rate,
       p.active_days,
       p.prev_period_revenue,
       p.same_period_prev_revenue,
       p.growth_pct,
       p.cob_dt
FROM lakehouse.gold.rpt_store_period p
LEFT JOIN lakehouse.silver.dim_store s ON s.store_id = p.store_id AND s.is_current
LEFT JOIN lakehouse.silver.dim_merchant m ON m.merchant_id = p.merchant_id AND m.is_current
LEFT JOIN lakehouse.silver.dim_mcc c ON c.mcc_code = p.mcc_code AND c.is_current
LEFT JOIN lakehouse.silver.dim_branch b ON b.branch_code = p.branch_code AND b.is_current
LEFT JOIN lakehouse.silver.dim_district d ON d.district_code = p.district_code
LEFT JOIN lakehouse.silver.dim_region r ON r.region_code = p.province_code;

-- Q1. grain: merchant x (period_type, period_start)
CREATE OR REPLACE VIEW lakehouse.serving.v_merchant_sales_period AS
SELECT p.period_type,
       p.period_start,
       p.period_end,
       p.merchant_id,
       m.merchant_name,
       p.mcc_code,
       c.mcc_name,
       p.revenue,
       p.txn_count,
       p.failed_txn_count,
       p.refund_amount,
       p.refund_count,
       p.net_revenue,
       p.avg_ticket,
       p.refund_rate,
       p.success_rate,
       p.active_days,
       p.prev_period_revenue,
       p.same_period_prev_revenue,
       p.growth_pct,
       p.cob_dt
FROM lakehouse.gold.rpt_merchant_period p
LEFT JOIN lakehouse.silver.dim_merchant m ON m.merchant_id = p.merchant_id AND m.is_current
LEFT JOIN lakehouse.silver.dim_mcc c ON c.mcc_code = p.mcc_code AND c.is_current;

-- Q2. grain: merchant x (period_type, period_start)
CREATE OR REPLACE VIEW lakehouse.serving.v_merchant_rank_mcc AS
SELECT k.period_type,
       k.period_start,
       k.mcc_code,
       k.mcc_name,
       k.rank,
       k.merchants_in_mcc,
       k.percentile,
       k.merchant_id,
       m.merchant_name,
       k.revenue,
       k.growth_pct,
       k.prev_rank,
       k.rank_change,
       k.cob_dt
FROM lakehouse.gold.rpt_merchant_rank_mcc k
LEFT JOIN lakehouse.silver.dim_merchant m ON m.merchant_id = k.merchant_id AND m.is_current;

-- Q3. grain: (geo_level, geo_code) x (period_type, period_start)
CREATE OR REPLACE VIEW lakehouse.serving.v_region_sales_period AS
SELECT period_type,
       period_start,
       period_end,
       geo_level,
       geo_code,
       geo_name,
       province_code,
       area,
       revenue,
       txn_count,
       merchant_count,
       store_count,
       prev_period_revenue,
       same_period_prev_revenue,
       growth_pct,
       growth_rank,
       is_fast_growing,
       cob_dt
FROM lakehouse.gold.rpt_region_period;

-- Q4. grain: merchant, snapshot mới nhất (as-is)
CREATE OR REPLACE VIEW lakehouse.serving.v_merchant_360_latest AS
SELECT cob_dt,
       merchant_id,
       merchant_name,
       owner_name_masked,
       owner_phone_masked,
       owner_key,
       mcc_code,
       mcc_name,
       mcc_group,
       branch_code,
       province_code,
       status,
       onboard_date,
       tenure_days,
       revenue_30d,
       txn_count_30d,
       avg_ticket_30d,
       active_store_count,
       pos_store_count,
       size_tier,
       revenue_15d,
       revenue_15d_prev,
       growth_15d,
       revenue_mtd,
       growth_mtd,
       cv_30d,
       zero_days_30d,
       active_days_30d,
       net_settlement_30d,
       fee_30d,
       has_working_capital_loan,
       has_savings,
       has_pos_terminal,
       active_account_count,
       rec_working_capital_loan,
       rec_working_capital_loan_reason,
       rec_savings,
       rec_savings_reason,
       rec_additional_pos,
       rec_additional_pos_reason
FROM lakehouse.gold.mart_merchant_360
WHERE cob_dt = (SELECT max(cob_dt) FROM lakehouse.gold.mart_merchant_360);

-- Q4. grain: (merchant, sản phẩm được gợi ý), snapshot mới nhất
CREATE OR REPLACE VIEW lakehouse.serving.v_merchant_recommendation AS
SELECT m.cob_dt,
       u.product_code,
       m.merchant_id,
       m.merchant_name,
       m.owner_name_masked,
       m.owner_phone_masked,
       m.mcc_name,
       m.branch_code,
       m.province_code,
       m.size_tier,
       m.revenue_30d,
       u.reason
FROM lakehouse.gold.mart_merchant_360 m
CROSS JOIN UNNEST(
    ARRAY['WORKING_CAPITAL_LOAN', 'SAVINGS', 'POS_TERMINAL'],
    ARRAY[m.rec_working_capital_loan, m.rec_savings, m.rec_additional_pos],
    ARRAY[m.rec_working_capital_loan_reason, m.rec_savings_reason, m.rec_additional_pos_reason]
) AS u (product_code, is_recommended, reason)
WHERE m.cob_dt = (SELECT max(cob_dt) FROM lakehouse.gold.mart_merchant_360)
  AND u.is_recommended;

-- Q5. grain: (store, version SCD2)
CREATE OR REPLACE VIEW lakehouse.serving.v_store_history AS
SELECT store_id,
       merchant_id,
       store_name,
       effective_from,
       effective_to,
       is_current,
       address,
       district_code,
       province_code,
       mcc_code,
       branch_code,
       status
FROM lakehouse.silver.dim_store;

-- Q5. grain: (merchant, version SCD2). Không có owner_name, owner_phone, tax_code (D5).
CREATE OR REPLACE VIEW lakehouse.serving.v_merchant_history AS
SELECT merchant_id,
       merchant_name,
       effective_from,
       effective_to,
       is_current,
       mcc_code,
       branch_code,
       status
FROM lakehouse.silver.dim_merchant;

-- Q6. grain: (txn_date, merchant, recon_status)
CREATE OR REPLACE VIEW lakehouse.serving.v_pos_recon_daily AS
SELECT p.txn_date,
       p.recon_status,
       p.merchant_id,
       m.merchant_name,
       p.txn_count,
       p.core_amount,
       p.switch_amount,
       p.diff_amount,
       p.cob_dt
FROM lakehouse.gold.rpt_pos_recon_daily p
LEFT JOIN lakehouse.silver.dim_merchant m ON m.merchant_id = p.merchant_id AND m.is_current;

-- Coverage is conservative: an ingestion day with zero fact rows cannot prove completeness here.
-- Payment contract permits one day of late arrival. Serving clients must inspect this view.
CREATE OR REPLACE VIEW lakehouse.serving.v_batch_coverage AS
WITH periods AS (
    SELECT DISTINCT period_type,period_start,period_end FROM lakehouse.gold.rpt_merchant_period
    UNION ALL
    SELECT '30D',date_add('day',-29,cob_dt),cob_dt
    FROM (SELECT max(cob_dt) cob_dt FROM lakehouse.gold.mart_merchant_360) WHERE cob_dt IS NOT NULL
), ingested AS (SELECT DISTINCT cob_dt FROM lakehouse.silver.fact_payment_txn)
SELECT p.period_type,p.period_start,p.period_end,
       date_diff('day',p.period_start,p.period_end)+2 AS required_ingestion_days,
       count(i.cob_dt) AS loaded_ingestion_days,
       count(i.cob_dt)=date_diff('day',p.period_start,p.period_end)+2 AS is_complete
FROM periods p LEFT JOIN ingested i
  ON i.cob_dt BETWEEN p.period_start AND date_add('day',1,p.period_end)
GROUP BY p.period_type,p.period_start,p.period_end;
