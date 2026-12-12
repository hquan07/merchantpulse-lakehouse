-- Q1. Doanh thu, số giao dịch, giá trị trung bình, tỷ lệ hoàn tiền theo ngày/tuần/tháng của merchant và cửa hàng.
-- Kỳ tháng 11/2026 không có tháng trước trong dữ liệu nên growth_pct (và prev_rank) của kỳ 'M' rỗng.
WITH latest AS (
    SELECT max(cob_dt) AS d FROM lakehouse.gold.rpt_merchant_period
)
SELECT p.period_type,
       p.period_start,
       p.period_end,
       p.merchant_id,
       p.revenue,
       p.txn_count,
       p.avg_ticket,
       round(p.refund_rate, 4) AS refund_rate,
       round(p.growth_pct, 4)  AS growth_pct
FROM lakehouse.gold.rpt_merchant_period p
CROSS JOIN latest
WHERE p.cob_dt = latest.d
  AND p.merchant_id = 'M000002'
ORDER BY p.period_type, p.period_start;

WITH latest AS (
    SELECT max(cob_dt) AS d FROM lakehouse.gold.rpt_store_period
)
SELECT s.period_type,
       s.period_start,
       s.store_id,
       s.branch_code,
       s.revenue,
       s.txn_count,
       s.avg_ticket,
       round(s.refund_rate, 4)  AS refund_rate,
       round(s.success_rate, 4) AS success_rate,
       round(s.growth_pct, 4)   AS growth_pct
FROM lakehouse.gold.rpt_store_period s
CROSS JOIN latest
WHERE s.cob_dt = latest.d
  AND s.period_type = 'M'
ORDER BY s.revenue DESC, s.store_id
LIMIT 10;
