-- Q2. Merchant đứng thứ mấy trong cùng ngành (MCC) của tháng đang chạy, tăng trưởng và đổi hạng ra sao.
-- Kỳ tháng 11/2026 không có tháng trước trong dữ liệu nên growth_pct (và prev_rank) của kỳ 'M' rỗng.
WITH latest AS (
    SELECT max(cob_dt) AS d FROM lakehouse.gold.rpt_merchant_rank_mcc
)
SELECT r.mcc_code,
       r.mcc_name,
       r.rank,
       r.merchants_in_mcc,
       r.merchant_id,
       r.revenue,
       round(r.percentile, 4) AS percentile,
       round(r.growth_pct, 4) AS growth_pct,
       r.prev_rank,
       r.rank_change
FROM lakehouse.gold.rpt_merchant_rank_mcc r
CROSS JOIN latest
WHERE r.cob_dt = latest.d
  AND r.period_type = 'M'
  AND r.period_start = date_trunc('month', latest.d)
  AND r.rank <= 3
ORDER BY r.mcc_code, r.rank, r.merchant_id;
