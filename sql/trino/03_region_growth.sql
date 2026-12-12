-- Q3. Doanh thu theo tỉnh / quận / chi nhánh và khu vực tăng trưởng nhanh, tuần đang chạy.
-- (a) Doanh thu: 5 khu vực lớn nhất mỗi cấp.
WITH latest AS (
    SELECT max(cob_dt) AS d FROM lakehouse.gold.rpt_region_period
),
ranked AS (
    SELECT r.geo_level, r.geo_code, r.geo_name, r.area, r.revenue, r.txn_count, r.merchant_count, r.store_count,
           row_number() OVER (PARTITION BY r.geo_level ORDER BY r.revenue DESC, r.geo_code) AS rn
    FROM lakehouse.gold.rpt_region_period r
    CROSS JOIN latest
    WHERE r.cob_dt = latest.d
      AND r.period_type = 'W'
      AND r.period_start = date_trunc('week', latest.d)
)
SELECT geo_level, geo_code, geo_name, area, revenue, txn_count, merchant_count, store_count
FROM ranked
WHERE rn <= 5
ORDER BY geo_level, rn;

-- (b) Tăng trưởng: rỗng khi chưa có dữ liệu cùng kỳ tuần trước.
WITH latest AS (
    SELECT max(cob_dt) AS d FROM lakehouse.gold.rpt_region_period
)
SELECT r.geo_level,
       r.geo_code,
       r.geo_name,
       r.area,
       r.revenue,
       r.same_period_prev_revenue,
       round(r.growth_pct, 4) AS growth_pct,
       r.growth_rank,
       r.is_fast_growing
FROM lakehouse.gold.rpt_region_period r
CROSS JOIN latest
WHERE r.cob_dt = latest.d
  AND r.period_type = 'W'
  AND r.period_start = date_trunc('week', latest.d)
  AND r.growth_rank <= 5
ORDER BY r.geo_level, r.growth_rank, r.geo_code;
