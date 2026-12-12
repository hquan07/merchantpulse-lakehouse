-- Q4. Merchant nên được mời vay vốn lưu động / mở tiết kiệm / lắp thêm POS, và vì sao.
WITH latest AS (
    SELECT max(cob_dt) AS d FROM lakehouse.gold.mart_merchant_360
)
SELECT count(*)                                  AS merchants,
       count_if(m.rec_working_capital_loan)      AS rec_loan,
       count_if(m.rec_savings)                   AS rec_savings,
       count_if(m.rec_additional_pos)            AS rec_pos
FROM lakehouse.gold.mart_merchant_360 m
CROSS JOIN latest
WHERE m.cob_dt = latest.d;

WITH latest AS (
    SELECT max(cob_dt) AS d FROM lakehouse.gold.mart_merchant_360
),
reco AS (
    SELECT m.merchant_id, m.owner_name_masked, m.owner_phone_masked, m.size_tier, m.revenue_30d,
           u.product, u.reason
    FROM lakehouse.gold.mart_merchant_360 m
    CROSS JOIN latest
    CROSS JOIN UNNEST(
        ARRAY['WORKING_CAPITAL_LOAN', 'SAVINGS', 'POS_TERMINAL'],
        ARRAY[m.rec_working_capital_loan_reason, m.rec_savings_reason, m.rec_additional_pos_reason]
    ) AS u (product, reason)
    WHERE m.cob_dt = latest.d
),
ranked AS (
    SELECT reco.*, row_number() OVER (PARTITION BY product ORDER BY revenue_30d DESC, merchant_id) AS rn
    FROM reco
    WHERE reason IS NOT NULL
)
SELECT product, merchant_id, owner_name_masked, owner_phone_masked, size_tier, revenue_30d, reason
FROM ranked
WHERE rn <= 3
ORDER BY product, rn;
