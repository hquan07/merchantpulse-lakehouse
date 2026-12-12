-- Q5. Báo cáo quá khứ có bị "kéo" theo thuộc tính mới không: doanh thu S000001 theo chi nhánh,
-- as-was (chi nhánh gắn vào fact tại ngày giao dịch) so với as-is (chi nhánh hiện tại của cửa hàng).
WITH as_was AS (
    SELECT store_branch_code AS branch_code, sum(amount) AS revenue,
           min(txn_date) AS first_date, max(txn_date) AS last_date
    FROM lakehouse.silver.fact_payment_txn
    WHERE store_id = 'S000001' AND txn_type = 'PAYMENT' AND status = 'SUCCESS'
    GROUP BY store_branch_code
),
as_is AS (
    SELECT d.branch_code, sum(f.amount) AS revenue
    FROM lakehouse.silver.fact_payment_txn f
    JOIN lakehouse.silver.dim_store d ON d.store_id = f.store_id AND d.is_current
    WHERE f.store_id = 'S000001' AND f.txn_type = 'PAYMENT' AND f.status = 'SUCCESS'
    GROUP BY d.branch_code
)
SELECT coalesce(w.branch_code, c.branch_code) AS branch_code,
       w.first_date,
       w.last_date,
       w.revenue AS revenue_as_was,
       c.revenue AS revenue_as_is
FROM as_was w
FULL OUTER JOIN as_is c ON c.branch_code = w.branch_code
ORDER BY w.first_date NULLS LAST;
