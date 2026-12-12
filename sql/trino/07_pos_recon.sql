-- Q6. Giao dịch POS lệch giữa Core và Switch của ngày giao dịch mới nhất đã đối soát.
WITH latest AS (
    SELECT max(txn_date) AS d FROM lakehouse.gold.rpt_pos_recon_daily
)
SELECT r.txn_date,
       r.recon_status,
       count(DISTINCT r.merchant_id) AS merchants,
       sum(r.txn_count)              AS txn_count,
       sum(r.core_amount)            AS core_amount,
       sum(r.switch_amount)          AS switch_amount,
       sum(r.diff_amount)            AS diff_amount
FROM lakehouse.gold.rpt_pos_recon_daily r
CROSS JOIN latest
WHERE r.txn_date = latest.d
GROUP BY r.txn_date, r.recon_status
ORDER BY r.recon_status;

SELECT recon_status, count(*) AS txn_count
FROM lakehouse.silver.fact_pos_recon
GROUP BY recon_status
ORDER BY recon_status;
