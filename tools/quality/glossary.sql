-- Q1 · revenue, transaction count, success rate, refund rate, merchant active
SELECT txn_date, sum(revenue) revenue, sum(txn_count) transaction_count,
       cast(sum(txn_count) AS double)/nullif(sum(txn_count+failed_txn_count),0) success_rate,
       cast(sum(refund_amount) AS double)/nullif(sum(revenue),0) refund_rate,
       count(DISTINCT IF(txn_count>0,merchant_id,NULL)) merchant_active
FROM lakehouse.serving.v_store_sales_daily
WHERE txn_date=DATE '2026-11-30' GROUP BY 1;

-- Q2 · payment amount, doanh thu đối chứng
SELECT sum(amount) payment_amount, sum(IF(status='SUCCESS',amount,0)) revenue
FROM lakehouse.silver.fact_payment_txn WHERE txn_date=DATE '2026-11-30' AND txn_type='PAYMENT';

-- Q3 · MCC rank
SELECT count(*) checked_rows,count_if(expected IS DISTINCT FROM actual) errors FROM (
  SELECT CASE WHEN revenue>0 THEN rank() OVER (PARTITION BY period_type,period_start,mcc_code ORDER BY revenue DESC NULLS LAST) END expected,
         "rank" actual FROM lakehouse.serving.v_merchant_rank_mcc WHERE period_type='D' AND period_start=DATE '2026-11-30'
);

-- Q4 · POS mismatch
SELECT recon_status,sum(txn_count) n,sum(diff_amount) signed_diff FROM lakehouse.serving.v_pos_recon_daily
WHERE txn_date=DATE '2026-11-30' AND recon_status<>'MATCHED' GROUP BY 1;

-- Q5 · forecast H+1
SELECT json_extract_scalar(payload,'$.metric') metric,
       json_extract_scalar(payload,'$.points[0].forecast') forecast
FROM lakehouse.serving.v_insights_results WHERE kind='forecasts'
AND run_id IN (SELECT run_id FROM lakehouse.serving.v_insights_runs WHERE is_active)
AND json_extract_scalar(payload,'$.series_id')='SYSTEM';

-- Q6 · anomaly score, revenue theo median/MAD
SELECT count(*) signals,count_if(abs(abs(cast(json_extract_scalar(payload,'$.robust_z') AS double))
   -cast(json_extract_scalar(payload,'$.score') AS double))>1e-9) errors
FROM lakehouse.serving.v_insights_results WHERE kind='anomalies'
AND run_id IN (SELECT run_id FROM lakehouse.serving.v_insights_runs WHERE is_active)
AND json_extract_scalar(payload,'$.metric')='revenue' AND json_extract_scalar(payload,'$.method')='median_mad';
