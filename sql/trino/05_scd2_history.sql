-- Q5. Lịch sử thay đổi chi nhánh, ngành hàng, địa chỉ của cửa hàng và merchant (SCD2).
SELECT store_id,
       effective_from,
       effective_to,
       is_current,
       branch_code,
       mcc_code,
       district_code,
       address,
       status
FROM lakehouse.silver.dim_store
WHERE store_id = 'S000001'
ORDER BY effective_from;

SELECT merchant_id,
       effective_from,
       effective_to,
       is_current,
       mcc_code,
       branch_code,
       status
FROM lakehouse.silver.dim_merchant
WHERE merchant_id = 'M000002'
ORDER BY effective_from;
