-- P5 metadata only. No change to P4 data or serving definitions. Run as the serving view owner.
CREATE OR REPLACE VIEW lakehouse.serving.v_gold_freshness SECURITY DEFINER AS
SELECT 'rpt_store_daily' AS table_name, CAST(max(committed_at) AS varchar) AS gold_updated_at
FROM lakehouse.gold."rpt_store_daily$snapshots"
UNION ALL
SELECT 'rpt_store_period' AS table_name, CAST(max(committed_at) AS varchar) AS gold_updated_at
FROM lakehouse.gold."rpt_store_period$snapshots"
UNION ALL
SELECT 'rpt_merchant_period' AS table_name, CAST(max(committed_at) AS varchar) AS gold_updated_at
FROM lakehouse.gold."rpt_merchant_period$snapshots"
UNION ALL
SELECT 'rpt_merchant_rank_mcc' AS table_name, CAST(max(committed_at) AS varchar) AS gold_updated_at
FROM lakehouse.gold."rpt_merchant_rank_mcc$snapshots"
UNION ALL
SELECT 'rpt_region_period' AS table_name, CAST(max(committed_at) AS varchar) AS gold_updated_at
FROM lakehouse.gold."rpt_region_period$snapshots"
UNION ALL
SELECT 'rpt_pos_recon_daily' AS table_name, CAST(max(committed_at) AS varchar) AS gold_updated_at
FROM lakehouse.gold."rpt_pos_recon_daily$snapshots"
UNION ALL
SELECT 'mart_merchant_360' AS table_name, CAST(max(committed_at) AS varchar) AS gold_updated_at
FROM lakehouse.gold."mart_merchant_360$snapshots";
