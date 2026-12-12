"""Airflow DAG gold.rpt_pos_recon_daily — tổng hợp đối soát POS (Q6)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 3 * * *"
dag = build_table_dag(config="gold/report/rpt_pos_recon_daily.yml", schedule=None)
