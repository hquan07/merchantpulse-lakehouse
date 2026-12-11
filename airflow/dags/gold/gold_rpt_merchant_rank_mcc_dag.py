"""Airflow DAG gold.rpt_merchant_rank_mcc — xếp hạng merchant trong ngành (Q2)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="30 3 * * *"
dag = build_table_dag(config="gold/report/rpt_merchant_rank_mcc.yml", schedule=None)
