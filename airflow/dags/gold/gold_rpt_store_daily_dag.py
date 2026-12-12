"""Airflow DAG gold.rpt_store_daily — doanh thu cửa hàng theo ngày giao dịch (Q1)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 3 * * *"
dag = build_table_dag(config="gold/report/rpt_store_daily.yml", schedule=None)
