"""Airflow DAG gold.rpt_store_period — báo cáo cửa hàng theo ngày, tuần, tháng (Q1)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="15 3 * * *"
dag = build_table_dag(config="gold/report/rpt_store_period.yml", schedule=None)
