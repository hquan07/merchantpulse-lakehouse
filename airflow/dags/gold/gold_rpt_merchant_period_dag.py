"""Airflow DAG gold.rpt_merchant_period — báo cáo merchant theo ngày, tuần, tháng (Q1)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="15 3 * * *"
dag = build_table_dag(config="gold/report/rpt_merchant_period.yml", schedule=None)
