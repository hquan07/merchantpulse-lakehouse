"""Airflow DAG gold.rpt_region_period — doanh thu và tăng trưởng theo khu vực (Q3)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="15 3 * * *"
dag = build_table_dag(config="gold/report/rpt_region_period.yml", schedule=None)
