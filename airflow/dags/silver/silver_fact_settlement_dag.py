"""Airflow DAG silver.fact_settlement — từ bronze.switch_settlement."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="30 2 * * *"
dag = build_table_dag(config="silver/fact/fact_settlement.yml", schedule=None)
