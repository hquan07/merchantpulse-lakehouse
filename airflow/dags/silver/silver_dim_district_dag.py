"""Airflow DAG silver.dim_district — SCD1 từ bronze.mdm_district."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 2 * * *"
dag = build_table_dag(config="silver/dim/dim_district.yml", schedule=None)
