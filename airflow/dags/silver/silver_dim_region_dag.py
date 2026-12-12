"""Airflow DAG silver.dim_region — SCD1 từ bronze.mdm_region."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 2 * * *"
dag = build_table_dag(config="silver/dim/dim_region.yml", schedule=None)
