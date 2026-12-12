"""Airflow DAG silver.dim_store — SCD2 từ bronze.core_store (địa chỉ, quận/tỉnh, MCC, chi nhánh quản lý)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 2 * * *"
dag = build_table_dag(config="silver/dim/dim_store.yml", schedule=None, depends_on_past=True)
