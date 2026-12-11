"""Airflow DAG silver.dim_merchant — SCD2 từ bronze.core_merchant (MCC, chi nhánh, trạng thái, chủ merchant)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 2 * * *"
dag = build_table_dag(config="silver/dim/dim_merchant.yml", schedule=None, depends_on_past=True)
