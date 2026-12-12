"""Airflow DAG silver.dim_account — SCD2 từ bronze.core_account."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 2 * * *"
dag = build_table_dag(config="silver/dim/dim_account.yml", schedule=None,
                      depends_on_past=True)  # SCD2 chỉ chạy tiến
