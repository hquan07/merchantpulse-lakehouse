"""Airflow DAG silver.dim_branch — SCD2 từ bronze.mdm_branch."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 2 * * *"
dag = build_table_dag(config="silver/dim/dim_branch.yml", schedule=None,
                      depends_on_past=True)  # SCD2 chỉ chạy tiến
