"""Airflow DAG silver.dim_merchant_product — SCD2 từ bronze.mdm_merchant_product."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="0 2 * * *"
dag = build_table_dag(config="silver/dim/dim_merchant_product.yml", schedule=None,
                      depends_on_past=True)  # SCD2 chỉ chạy tiến
