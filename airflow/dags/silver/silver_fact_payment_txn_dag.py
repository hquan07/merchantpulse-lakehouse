"""Airflow DAG silver.fact_payment_txn — chờ Bronze giao dịch và hai dim SCD2 cùng cob_dt."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="30 2 * * *"
dag = build_table_dag(config="silver/fact/fact_payment_txn.yml", schedule=None)
