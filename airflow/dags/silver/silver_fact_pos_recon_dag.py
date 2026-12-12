"""Airflow DAG silver.fact_pos_recon — đối soát POS Core với Switch (D16)."""
from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="30 2 * * *"
dag = build_table_dag(config="silver/fact/fact_pos_recon.yml", schedule=None)
