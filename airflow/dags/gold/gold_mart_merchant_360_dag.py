"""Airflow DAG gold.mart_merchant_360 — Merchant 360 (Q4); SLA: xong trước 06:00."""
from datetime import timedelta

from table_dag import build_table_dag

# Lịch daily tạm tắt (trigger tay): schedule="30 3 * * *"
dag = build_table_dag(config="gold/mart/mart_merchant_360.yml", schedule=None,
                      sla=timedelta(hours=2, minutes=30))
