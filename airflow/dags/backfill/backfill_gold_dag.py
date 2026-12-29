"""Backfill Gold: các bảng báo cáo, chờ cờ fact Silver cùng ngày. Không chờ cờ dim.

Merchant 360 là snapshot nên không backfill từng ngày; chạy một lần cho ngày cắt bằng gold_mart_merchant_360_dag.
"""
from __future__ import annotations

from airflow.sdk import TaskGroup

from backfill import CUTOFF, backfill_dag, backfill_table
from etl_flag import load_job_specs_in_dir, make_flag_sensor

DAG_ID = "backfill_gold_dag"
SPECS = load_job_specs_in_dir("gold/report")

with backfill_dag(DAG_ID, "Backfill Gold — báo cáo giao dịch", end=CUTOFF, layer="gold") as dag:
    groups = {}
    for spec in SPECS:
        with TaskGroup(group_id=spec.table) as groups[spec.table_id]:
            sensors = [make_flag_sensor(t) for t in spec.source_tables if t.startswith("silver.fact_")]
            sensors >> backfill_table(spec, DAG_ID)
    # báo cáo đọc báo cáo khác (khai trong source.tables của YAML) thì chạy sau nó
    for spec in SPECS:
        for table_id in spec.source_tables:
            if table_id in groups:
                groups[table_id] >> groups[spec.table_id]
