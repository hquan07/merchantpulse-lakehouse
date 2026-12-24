"""Sinh dữ liệu nguồn cho một ngày; dùng chung cho source_simulate_dag và daily_pipeline_dag."""
from __future__ import annotations

from common import PROJECT


def simulate_day(sim_date: str, run_id: str, skip_if_ready: bool = False) -> None:
    """Gọi `data_generator.cli sim-day`; import muộn để parse DAG không chạm generator hay DB."""
    import os
    from datetime import date

    from airflow.exceptions import AirflowException, AirflowFailException

    from code_etl.ops.daily_plan import source_ready
    from data_generator.cli import SimulateRefused, run

    if skip_if_ready and source_ready(date.fromisoformat(sim_date)):
        print(f"Nguồn đã có đủ dữ liệu ngày {sim_date}, không sinh lại")
        return
    os.environ["ETL_RUN_ID"] = run_id  # cờ source.* ghi run_id này, như các DAG khác
    args = ["sim-day", "--config", f"{PROJECT}/data_generator/config.yml",
            "--out-dir", f"{PROJECT}/data_generator/out/sftp"]
    if sim_date:
        args += ["--date", sim_date]
    try:
        code = run(args)
    except SimulateRefused as e:
        raise AirflowFailException(f"Nguồn từ chối sinh dữ liệu. {e}") from None
    if code:
        raise AirflowException(f"sim-day kết thúc với mã {code}")
