"""Run inside an isolated Airflow image, with its own SQLite metadata and logs."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path


def main():
    home = Path(os.environ["AIRFLOW_HOME"])
    home.mkdir(parents=True, exist_ok=True)
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True)
    spec = importlib.util.spec_from_file_location(
        "merchant_insights_acceptance_dag", "/opt/project/airflow/dags/insights/merchant_insights_dag.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    from datetime import timedelta

    import pendulum

    outcomes = []
    for offset in (0, 1):
        run = module.dag.test(execution_date=pendulum.now("UTC") + timedelta(seconds=offset))
        states = {task.task_id: task.state for task in run.get_task_instances()}
        if run.state != "success" or set(states.values()) != {"success"}:
            raise RuntimeError(f"Airflow run failed: {states}")
        outcomes.append(dict(run_id=run.run_id, state=run.state, tasks=states))
    (home / "acceptance.json").write_text(
        json.dumps(
            dict(
                runs=outcomes,
                metadata="isolated_sqlite",
                scheduler="dag.test one-shot",
                automatic_schedule_enabled=False,
            ),
            indent=2,
        )
        + "\n"
    )
    print("INSIGHTS_AIRFLOW_ACCEPTANCE_PASSED")


if __name__ == "__main__":
    main()
