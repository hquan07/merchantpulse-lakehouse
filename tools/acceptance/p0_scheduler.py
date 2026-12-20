"""Read-only audit of two dataset-triggered runs in a dedicated Airflow 2.10 SQLite database."""

import argparse
import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path

from dashboard.trino import Trino

DAG = "merchant_insights_dag"
DATASETS = {"merchantpulse://gold/" + name for name in ("rpt_store_daily", "rpt_pos_recon_daily", "mart_merchant_360")}
STAGES = {"readiness", "features", "train", "evaluate", "score", "publish", "verify"}


def scheduler(db):
    runs = db.execute("SELECT id,run_id,run_type,state FROM dag_run WHERE dag_id=? ORDER BY id", (DAG,)).fetchall()
    if len(runs) != 2:
        raise ValueError("Expected exactly two runs in dedicated metadata")
    seen = set()
    for pk, run_id, kind, state in runs:
        if (kind, state) != ("dataset_triggered", "success"):
            raise ValueError("Expected successful dataset scheduling")
        events = db.execute(
            """SELECT e.id,d.uri FROM dagrun_dataset_event a JOIN dataset_event e ON a.event_id=e.id
               JOIN dataset d ON e.dataset_id=d.id WHERE a.dag_run_id=?""",
            (pk,),
        ).fetchall()
        if len(events) != 3 or {uri for _, uri in events} != DATASETS or seen.intersection(events):
            raise ValueError("Expected three distinct new Gold events per run")
        seen.update(events)
        tasks = db.execute(
            "SELECT task_id,state FROM task_instance WHERE dag_id=? AND run_id=?", (DAG, run_id)
        ).fetchall()
        if len(tasks) != len(STAGES) or set(tasks) != {(stage, "success") for stage in STAGES}:
            raise ValueError("Incomplete Insights stages")
    return [row[1] for row in runs]


def publication(client, manifest):
    run_id = manifest["run_id"]
    if not re.fullmatch("[0-9a-f]{24}", run_id) or manifest["row_count"] <= 0:
        raise ValueError("Invalid published manifest")
    active = client.query("SELECT run_id,source_matches FROM lakehouse.serving.v_insights_runs WHERE is_active")
    if active != [{"run_id": run_id, "source_matches": True}]:
        raise ValueError("Expected a single active run matching the current source")
    counts = {}
    for table in ("runs", "activations", "results"):
        sql = f"SELECT count(*) n FROM lakehouse.ml.insight_{table} WHERE run_id='{run_id}'"
        counts[table] = client.query(sql)[0]["n"]
    if counts != dict(runs=1, activations=1, results=manifest["row_count"]):
        raise ValueError(f"Unexpected publication counts {counts}")
    return dict(run_id=run_id, **counts)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metadata", type=Path)
    parser.add_argument("published", type=Path)
    parser.add_argument("--url", required=True)
    args = parser.parse_args()
    with closing(sqlite3.connect(args.metadata.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        observed = scheduler(db)
    client = Trino(args.url, user="ml_readiness_observer")
    print(json.dumps(dict(scheduler_runs=observed, **publication(client, json.loads(args.published.read_text())))))
