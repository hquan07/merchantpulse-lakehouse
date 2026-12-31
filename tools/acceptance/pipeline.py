"""Run isolated bootstrap and bounded acceptance DAGs; stop at any failed gate."""

import datetime
import json
import re
import subprocess
import sys
import time
from pathlib import Path

from isolated_stack import BASE, CLONE, COMPOSE_ENV, ROOT, SESSION, require_session, sanitize

require_session()

PREFIX = SESSION["project"] + "-"
STATUS = {}


def save(**values):
    STATUS.update(values, observed_at=datetime.datetime.now(datetime.UTC).isoformat())
    p = ROOT / "evidence/pipeline_status.json"
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(STATUS, indent=2) + "\n")
    tmp.replace(p)


def compose(log, *args):
    path = ROOT / "evidence" / log
    if path.exists():
        path.rename(path.with_name(path.stem + "-" + str(time.time_ns()) + path.suffix))
    with path.open("w") as output:
        p = subprocess.Popen(
            [*BASE, *args], cwd=CLONE, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=COMPOSE_ENV
        )
        for line in p.stdout:
            output.write(sanitize(line))
            output.flush()
        code = p.wait()
        output.write(f"\nP6_COMMAND_EXIT_CODE={code}\n")
    if code:
        raise RuntimeError(f"{log}: command exit {code}")


def sql(database, query):
    assert database in ["airflow", "ops"]
    p = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            PREFIX + "postgres-1",
            "sh",
            "-c",
            (
                f'PGOPTIONS="-c default_transaction_read_only=on" psql -X -qAt -v ON_ERROR_STOP=1 -U '
                f'"$POSTGRES_USER" -d {database}'
            ),
        ],
        input=query,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if p.returncode:
        raise RuntimeError(sanitize(p.stderr))
    return p.stdout.strip()


def run_dag(dag, run_id, conf):
    assert re.fullmatch(r"[a-zA-Z0-9_]+", dag) and re.fullmatch(r"[a-zA-Z0-9_]+", run_id)
    save(phase=dag, run_id=run_id, state="triggering", started_monotonic=time.monotonic())
    compose(run_id + "_unpause.log", "exec", "-T", "airflow-scheduler", "airflow", "dags", "unpause", dag)
    compose(
        run_id + "_trigger.log",
        "exec",
        "-T",
        "airflow-scheduler",
        "airflow",
        "dags",
        "trigger",
        dag,
        "--run-id",
        run_id,
        "--conf",
        json.dumps(conf),
    )
    deadline = time.monotonic() + 4 * 3600
    while time.monotonic() < deadline:
        body = sql(
            "airflow",
            (
                f"SELECT json_build_object('state',state,'start_date',start_date,'end_date',end_date) FROM "
                f"dag_run WHERE dag_id='{dag}' AND run_id='{run_id}';"
            ),
        )
        if not body:
            raise RuntimeError("Triggered run missing in fresh metadata DB")
        state = json.loads(body)
        tasks = json.loads(
            sql(
                "airflow",
                (
                    f"SELECT coalesce(json_agg(t),'[]') FROM (SELECT task_id,state,try_number,start_date,end_date "
                    "FROM task_instance WHERE working_set "
                    f"AND dag_id='{dag}' AND run_id='{run_id}' ORDER BY task_id) t;"
                ),
            )
        )
        mem = {
            k: int(v.strip().split()[0])
            for k, v in (line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
        }
        save(
            state=state["state"],
            tasks=tasks,
            available_gib=round(mem["MemAvailable"] / 1024**2, 2),
            swap_used_gib=round((mem["SwapTotal"] - mem["SwapFree"]) / 1024**2, 2),
        )
        with (ROOT / "evidence/pipeline_observations.jsonl").open("a") as out:
            out.write(json.dumps(STATUS) + "\n")
        if state["state"] in ["success", "failed"]:
            compose(run_id + "_pause.log", "exec", "-T", "airflow-scheduler", "airflow", "dags", "pause", dag)
            if state["state"] != "success":
                raise RuntimeError(f"{run_id}: DAG failed")
            print(f"PASS DAG {dag}: {run_id}", flush=True)
            return
        time.sleep(15)
    raise TimeoutError(f"{run_id}: acceptance run exceeded 4 hours")


def run_days(days):
    """Unpause daily_pipeline_dag once and let its schedule and self-trigger complete `days` consecutive days."""
    dag = "daily_pipeline_dag"
    done = (
        "SELECT count(DISTINCT cob_dt) FROM ops.flag_job_etl "
        "WHERE schema_name='ops' AND table_name='daily_pipeline' AND status='S';"
    )
    target = int(sql("ops", done)) + days
    compose("daily_unpause.log", "exec", "-T", "airflow-scheduler", "airflow", "dags", "unpause", dag)
    try:
        deadline = time.monotonic() + days * 6 * 3600
        while (count := int(sql("ops", done))) < target:
            failed = sql("airflow", f"SELECT count(*) FROM dag_run WHERE dag_id='{dag}' AND state='failed';")
            save(phase=dag, days_done=count, days_target=target, failed_runs=int(failed))
            if int(failed):
                raise RuntimeError(f"{dag}: a run failed after {count} complete days")
            if time.monotonic() > deadline:
                raise TimeoutError(dag)
            time.sleep(15)
    finally:
        compose("daily_pause.log", "exec", "-T", "airflow-scheduler", "airflow", "dags", "pause", dag)
    print(f"PASS {days} consecutive days", flush=True)


if __name__ == "__main__":
    try:
        stage = sys.argv[1]
        if stage == "bootstrap":
            compose(
                "p4_unit_tests.txt",
                "exec",
                "-T",
                "-w",
                "/opt/project",
                "airflow-scheduler",
                "python",
                "-m",
                "unittest",
                "discover",
                "-s",
                "tests",
                "-p",
                "test_batch.py",
                "-v",
            )
            compose(
                "dag_import_errors.txt",
                "exec",
                "-T",
                "airflow-scheduler",
                "airflow",
                "dags",
                "list-import-errors",
                "--output",
                "json",
            )
            run_dag("ops_create_tables_dag", "manual__p6_tables", {})
            run_dag("bronze_core_dag", "manual__p6_bronze_core", {"cob_dt": "2026-11-30"})
            run_dag(
                "batch_window_dag",
                "manual__p6_window_first",
                {"start": "2026-11-29", "end": "2026-11-30", "snapshot": "2026-11-30", "bootstrap": True},
            )
        elif stage == "retry":
            run_dag(
                "batch_window_dag",
                "manual__p6_window_rerun",
                {
                    "start": "2026-11-29",
                    "end": "2026-11-30",
                    "snapshot": "2026-11-30",
                    "bootstrap": False,
                    "previous": "/opt/project/artifacts/p4/manual__p6_window_first/quality.json",
                },
            )
            run_dag(
                "batch_window_dag",
                "manual__p6_old_window",
                {"start": "2026-11-29", "end": "2026-11-29", "snapshot": "2026-11-30", "bootstrap": False},
            )
        elif stage == "daily":
            run_days(int(sys.argv[2]))
        else:
            raise ValueError(stage)
        save(state="stage_success", stage=stage)
    except Exception as exc:
        save(state="blocked_by_failed_gate", error=sanitize(str(exc)))
        print(sanitize(str(exc)), flush=True)
        raise
