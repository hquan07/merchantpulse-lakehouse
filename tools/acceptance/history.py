"""Sequential bounded replay, period refresh and sealed-month acceptance on P6 only."""

import json
import shutil
import sys
import time
from datetime import date, timedelta
from pathlib import Path

from pipeline import CLONE, ROOT, compose, save, sql

DAY = timedelta(days=1)
STAGE = sys.argv[1] if len(sys.argv) > 1 else "manual"


def budget():
    mem = {
        k: int(v.strip().split()[0])
        for k, v in (line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    }
    available = mem["MemAvailable"] / 1024**2
    disk = shutil.disk_usage(CLONE).free / 1024**3
    if available < 3:
        raise RuntimeError(f"Available RAM {available:.2f} GiB below 3 GiB pre-chunk gate")
    if disk < 30:
        raise RuntimeError(f"Free disk {disk:.1f} GiB below 30 GiB pre-chunk gate")
    return {"available_gib": round(available, 2), "free_disk_gib": round(disk, 2)}


def spark(script, start, end, *, tail=False, mart=False):
    bounds = budget()
    phase = f"{STAGE}_{Path(script).stem}_{start}_{end}"
    save(phase=phase, state="running", tasks=[], **bounds)
    args = [
        "exec",
        "-T",
        "-e",
        "ETL_RUN_ID=manual__p6_" + phase.replace("-", ""),
        "-w",
        "/opt/project",
        "airflow-scheduler",
        "/opt/spark/bin/spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--driver-memory",
        "512m",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.sql.codegen.cache.maxEntries=16",
        "/opt/project/code_etl/ops/" + script,
        "--start",
        str(start),
        "--end",
        str(end),
    ]
    if script == "history_chunk.py":
        args += ["--snapshot", "2026-11-30"]
    if tail:
        args += ["--cutoff-tail"]
    if mart:
        args += ["--mart"]
    began = time.monotonic()
    compose(phase + ".log", *args)
    elapsed = round(time.monotonic() - began, 2)
    with (ROOT / "evidence/history_steps.jsonl").open("a") as out:
        out.write(json.dumps({"phase": phase, "elapsed_seconds": elapsed, "passed": True, **bounds}) + "\n")
    print(f"PASS {phase} {elapsed}s", flush=True)


def periods(start, end):
    while start <= end:
        last = min(end, start + timedelta(days=6 - start.weekday()))
        spark("refresh_periods.py", start, last, mart=last == end)
        start = last + DAY


def acceptance(name, previous=None):
    save(phase=name, state="running", tasks=[])
    args = [
        "exec",
        "-T",
        "-w",
        "/opt/project",
        "airflow-scheduler",
        "python",
        "-m",
        "code_etl.ops.acceptance",
        "--as-of",
        "2026-11-30",
        "--output",
        "/opt/project/artifacts/p6/" + name + ".json",
    ]
    if previous:
        args += ["--previous", "/opt/project/artifacts/p6/" + previous + ".json"]
    compose(name + ".log", *args)
    report = json.loads((CLONE / "artifacts/p6" / f"{name}.json").read_text())
    assert report["passed"], report["violations"]
    (ROOT / "evidence" / f"{name}.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"PASS {name}: {len(report['violations'])} checks", flush=True)


if __name__ == "__main__":
    try:
        assert sql("airflow", "SELECT count(*) FROM dag_run WHERE state IN ('running','queued');") == "0"
        stage = sys.argv[1]
        if stage == "load":
            start = date(2026, 10, 1)
            end = date(2026, 11, 30)
            while start <= end:
                last = min(start + 6 * DAY, end)
                spark("history_chunk.py", start, last, tail=last == end)
                start = last + DAY
            periods(date(2026, 10, 1), end)
            acceptance("sealed_november")
        elif stage == "replay":
            spark("history_chunk.py", date(2026, 10, 29), date(2026, 11, 4))
            spark("history_chunk.py", date(2026, 11, 26), date(2026, 11, 30), tail=True)
            periods(date(2026, 10, 26), date(2026, 11, 30))
            acceptance("sealed_november_retry", "sealed_november")
        else:
            raise ValueError(stage)
        save(stage=stage, state="stage_success")
    except Exception as exc:
        save(state="blocked_by_failed_gate", error=str(exc))
        raise
