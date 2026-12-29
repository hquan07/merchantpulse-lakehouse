"""Opt-in periodic producer for a verified isolated P10 session; no baseline scheduler."""

import argparse
import datetime as dt
import fcntl
import json
import os
import re
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from dashboard.producer import WORKER_MODULE
from tools.cdc.realtime import _publish, generate, verified
from tools.cdc.sandbox import ROOT, capacity


def atomic(path, value):
    temporary = path.with_name(path.name + f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n")
    os.replace(temporary, path)


def read(path):
    return json.loads(path.read_text())


@contextmanager
def lock(path, nonblocking=False):
    with path.open("a") as handle:
        flags = fcntl.LOCK_EX | (fcntl.LOCK_NB if nonblocking else 0)
        fcntl.flock(handle, flags)
        yield


def validate(job, count, interval, max_rows, max_minutes, continuous=False, hourly_limit=None):
    if not re.fullmatch(r"[a-z0-9_]{1,64}", job or ""):
        raise ValueError("job must contain lowercase letters/digits/_ (1..64)")
    for value in (count, interval):
        if type(value) is not int:
            raise ValueError("Explicit integer limits required")
    if not 1 <= count <= 10 or not 60 <= interval <= 300:
        raise ValueError("count must be 1..10; interval 60..300 seconds")
    if continuous:
        if max_rows is not None or max_minutes is not None or type(hourly_limit) is not int:
            raise ValueError("Continuous jobs require only an explicit hourly limit")
        if not count <= hourly_limit <= 300:
            raise ValueError("hourly-limit must be count..300")
    elif (
        type(max_rows) is not int
        or type(max_minutes) is not int
        or hourly_limit is not None
        or not count <= max_rows <= 200
        or not 5 <= max_minutes <= 90
    ):
        raise ValueError("max-rows must be count..200; max-minutes 5..90")


def usage(d, job):
    prefix = "periodic_" + job + "_"
    return int(
        d.pg(f"SELECT coalesce(sum(count),0) FROM p10.generator_runs WHERE left(run_id,{len(prefix)})='{prefix}'")
    )


def hourly_usage(d):
    return int(d.pg("SELECT coalesce(sum(count),0) FROM p10.generator_runs WHERE created_at>=now()-interval '1 hour'"))


def configure_policy(d, continuous, hourly_limit):
    # Only called after verified() and publisher ownership. No data, CDC state or
    # old finite expiry/budget is rewritten. Switching policy is explicit opt-in.
    assert d.pg("SELECT token FROM p10.session_guard WHERE id=1") == d.s["token"]
    d.pg(
        f"""BEGIN;
      ALTER TABLE p10.session_guard ADD COLUMN IF NOT EXISTS continuous boolean NOT NULL DEFAULT false;
      ALTER TABLE p10.session_guard ADD COLUMN IF NOT EXISTS hourly_limit int NOT NULL DEFAULT 300
        CHECK(hourly_limit BETWEEN 1 AND 300);
      UPDATE p10.session_guard SET paused=true,
        continuous={"true" if continuous else "false"},hourly_limit={hourly_limit or 300},
        min_interval_seconds={60 if continuous else 10} WHERE id=1;
      COMMIT;"""
    )


def alive(d):
    pidfile = d.out / "periodic-pid.json"
    if not pidfile.exists():
        return False
    pid = read(pidfile)["pid"]
    try:
        args = Path(f"/proc/{pid}/cmdline").read_text().split("\0")
        return (
            WORKER_MODULE in args
            and "run" in args
            and str(d.path) in args
            and os.readlink(f"/proc/{pid}/cwd") == str(ROOT)
        )
    except (OSError, ValueError):
        return False


def status(d):
    state = read(d.out / "periodic-state.json") if (d.out / "periodic-state.json").exists() else {}
    request = read(d.out / "periodic-control.json") if (d.out / "periodic-control.json").exists() else {}
    return dict(
        state, desired=request.get("mode"), process_alive=alive(d), job_rows=usage(d, state["job"]) if state else 0
    )


def control(d, mode):
    if not (d.out / "periodic-state.json").exists():
        raise ValueError("No periodic job configured")
    state = read(d.out / "periodic-state.json")
    if mode == "running":
        if state["end_at"] and dt.datetime.now(dt.UTC) >= dt.datetime.fromisoformat(state["end_at"]):
            raise ValueError("Runtime limit reached; configure a new explicit bounded job")
        pending = f"periodic_{state['job']}_{state['next_cycle']}"
        exists = d.pg(f"SELECT count(*) FROM p10.generator_runs WHERE run_id='{pending}'") == "1"
        if not state.get("continuous") and not exists and usage(d, state["job"]) + state["count"] > state["max_rows"]:
            raise ValueError("Job row budget reached; cannot resume generation")
        if not alive(d):
            raise ValueError("Worker is stopped; use start with the same job/limits to recover its pending cycle")
    # Lock is held only during source insertion, never during Spark publication.
    # Pause acknowledgement guarantees no new source transaction after return.
    with lock(d.out / "periodic-control.lock"):
        atomic(d.out / "periodic-control.json", {"mode": mode, "requested_at": dt.datetime.now(dt.UTC).isoformat()})
        d.pg("UPDATE p10.session_guard SET paused=true")
    return status(d)


def start(d, job, count, interval, max_rows, max_minutes, continuous=False, hourly_limit=None, initial_mode="running"):
    validate(job, count, interval, max_rows, max_minutes, continuous, hourly_limit)
    if initial_mode not in ("running", "paused"):
        raise ValueError("Initial mode must be running or paused")
    with lock(d.out / "periodic-launch.lock"):
        if alive(d):
            raise ValueError("A periodic worker already owns this session; use pause/resume/status")
        # A missing/stale PID file must not hide an existing lock owner. The launch
        # lock serializes this probe with other starts; the child takes its own lock.
        try:
            with lock(d.out / "periodic-worker.lock", True):
                pass
        except BlockingIOError as exc:
            raise ValueError("A periodic worker still owns this session lock") from exc
        statefile = d.out / "periodic-state.json"
        previous = read(statefile) if statefile.exists() else None
        now = dt.datetime.now(dt.UTC)
        if previous and previous["job"] == job:
            if any(
                previous[k] != v
                for k, v in [
                    ("count", count),
                    ("interval", interval),
                    ("max_rows", max_rows),
                    ("max_minutes", max_minutes),
                ]
            ):
                raise ValueError("Cannot change limits of a retained job")
            if previous.get("continuous", False) != continuous or previous.get("hourly_limit") != hourly_limit:
                raise ValueError("Cannot change policy of a retained job")
            state = dict(previous, failures=0, phase="starting")
            if state["end_at"] and now >= dt.datetime.fromisoformat(state["end_at"]):
                raise ValueError("Retained job has expired")
        else:
            if previous:
                atomic(d.out / f"periodic-history-{previous['job']}-{time.time_ns()}.json", previous)
            end_at = None
            if not continuous:
                expires = dt.datetime.fromisoformat(d.pg("SELECT expires_at FROM p10.session_guard"))
                remaining = int(
                    d.pg("SELECT budget-(SELECT coalesce(sum(count),0) FROM p10.generator_runs) FROM p10.session_guard")
                )
                if max_rows > remaining or now >= expires:
                    raise ValueError("Source session expiry/remaining row budget is insufficient")
                end_at = min(now + dt.timedelta(minutes=max_minutes), expires).isoformat()
            state = dict(
                job=job,
                count=count,
                interval=interval,
                max_rows=max_rows,
                max_minutes=max_minutes,
                started_at=now.isoformat(),
                end_at=end_at,
                continuous=continuous,
                hourly_limit=hourly_limit,
                next_cycle=0,
                failures=0,
                phase="starting",
            )
        # Refuse to overlap a manual live/watch publication at startup.
        with lock(d.out / "p10-publisher.lock", True):
            configure_policy(d, continuous, hourly_limit)
            atomic(statefile, state)
            atomic(d.out / "periodic-control.json", {"mode": initial_mode, "requested_at": now.isoformat()})
        log = d.out / f"periodic-{job}.log"
        with log.open("a") as handle:
            child = subprocess.Popen(
                [sys.executable, "-m", WORKER_MODULE, "run", "--session", str(d.path)],
                cwd=ROOT,
                stdout=handle,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                start_new_session=True,
                close_fds=True,
            )
        atomic(d.out / "periodic-pid.json", {"pid": child.pid})
        return dict(state, pid=child.pid, log=str(log))


def healthy(d):
    capacity()
    d.ready()
    d.wal(display=False)
    containers = [json.loads(line) for line in d.dc("ps", "--format", "json", "consumer").splitlines() if line]
    if not any(c.get("State") == "running" for c in containers):
        raise RuntimeError("Retained consumer is not running")


def cycle(d, state):
    healthy(d)
    generated = None
    with lock(d.out / "p10-publisher.lock", True):
        with lock(d.out / "periodic-control.lock"):
            mode = read(d.out / "periodic-control.json")["mode"]
            if mode == "stopped":
                return False
            run_id = f"periodic_{state['job']}_{state['next_cycle']}"
            used = usage(d, state["job"])
            exists = d.pg(f"SELECT count(*) FROM p10.generator_runs WHERE run_id='{run_id}'") == "1"
            rolling = hourly_usage(d) if state.get("continuous") else 0
            room = (
                rolling + state["count"] <= state["hourly_limit"]
                if state.get("continuous")
                else used + state["count"] <= state["max_rows"]
            )
            allowed = mode == "running" and (exists or room)
            state["hourly_rows"] = rolling
            state["auto_pause_reason"] = (
                ("hourly_rate_limit" if state.get("continuous") else "job_row_limit")
                if mode == "running" and not allowed
                else None
            )
            if (
                allowed
                and state.get("continuous")
                and not exists
                and d.pg("SELECT coalesce(max(created_at)<=now()-interval '60 seconds',true) FROM p10.generator_runs")
                != "t"
            ):
                allowed = False
                state["auto_pause_reason"] = "minimum_interval"
            if allowed:
                d.pg("UPDATE p10.session_guard SET paused=false")
                try:
                    generated = generate(d, run_id, state["count"])
                finally:
                    d.pg("UPDATE p10.session_guard SET paused=true")
            else:
                d.pg("UPDATE p10.session_guard SET paused=true")
        state["phase"] = "publishing"
        atomic(d.out / "periodic-state.json", state)
        proof = _publish(d, bounded=bool(state.get("continuous")))
    # next_cycle advances ONLY after publication succeeds. A restart retries the
    # same source marker after a partial source/Spark/projection commit.
    if generated is not None:
        state["next_cycle"] += 1
    state.update(
        last_published_at=proof["observed_at"],
        last_kafka_end=proof["kafka_end"],
        last_inserted=generated["inserted"] if generated else 0,
        job_rows=usage(d, state["job"]),
        phase="waiting",
        failures=0,
    )
    atomic(d.out / "periodic-state.json", state)
    print(
        json.dumps(
            {
                k: state[k]
                for k in ("job", "next_cycle", "job_rows", "last_inserted", "last_published_at", "auto_pause_reason")
            }
        ),
        flush=True,
    )
    return True


def worker(d):
    state = read(d.out / "periodic-state.json")
    with lock(d.out / "periodic-worker.lock", True):
        # Keep manual source writers paused except for the controlled insert window.
        d.pg("UPDATE p10.session_guard SET paused=true")
        deadline = dt.datetime.fromisoformat(state["end_at"]) if state["end_at"] else None
        due = time.monotonic()
        try:
            while deadline is None or dt.datetime.now(dt.UTC) < deadline:
                if read(d.out / "periodic-control.json")["mode"] == "stopped":
                    state["phase"] = "stopped"
                    break
                if time.monotonic() < due:
                    time.sleep(1)
                    continue
                began = time.monotonic()
                try:
                    if not cycle(d, state):
                        state["phase"] = "stopped"
                        break
                except Exception as exc:
                    state["failures"] = state.get("failures", 0) + 1
                    state["last_error"] = type(exc).__name__ + ": " + str(exc)[-500:]
                    state["phase"] = "retry_wait"
                    d.pg("UPDATE p10.session_guard SET paused=true")
                    atomic(d.out / "periodic-state.json", state)
                    if state["failures"] >= 3:
                        state["phase"] = "faulted"
                        break
                due = max(began + state["interval"], time.monotonic() + 10)
            else:
                state["phase"] = "runtime_limit"
        finally:
            with lock(d.out / "periodic-control.lock"):
                d.pg("UPDATE p10.session_guard SET paused=true")
            atomic(d.out / "periodic-state.json", state)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["start", "run", "pause", "resume", "stop", "status"])
    p.add_argument("--session", required=True, type=Path)
    p.add_argument("--job")
    p.add_argument("--count", type=int)
    p.add_argument("--interval", type=int)
    p.add_argument("--max-rows", type=int)
    p.add_argument("--max-minutes", type=int)
    p.add_argument("--continuous", action="store_true")
    p.add_argument("--hourly-limit", type=int)
    a = p.parse_args()
    d = verified(a.session)
    if a.action == "run":
        worker(d)
        return
    if a.action == "start":
        result = start(d, a.job, a.count, a.interval, a.max_rows, a.max_minutes, a.continuous, a.hourly_limit)
    elif a.action == "status":
        result = status(d)
    else:
        result = control(d, {"pause": "paused", "resume": "running", "stop": "stopped"}[a.action])
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
