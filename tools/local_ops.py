"""Linux ownership records for local launchers. Never adopt an existing service."""

import fcntl
import json
import os
import signal
from contextlib import contextmanager
from functools import partial
from pathlib import Path


def directory():
    path = Path(".mp-runtime")
    path.mkdir(mode=0o700, exist_ok=True)
    return path


@contextmanager
def lock(name):
    with (directory() / (name + ".lock")).open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as err:
            raise RuntimeError("Một thao tác MerchantPulse khác đang chạy") from err
        yield


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data))
    tmp.replace(path)


def identity(pid):
    root = Path("/proc") / str(pid)
    return [str((root / "cwd").resolve(strict=True)), (root / "stat").read_text().rsplit(")", 1)[1].split()[19]]


def describe(pid):
    """A process as recorded on disk; None once it has ended. A reused PID gives a different identity."""
    try:
        return {"pid": pid, "identity": identity(pid)}
    except OSError:
        return None


def running(process):
    return describe(process["pid"]) == {key: process[key] for key in ("pid", "identity")}


def record(api, web):
    return directory() / f"dashboard-{api}-{web}.json"


def save_session(api, web, children):
    """Record this launcher and the processes it started, so they can be stopped even if it is killed."""
    started = [process for child in children if (process := describe(child.pid))]
    save(record(api, web), dict(describe(os.getpid()), children=started))


def clear_leftovers(api, web, wait):
    """Stop what a killed launcher left running, then drop its record. A launcher still running is left alone."""
    path = record(api, web)
    if not path.exists():
        return
    session = json.loads(path.read_text())
    if running(session):
        return
    # Records written before children were tracked have none.
    for child in filter(running, reversed(session.get("children", []))):
        pid = child["pid"]
        os.killpg(pid, signal.SIGTERM)  # start.py opens each child as the leader of its own group
        wait(partial(lambda process: not running(process), child), f"tiến trình {pid} dừng", 40)
        print(f"Đã dừng tiến trình {pid} do launcher trước để lại")
    path.unlink()


def stop_dashboard(api, web, wait):
    path = record(api, web)
    if not path.exists():
        print("Không có dashboard do launcher quản lý trên cặp cổng này")
        return
    session = json.loads(path.read_text())
    if running(session):
        stop_launcher(session, lambda: wait(lambda: not path.exists() or not running(session), "dashboard dừng", 40))
    clear_leftovers(api, web, wait)


def stop_launcher(session, wait_stopped):
    """Ask the launcher to stop; it stops its own children and removes its record."""
    pid = session["pid"]
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return
    try:
        args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        if not running(session) or session["identity"][0] != str(Path.cwd()) or b"tools.start" not in args:
            raise RuntimeError("Không xác nhận được chủ sở hữu dashboard")
        signal.pidfd_send_signal(fd, signal.SIGTERM)
        wait_stopped()
    finally:
        os.close(fd)


def stamp(docker, cid):
    return docker("inspect", "--format", "{{.Id}} {{.State.StartedAt}}", cid)


def stop_services(services, found, docker, state):
    for key in reversed(services):
        cid = found.get(key)
        if not cid:
            continue
        path = directory() / f"{cid}.json"
        if not path.exists():
            print(key, "giữ nguyên dịch vụ có sẵn")
            continue
        if json.loads(path.read_text()) != stamp(docker, cid):
            raise RuntimeError(f"{key} đã đổi phiên, giữ nguyên")
        if state(cid).startswith("running"):
            docker("stop", "--time", "45", cid)
        path.unlink()
        print(key, "đã dừng")
