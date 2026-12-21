"""Linux ownership records for local launchers. Never adopt an existing service."""

import fcntl
import json
import os
import signal
from contextlib import contextmanager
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


def record(api, web):
    return directory() / f"dashboard-{api}-{web}.json"


def stop_dashboard(api, web, wait):
    path = record(api, web)
    if not path.exists():
        print("Không có dashboard do launcher quản lý trên cặp cổng này")
        return
    owner = json.loads(path.read_text())
    pid = owner["pid"]
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return
    try:
        args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        if identity(pid) != owner["identity"] or identity(pid)[0] != str(Path.cwd()) or b"tools.start" not in args:
            raise RuntimeError("Không xác nhận được chủ sở hữu dashboard")
        signal.pidfd_send_signal(fd, signal.SIGTERM)
        wait(lambda: not path.exists(), "dashboard dừng", 40)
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
