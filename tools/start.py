"""Resume retained MerchantPulse services and supervise the local dashboard."""

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from tools import dashboard_runtime as runtime
from tools import local_ops as ops

BASE = ("postgres", "minio", "iceberg-rest", "trino")
GROUPS = {
    "default": BASE,
    "dashboard": (),
    "batch": (
        *BASE,
        "postgres-core",
        "oracle",
        "sftp",
        "spark-master",
        "spark-worker",
        "airflow-webserver",
        "airflow-dag-processor",
        "airflow-scheduler",
    ),
    "streaming": ("postgres-core", "kafka-cdc", "connect-cdc"),
    "monitoring": ("collector", "prometheus", "alertmanager", "grafana"),
}
MONITOR = os.getenv("MP_MONITOR_PROJECT", "merchantpulse_monitoring")


def plan(mode):
    names = GROUPS if mode in ("all", "status") else [mode]
    return list(dict.fromkeys(service for name in names for service in GROUPS[name]))


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def containers(services):
    found = {}
    for service in services:
        project = MONITOR if service in GROUPS["monitoring"] else os.getenv("MP_PROJECT", "merchantpulse_lakehouse")
        ids = docker(
            "ps",
            "-aq",
            "--filter",
            f"label=com.docker.compose.project={project}",
            "--filter",
            f"label=com.docker.compose.service={service}",
            "--filter",
            "label=com.docker.compose.oneoff=False",
        ).splitlines()
        if len(ids) > 1:
            raise RuntimeError(f"{service}: nhiều container, kiểm tra project")
        if ids:
            found[service] = ids[0]
    return found


def state(cid):
    return docker("inspect", "--format", "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}", cid)


def wait(check, label, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(1)
    raise RuntimeError(f"Quá thời gian chờ {label}")


def http(url, expected=None):
    try:
        with urlopen(url, timeout=5) as response:
            return response.status == 200 and (expected is None or expected in json.load(response))
    except (OSError, URLError, ValueError):
        return False


def listening(port):
    with socket.socket() as sock:
        sock.settimeout(1)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def resume(services, found):
    missing = set(services) - found.keys()
    if missing:
        raise RuntimeError("Thiếu container đã khởi tạo: " + ", ".join(sorted(missing)))
    pending = [key for key in services if not state(found[key]).startswith("running")]
    required = sum(
        int(docker("inspect", "--format", "{{.HostConfig.Memory}}", found[k])) or 512 * 2**20 for k in pending
    )
    available = (
        int(next(x for x in Path("/proc/meminfo").read_text().splitlines() if x.startswith("MemAvailable:")).split()[1])
        * 1024
    )
    if available < required + 2 * 2**30:
        raise RuntimeError("Không đủ RAM cho nhóm này và 2 GiB dự phòng")
    for key in services:
        cid = found[key]
        if key in pending:
            docker("start", cid)
            ops.save(ops.directory() / f"{cid}.json", ops.stamp(docker, cid))
        wait(lambda ident=cid: state(ident) in ("running", "running healthy"), key, 300)
        print(key, state(cid), flush=True)


RESTART_HINT = "Dùng ./restart.sh dashboard; nếu vẫn báo lỗi này, hãy tự dừng tiến trình ngoài launcher đang giữ cổng."


def valid_ports(api, web):
    return api != web and all(1024 <= port <= 65535 for port in (api, web))


def prepare_dashboard(api, web, base, ui):
    """Check whatever already runs on the two ports, build the frontend if needed; returns the revision to serve."""
    if not valid_ports(api, web):
        raise RuntimeError("Cần hai cổng khác nhau từ 1024 đến 65535")
    runtime.configure(web)
    if listening(web) and not listening(api):
        raise RuntimeError(f"Cổng {web} đang bận")
    if not listening(web) and (not Path("frontend/node_modules/.bin/next").is_file() or not shutil.which("node")):
        raise RuntimeError("Cần Node 24 và npm ci trong frontend")
    if listening(api) and not runtime.session_matches(base):
        raise RuntimeError(f"API cổng {api} khác chế độ đăng nhập. {RESTART_HINT}")
    production = os.environ["DASHBOARD_PRODUCTION"] == "1"
    revision = runtime.fingerprint(base) if production else "development"
    if listening(web):
        if not runtime.web_matches(ui, revision) or not runtime.session_matches(ui):
            raise RuntimeError(f"Dashboard cổng {web} khác mã nguồn/cấu hình. {RESTART_HINT}")
    elif production:
        runtime.prepare_build(base, revision)
    return revision


def ensure(port, url, command, cwd, env):
    """Start `command` unless its port already answers; returns the new process or None."""
    if listening(port):
        if not http(url, "API"):
            raise RuntimeError(f"Cổng {port} đang bận hoặc API không tương thích")
        return None
    return subprocess.Popen(command, cwd=cwd, env=env, start_new_session=True)


def wait_started(proc, port, url):
    def ready():
        if proc.poll() is not None:
            raise RuntimeError(f"Tiến trình trên cổng {port} đã thoát")
        return http(url, "API")

    wait(ready, url)


def stop_children(children):
    for proc in reversed(children):
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=15)


def dashboard(api, web):
    base, ui = f"http://127.0.0.1:{api}", f"http://127.0.0.1:{web}"
    revision = prepare_dashboard(api, web, base, ui)
    production = os.environ["DASHBOARD_PRODUCTION"] == "1"
    child_env = dict(os.environ, API_INTERNAL_URL=base, MP_DASHBOARD_BUILD_ID=revision)
    if production:
        child_env["NODE_ENV"] = "production"
    flask = [sys.executable, "-m", "flask", "--app", "dashboard.app", "run", "--no-reload"]
    next_js = ["node_modules/.bin/next", "start" if production else "dev"]
    children = []
    try:
        if not listening(api) or not listening(web):
            ops.save_session(api, web, children)
        for port, origin, command, cwd in (
            (api, base, [*flask, "--host", "127.0.0.1", "--port", str(api)], "."),
            (web, ui, [*next_js, "--hostname", "127.0.0.1", "--port", str(web)], "frontend"),
        ):
            url = origin + "/api/service-status"
            if proc := ensure(port, url, command, cwd, child_env):
                children.append(proc)
                ops.save_session(api, web, children)
                wait_started(proc, port, url)
        wait(lambda: runtime.web_matches(ui, revision) and runtime.session_matches(ui), "Next.js và cấu hình đăng nhập")
        mode = "Đăng nhập · phân quyền theo tài khoản" if os.environ["MP_DASHBOARD_LOGIN"] == "1" else "Demo local"
        print(f"Dashboard {ui}/overview · {mode}", flush=True)
        print(f"API {base}/api/service-status (cổng API, không phải giao diện Next.js)", flush=True)
        while children:
            if any(p.poll() is not None for p in children):
                raise RuntimeError("Một tiến trình dashboard đã thoát")
            time.sleep(1)
    finally:
        stop_children(children)
        path = ops.record(api, web)
        if path.exists() and json.loads(path.read_text())["pid"] == os.getpid():
            path.unlink()


def print_status(services, found, ports):
    print("Checkout", subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip())
    for service in services:
        print(service, state(found[service]) if service in found else "chưa tạo")
    for port in ports:
        print(port, "sẵn sàng" if http(f"http://127.0.0.1:{port}/api/service-status", "API") else "chưa sẵn sàng")


def change_containers(action, services, found, stop_ui):
    """Stop and/or start the containers under one lock; `stop_ui` also ends the dashboard processes."""
    with ops.lock("containers"):
        if action == "restart" and set(services) - found.keys():
            raise RuntimeError("Thiếu container, giữ nguyên phiên đang chạy")
        if action != "start":
            if stop_ui:
                stop_ui()
            ops.stop_services(services, found, docker, state)
        if action != "stop" and services:
            resume(services, found)


def open_dashboard(api, web):
    from dashboard.trino import Trino

    wait(lambda: available_view(Trino()), "Trino serving")
    if listening(api) and listening(web):
        dashboard(api, web)
    else:
        with ops.lock(f"dashboard-{api}-{web}"):
            ops.clear_leftovers(api, web, wait)
            dashboard(api, web)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", nargs="?", default="default", choices=[*GROUPS, "all", "status"])
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--action", choices=["start", "stop", "restart"], default="start")
    args = parser.parse_args()
    if args.mode == "status" and args.action != "start":
        parser.error("status chỉ dùng với start.sh")
    services = plan(args.mode)
    with_dashboard = args.mode in ("default", "all", "dashboard")
    api, web = int(os.getenv("MP_API_PORT", "8090")), int(os.getenv("MP_WEB_PORT", "8092"))
    if args.dry_run:
        print(args.action, args.mode, *services)
        if with_dashboard:
            print("Flask", api, "Next.js", web)
        return
    if not valid_ports(api, web):
        raise RuntimeError("Cặp cổng không hợp lệ")
    if with_dashboard and args.action != "stop":
        runtime.configure(web)
    found = containers(services)
    if args.mode == "status":
        print_status(services, found, (api, web))
        return
    change_containers(
        args.action, services, found, (lambda: ops.stop_dashboard(api, web, wait)) if with_dashboard else None
    )
    if with_dashboard and args.action != "stop":
        open_dashboard(api, web)


def available_view(client):
    from dashboard.trino import QueryError

    try:
        client.query("SELECT txn_date FROM lakehouse.serving.v_store_sales_daily LIMIT 1", timeout_seconds=5)
        return True
    except QueryError:
        return False


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main()
    except KeyboardInterrupt:
        pass
    except (RuntimeError, OSError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
