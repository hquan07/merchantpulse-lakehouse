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


def dashboard(api, web):
    base = f"http://127.0.0.1:{api}"
    ui = f"http://127.0.0.1:{web}"
    next_bin = Path("frontend/node_modules/.bin/next")
    if api == web or not all(1024 <= port <= 65535 for port in (api, web)):
        raise RuntimeError("Cần hai cổng khác nhau từ 1024 đến 65535")
    runtime.configure(web)
    if listening(web) and not listening(api):
        raise RuntimeError(f"Cổng {web} đang bận")
    if not listening(web) and (not next_bin.is_file() or not shutil.which("node")):
        raise RuntimeError("Cần Node 24 và npm ci trong frontend")
    if listening(api) and not runtime.session_matches(base):
        raise RuntimeError(
            f"API cổng {api} khác chế độ đăng nhập. Dùng ./restart.sh dashboard cho phiên do launcher quản lý."
        )
    production = os.environ["DASHBOARD_PRODUCTION"] == "1"
    revision = runtime.fingerprint(base) if production else "development"
    if listening(web):
        if not runtime.web_matches(ui, revision) or not runtime.session_matches(ui):
            raise RuntimeError(f"Dashboard cổng {web} khác mã nguồn/cấu hình. Dùng ./restart.sh dashboard.")
    elif production:
        runtime.prepare_build(base, revision)
    child_env = dict(os.environ, API_INTERNAL_URL=base, MP_DASHBOARD_BUILD_ID=revision)
    if production:
        child_env["NODE_ENV"] = "production"
    children = []

    def ensure(port, url, command, cwd):
        if listening(port):
            if not http(url, "API"):
                raise RuntimeError(f"Cổng {port} đang bận hoặc API không tương thích")
            return
        proc = subprocess.Popen(command, cwd=cwd, env=child_env, start_new_session=True)
        children.append(proc)

        def ready():
            if proc.poll() is not None:
                raise RuntimeError(f"Tiến trình trên cổng {port} đã thoát")
            return http(url, "API")

        wait(ready, url)

    try:
        if not listening(api) or not listening(web):
            ops.save(ops.record(api, web), {"pid": os.getpid(), "identity": ops.identity(os.getpid())})
        ensure(
            api,
            base + "/api/service-status",
            [
                sys.executable,
                "-m",
                "flask",
                "--app",
                "dashboard.app",
                "run",
                "--no-reload",
                "--host",
                "127.0.0.1",
                "--port",
                str(api),
            ],
            ".",
        )
        ensure(
            web,
            ui + "/api/service-status",
            [
                "node_modules/.bin/next",
                "start" if os.getenv("DASHBOARD_PRODUCTION") == "1" else "dev",
                "--hostname", "127.0.0.1", "--port", str(web),
            ],
            "frontend",
        )
        wait(lambda: runtime.web_matches(ui, revision) and runtime.session_matches(ui), "Next.js và cấu hình đăng nhập")
        mode = "Đăng nhập · phân quyền theo tài khoản" if os.environ["MP_DASHBOARD_LOGIN"] == "1" else "Demo local"
        print(f"Dashboard {ui}/overview · {mode}", flush=True)
        print(f"API {base}/api/service-status (cổng API, không phải giao diện Next.js)", flush=True)
        while children:
            if any(p.poll() is not None for p in children):
                raise RuntimeError("Một tiến trình dashboard đã thoát")
            time.sleep(1)
    finally:
        for proc in reversed(children):
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.wait(timeout=15)
        path = ops.record(api, web)
        if path.exists() and json.loads(path.read_text())["pid"] == os.getpid():
            path.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", nargs="?", default="default", choices=[*GROUPS, "all", "status"])
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--action", choices=["start", "stop", "restart"], default="start")
    args = parser.parse_args()
    if args.mode == "status" and args.action != "start":
        parser.error("status chỉ dùng với start.sh")
    services = plan(args.mode)
    api, web = int(os.getenv("MP_API_PORT", "8090")), int(os.getenv("MP_WEB_PORT", "8092"))
    if args.dry_run:
        print(args.action, args.mode, *services)
        if args.mode in ("default", "all", "dashboard"):
            print("Flask", api, "Next.js", web)
        return
    if api == web or not all(1024 <= port <= 65535 for port in (api, web)):
        raise RuntimeError("Cặp cổng không hợp lệ")
    if args.mode in ("default", "all", "dashboard") and args.action != "stop":
        runtime.configure(web)
    found = containers(services)
    if args.mode == "status":
        print("Checkout", subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip())
        for service in services:
            print(service, state(found[service]) if service in found else "chưa tạo")
        for port in [api, web]:
            print(port, "sẵn sàng" if http(f"http://127.0.0.1:{port}/api/service-status", "API") else "chưa sẵn sàng")
        return
    with ops.lock("containers"):
        if args.action == "restart" and set(services) - found.keys():
            raise RuntimeError("Thiếu container, giữ nguyên phiên đang chạy")
        if args.action != "start":
            if args.mode in ("default", "all", "dashboard"):
                ops.stop_dashboard(api, web, wait)
            ops.stop_services(services, found, docker, state)
            if args.action == "stop":
                return
        if services:
            resume(services, found)
    if args.mode in ("default", "all", "dashboard"):
        from dashboard.trino import Trino

        wait(lambda: available_view(Trino()), "Trino serving")
        if listening(api) and listening(web):
            dashboard(api, web)
        else:
            with ops.lock(f"dashboard-{api}-{web}"):
                dashboard(api, web)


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
