"""Run a second, isolated copy of the batch stack. Init only a new project; never remove containers or volumes.

Set MP_P6_SESSION to an empty, private directory. See docs/runbooks/isolated_stack.md.
"""

from __future__ import annotations

import argparse
import base64
import ipaddress
import json
import os
import re
import secrets
import socket
import subprocess
import sys
from pathlib import Path

CLONE = Path(__file__).resolve().parents[2]
ROOT = Path(os.environ.get("MP_P6_SESSION", str(CLONE / "artifacts/p6-session"))).expanduser().resolve()
SESSION_FILE = ROOT / "session.json"
SESSION = json.loads(SESSION_FILE.read_text()) if SESSION_FILE.exists() else {}


def base_command(session):
    return [
        "docker",
        "compose",
        "-p",
        session["project"],
        "--project-directory",
        str(CLONE / "docker"),
        "--env-file",
        session["env_file"],
        "-f",
        str(CLONE / "docker/docker-compose.yml"),
        "-f",
        session["override"],
    ]


SECRET_NAMES = ("PASSWORD", "SALT", "SECRET", "ENCRYPTION_KEY", "FERNET_KEY")
BASE = base_command(SESSION) if SESSION else []
COMPOSE_ENV = {
    k: v
    for k, v in os.environ.items()
    if k
    in {
        "PATH",
        "HOME",
        "LANG",
        "LC_ALL",
        "DOCKER_HOST",
        "DOCKER_CONTEXT",
        "DOCKER_CONFIG",
        "DOCKER_TLS_VERIFY",
        "DOCKER_CERT_PATH",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
    }
}


def command(args, *, cwd=CLONE):
    return subprocess.run(args, cwd=cwd, env=COMPOSE_ENV, text=True, capture_output=True, check=True).stdout


def require_empty_project(project):
    selectors = [("ps", "-aq"), ("volume", "ls", "-q"), ("network", "ls", "-q")]
    for selector in selectors:
        result = command(["docker", *selector, "--filter", "label=com.docker.compose.project=" + project])
        if result.strip():
            raise RuntimeError("Project already has Docker assets; choose a new project. No assets were changed.")


def network_config(subnets):
    if subnets is None:
        return {}
    pools = [ipaddress.IPv4Network(cidr) for cidr in subnets]
    private = [ipaddress.IPv4Network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
    if (
        len(pools) != 2
        or pools[0].overlaps(pools[1])
        or any(pool.prefixlen != 24 or not any(pool.subnet_of(block) for block in private) for pool in pools)
    ):
        raise ValueError("Provide two distinct unused private /24 networks")
    return {
        "networks": {
            name: {"ipam": {"config": [{"subnet": str(pool)}]}}
            for name, pool in zip(("merchant_net", "default"), pools, strict=True)
        }
    }


def require_new_session(project, trino_memory_mib):
    if trino_memory_mib is not None and not 1800 <= trino_memory_mib <= 8192:
        raise ValueError("Expected 1800 to 8192 MiB for the isolated Trino container")
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{2,50}", project):
        raise ValueError("Use a lowercase project name of 3–51 letters/digits/underscore/dash")
    if ROOT == CLONE or CLONE in ROOT.parents and not ROOT.is_relative_to(CLONE / "artifacts"):
        raise ValueError("Session must be outside source files, or under ignored artifacts/")
    if ROOT.exists() and any(ROOT.iterdir()):
        raise RuntimeError("Session directory is not empty; init never overwrites a session")
    if command(["git", "status", "--porcelain"]).strip():
        raise RuntimeError("Initialize from a clean committed checkout, without local changes")
    require_empty_project(project)


def settings(lines):
    """(key, value) of every assignment in an env file."""
    return [line.split("=", 1) for line in lines if "=" in line and not line.startswith("#")]


def free_ports(template, offset):
    """(compose ports, dashboard port), shifted by `offset` and checked to be free on this machine."""
    ports = {key: int(value) + offset for key, value in settings(template) if key.endswith("_PORT")}
    dashboard_port = 8090 + offset
    for port in [*ports.values(), dashboard_port, dashboard_port + 1, ports["TRINO_PORT"] + 1]:
        if not 1024 <= port <= 65535:
            raise ValueError("Port offset produces an invalid or privileged host port")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", port))
    return ports, dashboard_port


def runtime_env(template, ports):
    """The env template with this session's ports and fresh random secrets."""
    lines = []
    for line in template:
        if "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            if key in ports:
                # Compose binds every port to loopback; the env value must stay numeric.
                value = str(ports[key])
            elif key == "AIRFLOW__CORE__FERNET_KEY":
                value = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
            elif key == "AIRFLOW__API_AUTH__JWT_SECRET":
                value = secrets.token_hex(32)  # Airflow signs with HS512, which needs at least 64 characters
            elif any(word in key for word in SECRET_NAMES):
                value = "P6a" + secrets.token_hex(10) + "9"
            line = key + "=" + value
        lines.append(line)
    return "\n".join(lines) + "\n"


def service_overrides(images, trino_memory_mib):
    services = {
        name: {"image": images[key]}
        for name, key in [
            ("spark-master", "spark"),
            ("spark-worker", "spark"),
            ("catalog-setup", "spark"),
            ("minio", "minio"),
            ("mc", "mc"),
            ("sftp", "sftp"),
            ("trino", "trino"),
            ("data-generator", "generator"),
        ]
    }
    for name in ["airflow-init", "airflow-webserver", "airflow-scheduler", "airflow-dag-processor", "source-seed"]:
        services[name] = {"image": images["airflow"], "build": {"args": {"SPARK_IMAGE": images["spark"]}}}
    if trino_memory_mib is not None:
        services["trino"]["mem_limit"] = f"{trino_memory_mib}m"
    return services


def require_isolated(config, project):
    """Nothing in the rendered Compose file may be shared with another project or reachable from the network."""
    for volume in config["volumes"].values():
        if volume.get("external") or not volume["name"].startswith(project + "_"):
            raise RuntimeError("Unexpected shared/external volume")
    for service in config["services"].values():
        for mount in service.get("volumes", []):
            if mount["type"] == "bind" and not Path(mount["source"]).resolve().is_relative_to(CLONE):
                raise RuntimeError("Bind mount outside this clean checkout")
        for port in service.get("ports", []):
            if port["host_ip"] != "127.0.0.1":
                raise RuntimeError("Acceptance ports must bind loopback only")


def initialize(project, offset, subnets=None, trino_memory_mib=None):
    networks = network_config(subnets)
    require_new_session(project, trino_memory_mib)
    head = command(["git", "rev-parse", "HEAD"]).strip()
    template = (CLONE / "docker/.env.example").read_text().splitlines()
    ports, dashboard_port = free_ports(template, offset)
    ROOT.mkdir(parents=True, mode=0o700, exist_ok=True)
    ROOT.chmod(0o700)
    (ROOT / "evidence").mkdir()
    env = ROOT / "runtime.env"
    env.write_text(runtime_env(template, ports))
    env.chmod(0o600)
    images = {
        name: f"{project}-{name}:{head[:12]}"
        for name in ["spark", "airflow", "minio", "mc", "sftp", "trino", "generator"]
    }
    overlay = ROOT / "compose.p6.json"
    services = service_overrides(images, trino_memory_mib)
    overlay.write_text(json.dumps({"services": services, **networks}, indent=2) + "\n")
    session = {
        "project": project,
        "candidate": head,
        "clone": str(CLONE),
        "images": images,
        "ports": ports,
        "dashboard_port": dashboard_port,
        "override": str(overlay),
        "env_file": str(env),
    }
    config = json.loads(command([*base_command(session), "config", "--format", "json"]))
    require_isolated(config, project)
    artifacts = CLONE / "artifacts"
    # Only a newly created synthetic acceptance output directory changes mode.
    if not artifacts.exists():
        artifacts.mkdir(mode=0o777)
        artifacts.chmod(0o777)
    SESSION_FILE.write_text(json.dumps(session, indent=2) + "\n")
    SESSION_FILE.chmod(0o600)
    safe = {
        "project": project,
        "candidate": head,
        "ports": ports,
        "images": images,
        "volumes": config["volumes"],
        "network": config["networks"],
        "scope": "Manual isolated acceptance; no services started by init",
    }
    (ROOT / "evidence/isolation.json").write_text(json.dumps(safe, indent=2) + "\n")
    print(f"Initialized {project} at {ROOT}; no services started; secrets are only in runtime.env")


def require_session():
    if not SESSION:
        raise RuntimeError("Set MP_P6_SESSION and run isolated_stack.py init first")
    if Path(SESSION["clone"]).resolve() != CLONE:
        raise RuntimeError("Session belongs to a different checkout; do not reuse its configuration")
    if command(["git", "rev-parse", "HEAD"]).strip() != SESSION["candidate"]:
        raise RuntimeError("Checkout commit changed since init; use a new clean session")
    if command(["git", "status", "--porcelain"]).strip():
        raise RuntimeError("Source checkout changed since init; use a clean committed checkout")


def sanitize(text):
    if SESSION:
        for key, value in settings(Path(SESSION["env_file"]).read_text().splitlines()):
            if value and any(word in key for word in SECRET_NAMES):
                text = text.replace(value, "[REDACTED]")
    return text


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] in ["-h", "--help"]:
        print(__doc__)
        print("Init: isolated_stack.py init --project NAME [--port-offset 20000]")
        print("Run: isolated_stack.py LOGFILE COMPOSE_ARGS...")
    elif sys.argv[1] == "init":
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--project", required=True)
        parser.add_argument("--port-offset", type=int, default=20000)
        parser.add_argument("--subnets", nargs=2, metavar=("MERCHANT_NET", "DEFAULT_NET"))
        parser.add_argument("--trino-memory-mib", type=int)
        args = parser.parse_args(sys.argv[2:])
        initialize(args.project, args.port_offset, args.subnets, args.trino_memory_mib)
    else:
        require_session()
        if len(sys.argv) < 3 or sys.argv[2] not in [
            "build",
            "up",
            "start",
            "stop",
            "ps",
            "logs",
            "exec",
            "config",
            "images",
        ]:
            raise ValueError("Use build/up/start/stop/ps/logs/exec/config/images; deletion commands are not supported")
        name = Path(sys.argv[1])
        if name.name != sys.argv[1]:
            raise ValueError("Log must be a plain filename within the session evidence directory")
        log = ROOT / "evidence" / name
        if log.exists():
            log = log.with_name(log.stem + "-" + secrets.token_hex(4) + log.suffix)
        with log.open("w") as output:
            proc = subprocess.Popen(
                [*BASE, *sys.argv[2:]],
                cwd=CLONE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=COMPOSE_ENV,
            )
            for line in proc.stdout:
                output.write(sanitize(line))
                output.flush()
            result = proc.wait()
            output.write(f"\nP6_COMMAND_EXIT_CODE={result}\n")
        print(json.dumps({"log": str(log), "exit_code": result}))
        raise SystemExit(result)
