"""Launch isolated Airflow acceptance with scoped credentials inherited from the existing catalog."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path


def session_target(session_dir):
    """Require a sealed P6 clone and verify all three bindings before enabling writes."""
    if not session_dir:
        return "merchantpulse_lakehouse", {}
    folder = Path(session_dir)
    session = json.loads((folder / "session.json").read_text())
    project = session["project"]
    if not re.fullmatch(r"mp_(?:p6|f3)_[a-z0-9_]+", project):
        raise ValueError("Expected a dedicated batch acceptance project")
    seal = json.loads((folder / "evidence/sealed_november.json").read_text())
    if seal.get("passed") is not True:
        raise ValueError("Unsealed batch history")
    endpoints = {}
    for service, port, key, name in (
        ("trino", 8080, "TRINO_PORT", "DASHBOARD_TRINO_URL"),
        ("minio", 9000, "MINIO_API_PORT", "INSIGHTS_S3_ENDPOINT"),
        ("iceberg-rest", 8181, "ICEBERG_REST_PORT", "INSIGHTS_ICEBERG_URI"),
    ):
        host = session["ports"][key]
        info, = json.loads(subprocess.check_output(["docker", "inspect", f"{project}-{service}-1"]))
        labels = info["Config"]["Labels"]
        if (
            labels.get("com.docker.compose.project") != project
            or labels.get("com.docker.compose.service") != service
            or not info["State"]["Running"]
            or info["NetworkSettings"]["Ports"][f"{port}/tcp"] != [{"HostIp": "127.0.0.1", "HostPort": str(host)}]
        ):
            raise ValueError(f"Unexpected {service} binding")
        endpoints[name] = f"http://127.0.0.1:{host}" + ("/catalog" if service == "iceberg-rest" else "")
    return project, endpoints


def main():
    project, endpoints = session_target(os.getenv("INSIGHTS_P6_SESSION"))
    root = Path(__file__).resolve().parents[2]
    environment = Path(os.getenv("INSIGHTS_ENVIRONMENT", str(root / ".insights-local/venv"))).resolve()
    if not (environment / "bin/python").exists():
        subprocess.run(["python3.11", "-m", "venv", str(environment)], check=True)
        subprocess.run(
            [
                str(environment / "bin/python"),
                "-m",
                "pip",
                "install",
                "-r",
                str(root / "tools/insights/requirements.lock"),
            ],
            check=True,
        )
    raw = subprocess.check_output(
        ["docker", "inspect", "--format", "{{json .Config.Env}}", f"{project}-iceberg-rest-1"], text=True
    )
    settings = dict(item.split("=", 1) for item in json.loads(raw) if "=" in item)
    env = dict(os.environ)
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"):
        if name in settings:
            env[name] = settings[name]
    if not env.get("AWS_ACCESS_KEY_ID") or not env.get("AWS_SECRET_ACCESS_KEY"):
        raise RuntimeError("Existing catalog storage credentials are unavailable")
    image = os.getenv("INSIGHTS_AIRFLOW_IMAGE", "mp-v020-airflow:rc")
    passwd = subprocess.check_output(["docker", "run", "--rm", "--entrypoint", "cat", image, "/etc/passwd"], text=True)
    if not any(line.split(":")[2] == str(os.getuid()) for line in passwd.splitlines() if ":" in line):
        passwd += f"insights:x:{os.getuid()}:0:ML worker:/tmp:/bin/bash\n"
    passwd_path = root / ".insights-local/airflow-passwd"
    passwd_path.parent.mkdir(parents=True, exist_ok=True)
    passwd_path.write_text(passwd)
    passwd_path.chmod(0o644)
    args = [
        "docker",
        "run",
        "--rm",
        "--name",
        "merchantpulse-insights-airflow-acceptance",
        "--network",
        "host",
        "--user",
        f"{os.getuid()}:0",
        "--cpus",
        "2",
        "--memory",
        "1536m",
        "--entrypoint",
        "python",
        "-v",
        f"{passwd_path}:/etc/passwd:ro",
        "-v",
        f"{environment}:/opt/insights-venv:ro",
        "-v",
        f"{root}:/opt/project:ro",
        "-v",
        f"{root}/.insights-local:/opt/project/.insights-local:rw",
    ]
    values = dict(
        LOGNAME="airflow",
        USER="airflow",
        PYTHONPATH="/opt/project",
        AIRFLOW_HOME="/opt/project/.insights-local/airflow-acceptance",
        AIRFLOW__CORE__LOAD_EXAMPLES="False",
        AIRFLOW__CORE__EXECUTOR="SequentialExecutor",
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:////opt/project/.insights-local/airflow-acceptance/airflow.db",
        MERCHANTPULSE_PROJECT="/opt/project",
        INSIGHTS_PYTHON="/opt/insights-venv/bin/python",
        INSIGHTS_OUTPUT="/opt/project/.insights-local/pipeline/acceptance",
    )
    if endpoints:
        values.update(endpoints)
        values["INSIGHTS_OUTPUT"] += "-" + project
        values["AIRFLOW_HOME"] += "-" + project
        values["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "sqlite:///" + values["AIRFLOW_HOME"] + "/airflow.db"
    for name, value in values.items():
        args += ["-e", f"{name}={value}"]
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"):
        if name in env:
            args += ["-e", name]
    args += [
        os.getenv("INSIGHTS_AIRFLOW_IMAGE", "mp-v020-airflow:rc"),
        "/opt/project/tools/insights/airflow_acceptance.py",
    ]
    subprocess.run(args, env=env, check=True)


if __name__ == "__main__":
    main()
