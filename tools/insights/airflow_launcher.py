"""Launch isolated Airflow acceptance with scoped credentials inherited from the existing catalog."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path


def main():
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
        ["docker", "inspect", "--format", "{{json .Config.Env}}", "merchantpulse_lakehouse-iceberg-rest-1"], text=True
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
