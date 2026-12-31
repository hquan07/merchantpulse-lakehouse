"""Run the Insights DAG twice in its own Airflow container, against the lakehouse of one Compose project.

The container joins the project's network because the catalog hands out storage addresses that only resolve there.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / ".insights-local"
STORAGE = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION")


def inspect(container):
    info, = json.loads(subprocess.check_output(["docker", "inspect", container], stderr=subprocess.PIPE))
    return info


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
    for service, port, key in (
        ("trino", 8080, "TRINO_PORT"),
        ("minio", 9000, "MINIO_API_PORT"),
        ("iceberg-rest", 8181, "ICEBERG_REST_PORT"),
    ):
        host = session["ports"][key]
        info = inspect(f"{project}-{service}-1")
        labels = info["Config"]["Labels"]
        if (
            labels.get("com.docker.compose.project") != project
            or labels.get("com.docker.compose.service") != service
            or not info["State"]["Running"]
            or info["NetworkSettings"]["Ports"][f"{port}/tcp"] != [{"HostIp": "127.0.0.1", "HostPort": str(host)}]
        ):
            raise ValueError(f"Unexpected {service} binding")
    return project, {"DASHBOARD_TRINO_URL": f"http://127.0.0.1:{session['ports']['TRINO_PORT']}"}


def worker(project):
    """Image and storage account of the project's own Airflow. That container has to exist, not to run."""
    try:
        config = inspect(f"{project}-airflow-scheduler-1")["Config"]
    except subprocess.CalledProcessError:
        raise RuntimeError(f"No Airflow container in {project}; start its batch group once") from None
    settings = dict(item.split("=", 1) for item in config["Env"] if "=" in item)
    if not all(settings.get(name) for name in STORAGE):
        raise RuntimeError(f"The Airflow container of {project} has no storage account; recreate it")
    return os.getenv("INSIGHTS_AIRFLOW_IMAGE", config["Image"]), {name: settings[name] for name in STORAGE}


def require_running(project):
    for service in ("minio", "iceberg-rest", "trino"):
        try:
            running = inspect(f"{project}-{service}-1")["State"]["Running"]
        except subprocess.CalledProcessError:
            running = False
        if not running:
            raise RuntimeError(f"Service {service} of {project} is not running")


def passwd_file(image):
    """Spark needs a name for the host user, whose ID keeps the output files owned by them."""
    passwd = subprocess.check_output(["docker", "run", "--rm", "--entrypoint", "cat", image, "/etc/passwd"], text=True)
    if not any(line.split(":")[2] == str(os.getuid()) for line in passwd.splitlines() if ":" in line):
        passwd += f"insights:x:{os.getuid()}:0:ML worker:/tmp:/bin/bash\n"
    path = LOCAL / "airflow-passwd"
    path.write_text(passwd)
    path.chmod(0o644)
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end", help="last day of the run, YYYY-MM-DD; default: the newest complete day")
    end = parser.parse_args(argv).end
    project, _ = session_target(os.getenv("INSIGHTS_P6_SESSION"))
    require_running(project)
    image, storage = worker(project)
    LOCAL.mkdir(exist_ok=True)
    base = [
        "docker", "run", "--rm", "--name", "merchantpulse-insights-airflow-acceptance",
        "--network", f"{project}_merchant_net", "--user", f"{os.getuid()}:0", "--cpus", "2", "--memory", "1536m",
        "-v", f"{passwd_file(image)}:/etc/passwd:ro",
        "-v", f"{ROOT}:/opt/project:ro",
        "-v", f"{LOCAL}:/opt/project/.insights-local:rw",
    ]

    # Built inside the image, so it does not depend on where the host keeps Python. The copied lock marks it complete.
    lock = ROOT / "tools/insights/requirements.lock"
    installed = LOCAL / "airflow-venv/requirements.lock"
    if not installed.exists() or installed.read_bytes() != lock.read_bytes():
        venv = "/opt/project/.insights-local/airflow-venv"
        source = "/opt/project/tools/insights/requirements.lock"
        subprocess.run([
            *base, "-e", "PIP_CONSTRAINT=", "-e", "PIP_USER=0", "--entrypoint", "sh", image, "-ec",
            f"python -m venv --clear {venv}; {venv}/bin/python -m pip install --no-cache-dir -r {source}; "
            f"cp {source} {venv}/",
        ], check=True)

    suffix = "" if project == "merchantpulse_lakehouse" else "-" + project
    home = "/opt/project/.insights-local/airflow-acceptance" + suffix
    values = dict(
        LOGNAME="airflow",
        USER="airflow",
        PYTHONPATH="/opt/project",
        AIRFLOW_HOME=home,
        AIRFLOW__CORE__LOAD_EXAMPLES="False",
        AIRFLOW__CORE__EXECUTOR="LocalExecutor",
        AIRFLOW__CORE__DAGS_FOLDER="/opt/project/airflow/dags/insights",
        AIRFLOW__CORE__PLUGINS_FOLDER="/opt/project/airflow/plugins",
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{home}/airflow.db",
        MERCHANTPULSE_PROJECT="/opt/project",
        DASHBOARD_TRINO_URL="http://trino:8080",
        INSIGHTS_PYTHON="/opt/project/.insights-local/airflow-venv/bin/python",
        INSIGHTS_OUTPUT="/opt/project/.insights-local/pipeline/acceptance" + suffix,
    )
    if end:
        values["INSIGHTS_END"] = end
    args = [*base]
    for name, value in values.items():
        args += ["-e", f"{name}={value}"]
    for name in STORAGE:
        args += ["-e", name]  # value comes from the environment below, not from the command line
    args += ["--entrypoint", "python", image, "/opt/project/tools/insights/airflow_acceptance.py"]
    subprocess.run(args, env=dict(os.environ, **storage), check=True)


if __name__ == "__main__":
    main()
