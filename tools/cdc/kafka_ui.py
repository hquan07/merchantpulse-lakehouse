"""Attach a read-only Kafka UI to an existing, validated P9 demo; never start the broker."""

import argparse
import hashlib
import json
import os
import re
import socket
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "docker/streaming/kafka-ui-demo.yml"
SESSION_LABEL = "merchantpulse.p9.session"
TARGET_LABEL = "merchantpulse.kafka-ui.demo"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def load_session(path):
    path = path.resolve()
    session = json.loads(path.read_text())
    checkout = Path(session["checkout"]).resolve()
    project = session["project"]
    require(path.is_relative_to(checkout / "artifacts/p9"), "Session must be under its checkout's artifacts/p9/")
    require(re.fullmatch(r"merchantpulse_p9_demo_[a-z0-9_]+", project), "Not an isolated P9 project")
    require(re.fullmatch(r"[a-f0-9]{32}", session["token"]), "Invalid P9 session label")
    require(session.get("initialized") and not session.get("destroyed"), "Start the retained P9 demo first")
    config_path = path.parent / "compose.json"
    require(hashlib.sha256(config_path.read_bytes()).hexdigest() == session["compose_sha256"], "P9 Compose changed")
    config = json.loads(config_path.read_text())
    network = config["networks"]["default"]["name"]
    require(network == project + "_default", "Unexpected P9 network; inspect instead of attaching")
    require(not config["networks"]["default"].get("external"), "P9 must own its network")
    return session, network


def inspect(kind, identifier):
    return json.loads(run(kind, "inspect", identifier))[0]


def ui_containers(project, session):
    ids = run("ps", "-aq", "--filter", "label=com.docker.compose.project=" + project).split()
    result = []
    for identifier in ids:
        info = inspect("container", identifier)
        labels = info["Config"]["Labels"]
        require(
            labels.get("com.docker.compose.service") == "kafka-ui"
            and labels.get(TARGET_LABEL) == session["project"]
            and labels.get(SESSION_LABEL) == session["token"],
            "UI project collision: another container/session owns this namespace",
        )
        result.append(info)
    return result


def check_demo(session, network):
    info = inspect("network", network)
    require(
        info["Labels"].get("com.docker.compose.project") == session["project"]
        and info["Labels"].get(SESSION_LABEL) == session["token"],
        "Network labels do not match the P9 session",
    )
    ids = run(
        "ps",
        "-q",
        "--filter",
        "label=com.docker.compose.project=" + session["project"],
        "--filter",
        "label=com.docker.compose.service=kafka-cdc",
    ).split()
    require(len(ids) == 1, "Start the P9 broker first; this helper never starts streaming")
    broker = inspect("container", ids[0])
    require(
        broker["Config"]["Labels"].get(SESSION_LABEL) == session["token"]
        and broker["State"].get("Health", {}).get("Status") == "healthy"
        and network in broker["NetworkSettings"]["Networks"],
        "P9 broker must be healthy on the validated network",
    )


def check_port(port, containers):
    for container in containers:
        bindings = container["HostConfig"].get("PortBindings", {}).get("8080/tcp") or []
        if container["State"]["Running"] and any(
            binding["HostIp"] == "127.0.0.1" and binding["HostPort"] == str(port) for binding in bindings
        ):
            return  # Idempotent start of this session's existing UI.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        try:
            listener.bind(("127.0.0.1", port))
        except OSError as error:
            raise ValueError(f"127.0.0.1:{port} is occupied; select another --port") from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("start", "status", "stop"))
    parser.add_argument(
        "--session", type=Path, required=True, help="Existing P9 session.json, including in another clone"
    )
    parser.add_argument("--port", type=int, default=int(os.environ.get("KAFKA_UI_PORT", "18082")))
    args = parser.parse_args()
    require(1024 <= args.port <= 65535, "Use an unprivileged TCP port (1024..65535)")
    session, network = load_session(args.session)
    project = "merchantpulse_kafka_ui_" + session["project"].removeprefix("merchantpulse_p9_demo_")
    containers = ui_containers(project, session)
    env = os.environ | {
        "COMPOSE_PROFILES": "kafka-ui",
        "KAFKA_UI_PORT": str(args.port),
        "KAFKA_UI_DEMO_PROJECT": session["project"],
        "KAFKA_UI_DEMO_TOKEN": session["token"],
        "KAFKA_UI_DEMO_NETWORK": network,
    }
    command = [
        "docker",
        "compose",
        "-p",
        project,
        "--env-file",
        str(ROOT / "docker/.env.example"),
        "-f",
        str(COMPOSE),
        "--profile",
        "kafka-ui",
    ]
    if args.action == "start":
        check_demo(session, network)
        check_port(args.port, containers)
        subprocess.run(
            [*command, "up", "-d", "--no-deps", "--no-build", "--wait", "--wait-timeout", "120", "kafka-ui"],
            env=env,
            check=True,
        )
        print(f"Kafka UI: http://127.0.0.1:{args.port} (read-only; P9 project {session['project']})")
    elif args.action == "stop":
        subprocess.run([*command, "stop", "kafka-ui"], env=env, check=True)
        print("Stopped only Kafka UI; P9 broker, consumer, offsets and volumes retained.")
    else:
        subprocess.run([*command, "ps", "--all"], env=env, check=True)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError) as error:
        raise SystemExit(str(error)) from error
