"""Launch P8's read-only baseline reconciliation using the existing local env."""

import argparse
import os
import subprocess

from tools.cdc.connector import ROOT, local_env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["reconcile"])
    parser.parse_args()
    values = local_env()
    env = os.environ.copy()
    for name in ("CORE_DB", "CORE_USER", "CORE_PASSWORD"):
        env[name] = values[name]
    evidence = ROOT / "artifacts/p8"
    evidence.mkdir(parents=True, exist_ok=True)
    command = [
        "docker",
        "compose",
        "--env-file",
        str(ROOT / "docker/.env"),
        "-f",
        str(ROOT / "docker/docker-compose.yml"),
        "--profile",
        "streaming",
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "--user",
        "1000:1000",
        "-e",
        "CORE_DB",
        "-e",
        "CORE_USER",
        "-e",
        "CORE_PASSWORD",
        "-v",
        str(evidence) + ":/evidence",
        "payment-txn-stream",
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[1]",
        "--driver-memory",
        "768m",
        "--conf",
        "spark.jars.ivy=/tmp/p8-ivy",
        "/opt/project/tools/cdc/baseline_reconcile_job.py",
    ]
    subprocess.run(command, env=env, cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
