"""Observe retained baseline with a separate 2 GiB batch driver, never in the 512 MiB master."""

import argparse
import json
import subprocess
import time

from tools.cdc.sandbox import ROOT, capacity, run, save

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--project", default="merchantpulse_lakehouse")
args = parser.parse_args()
capacity()
containers = json.loads(run(["docker", "inspect", args.project + "-spark-master-1"]))
master = containers[0]
batch_image = master["Config"]["Image"]
assert master["Config"]["Labels"]["com.docker.compose.project"] == args.project
networks = list(master["NetworkSettings"]["Networks"])
assert len(networks) == 1 and networks[0].startswith(args.project + "_")
for service in ("kafka-cdc", "connect-cdc", "payment-txn-stream"):
    check = subprocess.run(["docker", "inspect", args.project + "-" + service + "-1"], capture_output=True, text=True)
    if check.returncode == 0:
        assert not json.loads(check.stdout)[0]["State"]["Running"], "Baseline streaming must be stopped"
env = dict(item.split("=", 1) for item in master["Config"]["Env"])
command = [
    "docker",
    "run",
    "--rm",
    "--memory",
    "2048m",
    "--network",
    networks[0],
    "--label",
    "merchantpulse.p9.observation=read-only",
]
for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"):
    command += ["-e", key + "=" + env[key]]
command += [
    "-v",
    str(ROOT) + ":/opt/project:ro",
    "-v",
    str(ROOT / "docker/spark/conf") + ":/opt/spark/conf:ro",
    "--entrypoint",
    "/opt/spark/bin/spark-submit",
    batch_image,
    "--master",
    "local[1]",
    "--driver-memory",
    "768m",
    "/opt/project/tools/cdc/baseline_snapshot_job.py",
    "/tmp/report.json",
]
out = ROOT / "artifacts/p9"
out.mkdir(parents=True, exist_ok=True)
log = out / f"baseline-batch-{time.time_ns()}.log"
with log.open("w") as handle:
    result = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT)
assert result.returncode == 0, f"Inspect {log}"
report = json.loads(
    next(line.removeprefix("P9_BASELINE ") for line in log.read_text().splitlines() if line.startswith("P9_BASELINE "))
)
report.update(project=args.project, image=batch_image, log=str(log))
target = out / f"baseline-batch-{time.time_ns()}.json"
save(target, report)
print(json.dumps({"passed": report["passed"], "evidence": str(target), "silver": report["silver"]}), flush=True)
