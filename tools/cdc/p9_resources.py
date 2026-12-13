"""Sample Docker working-set metrics and host capacity until SIGINT/SIGTERM."""

import argparse
import datetime as dt
import json
import signal
import subprocess
import time
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--output", type=Path, required=True)
parser.add_argument("--project", required=True)
args = parser.parse_args()
args.output.parent.mkdir(parents=True, exist_ok=True)
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)
with args.output.open("x") as out:
    while running:
        result = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"], capture_output=True, text=True
        )
        sample = {
            "utc": dt.datetime.now(dt.UTC).isoformat(),
            "meminfo": Path("/proc/meminfo").read_text(),
            "containers": [json.loads(line) for line in result.stdout.splitlines() if line],
            "project": args.project,
            "exit_code": result.returncode,
        }
        out.write(json.dumps(sample) + "\n")
        out.flush()
        for _ in range(5):
            if not running:
                break
            time.sleep(1)
