"""Run one bounded offline Spark trial, requiring a passing prior scale."""

import argparse
import json
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from statistics import median

SCALES = (1, 10, 50, 100)
GIB = 2**30
IMAGE = "merchant-spark:3.5.10-py311"


def available():
    return (
        int(next(x for x in Path("/proc/meminfo").read_text().splitlines() if x.startswith("MemAvailable:")).split()[1])
        * 1024
    )


def budget(millions):
    # Allow 512 bytes/row for live data, 3 snapshots, retry and shuffle (6 copies).
    return 20 * GIB + millions * 1_000_000 * 512 * 6


def check(millions, output):
    if millions not in SCALES:
        raise ValueError("Unsupported scale")
    if millions != 1:
        prev = SCALES[SCALES.index(millions) - 1]
        report = json.loads((output / f"spark-{prev}m.json").read_text())
        if report["rows"] != prev * 1_000_000 or not report["passed"] or report["peak_bytes"] > 0.9 * 3 * GIB:
            raise ValueError("Previous scale failed or too close to memory limit")
    if available() < 6 * GIB or shutil.disk_usage(".").free < budget(millions):
        raise ValueError("Insufficient headroom")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("millions", type=int, choices=SCALES)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    check(args.millions, args.output)
    args.output.mkdir(parents=True, exist_ok=True)
    target = args.output / f"spark-{args.millions}m.json"
    if target.exists():
        raise FileExistsError(target)
    name = "mp-p2c-" + uuid.uuid4().hex[:12]
    script = Path(__file__).with_name("spark_trial.py").resolve()
    image = subprocess.check_output(["docker", "image", "inspect", IMAGE, "--format", "{{.Id}}"], text=True).strip()
    command = [
        "docker",
        "run",
        "--rm",
        "--name",
        name,
        "--network",
        "none",
        "--hostname",
        "localhost",
        "-e",
        "SPARK_LOCAL_IP=127.0.0.1",
        "--cpus",
        "2",
        "--memory",
        "3g",
        "--memory-swap",
        "3g",
        "-v",
        f"{script}:/tmp/trial.py:ro",
        "--entrypoint",
        "/opt/spark/bin/spark-submit",
        image,
        "--master",
        "local[2]",
        "--driver-memory",
        "1152m",
        "/tmp/trial.py",
        str(args.millions * 1_000_000),
    ]
    started = time.monotonic()
    peak = 0
    with (args.output / f"{name}.log").open("x+") as log:
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        try:
            while proc.poll() is None:
                if time.monotonic() - started > 900 or available() < 3 * GIB or shutil.disk_usage(".").free < 20 * GIB:
                    raise RuntimeError("Host resource or time limit")
                sample = subprocess.run(
                    ["docker", "exec", name, "cat", "/sys/fs/cgroup/memory.peak"],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                if sample.stdout.strip().isdigit():
                    peak = max(peak, int(sample.stdout))
                time.sleep(2)
        finally:
            if proc.poll() is None:
                subprocess.run(["docker", "stop", "-t", "5", name], check=False)
                proc.wait(timeout=20)
        log.seek(0)
        lines = log.readlines()
        if proc.returncode or not peak:
            raise RuntimeError(f"Trial failed or missing memory. See {log.name}")
        result = json.loads(next(line[7:] for line in lines if line.startswith("RESULT ")))
    result.update(
        passed=True,
        peak_bytes=peak,
        image=image,
        elapsed_s=round(time.monotonic() - started, 2),
        disk_budget_bytes=budget(args.millions),
    )
    result["summary"] = {
        key: dict(first=v[0], warm_median=median(v[1:]), minimum=min(v), maximum=max(v), samples=len(v))
        for key, v in result["times_ms"].items()
    }
    with target.open("x") as out:
        json.dump(result, out, indent=2)
        out.write("\n")
    print(target, peak)


if __name__ == "__main__":
    main()
