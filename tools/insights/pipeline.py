"""Finite pipeline stages for Airflow or local execution. One writer, immutable revisions."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from dashboard.trino import trino_url

STAGES = ("readiness", "features", "train", "evaluate", "score", "publish", "verify")


def run(stage, root):
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    readiness = root / "readiness.json"
    state = root / "paths.json"

    def command(module, *args):
        subprocess.run(
            [sys.executable, "-m", "tools.insights." + module, *map(str, args)],
            check=True,
            env=dict(os.environ, OMP_NUM_THREADS="2", OPENBLAS_NUM_THREADS="2"),
        )

    if stage == "readiness":
        end = os.getenv("INSIGHTS_END")
        command("readiness", "--output", readiness, *(["--end", end] if end else []))
    elif stage == "features":
        command("features", "--readiness", readiness, "--output", root / "features")
        from tools.insights.features import VERSION, export_sql

        report = json.loads(readiness.read_text())
        fingerprint = hashlib.sha256(
            (json.dumps(report["source_snapshots"], sort_keys=True) + export_sql(report) + VERSION).encode()
        ).hexdigest()
        sources = sorted(Path("tools/insights").glob("*.py")) + [Path("tools/insights/requirements.lock")]
        code = hashlib.sha256(b"".join(p.read_bytes() for p in sources)).hexdigest()[:16]
        paths = dict(
            features=str(root / "features" / fingerprint), models=str(root / "models" / (fingerprint[:16] + "-" + code))
        )
        temporary = state.with_suffix(".tmp")
        temporary.write_text(json.dumps(paths, indent=2) + "\n")
        temporary.replace(state)
    else:
        paths = json.loads(state.read_text())
        if stage in ("train", "evaluate", "score"):
            command("models", "--features", paths["features"], "--output", paths["models"], "--phase", stage)
        elif stage == "publish":
            command(
                "publish",
                "--features",
                paths["features"],
                "--models",
                paths["models"],
                "--url",
                trino_url(),
            )
        elif stage == "verify":
            from dashboard.trino import Trino
            from tools.insights.readiness import snapshots

            report = json.loads(readiness.read_text())
            q = Trino(user="ml_readiness_observer")
            if snapshots(q) != report["source_snapshots"]:
                raise ValueError("Source snapshot changed during pipeline")
            published = json.loads((Path(paths["models"]) / "published.json").read_text())
            actual = q.query("SELECT run_id,source_matches FROM lakehouse.serving.v_insights_runs WHERE is_active")
            if len(actual) != 1 or actual[0]["run_id"] != published["run_id"] or not actual[0]["source_matches"]:
                raise ValueError("Active serving run verification failed")
            # About 240 MB per input, and a scheduled run adds one every night. Models and published results stay.
            for old in Path(paths["features"]).parent.iterdir():
                if old.name != Path(paths["features"]).name:
                    shutil.rmtree(old)
    print(json.dumps(dict(stage=stage, status="success")))


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--stage", choices=(*STAGES, "all"), default="all")
    parser.add_argument("--root", type=Path, default=Path(".insights-local/pipeline/current"))
    args = parser.parse_args()
    for stage in STAGES if args.stage == "all" else (args.stage,):
        run(stage, args.root)


if __name__ == "__main__":
    main()
