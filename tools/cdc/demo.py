"""Operate a retained, port-free CDC demo: init, start, probe, trace, restart, replay, stop, reset."""

import argparse
import datetime as dt
import json
from pathlib import Path

from tools.cdc.sandbox import ROOT, SERVICES, Demo, initialize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=[
            "init",
            "start",
            "resume-bootstrap",
            "status",
            "wal",
            "probe",
            "trace",
            "restart",
            "replay",
            "stop",
            "reset",
        ],
    )
    parser.add_argument("--session", type=Path, default=ROOT / "artifacts/p9/demo/session.json")
    parser.add_argument("--project")
    parser.add_argument("--images", type=Path, help="JSON spark/minio/mc image overrides for isolated cold builds")
    parser.add_argument("--id", default="P9_DEMO_001")
    parser.add_argument("--service", choices=sorted(SERVICES))
    parser.add_argument("--destroy-test-data")
    args = parser.parse_args()
    if args.action == "init":
        initialize(
            args.session.resolve(),
            args.project or "merchantpulse_p9_demo_" + dt.datetime.now(dt.UTC).strftime("%Y%m%d%H%M%S"),
            json.loads(args.images.read_text()) if args.images else None,
        )
        return
    demo = Demo(args.session)
    if args.action == "resume-bootstrap":
        if demo.s.get("initialized"):
            raise RuntimeError("Bootstrap already complete; use start")
        demo.start(resume_bootstrap=True)
    elif args.action == "probe":
        demo.probe(args.id)
    elif args.action == "restart":
        demo.restart(args.service)
    elif args.action == "reset":
        demo.reset(args.destroy_test_data)
    elif args.action == "trace":
        demo.wait_trace()
    else:
        getattr(demo, args.action)()


if __name__ == "__main__":
    main()
