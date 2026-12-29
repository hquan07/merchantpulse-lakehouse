"""P1-B sandbox. Capture a single MVCC statement, then let the producer continue."""

import argparse
import json
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from tools.cdc.realtime import generate, provision, serving, verified
from tools.cdc.realtime_service import atomic, lock
from tools.cdc.sandbox import canonical_row, capacity


def capture(d):
    # statement_timestamp is a conservative lower bound on snapshot acquisition.
    raw = d.pg("""SELECT json_build_object('cutoff',statement_timestamp(),
      'snapshot',pg_current_snapshot()::text,'rows',coalesce(json_agg(t),'[]'))
      FROM (SELECT * FROM core.payment_txn ORDER BY txn_id LIMIT 501) t""")
    snap = json.loads(raw, parse_float=Decimal)
    if len(snap["rows"]) > 500:
        raise ValueError("Source snapshot exceeds sandbox budget")
    snap["rows"] = [canonical_row(row) for row in snap["rows"]]
    atomic(d.out / "live-source.json", snap)
    return snap


def require_sandbox(d):
    if not d.s["project"].startswith("merchantpulse_p9_demo_p1blive"):
        raise ValueError("Use a dedicated p1blive sandbox")
    if not d.s["initialized"]:
        raise ValueError("Start the isolated P9 session first")


def sample_backlog(d, samples):
    if not 1 <= samples <= 120:
        raise ValueError("Choose 1..120 backlog samples")
    for _ in range(samples):
        end = d.end()
        logs = d.dc("logs", "--no-color", "--tail", "500", "consumer")
        offsets = [
            json.loads(line.split("P8_PROGRESS ", 1)[1])["sources"][0]["endOffset"]
            for line in logs.splitlines()
            if "P8_PROGRESS " in line
        ]
        # A new empty-source sandbox starts at zero until the first progress event.
        reported = offsets[-1]["cdc.core.payment_txn"]["0"] if offsets else 0
        print(
            json.dumps(dict(at=datetime.now(UTC).isoformat(), end=end, reported=reported, lag=end - reported)),
            flush=True,
        )
        time.sleep(7)


def run(d, cycles, prefix):
    require_sandbox(d)
    if not 1 <= cycles <= 16:
        raise ValueError("Use 1..16 cycles")
    with lock(d.out / "p1b-source.lock", True):
        for index in range(cycles):
            capacity()
            started = datetime.now(UTC)
            result = generate(d, f"{prefix}_{index}", 5 if index < cycles // 2 else 10)
            after = datetime.now(UTC)
            snap = capture(d)
            print(
                json.dumps(
                    dict(
                        before=started.isoformat(),
                        after=after.isoformat(),
                        cutoff=snap["cutoff"],
                        count=len(snap["rows"]),
                        inserted=result["inserted"],
                        retry=result["retry"],
                    )
                ),
                flush=True,
            )
            if index + 1 < cycles:
                time.sleep(20)
        for _ in range(6):
            time.sleep(10)
            capture(d)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    parser.add_argument("--cycles", type=int, default=8)
    parser.add_argument("--prefix")
    parser.add_argument(
        "--action", choices=["prepare", "worker", "observe", "produce", "stop-worker", "backlog"], default="produce"
    )
    args = parser.parse_args()
    demo = verified(args.session)
    require_sandbox(demo)
    if args.action == "prepare":
        if demo.pg("SELECT count(*) FROM core.payment_txn") != "0":
            raise ValueError("Prepare only a new empty source")
        provision(demo)
        path = demo.out / "p10-contract.json"
        if not path.exists():
            atomic(path, dict(cutover_at=datetime.now(UTC).isoformat()))
        serving(demo, 28485)
    elif args.action == "worker":
        stop = demo.out / "live-stop"
        if stop.exists():
            stop.rename(demo.out / f"live-stop-{time.time_ns()}")
        demo.spark("verified", "tools/cdc/live_snapshot_job.py")
    elif args.action == "stop-worker":
        (demo.out / "live-stop").touch()
    elif args.action == "backlog":
        sample_backlog(demo, args.cycles)
    elif args.action == "observe":
        with lock(demo.out / "p1b-source.lock", True):
            while not (demo.out / "live-stop").exists():
                capacity()
                capture(demo)
                time.sleep(10)
    elif args.prefix:
        run(demo, args.cycles, args.prefix)
    else:
        parser.error("--prefix is required for produce")
