"""Finite isolated experiment comparing paused P10 publication with an active source."""

import argparse
import json
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

from tools.cdc.p9_demo import save
from tools.cdc.p10_demo import _publish, generate, provision, verified


def run(path):
    d = verified(path)
    if d.pg("SELECT count(*) FROM core.payment_txn") != "0":
        raise ValueError("Acceptance needs a new empty isolated session")
    provision(d)
    cutover_at = datetime.now(UTC).isoformat()
    save(d.out / "p10-contract.json", {"cutover_at": cutover_at})
    evidence = dict(started_at=cutover_at, experimental=True)
    started = time.monotonic()
    generated = generate(d, "p1b_baseline", 5)
    proof = _publish(d)
    evidence["baseline"] = dict(
        rows=generated["inserted"],
        publication_seconds=round(time.monotonic() - started, 3),
        kafka_end=proof["kafka_end"],
        source_paused_for_audit=True,
    )
    d.dc("stop", "--timeout", "60", "consumer")
    cfg = json.loads((d.out / "consumer.json").read_text())
    cfg.update(experimental_publish=True, experimental_cutover_at=cutover_at)
    save(d.out / "consumer.json", cfg)
    d.dc("up", "-d", "--no-deps", "consumer")
    markers, failures = [], []
    cancelled = threading.Event()

    def produce():
        try:
            for cycle in range(6):
                if cancelled.is_set():
                    break
                before = datetime.now(UTC).isoformat()
                result = generate(d, f"p1b_active_{cycle}", 5 if cycle < 3 else 10)
                markers.append(
                    dict(
                        cycle=cycle,
                        before_commit_proxy=before,
                        after_commit_proxy=datetime.now(UTC).isoformat(),
                        **result,
                    )
                )
                save(d.out / "p1b-source-markers.json", markers)
                if cycle == 1:
                    txn = markers[0]["ids"][0]
                    # Mutations affect an owned generated row only; insert limits stay enforced.
                    d.pg(
                        f"UPDATE core.payment_txn SET amount=123.45,status='FAILED',"
                        f"event_time=now()-interval '12 minutes' WHERE txn_id='{txn}'"
                    )
                if cycle == 2:
                    txn = markers[0]["ids"][1]
                    d.pg(f"DELETE FROM core.payment_txn WHERE txn_id='{txn}'")
                if cycle < 5:
                    cancelled.wait(11)
        except Exception as exc:
            failures.append(str(exc))

    worker = threading.Thread(target=produce)
    worker.start()
    receipts = []
    deadline = time.monotonic() + 300
    try:
        while time.monotonic() < deadline:
            logs = d.dc("logs", "--no-color", "consumer")
            receipts = [
                json.loads(line.split("P1B_PUBLICATION ", 1)[1])
                for line in logs.splitlines()
                if "P1B_PUBLICATION " in line
            ]
            if not worker.is_alive() and receipts and receipts[-1]["prefix_end_offset"] == d.end():
                break
            if failures:
                raise RuntimeError(failures)
            time.sleep(3)
    finally:
        cancelled.set()
        worker.join(timeout=20)
    if failures:
        raise RuntimeError(failures)
    if worker.is_alive():
        raise RuntimeError("Producer did not finish within bounded experiment")
    if not receipts or receipts[-1]["prefix_end_offset"] != d.end():
        raise RuntimeError("Continuous publication did not reach source end; inspect consumer logs")
    assert d.pg("SELECT paused FROM p10.session_guard") == "f"
    assert any(receipt["serving_committed_at"] < markers[-1]["after_commit_proxy"] for receipt in receipts)
    d.wait_trace()
    assert receipts[-1]["prefix_rows"] == int(d.pg("SELECT count(*) FROM core.payment_txn"))
    evidence.update(
        passed=True,
        source_was_unpaused=True,
        source_markers=markers,
        publications=receipts,
        source_rows=receipts[-1]["prefix_rows"],
        final_kafka_end=d.end(),
        note="Bounded reference aggregation; experimental table. Source proxy times bracket generator invocation.",
    )
    save(d.out / "p1b-acceptance.json", evidence)
    print(json.dumps(evidence, default=str), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    args = parser.parse_args()
    run(args.session)
