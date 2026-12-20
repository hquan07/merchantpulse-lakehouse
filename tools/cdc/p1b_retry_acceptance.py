"""Exercise a crash after experimental publication before checkpoint acknowledgement."""

import argparse
import json
import time
from pathlib import Path

from tools.cdc.p9_demo import run, save
from tools.cdc.p10_demo import generate, verified


def publications(logs):
    return [
        json.loads(line.split("P1B_PUBLICATION ", 1)[1]) for line in logs.splitlines() if "P1B_PUBLICATION " in line
    ]


def main(path, scenario="retry"):
    failpoint = "after_experimental" if scenario == "retry" else "after_experimental_cutoff"
    run_id = "p1b_" + scenario
    d = verified(path)
    cfg = json.loads((d.out / "consumer.json").read_text())
    assert cfg.get("experimental_publish") and cfg["isolated_test"]
    d.dc("stop", "--timeout", "60", "consumer")
    overlay = d.out / "p1b-failure-compose.json"
    save(overlay, {"services": {"consumer": {"environment": {"P8_TEST_FAILPOINT": failpoint}}}})
    run([*d.base[:-2], "-f", str(overlay), "--profile", "streaming", "up", "-d", "--no-deps", "consumer"])
    generated = generate(d, run_id, 5)
    assert generated["inserted"] == 5
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        logs = d.dc("logs", "--no-color", "consumer")
        if "P8 injected failure " + failpoint in logs and publications(logs):
            break
        time.sleep(3)
    else:
        raise RuntimeError("Failpoint did not fire after publication")
    before = publications(logs)[-1]
    (d.out / "p1b-failure.log").write_text(logs)
    d.dc("up", "-d", "--no-deps", "consumer")
    proof = d.wait_trace()
    after_logs = d.dc("logs", "--no-color", "consumer")
    after = publications(after_logs)[-1]
    assert before["prefix_end_offset"] == after["prefix_end_offset"] == proof["kafka_end"]
    assert before["prefix_rows"] == after["prefix_rows"] == len(proof["source"])
    assert before["batch_id"] == after["batch_id"]
    if scenario == "cutoff_retry":
        assert before["prefix_observed_at"] == after["prefix_observed_at"]
        assert before["windows"] == after["windows"]
    else:
        assert before["windows"][-1] == after["windows"][-1]
    assert generate(d, run_id, 5)["inserted"] == 0
    save(
        d.out / f"p1b-{scenario}.json",
        dict(
            passed=True,
            batch_id=after["batch_id"],
            prefix_end=proof["kafka_end"],
            rows=after["prefix_rows"],
            same_batch_reexecuted=True,
            no_duplicate_bronze=proof["raw_sha256_equal"],
            checkpoint=proof["checkpoint"],
            before=before,
            after=after,
        ),
    )
    print(json.dumps(dict(passed=True, rows=after["prefix_rows"], prefix_end=proof["kafka_end"])))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    parser.add_argument("--scenario", choices=["retry", "cutoff_retry"], default="cutoff_retry")
    args = parser.parse_args()
    main(args.session, args.scenario)
