"""Exercise firing and resolved delivery against the dedicated monitoring fixture."""

from __future__ import annotations

import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path

from tools.monitoring.probes import read_http

NAMES = {"SourceProbeFailed", "CDCPipelineStale", "BatchCoverageIncomplete"}


def now():
    return datetime.now(UTC)


def set_fault(state, fault):
    stamp = now()
    temp = state.with_suffix(".tmp")
    temp.write_text(json.dumps({"fault": fault, "stopped_at": stamp.isoformat()}))
    temp.replace(state)
    return stamp


def events():
    return json.loads(read_http("http://127.0.0.1:19091/alerts"))


def poll(test, timeout=300):  # the slowest rule waits 2 minutes to fire, the others 2 minutes to resolve
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = test()
            if result:
                return result
        except (OSError, ValueError):
            pass
        time.sleep(3)
    raise TimeoutError("Monitoring fixture condition did not occur")


def observations(status, after):
    found = {}
    for item in events():
        name = item["alertname"]
        if name in NAMES and item["status"] == status and datetime.fromisoformat(item["received_at"]) >= after:
            if name == "SourceProbeFailed" and item.get("target") != "minio":
                continue
            found.setdefault(name, item)
    return found if set(found) == NAMES else None


def run(state, output):
    set_fault(state, False)

    # Confirm all independently healthy fixture observations before changing state.
    def healthy():
        body = read_http("http://127.0.0.1:19091/metrics").decode()
        return (
            'mp_data_status{source="cdc",state="fresh"} 1' in body
            and "mp_batch_missing_days 0" in body
            and 'mp_target_up{target="minio"} 1' in body
        )

    poll(healthy)
    assert not any(item["alertname"] in NAMES and item["status"] == "firing" for item in events())
    injected = set_fault(state, True)
    firing = poll(lambda: observations("firing", injected))
    restored = set_fault(state, False)
    resolved = poll(lambda: observations("resolved", restored))
    assert healthy()
    report = {
        "injected_at": injected.isoformat(),
        "cleared_at": restored.isoformat(),
        "alerts": {
            name: {
                "fired_at": firing[name]["received_at"],
                "resolved_at": resolved[name]["received_at"],
                "detection_seconds": round(
                    (datetime.fromisoformat(firing[name]["received_at"]) - injected).total_seconds(), 2
                ),
                "resolution_seconds": round(
                    (datetime.fromisoformat(resolved[name]["received_at"]) - restored).total_seconds(), 2
                ),
            }
            for name in sorted(NAMES)
        },
    }
    output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run(args.state, args.output)
