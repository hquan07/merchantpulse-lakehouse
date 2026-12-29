"""Summarize insert-only milestones for a new, finite live sandbox."""

import argparse
import json
from decimal import Decimal
from pathlib import Path

from data_generator.realtime import sample
from tools.cdc.live_snapshot_latency import distribution, stamp


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def summarize(folder, prefix):
    markers = lines(folder / "source.log")
    observations = lines(folder / "browser.jsonl")
    backlog = lines(folder / "backlog.jsonl")
    receipts = [
        json.loads(line.removeprefix("P1B_VERIFIED "))
        for path in sorted((folder / "p9/live").glob("verified-*.log"))
        for line in path.read_text().splitlines()
        if line.startswith("P1B_VERIFIED ")
    ]
    expected = Decimal("0.00")
    running = 0
    amounts = {}
    for index, marker in enumerate(markers):
        running += marker["inserted"]
        if marker["retry"] or marker["count"] != running:
            raise ValueError("Require a fresh insert-only sandbox")
        expected += sum(sample(f"{prefix}_{index}", i)[0] for i in range(marker["inserted"]))
        amounts[running] = expected
    for receipt in receipts:
        window = next(r for r in receipt["windows"] if r["window_minutes"] == "15")
        count = int(window["transaction_count"])
        if count != receipt["source_count"] or Decimal(window["amount_total"]) != amounts[count]:
            raise ValueError("Unexpected marker delta or window expiration")
    stats = {}
    for stage in ("api", "browser"):
        successful = [item for item in observations if item["stage"] == stage and item["status"] in ("fresh", "Mới")]
        elapsed = []
        exact = 0
        unseen = 0
        for marker in markers:
            seen = next((item for item in successful if int(item["count"]) >= marker["count"]), None)
            if not seen:
                unseen += marker["inserted"]
                continue
            exact += int(int(seen["count"]) == marker["count"])
            elapsed.append(stamp(seen["at"]) - stamp(marker["before"]))
        stats[stage] = dict(upper_seconds=distribution(elapsed), exact_counts=exact, unseen_rows=unseen)
    return dict(
        markers=markers,
        receipts=receipts,
        observations=observations,
        rows=running,
        amount=str(expected),
        latency_by_generator_call=stats,
        throughput_rows_per_second=round(running / (stamp(markers[-1]["after"]) - stamp(markers[0]["before"])), 4),
        backlog=backlog,
        peak_sampled_lag=max(r["lag"] for r in backlog),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = summarize(args.folder, args.prefix)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(result["latency_by_generator_call"])
