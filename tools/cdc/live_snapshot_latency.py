"""Summarize measured stages for synthetic source markers in the P1-B sandbox."""

import argparse
import json
import math
from datetime import UTC, datetime
from pathlib import Path


def stamp(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (result.replace(tzinfo=UTC) if result.tzinfo is None else result).astimezone(UTC).timestamp()


def distribution(values):
    ordered = sorted(values)
    if not ordered:
        return dict(samples=0, p50=None, p95=None, p99=None)
    return dict(
        samples=len(ordered),
        **{
            name: round(ordered[max(0, math.ceil(len(ordered) * q) - 1)], 4)
            for name, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99))
        },
    )


def summarize(acceptance, inspection):
    if not acceptance["source_markers"] or not any(m["ids"] for m in acceptance["source_markers"]):
        raise ValueError("At least one explicit source marker is required")
    inserts = {row["txn_id"]: row for row in inspection["stages"] if row["op"] == "c"}
    samples, missing = [], []
    publications = sorted(acceptance["publications"], key=lambda r: r["prefix_end_offset"])
    for marker in acceptance["source_markers"]:
        for key in marker["ids"]:
            event = inserts.get(key)
            receipt = next((r for r in publications if event and r["prefix_end_offset"] > event["offset"]), None)
            if receipt is None:
                missing.append(key)
                continue
            source_before = stamp(marker["before_commit_proxy"])
            source_after = stamp(marker["after_commit_proxy"])
            serving = stamp(receipt["serving_committed_at"])
            samples.append(
                dict(
                    offset=event["offset"],
                    cycle=marker["cycle"],
                    invocation_to_serving_upper_seconds=serving - source_before,
                    invocation_to_serving_lower_seconds=max(0, serving - source_after),
                    commit_bracket_width_seconds=source_after - source_before,
                    debezium_to_kafka_seconds=stamp(event["kafka_timestamp"]) - event["source_ts_ms"] / 1000,
                    kafka_to_bronze_seconds=stamp(event["ingest_time"]) - stamp(event["kafka_timestamp"]),
                )
            )
    elapsed = stamp(acceptance["source_markers"][-1]["after_commit_proxy"]) - stamp(
        acceptance["source_markers"][0]["before_commit_proxy"]
    )
    return dict(
        marker_count=len(samples) + len(missing),
        observed=len(samples),
        unseen=len(missing),
        unseen_fraction=len(missing) / (len(samples) + len(missing)),
        source_insert_rows=sum(m["inserted"] for m in acceptance["source_markers"]),
        source_interval_seconds=round(elapsed, 3),
        source_average_insert_tps=round(sum(m["inserted"] for m in acceptance["source_markers"]) / elapsed, 4),
        distributions_seconds={
            name: distribution([s[name] for s in samples])
            for name in (
                "invocation_to_serving_upper_seconds",
                "invocation_to_serving_lower_seconds",
                "commit_bracket_width_seconds",
                "debezium_to_kafka_seconds",
                "kafka_to_bronze_seconds",
            )
        },
        publication_ms=distribution([p["publication_ms"] for p in publications]),
        unmeasured=["real_source_commit_instant", "bronze_commit_instant", "API_visibility", "browser_visibility"],
        clock_assumption=(
            "Source, Kafka, Spark and host use the same Docker host clock; no external clock skew measured."
        ),
        samples=samples,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args()
    folder = args.evidence_dir
    result = summarize(
        json.loads((folder / "p1b-acceptance.json").read_text()),
        json.loads((folder / "p1b-inspection.json").read_text()),
    )
    (folder / "p1b-latency.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k != "samples"}))
