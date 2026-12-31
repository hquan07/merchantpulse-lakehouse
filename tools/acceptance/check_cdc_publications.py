"""Check two consecutive P10 publications inside one stable 15-minute fixture window."""

import argparse
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path


def compare_silver(trace, rows, stamp):
    # Spark's trace serializes the UTC session timestamps without an offset.
    def event_time(event):
        value = datetime.fromisoformat(event["event_time"])
        return value if value.tzinfo else value.replace(tzinfo=UTC)

    silver = {event["txn_id"]: event for event in trace["silver"]}
    deleted = {event["txn_id"] for event in trace["bronze"] if event["op"] == "d"}
    markers = {event["txn_id"] for event in trace["bronze"] if event["op"] == "tombstone"}
    if deleted != markers or deleted.intersection(silver) or len(silver) != len(trace["silver"]):
        raise ValueError("Unexpected delete, tombstone or duplicate transaction")
    if silver["P10_REFUND"]["txn_type"] != "REFUND" or silver["P10_LATE"]["txn_type"] != "PAYMENT":
        raise ValueError("Missing P10 mutation fixture")
    if event_time(silver["P10_LATE"]) >= stamp - timedelta(hours=1):
        raise ValueError("Late payment is inside the longest window")
    for row in rows:
        start = stamp - timedelta(minutes=row["window_minutes"])
        events = [e for e in silver.values() if e["txn_type"] == "PAYMENT" and start <= event_time(e) < stamp]
        if (
            len(events) != row["transaction_count"]
            or sum(Decimal(e["amount"]) for e in events) != Decimal(row["amount_total"])
            or sum(e["status"] == "SUCCESS" for e in events) != row["success_count"]
            or sum(e["status"] == "FAILED" for e in events) != row["failed_count"]
        ):
            raise ValueError("Silver and projection differ")


def check(acceptance, trace, idle, first_browser, idle_browser):
    first = acceptance["progress"]
    if not (
        acceptance["generator_retry"]["retry"]
        and acceptance["generator_retry"]["inserted"] == 0
        and acceptance["invalid_and_pause_refused"]
        and acceptance["projection_retry_idempotent"]
    ):
        raise ValueError("Missing retry or pause evidence")
    rows = acceptance["projection_source_parity"]
    if sorted(row["window_minutes"] for row in rows) != [5, 15, 60]:
        raise ValueError("Expected one SQL comparison per window")
    expected = next(row for row in rows if row["window_minutes"] == 15)
    metrics = {key: value for key, value in expected.items() if key != "window_minutes"}
    ops = Counter(row["op"] for row in trace["bronze"])
    if not (trace["passed"] and trace["raw_sha256_equal"] and {"c", "u", "d", "tombstone"} <= ops.keys()):
        raise ValueError("Incomplete CDC mutations")
    offsets = sorted(row["offset"] for row in trace["bronze"])
    if len(offsets) != first["kafka_end"] or any(n != offset for n, offset in enumerate(offsets)):
        raise ValueError("Missing or duplicate Bronze offset in fresh session")
    if trace["checkpoint"] != first["checkpoint"] or trace["kafka_end"] != first["kafka_end"]:
        raise ValueError("Trace and publication differ")
    for key in ("session_token", "cutover_at", "kafka_end", "checkpoint"):
        if first[key] != idle[key]:
            raise ValueError(f"Idle publication changed {key}")
    if datetime.fromisoformat(first["observed_at"]) >= datetime.fromisoformat(idle["observed_at"]):
        raise ValueError("Watermark did not advance")
    compare_silver(trace, rows, datetime.fromisoformat(first["observed_at"]))
    compare_silver(trace, [expected], datetime.fromisoformat(idle["observed_at"]))
    for proof, browser in ((first, first_browser), (idle, idle_browser)):
        snapshot = browser["snapshot"]
        if not proof["passed"] or proof["lag"] != 0 or proof["checkpoint"]["end_offset"] != proof["kafka_end"]:
            raise ValueError("Incomplete CDC progress")
        if not browser["passed"] or browser["errors"] or snapshot["status"] != "fresh":
            raise ValueError("Expected fresh browser evidence")
        if snapshot["window_minutes"] != 15 or snapshot["data"] != metrics:
            raise ValueError("Browser and SQL differ")
        for field, source in (("source_watermark_at", "observed_at"), ("cutover_at", "cutover_at")):
            if datetime.fromisoformat(snapshot[field]) != datetime.fromisoformat(proof[source]):
                raise ValueError(f"Browser and publication differ at {field}")
    return dict(
        operations=dict(ops),
        kafka_end=first["kafka_end"],
        lag=0,
        windows=rows,
        watermarks=[first["observed_at"], idle["observed_at"]],
        browser_window_minutes=15,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("acceptance", "trace", "idle", "first_browser", "idle_browser"):
        parser.add_argument(name, type=Path)
    print(json.dumps(check(**{k: json.loads(v.read_text()) for k, v in vars(parser.parse_args()).items()}), indent=2))
