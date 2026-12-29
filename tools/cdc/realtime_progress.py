"""Bounded incremental audit for the retained isolated periodic session.

Audit every new Kafka/Bronze byte and changed source/Silver row, plus the active
hour. A sealed prior proof owns the historical prefix; full P9 trace remains the
explicit historical reconciliation tool. No consumer group or offset is changed.
"""

import datetime as dt
import hashlib
import json
import time
from decimal import Decimal

from code_etl.streaming.contract import TOPIC, digest, parse_event
from tools.cdc.sandbox import canonical_row, save

LIMIT = 500


def trace(d):
    prior = json.loads((d.out / "progress-proof.json").read_text())
    assert prior["passed"] and prior["lag"] == 0 and prior["session_token"] == d.s["token"]
    assert prior["cutover_sha256"] == digest(json.loads((d.out / "cutover.json").read_text()))
    begin, end = prior["kafka_end"], d.end()
    assert 0 <= end - begin <= LIMIT, "Audit delta exceeds bound; run full P9 trace, never skip offsets"
    start = (dt.datetime.now(dt.UTC) - dt.timedelta(hours=1)).isoformat()
    save(d.out / "periodic-audit-request.json", {"begin": begin, "end": end, "start": start})
    d.spark("periodic-audit", "tools/cdc/realtime_inspect_job.py")
    report = json.loads((d.out / "periodic-audit.json").read_text())
    assert report["checkpoint"]["query_id"] == prior["checkpoint"]["query_id"], "Checkpoint identity changed"
    assert report["checkpoint"]["end_offset"] == end, "Sink has not committed broker end"
    assert report["bronze_count"] == report["bronze_offsets"] == end, "Bronze offset gap/duplicate"
    assert not report["poison_count"], "Bronze contains parse errors"
    raw = (
        d.kafka(
            "kafka-console-consumer.sh",
            "--topic",
            TOPIC,
            "--partition",
            "0",
            "--offset",
            str(begin),
            "--max-messages",
            str(end - begin),
            "--timeout-ms",
            "15000",
            "--property",
            "print.offset=true",
            "--property",
            "print.key=true",
        )
        if end > begin
        else ""
    )
    latest = {}
    bronze = report["bronze"]
    assert len(bronze) == end - begin
    for position, (line, row) in enumerate(zip(raw.splitlines(), bronze, strict=True), begin):
        offset, key, value = line.split("\t", 2)
        value = None if value == "null" else value
        assert row["offset"] == position == int(offset.removeprefix("Offset:"))
        assert row["key_sha256"] == hashlib.sha256(key.encode()).hexdigest()
        assert row["value_sha256"] == (hashlib.sha256(value.encode()).hexdigest() if value else None)
        event = parse_event(key, value, "core_db")
        assert not event["parse_error"], event
        if event["op"] != "tombstone":
            latest[event["txn_id"]] = event
    ids = ["'" + value.replace("'", "''") + "'" for value in report["delta_ids"]]
    clause = "txn_id IN (" + ",".join(ids) + ")" if ids else "false"
    source = json.loads(
        d.pg("SELECT coalesce(json_agg(t),'[]') FROM (SELECT * FROM core.payment_txn WHERE " + clause + ") t"),
        parse_float=Decimal,
    )
    expected = {key: canonical_row(row) for key, row in latest.items() if row["op"] != "d"}
    assert expected == {row["txn_id"]: canonical_row(row) for row in source}
    assert expected == {row["txn_id"]: canonical_row(row) for row in report["changed_silver"]}
    recent = json.loads(
        d.pg(
            f"SELECT coalesce(json_agg(t),'[]') FROM (SELECT * FROM core.payment_txn "
            f"WHERE event_time>=timestamptz '{start}' ORDER BY txn_id LIMIT {LIMIT + 1}) t"
        ),
        parse_float=Decimal,
    )
    assert len(recent) <= LIMIT and len(report["recent_silver"]) <= LIMIT, "Active hour exceeds memory bound"
    assert {row["txn_id"]: canonical_row(row) for row in recent} == {
        row["txn_id"]: canonical_row(row) for row in report["recent_silver"]
    }
    assert int(d.pg("SELECT count(*) FROM core.payment_txn")) == report["silver_count"]
    report.update(passed=True, lag=0, kafka_end=end, audit_begin=begin, audit_scope="delta_and_active_hour")
    save(d.out / "periodic-audit.json", report)
    return report


def wait_trace(d):
    for _ in range(5):
        try:
            return trace(d)
        except AssertionError:
            time.sleep(5)
    raise RuntimeError("Bounded audit did not reconcile; preserve all CDC state and inspect evidence")
