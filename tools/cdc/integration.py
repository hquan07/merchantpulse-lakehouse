#!/usr/bin/env python3
"""Real PostgreSQL/Debezium/Kafka/Spark/Iceberg acceptance, isolated and retained.

No reset/down/volume deletion. An interrupted run keeps its session and evidence;
inspect manually or choose a new project with a separate evidence directory.
"""

import datetime as dt
import hashlib
import json
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path

from code_etl.streaming.contract import TOPIC, digest, parse_event
from tools.cdc.sandbox import SOURCE_PASSWORD, SOURCE_USER

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts/p8"
SESSION = OUT / "integration-session.json"
PROJECT = "merchantpulse_p8_it_" + dt.datetime.now(dt.UTC).strftime("%Y%m%d%H%M%S")


def compose(project, *extra):
    """Built from the project name each time: a saved session must keep working after these files move."""
    files = [part for name in ("integration.yml", *extra) for part in ("-f", str(ROOT / "tools/cdc" / name))]
    return ["docker", "compose", "-p", project, *files, "--profile", "streaming"]


BASE = compose(PROJECT)


def dc(*args, data=None):
    result = subprocess.run([*BASE, *args], input=data, capture_output=True, text=True, check=True)
    return result.stdout.strip()


def pg(sql):
    return dc(
        "exec", "-T", "pg", "psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", SOURCE_USER, "-d", "core_db", data=sql
    )


def offsets():
    return dc(
        "exec",
        "-T",
        "kafka-cdc",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "kafka-cdc:9092",
        "--topic",
        TOPIC,
    )


def wait_offsets(number):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if int(offsets().rsplit(":", 1)[1]) >= number:
            return
        time.sleep(1)
    raise TimeoutError("Debezium did not deliver expected offsets")


def api(path, body=None):
    args = ["exec", "-T", "connect", "curl", "-fsS", "http://localhost:8083/" + path]
    if body is not None:
        args += ["-H", "Content-Type: application/json", "-X", "POST", "--data-binary", "@-"]
    return json.loads(dc(*args, data=json.dumps(body) if body is not None else None))


def spark(label, script, *args, failpoint=None, expected=0):
    command = [*BASE, "run", "--rm", "-T", "--user", "1000:1000"]
    if failpoint:
        command += ["-e", "P8_TEST_FAILPOINT=" + failpoint]
    command += ["spark", "/opt/project/" + script, *args]
    log_path = OUT / (label + ".log")
    if log_path.exists():
        log_path.rename(log_path.with_name(label + "-" + str(time.time_ns()) + ".log"))
    with log_path.open("w") as log:
        result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
    assert (result.returncode == 0) == (expected == 0), f"{label} exit {result.returncode}; inspect preserved log"
    if expected:
        assert "P8 injected failure " + failpoint in (OUT / (label + ".log")).read_text()
    print(label + ": expected exit confirmed", flush=True)


def consume(label, **kw):
    spark(label, "code_etl/streaming/payment_txn.py", "--config", "/evidence/it-config.json", "--available-now", **kw)


def assert_stage(stage):
    spark("assert-" + stage, "tools/cdc/integration_fixture_job.py", stage)


def insert(txn_id, amount, refund=False):
    kind, original = ("REFUND", "'P8_A'") if refund else ("PAYMENT", "NULL")
    pg(f"""INSERT INTO core.payment_txn (txn_id,merchant_id,store_id,channel,txn_type,status,amount,
      original_txn_id,event_time) VALUES ('{txn_id}','P8_MERCHANT','P8_STORE','QR','{kind}','SUCCESS',
      {amount},{original},'2026-12-14T03:00:00Z');""")


def main():
    global PROJECT, BASE
    if SESSION.exists() and "--resume" not in sys.argv:
        raise SystemExit("Existing isolated test session: preserve it; inspect before any new run")
    if "--resume" in sys.argv:
        old = json.loads(SESSION.read_text())
        PROJECT, BASE = old["project"], compose(old["project"])
        run_scenarios()
        return
    SESSION.write_text(json.dumps({"project": PROJECT}, indent=2) + "\n")
    # Explicit startup excludes seed/generator and has no production network or ports.
    print("Starting isolated " + PROJECT, flush=True)
    dc("up", "-d", "--wait", "pg", "kafka-cdc")
    dc("run", "--rm", "-T", "init")
    dc("up", "-d", "--wait", "connect")
    pg("CREATE PUBLICATION mp_payment_txn_pub FOR TABLE core.payment_txn;")
    cutover = {
        "strategy": "no_data; writers frozen through readiness; isolated empty source",
        "source_baseline": {"rows": 0},
        "topic_before": offsets(),
        "lsn_before": pg("SELECT pg_current_wal_lsn();"),
    }
    connector = json.loads((ROOT / "docker/streaming/payment-txn.json").read_text())
    connector["config"].update(
        {
            "database.hostname": "pg",
            "database.user": SOURCE_USER,
            "database.password": SOURCE_PASSWORD,
            "database.dbname": "core_db",
        }
    )
    api("connectors", connector)
    for _ in range(60):
        status = api("connectors/mp-payment-txn/status")
        if status["tasks"] and status["tasks"][0]["state"] == "RUNNING":
            if pg("SELECT count(*) FROM pg_replication_slots WHERE active") == "1":
                break
        time.sleep(1)
    else:
        raise TimeoutError("Isolated connector not ready")
    cutover.update(lsn_after=pg("SELECT pg_current_wal_lsn();"), topic_after=offsets())
    (OUT / "it-cutover.json").write_text(json.dumps(cutover, indent=2) + "\n")
    (OUT / "it-reconciliation.json").write_text(
        json.dumps({"passed": True, "cutover_sha256": digest(cutover), "scope": "isolated empty source and Silver"})
        + "\n"
    )
    cfg = json.loads((ROOT / "docker/streaming/consumer.json").read_text())
    cfg.update(
        cutover="/evidence/it-cutover.json",
        reconciliation="/evidence/it-reconciliation.json",
        isolated_test=True,
        checkpoint="/var/lib/merchantpulse/checkpoints/payment-txn-v1",
    )
    (OUT / "it-config.json").write_text(json.dumps(cfg, indent=2) + "\n")
    run_scenarios()


def run_scenarios():
    journal = OUT / "it-stages.json"
    done = json.loads(journal.read_text()) if journal.exists() else []

    def step(name, action):
        if name not in done:
            action()
            done.append(name)
            journal.write_text(json.dumps(done, indent=2) + "\n")

    cfg = json.loads((OUT / "it-config.json").read_text())
    step(
        "sink-permissions",
        lambda: dc(
            "run",
            "--rm",
            "-T",
            "--user",
            "0:0",
            "--entrypoint",
            "sh",
            "spark",
            "-c",
            "chown 1000:1000 /var/lib/merchantpulse",
        ),
    )
    step(
        "checkpoint-permissions",
        lambda: dc(
            "run",
            "--rm",
            "-T",
            "--user",
            "0:0",
            "--entrypoint",
            "sh",
            "spark",
            "-c",
            "chown 1000:1000 /var/lib/merchantpulse/checkpoints",
        ),
    )
    step("init-sink", lambda: spark("init-sink-retry", "tools/cdc/integration_fixture_job.py", "init"))
    step("insert-a", lambda: insert("P8_A", "123.45"))
    step("insert-b", lambda: insert("P8_B", "200.00"))
    step("insert-refund", lambda: insert("P8_REFUND", "23.45", refund=True))
    wait_offsets(3)
    step("fail-after-bronze", lambda: consume("fail-after-bronze", failpoint="after_bronze", expected=1))
    step("assert-bronze-only", lambda: assert_stage("bronze_only"))
    step("resume-bronze", lambda: consume("resume-bronze"))
    step("assert-initial", lambda: assert_stage("initial"))
    step(
        "update-delete",
        lambda: pg(
            "UPDATE core.payment_txn SET amount=150,event_time='2026-12-15T03:00:00Z' WHERE txn_id='P8_A'; "
            "DELETE FROM core.payment_txn WHERE txn_id='P8_B';"
        ),
    )
    step("insert-c", lambda: insert("P8_C", "50.55"))
    wait_offsets(7)
    step("fail-after-state", lambda: consume("fail-after-state", failpoint="after_state", expected=1))
    step("resume-state", lambda: consume("resume-state"))
    step("assert-changed", lambda: assert_stage("changed"))
    cfg.update(checkpoint="/var/lib/merchantpulse/checkpoints/replay-v1", max_offsets=1)
    (OUT / "it-config.json").write_text(json.dumps(cfg, indent=2) + "\n")
    step("replay-old-events", lambda: consume("replay-old-events"))
    step("assert-replayed", lambda: assert_stage("replayed"))
    cfg.update(checkpoint="/var/lib/merchantpulse/checkpoints/payment-txn-v1", max_offsets=256)
    (OUT / "it-config.json").write_text(json.dumps(cfg, indent=2) + "\n")
    step("insert-d", lambda: insert("P8_D", "10.00"))
    wait_offsets(8)
    step("fail-after-silver", lambda: consume("fail-after-silver", failpoint="after_silver", expected=1))
    step("assert-after-silver", lambda: assert_stage("after_silver"))
    step("resume-silver", lambda: consume("resume-silver"))
    step("restart-no-new-data", lambda: consume("restart-no-new-data"))
    step("assert-final", lambda: assert_stage("final"))
    step("assert-final-kafka", lambda: assert_stage("final"))
    source = json.loads(
        pg("SELECT json_agg(t) FROM (SELECT txn_id,amount::text amount FROM core.payment_txn ORDER BY txn_id) t;")
    )
    raw = dc(
        "exec",
        "-T",
        "kafka-cdc",
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server",
        "kafka-cdc:9092",
        "--topic",
        TOPIC,
        "--from-beginning",
        "--max-messages",
        "8",
        "--timeout-ms",
        "15000",
        "--property",
        "print.offset=true",
        "--property",
        "print.key=true",
    )
    bronze = json.loads((OUT / "final.json").read_text())["bronze"]
    latest, kafka_events = {}, []
    for line, b in zip(raw.splitlines(), bronze, strict=True):
        position, key, value = line.split("\t", 2)
        offset = int(position.removeprefix("Offset:"))
        value = None if value == "null" else value
        assert b["offset"] == offset
        assert b["key_sha256"] == hashlib.sha256(key.encode()).hexdigest()
        assert b["value_sha256"] == (hashlib.sha256(value.encode()).hexdigest() if value is not None else None)
        event = parse_event(key, value, "core_db")
        assert event["parse_error"] is None
        kafka_events.append({k: event.get(k) for k in ("txn_id", "op", "source_lsn", "amount")})
        if event["op"] == "d":
            latest.pop(event["txn_id"], None)
        elif event["op"] in ("c", "u"):
            latest[event["txn_id"]] = str(event["amount"])
    assert latest == {r["txn_id"]: r["amount"] for r in source}
    (OUT / "kafka-events.txt").write_text(raw + "\n")
    slot = pg(
        "SELECT slot_name,wal_status,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn),safe_wal_size "
        "FROM pg_replication_slots;"
    )
    report = {
        "passed": True,
        "project": PROJECT,
        "source": source,
        "kafka_bronze_raw_sha256_equal": True,
        "kafka_events": kafka_events,
        "kafka_latest_rows": len(latest),
        "kafka_latest_amount": str(sum(Decimal(v) for v in latest.values())),
        "final_offset": offsets(),
        "slot": slot,
        "tests": [
            "insert/refund",
            "update/move date",
            "delete/tombstone",
            "restart checkpoint",
            "stale replay one offset per batch",
            "retry after Bronze/state/Silver commit",
        ],
        "catalog": "isolated Hadoop Iceberg 1.7.2; production uses REST/S3",
        "volumes_retained": True,
    }
    assert sum(Decimal(r["amount"]) for r in source) == Decimal("234.00")
    (OUT / "integration-result.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    print(json.dumps(report, default=str), flush=True)


if __name__ == "__main__":
    main()
