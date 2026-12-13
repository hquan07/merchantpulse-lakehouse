#!/usr/bin/env python3
"""Explicit local CDC operations; no seed, reset, merge, historical snapshot or sink."""

import argparse
import datetime as dt
import json
import os
import re
import secrets
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
STATE = ROOT / "artifacts/p7"
SECRET = ROOT / "docker/streaming/secrets/cdc.properties"
CONNECTOR = "mp-payment-txn"
TOPIC = "cdc.core.payment_txn"
SLOT = "mp_payment_txn_slot"


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def local_env():
    result = {}
    for line in (ROOT / "docker/.env").read_text().splitlines():
        if line.strip() and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            result[key] = value.strip().strip("\"'")
    return result


def dc(*args, capture=False, data=None, extra_env=None):
    env = os.environ.copy()
    env["COMPOSE_PROFILES"] = "streaming"
    env.update(extra_env or {})
    command = [
        "docker",
        "compose",
        "-p",
        "merchantpulse_lakehouse",
        "--env-file",
        str(ROOT / "docker/.env"),
        "-f",
        str(ROOT / "docker/docker-compose.yml"),
        "--profile",
        "streaming",
        *args,
    ]
    return subprocess.run(
        command, input=data, text=True, check=True, env=env, stdout=subprocess.PIPE if capture else None
    ).stdout


def pg(sql):
    return dc(
        "exec",
        "-T",
        "postgres-core",
        "sh",
        "-c",
        'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At',
        capture=True,
        data=sql,
    ).strip()


def api(path="", method="GET", value=None):
    port = local_env().get("CDC_CONNECT_PORT", "18083")
    req = urllib.request.Request(
        "http://127.0.0.1:" + port + "/" + path,
        data=json.dumps(value).encode() if value is not None else None,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    with urllib.request.urlopen(req, timeout=15) as response:
        body = response.read()
        return json.loads(body) if body else None


def save(name, value, exclusive=False):
    STATE.mkdir(parents=True, exist_ok=True)
    with (STATE / name).open("x" if exclusive else "w") as handle:
        json.dump(value, handle, indent=2)
        handle.write("\n")


def snapshot():
    return json.loads(
        pg("""SELECT json_build_object(
      'rows',count(*),'amount',sum(amount)::text,
      'min_created_at',min(created_at),'max_created_at',max(created_at),
      'hash_sum_a',sum(('x'||substr(row_hash,1,16))::bit(64)::bigint)::text,
      'hash_sum_b',sum(('x'||substr(row_hash,17,16))::bit(64)::bigint)::text)
      FROM (SELECT txn_id,created_at,amount,md5(t::text) row_hash
            FROM core.payment_txn t) s;""")
    )


def slot():
    return json.loads(
        pg("""SELECT coalesce(json_agg(s),'[]') FROM (
      SELECT slot_name,plugin,database,active,restart_lsn,confirmed_flush_lsn,wal_status,
        safe_wal_size,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint retained_bytes,
        pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn)::bigint unconfirmed_bytes
      FROM pg_replication_slots) s;""")
    )


def offsets(topic=TOPIC):
    return dc(
        "exec",
        "-T",
        "kafka-cdc",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "kafka-cdc:9092",
        "--topic",
        topic,
        capture=True,
    ).strip()


def cutover(frozen):
    if not frozen:
        raise SystemExit("Freeze every writer/simulator and pass --writers-frozen; keep frozen until cutover returns.")
    if (STATE / "cutover_pending.json").exists() or (STATE / "cutover.json").exists():
        raise SystemExit(
            "Cutover already attempted. Inspect saved state/offsets; never erase or silently reinitialize it."
        )
    require(api("connectors") == [], "Existing worker connectors: inspect first")
    require(pg("SELECT count(*) FROM pg_replication_slots;") == "0", "Existing slots: inspect first")
    require(offsets() == TOPIC + ":0:0", "CDC topic must be empty at first cutover")
    require(
        pg("SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid();")
        == "0",
        "Other DB clients: freeze/inspect before cutover",
    )
    require(
        offsets("mp_connect_offsets") == "mp_connect_offsets:0:0",
        "Stored source offsets exist: inspect state before choosing a new cutover",
    )
    baseline = snapshot()
    evidence = {
        "at_utc": dt.datetime.now(dt.UTC).isoformat(),
        "strategy": "no_data; writers frozen through slot readiness; pre-cutover rows excluded",
        "source_baseline": baseline,
        "lsn_before": pg("SELECT pg_current_wal_lsn();"),
        "topic_before": offsets(),
    }
    body = json.loads((ROOT / "docker/streaming/payment-txn.json").read_text())
    validation = api(
        "connector-plugins/io.debezium.connector.postgresql.PostgresConnector/config/validate",
        "PUT",
        dict(body["config"], name=CONNECTOR),
    )
    if validation["error_count"]:
        raise SystemExit("Connector validation failed; inspect worker logs without printing credentials")
    save("cutover_pending.json", evidence, exclusive=True)
    api("connectors", "POST", body)
    seal_cutover(evidence)


def seal_cutover(evidence):
    for _ in range(60):
        try:
            status = api("connectors/" + CONNECTOR + "/status")
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            time.sleep(1)
            continue
        slots = slot()
        if (
            status["connector"]["state"] == "RUNNING"
            and len(status["tasks"]) == 1
            and status["tasks"][0]["state"] == "RUNNING"
            and len(slots) == 1
            and slots[0]["active"]
        ):
            break
        if any(t["state"] == "FAILED" for t in status["tasks"]):
            raise SystemExit("Task failed; inspect logs and preserve cutover state")
        time.sleep(1)
    else:
        raise SystemExit("Slot/task readiness timed out; keep writers frozen and inspect state")
    require(snapshot() == evidence["source_baseline"], "Source changed during cutover: stop and reconcile gap")
    require(offsets() == TOPIC + ":0:0", "Unexpected historical records: stop before emitting probes")
    evidence.update(
        lsn_after=pg("SELECT pg_current_wal_lsn();"),
        slots=slots,
        connector_status=status,
        topic_after=offsets(),
        p8_requirement="Reconcile pre-cutover source against the 61-day batch release before analytical merge.",
    )
    save("cutover.json", evidence, exclusive=True)
    print("Cutover sealed; no historical READ events; probes may now be inserted.")


def credentials():
    if SECRET.exists():
        raise SystemExit("Local credentials already exist; inspect state rather than rotating silently")
    password = secrets.token_hex(32)
    SECRET.parent.mkdir(parents=True, exist_ok=True)
    SECRET.parent.chmod(0o700)
    # Properties values are deliberately restricted (hex password; safe database identifier).
    db = local_env()["CORE_DB"]
    require(re.fullmatch("[a-zA-Z_][a-zA-Z0-9_]*", db), "Invalid local database identifier")
    with os.fdopen(os.open(SECRET, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write("database.dbname=" + db + "\ndatabase.password=" + password + "\n")
    # Debezium image runs as UID 1001. Give only that UID read access.
    subprocess.run(["setfacl", "-m", "u:1001:rx", str(SECRET.parent)], check=True)
    subprocess.run(["setfacl", "-m", "u:1001:r", str(SECRET)], check=True)
    dc(
        "exec",
        "-T",
        "--env",
        "MP_CDC_PASSWORD",
        "postgres-core",
        "sh",
        "-c",
        'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
        data=(ROOT / "docker/streaming/setup.sql").read_text(),
        extra_env={"MP_CDC_PASSWORD": password},
    )
    print("Created local credentials, dedicated role and single-table publication.")


def probe(txn_id):
    if not (STATE / "cutover.json").exists():
        raise SystemExit("Seal cutover first")
    if not re.fullmatch(r"P7_[A-Za-z0-9_]{1,35}", txn_id):
        raise SystemExit("Probe ID must be a unique P7_ ID of at most 38 characters")
    # Append-only FAILED record, current timestamp outside the closed batch demo period.
    print(
        pg(f"""INSERT INTO core.payment_txn
      (txn_id,merchant_id,store_id,channel,txn_type,status,amount,event_time)
      VALUES ('{txn_id}','P7_DEMO','P7_DEMO','QR','PAYMENT','FAILED',1,clock_timestamp())
      RETURNING txn_id;""")
    )


def status():
    print(dc("ps", "--format", "json", capture=True))
    print("Connect:", json.dumps(api()))
    print("Connector:", json.dumps(api("connectors/" + CONNECTOR + "/status")))
    print("Slots:", json.dumps(slot()))
    print("Offsets:", offsets())
    print(
        dc(
            "exec",
            "-T",
            "kafka-cdc",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "kafka-cdc:9092",
            "--describe",
            capture=True,
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=["infra", "credentials", "worker", "cutover", "resume-cutover", "status", "wal", "stop", "probe"],
    )
    parser.add_argument("--writers-frozen", action="store_true")
    parser.add_argument("--id")
    args = parser.parse_args()
    if args.action == "infra":
        dc("up", "-d", "--no-deps", "--no-build", "--wait", "postgres-core", "kafka-cdc")
        dc("up", "--no-deps", "--no-build", "--exit-code-from", "kafka-cdc-init", "kafka-cdc-init")
    elif args.action == "credentials":
        credentials()
    elif args.action == "worker":
        if (STATE / "cutover.json").exists():
            require(int(offsets("mp_connect_offsets").rsplit(":", 1)[1]) > 0, "Missing offsets: stop and reconcile")
            slots = slot()
            require(
                len(slots) == 1
                and slots[0]["slot_name"] == SLOT
                and (slots[0]["wal_status"] in ("reserved", "extended")),
                "Missing/invalid slot: stop and reconcile; never recreate automatically",
            )
        require(SECRET.exists(), "Create credentials first")
        dc("up", "-d", "--no-deps", "--no-build", "--wait", "connect-cdc")
    elif args.action == "cutover":
        cutover(args.writers_frozen)
    elif args.action == "resume-cutover":
        require(args.writers_frozen, "Keep all writers frozen during cutover recovery")
        require(not (STATE / "cutover.json").exists(), "Already sealed")
        require(api("connectors") == [CONNECTOR], "Inspect connector list before recovering")
        seal_cutover(json.loads((STATE / "cutover_pending.json").read_text()))
    elif args.action == "status":
        status()
    elif args.action == "wal":
        slots = slot()
        print(json.dumps(slots, indent=2))
        if ((STATE / "cutover.json").exists() and len(slots) != 1) or any(
            s["wal_status"] not in ("reserved", "extended")
            or s["retained_bytes"] is None
            or s["retained_bytes"] >= 268435456
            or (s["safe_wal_size"] is not None and s["safe_wal_size"] < 536870912)
            for s in slots
        ):
            raise SystemExit("WAL/slot requires attention: freeze writers and inspect; never drop/recreate blindly")
    elif args.action == "stop":
        dc("stop", "connect-cdc")
        print("Slot after Connect stopped:", json.dumps(slot()))
        dc("stop", "kafka-cdc")
        print("Retain Kafka volume, offsets and slot. Monitor WAL while core remains running.")
    elif args.action == "probe":
        probe(args.id or "")


if __name__ == "__main__":
    main()
