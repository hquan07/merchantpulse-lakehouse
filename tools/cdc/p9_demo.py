"""Retained, port-free P9 demo. All mutations are limited to a new labelled test project."""

import argparse
import copy
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
from decimal import Decimal
from pathlib import Path

from code_etl.streaming.contract import TOPIC, digest, parse_event

ROOT = Path(__file__).resolve().parents[2]
LABEL = "merchantpulse.p9.session"
VOLUMES = {"source", "kafka", "sink", "catalog", "objects", "connect-config", "connect-data", "connect-logs"}
SERVICES = {"pg", "kafka-cdc", "connect", "consumer", "catalog-pg", "minio", "iceberg-rest"}


def run(args, data=None):
    result = subprocess.run(args, input=data, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(f"{args[:3]} exit {result.returncode}: {result.stderr[-3000:]}")
    return result.stdout.strip()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")


def canonical_row(row):
    """Compare source JSON/Kafka/Silver with exact money and normalized timestamps."""
    row = dict(row)
    for field in ("event_time", "created_at"):
        if isinstance(row.get(field), str):
            row[field] = dt.datetime.fromisoformat(row[field])
    fields = (
        "txn_id merchant_id store_id channel txn_type status amount original_txn_id terminal_id event_time created_at"
    ).split()
    result = {}
    for key in fields:
        value = row.get(key)
        if key == "amount" and value is not None:
            result[key] = format(Decimal(str(value)).quantize(Decimal("0.01")), "f")
        elif isinstance(value, dt.datetime):
            result[key] = value.replace(tzinfo=value.tzinfo or dt.UTC).astimezone(dt.UTC).isoformat()
        else:
            result[key] = None if value is None else str(value)
    return result


def capacity():
    available = int(re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())[1]) * 1024
    disk = shutil.disk_usage(ROOT).free
    if available < 3 * 1024**3 or disk < 30 * 1024**3:
        raise RuntimeError("Need >=3 GiB available RAM and >=30 GiB free disk; inspect other workloads")
    return {"host_available_bytes": available, "disk_free_bytes": disk}


class Demo:
    def __init__(self, path):
        self.path = path.resolve()
        self.out = self.path.parent
        self.s = json.loads(self.path.read_text())
        if self.s["checkout"] != str(ROOT) or not re.fullmatch(r"merchantpulse_p9_demo_[a-z0-9_]+", self.s["project"]):
            raise RuntimeError("Wrong checkout/project")
        self.config = self.out / "compose.json"
        if hashlib.sha256(self.config.read_bytes()).hexdigest() != self.s["compose_sha256"]:
            raise RuntimeError("Compose changed since isolation validation")
        if self.s.get("destroyed"):
            raise RuntimeError("Session destroyed; choose a fresh session/project")
        self.base = ["docker", "compose", "-p", self.s["project"], "-f", str(self.config), "--profile", "streaming"]

    def dc(self, *args, data=None):
        return run([*self.base, *args], data)

    def pg(self, sql):
        return self.dc(
            "exec", "-T", "pg", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "p8_test", "-d", "core_db", data=sql
        )

    def api(self, path, body=None):
        args = ["exec", "-T", "connect", "curl", "-fsS", "http://localhost:8083/" + path]
        if body is not None:
            args += ["-H", "Content-Type: application/json", "-X", "POST", "--data-binary", "@-"]
        return json.loads(self.dc(*args, data=json.dumps(body) if body is not None else None))

    def kafka(self, script, *args):
        return self.dc(
            "exec", "-T", "kafka-cdc", "/opt/kafka/bin/" + script, "--bootstrap-server", "kafka-cdc:9092", *args
        )

    def end(self):
        return int(self.kafka("kafka-get-offsets.sh", "--topic", TOPIC).rsplit(":", 1)[1])

    def ready(self):
        for _ in range(90):
            try:
                status = self.api("connectors/mp-payment-txn/status")
                if (
                    status["connector"]["state"] == "RUNNING"
                    and len(status["tasks"]) == 1
                    and status["tasks"][0]["state"] == "RUNNING"
                ):
                    if (
                        self.pg(
                            "SELECT count(*) FROM pg_replication_slots WHERE slot_name='mp_payment_txn_slot' "
                            "AND active AND wal_status IN ('reserved','extended');"
                        )
                        == "1"
                    ):
                        return status
            except RuntimeError:
                pass
            time.sleep(1)
        raise RuntimeError("Connector/task/slot not ready; preserve state and inspect logs")

    def spark(self, label, script, *args):
        capacity()
        command = [*self.base, "run", "--rm", "-T", "--user", "1000:1000", "spark", "/opt/project/" + script, *args]
        log = self.out / f"{label}-{time.time_ns()}.log"
        with log.open("w") as handle:
            result = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT)
        if result.returncode:
            raise RuntimeError(f"Spark failed; inspect {log}")
        return log

    def start(self, resume_bootstrap=False):
        capacity()
        self.dc("up", "-d", "--wait", "pg", "kafka-cdc", "catalog-pg", "minio")
        if not self.s.get("initialized"):
            # Interrupted bootstrap is deliberately not retried automatically.
            pending = self.out / "bootstrap-pending.json"
            if pending.exists() and not resume_bootstrap:
                raise RuntimeError(
                    "Interrupted bootstrap: inspect evidence then use resume-bootstrap; never erase pending state"
                )
            if not pending.exists():
                if resume_bootstrap:
                    raise RuntimeError("No pending bootstrap to resume")
                save(pending, {"started": dt.datetime.now(dt.UTC), "project": self.s["project"]})
            else:
                save(
                    self.out / f"bootstrap-resume-{time.time_ns()}.json",
                    {"at": dt.datetime.now(dt.UTC), "revision": run(["git", "-C", str(ROOT), "rev-parse", "HEAD"])},
                )
            self.dc("run", "--rm", "-T", "init")
            self.dc("run", "--rm", "-T", "mc")
            self.dc("up", "-d", "--wait", "iceberg-rest", "connect")
            assert self.pg("SELECT count(*) FROM core.payment_txn;") == "0"
            assert self.end() == 0
            publication = self.pg(
                "SELECT schemaname||'.'||tablename FROM pg_publication_tables WHERE pubname='mp_payment_txn_pub';"
            )
            if publication:
                assert publication == "core.payment_txn", "Unexpected publication membership"
            else:
                self.pg("CREATE PUBLICATION mp_payment_txn_pub FOR TABLE core.payment_txn;")
            body = json.loads((ROOT / "docker/streaming/payment-txn.json").read_text())
            body["config"].update(
                {
                    "database.hostname": "pg",
                    "database.user": "p8_test",
                    "database.password": "isolated_p8_only",
                    "database.dbname": "core_db",
                }
            )
            connectors = self.api("connectors")
            if not connectors:
                assert self.pg("SELECT count(*) FROM pg_replication_slots;") == "0", (
                    "Unexpected slot before first registration"
                )
                self.api("connectors", body)
            else:
                assert connectors == ["mp-payment-txn"], "Unexpected connectors"
                actual = self.api("connectors/mp-payment-txn/config")
                assert all(actual.get(k) == v for k, v in body["config"].items()), "Existing connector config differs"
            self.ready()
            cutover = {
                "lsn_after": self.pg("SELECT pg_current_wal_lsn();"),
                "source_baseline": {"rows": 0},
                "strategy": "isolated empty source no_data",
                "topic_before": TOPIC + ":0:0",
                "topic_after": TOPIC + ":0:0",
            }
            save(self.out / "cutover.json", cutover)
            save(
                self.out / "reconciliation.json",
                {"passed": True, "cutover_sha256": digest(cutover), "scope": "isolated empty source/Silver"},
            )
            cfg = json.loads((ROOT / "docker/streaming/p8.json").read_text())
            cfg.update(
                cutover="/evidence/cutover.json",
                reconciliation="/evidence/reconciliation.json",
                isolated_test=True,
                checkpoint="/var/lib/merchantpulse/checkpoints/p9-main",
            )
            save(self.out / "consumer.json", cfg)
            self.dc(
                "run",
                "--rm",
                "-T",
                "--user",
                "0:0",
                "--entrypoint",
                "sh",
                "spark",
                "-c",
                "mkdir -p /var/lib/merchantpulse/checkpoints && chown -R 1000:1000 /var/lib/merchantpulse",
            )
            self.spark("init", "tools/cdc/p8_fixture.py", "init")
            self.s["initialized"] = True
            save(self.path, self.s)
        else:
            retained_slot = self.pg(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name='mp_payment_txn_slot' "
                "AND plugin='pgoutput' AND database='core_db' AND wal_status IN ('reserved','extended');"
            )
            if retained_slot != "1":
                raise RuntimeError("Existing slot missing/invalid: preserve state, never recreate it to resume")
            offsets = self.kafka("kafka-get-offsets.sh", "--topic", "mp_connect_offsets")
            if int(offsets.rsplit(":", 1)[1]) == 0:
                raise RuntimeError("Connect source offsets missing: preserve state and reconcile")
            self.dc("up", "-d", "--wait", "iceberg-rest", "connect")
            self.ready()
        self.dc("up", "-d", "--no-deps", "consumer")
        print("Started retained isolated demo", self.s["project"], flush=True)

    def probe(self, txn_id):
        if not re.fullmatch(r"P9_[A-Z0-9_]{1,60}", txn_id):
            raise ValueError("Use unique P9_[A-Z0-9_] ID")
        # Deterministic idempotent insert: no deletes, reseed or source mutation on retry.
        self.pg(f"""INSERT INTO core.payment_txn(txn_id,merchant_id,store_id,channel,txn_type,status,amount,event_time)
        VALUES ('{txn_id}','P8_MERCHANT','P8_STORE','QR','PAYMENT','SUCCESS',123.45,'2026-12-14T03:00:00Z')
        ON CONFLICT(txn_id) DO NOTHING;""")
        print("Source probe retained:", txn_id, flush=True)

    def trace(self):
        self.ready()
        end = self.end()
        self.spark("trace", "tools/cdc/p9_inspect.py")
        report = json.loads((self.out / "sink.json").read_text())
        source = json.loads(
            self.pg("SELECT coalesce(json_agg(t ORDER BY txn_id),'[]') FROM (SELECT * FROM core.payment_txn) t;"),
            parse_float=Decimal,
        )
        raw = (
            self.kafka(
                "kafka-console-consumer.sh",
                "--topic",
                TOPIC,
                "--from-beginning",
                "--max-messages",
                str(end),
                "--timeout-ms",
                "15000",
                "--property",
                "print.offset=true",
                "--property",
                "print.key=true",
            )
            if end
            else ""
        )
        bronze = report["bronze"]
        assert len(bronze) == end, "Consumer not caught up: retry trace after next trigger"
        latest = {}
        for line, b in zip(raw.splitlines(), bronze, strict=True):
            position, key, value = line.split("\t", 2)
            value = None if value == "null" else value
            assert b["offset"] == int(position.removeprefix("Offset:"))
            assert b["key_sha256"] == hashlib.sha256(key.encode()).hexdigest()
            assert b["value_sha256"] == (hashlib.sha256(value.encode()).hexdigest() if value else None)
            event = parse_event(key, value, "core_db")
            assert not event["parse_error"], event
            if event["op"] != "tombstone":
                latest[event["txn_id"]] = event

        expected = {r["txn_id"]: canonical_row(r) for r in source}
        assert expected == {k: canonical_row(v) for k, v in latest.items() if v["op"] != "d"}
        assert expected == {r["txn_id"]: canonical_row(r) for r in report["silver"]}
        assert len(expected) == len(report["silver"]), "Duplicate Silver key"
        assert report["checkpoint"]["end_offset"] == end, "Uncommitted/in-flight microbatch: retry trace"
        report.update(
            passed=True,
            source=source,
            kafka_end=end,
            lag=0,
            raw_sha256_equal=True,
            code_revision=run(["git", "-C", str(ROOT), "rev-parse", "HEAD"]),
        )
        target = self.out / f"trace-{time.time_ns()}.json"
        save(target, report)
        print(
            json.dumps(
                {
                    "passed": True,
                    "rows": len(source),
                    "kafka_end": end,
                    "lag": 0,
                    "query_id": report["checkpoint"]["query_id"],
                    "evidence": str(target),
                }
            ),
            flush=True,
        )
        return report

    def status(self):
        containers = [json.loads(line) for line in self.dc("ps", "--format", "json").splitlines() if line]
        status = {
            "connector": self.ready(),
            "end_offset": self.end(),
            "containers": [
                {key: item.get(key) for key in ("Name", "Service", "State", "Health", "ExitCode")}
                for item in containers
            ],
        }
        if not any(item.get("Service") == "consumer" and item.get("State") == "running" for item in containers):
            raise RuntimeError("Consumer is not running: inspect logs and resume same checkpoint")
        status["slot"] = self.wal(display=False)
        status["resources"] = capacity()
        save(self.out / f"status-{time.time_ns()}.json", status)
        print(json.dumps(status, indent=2), flush=True)

    def wal(self, display=True):
        # Works while broker/Connect/consumer are stopped, provided PostgreSQL is up.
        slots = json.loads(
            self.pg("""SELECT coalesce(json_agg(t),'[]') FROM (
          SELECT slot_name,active,restart_lsn,confirmed_flush_lsn,wal_status,safe_wal_size,
          pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint retained_bytes
          FROM pg_replication_slots WHERE slot_name='mp_payment_txn_slot') t;""")
        )
        save(self.out / f"wal-{time.time_ns()}.json", slots)
        if display:
            print(json.dumps(slots, indent=2), flush=True)
        if len(slots) != 1:
            raise RuntimeError("Retained slot missing: preserve state and reconcile")
        for slot in slots:
            if (
                slot["wal_status"] not in ("reserved", "extended")
                or slot["retained_bytes"] >= 256 * 1024**2
                or (slot["safe_wal_size"] is not None and slot["safe_wal_size"] < 512 * 1024**2)
            ):
                raise RuntimeError("WAL threshold exceeded: freeze writers and recover existing connector")
        return slots

    def restart(self, service):
        if service not in {"kafka-cdc", "connect", "consumer"}:
            raise ValueError("Restart kafka-cdc/connect/consumer individually")
        before = self.trace()
        self.dc("stop", "--timeout", "60", service)
        # Insert during the outage: WAL (Connect/broker) or Kafka (consumer) retains it.
        self.probe("P9_RESTART_" + service.replace("-", "_").upper())
        self.dc("up", "-d", "--no-deps", service)
        self.ready()
        after = self.wait_trace()
        assert before["checkpoint"]["query_id"] == after["checkpoint"]["query_id"]
        save(
            self.out / f"restart-{service}.json",
            {
                "passed": True,
                "before_end": before["kafka_end"],
                "after_end": after["kafka_end"],
                "query_id_preserved": after["checkpoint"]["query_id"],
            },
        )

    def wait_trace(self):
        for _ in range(5):
            try:
                return self.trace()
            except AssertionError:
                time.sleep(5)
        raise RuntimeError("Trace not caught up; preserve logs/checkpoint")

    def replay(self):
        before = self.trace()
        self.dc("stop", "--timeout", "60", "consumer")
        cfg = json.loads((self.out / "consumer.json").read_text())
        cfg["checkpoint"] = "/var/lib/merchantpulse/checkpoints/p9-replay-" + str(time.time_ns())
        save(self.out / "replay.json", cfg)
        self.spark(
            "replay", "code_etl/streaming/payment_txn.py", "--config", "/evidence/replay.json", "--available-now"
        )
        self.dc("up", "-d", "--no-deps", "consumer")
        after = self.wait_trace()
        assert before["silver"] == after["silver"] and before["bronze"] == after["bronze"]
        assert before["checkpoint"]["query_id"] == after["checkpoint"]["query_id"]
        save(
            self.out / "replay-result.json",
            {
                "passed": True,
                "rows": len(after["silver"]),
                "bronze_offsets_unchanged": True,
                "main_query_id_preserved": True,
                "replay_checkpoint": cfg["checkpoint"],
            },
        )

    def stop(self):
        self.dc("stop", "--timeout", "60", "consumer")
        logs = self.dc("logs", "--no-color", "consumer", "connect", "kafka-cdc")
        (self.out / f"services-{time.time_ns()}.log").write_text(logs)
        self.dc("stop", "--timeout", "60", "connect", "kafka-cdc", "pg", "iceberg-rest", "minio", "catalog-pg")
        print("Stopped; all data, slot and checkpoints retained", flush=True)

    def reset(self, confirmation):
        if confirmation != self.s["project"]:
            raise ValueError("--destroy-test-data must exactly equal the test project")
        cfg = json.loads(self.config.read_text())
        names = [v["name"] for v in cfg["volumes"].values()]
        # Inspect every deletion target BEFORE removing any container or volume.
        for name in names:
            info = json.loads(run(["docker", "volume", "inspect", name]))[0]
            if (
                info["Labels"].get(LABEL) != self.s["token"]
                or info["Labels"].get("com.docker.compose.project") != self.s["project"]
            ):
                raise RuntimeError("Refusing unowned volume " + name)
        containers = run(
            ["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + self.s["project"]]
        ).split()
        for cid in containers:
            info = json.loads(run(["docker", "inspect", cid]))[0]
            if info["Config"]["Labels"].get(LABEL) != self.s["token"]:
                raise RuntimeError("Refusing unowned container")
        for name in names:
            for cid in run(["docker", "ps", "-aq", "--filter", "volume=" + name]).split():
                info = json.loads(run(["docker", "inspect", cid]))[0]
                labels = info["Config"]["Labels"]
                if (
                    labels.get(LABEL) != self.s["token"]
                    or labels.get("com.docker.compose.project") != self.s["project"]
                ):
                    raise RuntimeError("Volume is attached outside this session")
        self.stop()
        self.dc("down", "--remove-orphans")  # Never down -v; only exact inspected names below.
        for name in names:
            run(["docker", "volume", "rm", name])
        self.s["destroyed"] = True
        self.s["deleted_test_volumes"] = names
        save(self.path, self.s)
        print(
            "Deleted ONLY isolated source/WAL/slot, Kafka/Connect offsets, "
            "catalog, objects and checkpoint volumes. Evidence retained.",
            flush=True,
        )


def initialize(path, project, images=None):
    if not re.fullmatch(r"merchantpulse_p9_demo_[a-z0-9_]+", project):
        raise ValueError("Project must start merchantpulse_p9_demo_ with lowercase letters/digits/underscores")
    if path.parent.exists() and any(path.parent.iterdir()):
        raise RuntimeError("Session directory must be new/empty; preserve previous evidence")
    if run(["git", "-C", str(ROOT), "status", "--porcelain"]):
        raise RuntimeError("Initialize from a clean committed checkout/clone")
    if path.parent != ROOT / "artifacts/p9" and not path.parent.is_relative_to(ROOT / "artifacts/p9"):
        raise ValueError("Session must be under ignored artifacts/p9/")
    resources = capacity()
    for kind in ("container", "volume", "network"):
        flag = "-aq" if kind == "container" else "-q"
        if run(["docker", kind, "ls", flag, "--filter", "label=com.docker.compose.project=" + project]):
            raise RuntimeError("Compose namespace already exists")
    for name in sorted(VOLUMES):
        if subprocess.run(["docker", "volume", "inspect", project + "_" + name], capture_output=True).returncode == 0:
            raise RuntimeError("Volume name collision, including an unlabelled volume")
    if subprocess.run(["docker", "network", "inspect", project + "_default"], capture_output=True).returncode == 0:
        raise RuntimeError("Network name collision")
    token = os.urandom(16).hex()
    cfg = json.loads(
        run(
            [
                "docker",
                "compose",
                "-p",
                project,
                "-f",
                str(ROOT / "tools/cdc/p8_integration.yml"),
                "-f",
                str(ROOT / "tools/cdc/p8_rest_integration.yml"),
                "--profile",
                "streaming",
                "config",
                "--format",
                "json",
            ]
        )
    )
    if images:
        if set(images) - {"spark", "minio", "mc"}:
            raise ValueError("Image overrides may only select spark/minio/mc acceptance builds")
        for service, image in images.items():
            if not re.fullmatch(r"[a-zA-Z0-9_./:@-]+", image):
                raise ValueError("Invalid image reference")
            cfg["services"][service]["image"] = image
    # Cover the Connect image VOLUME declarations explicitly, avoiding anonymous
    # auxiliary volumes that Compose would otherwise leave behind at reset.
    for name in ("config", "data", "logs"):
        key = "connect-" + name
        cfg["volumes"][key] = {}
        cfg["services"]["connect"].setdefault("volumes", []).append(
            {"type": "volume", "source": key, "target": "/kafka/" + name}
        )
    for name, volume in cfg["volumes"].items():
        volume.update(name=project + "_" + name, labels={LABEL: token})
    for network in cfg["networks"].values():
        network.update(labels={LABEL: token})
    for svc in cfg["services"].values():
        assert not svc.get("ports") and not svc.get("container_name") and not svc.get("network_mode")
        svc["labels"] = {LABEL: token}
    for volume in cfg["services"]["spark"]["volumes"]:
        if volume["target"] == "/evidence":
            volume["source"] = str(path.parent.resolve())
    consumer = copy.deepcopy(cfg["services"]["spark"])
    consumer.update(
        user="1000:1000",
        command=["/opt/project/code_etl/streaming/payment_txn.py", "--config", "/evidence/consumer.json"],
        stop_grace_period="60s",
    )
    cfg["services"]["consumer"] = consumer
    assert set(cfg["volumes"]) == VOLUMES
    path.parent.mkdir(parents=True, exist_ok=True)
    compose = path.parent / "compose.json"
    save(compose, cfg)
    save(
        path,
        {
            "project": project,
            "checkout": str(ROOT),
            "candidate": run(["git", "-C", str(ROOT), "rev-parse", "HEAD"]),
            "token": token,
            "compose_sha256": hashlib.sha256(compose.read_bytes()).hexdigest(),
            "resources_at_init": resources,
            "initialized": False,
        },
    )
    print("Initialized isolated session, no containers started:", path, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=[
            "init",
            "start",
            "resume-bootstrap",
            "status",
            "wal",
            "probe",
            "trace",
            "restart",
            "replay",
            "stop",
            "reset",
        ],
    )
    parser.add_argument("--session", type=Path, default=ROOT / "artifacts/p9/demo/session.json")
    parser.add_argument("--project")
    parser.add_argument("--images", type=Path, help="JSON spark/minio/mc image overrides for isolated cold builds")
    parser.add_argument("--id", default="P9_DEMO_001")
    parser.add_argument("--service", choices=sorted(SERVICES))
    parser.add_argument("--destroy-test-data")
    args = parser.parse_args()
    if args.action == "init":
        initialize(
            args.session.resolve(),
            args.project or "merchantpulse_p9_demo_" + dt.datetime.now(dt.UTC).strftime("%Y%m%d%H%M%S"),
            json.loads(args.images.read_text()) if args.images else None,
        )
        return
    demo = Demo(args.session)
    if args.action == "resume-bootstrap":
        if demo.s.get("initialized"):
            raise RuntimeError("Bootstrap already complete; use start")
        demo.start(resume_bootstrap=True)
    elif args.action == "probe":
        demo.probe(args.id)
    elif args.action == "restart":
        demo.restart(args.service)
    elif args.action == "reset":
        demo.reset(args.destroy_test_data)
    elif args.action == "trace":
        demo.wait_trace()
    else:
        getattr(demo, args.action)()


if __name__ == "__main__":
    main()
