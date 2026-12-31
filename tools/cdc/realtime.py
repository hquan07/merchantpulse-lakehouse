"""P10 isolated-session operations. Never targets the baseline Compose project."""

import argparse
import datetime as dt
import hashlib
import json
import subprocess
from pathlib import Path

from tools.cdc.sandbox import LABEL, ROOT, SOURCE_PASSWORD, SOURCE_USER, VOLUMES, Demo, digest, run, save

AIRFLOW_IMAGE = "merchant-airflow:3.4.1-spark3.5.10-py311"  # as in docker/docker-compose.yml


def verified(path):
    demo = Demo(path)
    for name in VOLUMES:
        info = json.loads(run(["docker", "volume", "inspect", demo.s["project"] + "_" + name]))[0]
        assert info["Labels"].get(LABEL) == demo.s["token"], "Unowned volume"
    for cid in run(
        ["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + demo.s["project"]]
    ).split():
        info = json.loads(run(["docker", "inspect", cid]))[0]
        assert info["Config"]["Labels"].get(LABEL) == demo.s["token"], "Unowned container"
        for mount in info["Mounts"]:
            if mount["Type"] == "volume":
                if not mount["Name"].startswith(demo.s["project"] + "_"):
                    # Kafka image declares two scratch volumes. Accept only these
                    # exact destinations and exclusively session-owned attachments.
                    assert mount["Destination"] in ("/etc/kafka/secrets", "/mnt/shared/config")
                    attached = run(["docker", "ps", "-aq", "--filter", "volume=" + mount["Name"]]).split()
                    assert attached
                    for other in attached:
                        labels = json.loads(run(["docker", "inspect", other]))[0]["Config"]["Labels"]
                        assert labels.get(LABEL) == demo.s["token"], "Shared anonymous volume"
    assert (
        demo.pg(
            "SELECT string_agg(schemaname||'.'||tablename,',') "
            "FROM pg_publication_tables WHERE pubname='mp_payment_txn_pub'"
        )
        == "core.payment_txn"
    )
    return demo


def provision(d):
    if d.pg("SELECT to_regclass('p10.session_guard') IS NOT NULL") == "t":
        assert d.pg("SELECT token FROM p10.session_guard") == d.s["token"]
        return
    assert d.pg("SELECT count(*) FROM core.payment_txn") == "0"
    d.pg(f"""BEGIN;
    CREATE SCHEMA p10;
    CREATE TABLE p10.session_guard(id int PRIMARY KEY CHECK(id=1),token text NOT NULL,
      expires_at timestamptz NOT NULL,paused boolean NOT NULL,budget int NOT NULL,min_interval_seconds int NOT NULL,
      continuous boolean NOT NULL DEFAULT false,
      hourly_limit int NOT NULL DEFAULT 300 CHECK(hourly_limit BETWEEN 1 AND 300));
    INSERT INTO p10.session_guard(id,token,expires_at,paused,budget,min_interval_seconds)
      VALUES(1,'{d.s["token"]}',now()+interval '2 hours',false,200,10);
    CREATE TABLE p10.generator_runs(run_id text PRIMARY KEY,count int NOT NULL,
        ids jsonb NOT NULL,created_at timestamptz NOT NULL);
    INSERT INTO core.merchant
        VALUES('P8_MERCHANT','Synthetic P10','Synthetic','0000000000',NULL,'5411','B1','ACTIVE',current_date,now());
    INSERT INTO core.store
        VALUES('P8_STORE','P8_MERCHANT','Synthetic P10',NULL,'D1','P1','5411','B1','ACTIVE',current_date,now());
    COMMIT;""")
    # Guard/marker/master are deliberately outside the publication.


def generate(d, run_id, count):
    result = run(
        [
            "docker",
            "run",
            "--rm",
            "--memory",
            "384m",
            "--cpus",
            "0.5",
            "--network",
            d.s["project"] + "_default",
            "--label",
            LABEL + "=" + d.s["token"],
            "-v",
            str(ROOT) + ":/opt/project:ro",
            "-e",
            "PYTHONPATH=/opt/project",
            "-e",
            "CORE_HOST=pg",
            "-e",
            "CORE_DB=core_db",
            "-e",
            "CORE_USER=" + SOURCE_USER,
            "-e",
            "CORE_PASSWORD=" + SOURCE_PASSWORD,
            "-e",
            "P10_SESSION_TOKEN=" + d.s["token"],
            "--entrypoint",
            "python",
            "merchant-generator:1-py311-v0.2.0",
            "-m",
            "data_generator.realtime",
            "--run-id",
            run_id,
            "--count",
            str(count),
        ]
    )
    return json.loads(result)


def publish(d):
    import fcntl

    with (d.out / "p10-publisher.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _publish(d)


def _publish(d, bounded=False):
    # Freeze generator while proving a consistent source -> committed sink prefix.
    paused = d.pg("SELECT paused FROM p10.session_guard")
    d.pg("UPDATE p10.session_guard SET paused=true")
    try:
        if bounded:
            from tools.cdc.realtime_progress import wait_trace

            report = wait_trace(d)
        else:
            report = d.wait_trace()
        proof = {k: report[k] for k in ("passed", "lag", "kafka_end", "checkpoint")}
        proof["audit_scope"] = report.get("audit_scope", "full_history")
        proof["observed_at"] = dt.datetime.now(dt.UTC).isoformat()
        proof["session_token"] = d.s["token"]
        proof["cutover_sha256"] = digest(json.loads((d.out / "cutover.json").read_text()))
        proof["state_snapshot"] = report["snapshots"]["bronze_cdc.payment_txn_state"][-1]["snapshot_id"]
        proof["silver_snapshot"] = report["snapshots"]["silver.fact_payment_txn"][-1]["snapshot_id"]
        # Source cutover time is recorded once at first P10 provisioning, not per publish.
        proof["cutover_at"] = json.loads((d.out / "p10-contract.json").read_text())["cutover_at"]
        save(d.out / "progress-proof.json", proof)
        d.spark("projection", "tools/cdc/realtime_projection_job.py", "/evidence/progress-proof.json")
        return proof
    finally:
        d.pg("UPDATE p10.session_guard SET paused=" + ("true" if paused == "t" else "false"))


def live(d, session_id, cycles, count, interval):
    """Finite producer + CDC publication session. Returns generation to paused."""
    import fcntl
    import re
    import time

    if not session_id or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", session_id):
        raise ValueError("live requires a stable --run-id (letters/digits/_/-)")
    if not cycles or not 1 <= cycles <= 10 or not count or not 1 <= count <= 20:
        raise ValueError("live requires cycles 1..10 and count 1..20")
    if not interval or not 30 <= interval <= 300:
        raise ValueError("live requires interval 30..300 seconds")
    with (d.out / "p10-publisher.lock").open("a") as lock:
        # Own the whole finite session so another publisher cannot race generation.
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            for cycle in range(cycles):
                d.pg("UPDATE p10.session_guard SET paused=false")
                try:
                    generated = generate(d, f"live_{session_id}_{cycle}", count)
                finally:
                    d.pg("UPDATE p10.session_guard SET paused=true")
                proof = _publish(d)
                receipt = {
                    "session": session_id,
                    "cycle": cycle + 1,
                    "cycles": cycles,
                    "generated": generated,
                    "observed_at": proof["observed_at"],
                    "kafka_end": proof["kafka_end"],
                    "lag": proof["lag"],
                }
                save(d.out / f"live-{session_id}-{cycle + 1}.json", receipt)
                print(json.dumps(receipt), flush=True)
                if cycle + 1 < cycles:
                    time.sleep(interval)
        finally:
            d.pg("UPDATE p10.session_guard SET paused=true")


def serving(d, port=28085):
    cfg = d.out / "trino"
    (cfg / "catalog").mkdir(parents=True, exist_ok=True)
    (cfg / "config.properties").write_text(
        "coordinator=true\nnode-scheduler.include-coordinator=true\nhttp-server.http.port=8080\ndiscovery.uri=http://trino:8080\nquery.max-memory-per-node=256MB\n"
    )
    (cfg / "node.properties").write_text("node.environment=p10\nnode.id=p10-isolated\nnode.data-dir=/tmp/trino\n")
    (cfg / "jvm.config").write_text(
        "-server\n-Xmx768M\n-XX:+UseG1GC\n-XX:G1HeapRegionSize=32M\n-XX:+ExitOnOutOfMemoryError\n"
    )
    (cfg / "access-control.properties").write_text(
        "access-control.name=file\nsecurity.config-file=/etc/trino/dashboard-access.json\n"
    )
    acl = json.loads((ROOT / "docker/trino/etc/dashboard-access.json").read_text())
    acl["tables"].insert(
        0,
        {
            "user": "merchantpulse_dashboard",
            "catalog": "lakehouse",
            "schema": "serving",
            "table": "v_realtime_payment_dashboard",
            "privileges": ["SELECT"],
        },
    )
    save(cfg / "dashboard-access.json", acl)
    props = (
        (ROOT / "docker/trino/catalog/lakehouse.properties")
        .read_text()
        .replace("${ENV:TRINO_S3_ACCESS_KEY}", "p8admin")
        .replace("${ENV:TRINO_S3_SECRET_KEY}", "isolated_minio_only")
    )
    (cfg / "catalog/lakehouse.properties").write_text(props)
    overlay = {
        "services": {
            "trino": {
                "image": "merchant-trino:481-v0.2.0",
                "profiles": ["streaming"],
                "labels": {LABEL: d.s["token"]},
                "ports": [f"127.0.0.1:{int(port)}:8080"],
                "mem_limit": "1280m",
                "volumes": [str(cfg) + ":/etc/trino:ro"],
            }
        }
    }
    save(d.out / "serving-compose.json", overlay)
    run([*d.base[:-2], "-f", str(d.out / "serving-compose.json"), "--profile", "streaming", "up", "-d", "trino"])


def airflow(d):
    folder = d.out / "airflow"
    folder.mkdir(exist_ok=True)
    command = [
        "docker",
        "run",
        "--rm",
        "--memory",
        "1024m",
        "--network",
        d.s["project"] + "_default",
        "--label",
        LABEL + "=" + d.s["token"],
        "--user",
        "0:0",
        "-v",
        str(ROOT) + ":/opt/project:ro",
        "-v",
        str(folder) + ":/p10-airflow",
        "-e",
        "PYTHONPATH=/opt/project",
        "-e",
        "AIRFLOW_HOME=/p10-airflow",
        "-e",
        "AIRFLOW__CORE__DAGS_FOLDER=/opt/project/airflow/dags/source/realtime_source_dag.py",
        "-e",
        "AIRFLOW__CORE__LOAD_EXAMPLES=False",
        "-e",
        "AIRFLOW__CORE__EXECUTOR=LocalExecutor",
        "-e",
        "AIRFLOW__CORE__PLUGINS_FOLDER=/opt/project/airflow/plugins",
        "-e",
        "CORE_HOST=pg",
        "-e",
        "CORE_DB=core_db",
        "-e",
        "CORE_USER=" + SOURCE_USER,
        "-e",
        "CORE_PASSWORD=" + SOURCE_PASSWORD,
        "-e",
        "P10_SESSION_TOKEN=" + d.s["token"],
        "--entrypoint",
        "bash",
        AIRFLOW_IMAGE,
        "/opt/project/tools/cdc/realtime_airflow.sh",
    ]
    with (d.out / ("airflow-" + dt.datetime.now(dt.UTC).strftime("%H%M%S") + ".log")).open("w") as handle:
        result = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT)
    assert result.returncode == 0, "Inspect airflow.log; preserve metadata"
    print("P10_AIRFLOW_PASSED")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "action", choices=["provision", "generate", "publish", "serving", "airflow", "watch", "live", "pause", "resume"]
    )
    p.add_argument("--session", type=Path, required=True)
    p.add_argument("--cycles", type=int)
    p.add_argument("--interval", type=int)
    p.add_argument("--run-id")
    p.add_argument("--count", type=int)
    a = p.parse_args()
    d = verified(a.session)
    if a.action == "provision":
        provision(d)
        if not (d.out / "p10-contract.json").exists():
            save(
                d.out / "p10-contract.json",
                {
                    "cutover_at": dt.datetime.now(dt.UTC).isoformat(),
                    "cutover_sha256": hashlib.sha256((d.out / "cutover.json").read_bytes()).hexdigest(),
                    "contract": (
                        "PAYMENT only; SUCCESS/FAILED; event-time [as_of-window,as_of); exact VND; "
                        "recompute latest state; 200 rows/session; 20/run; >=10s between new runs"
                    ),
                },
            )
    elif a.action == "generate":
        print(json.dumps(generate(d, a.run_id, a.count)))
    elif a.action == "publish":
        print(json.dumps({k: v for k, v in publish(d).items() if k != "session_token"}))
    elif a.action == "serving":
        serving(d)
    elif a.action == "airflow":
        airflow(d)
    elif a.action == "live":
        live(d, a.run_id, a.cycles, a.count, a.interval)
    elif a.action == "watch":
        if not a.cycles or not 1 <= a.cycles <= 10 or not a.interval or not 30 <= a.interval <= 300:
            raise ValueError("watch requires explicit cycles 1..10 and interval 30..300 seconds")
        import time

        for cycle in range(a.cycles):
            print(json.dumps({k: v for k, v in publish(d).items() if k != "session_token"}), flush=True)
            if cycle + 1 < a.cycles:
                time.sleep(a.interval)
    else:
        import fcntl

        with (d.out / "p10-publisher.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            d.pg("UPDATE p10.session_guard SET paused=" + ("true" if a.action == "pause" else "false"))


if __name__ == "__main__":
    main()
