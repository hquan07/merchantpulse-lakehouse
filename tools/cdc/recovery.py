"""Quiescent backup/restore of an isolated P9 demo, including unconsumed Kafka data.

Never operates on baseline namespaces. Restore always creates a fresh labelled project.
All eight archives form one recovery point; never restore individual volumes in place.
"""

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path

from tools.cdc.sandbox import LABEL, ROOT, VOLUMES, Demo, initialize, run, save

ALPINE = json.loads((ROOT / "docker/images.lock.json").read_text())["upstream_images"]["alpine:3.20"]
CONTRACT_FILES = (
    "code_etl/streaming/contract.py",
    "code_etl/streaming/payment_txn.py",
    "ddl/lakehouse/silver/fact_payment_txn.sql",
)


def runtime_contract():
    return {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in CONTRACT_FILES}


def fingerprint(demo):
    return json.loads(
        demo.pg("""SELECT json_build_object('rows',count(*),'amount',sum(amount)::text,
      'hash',md5(string_agg(md5(t::text),'' ORDER BY txn_id))) FROM core.payment_txn t;""")
    )


def owned_volumes(demo):
    config = json.loads(demo.config.read_text())
    if set(config["volumes"]) != VOLUMES:
        raise ValueError("Require the complete eight-volume recovery set")
    names = {}
    for key in sorted(VOLUMES):
        name = config["volumes"][key]["name"]
        if name != demo.s["project"] + "_" + key:
            raise ValueError("Unexpected volume namespace")
        info = json.loads(run(["docker", "volume", "inspect", name]))[0]
        labels = info.get("Labels") or {}
        if labels.get(LABEL) != demo.s["token"] or labels.get("com.docker.compose.project") != demo.s["project"]:
            raise ValueError("Refusing a foreign volume")
        if run(["docker", "ps", "-q", "--filter", "volume=" + name]):
            raise ValueError("Archive requires every attached container to be stopped")
        names[key] = name
    return names


def backup(demo, destination, writers_frozen):
    if not writers_frozen:
        raise ValueError("Freeze all source writers and explicitly pass --writers-frozen")
    if run(["git", "-C", str(ROOT), "status", "--porcelain"]):
        raise ValueError("Backup requires clean committed code")
    revision = run(["git", "-C", str(ROOT), "rev-parse", "HEAD"])
    destination = destination.resolve()
    if not destination.is_relative_to(ROOT / "artifacts/p9"):
        raise ValueError("Backup must stay under ignored artifacts/p9/")
    if destination.exists() and any(destination.iterdir()):
        raise ValueError("Backup destination must be new/empty; preserve incomplete runs")
    destination.mkdir(parents=True, exist_ok=True, mode=0o700)
    destination.chmod(0o700)
    # Freeze consumer first, retaining backlog if present. Connect then flushes its
    # source offsets on stop; no producer writes may occur during this operation.
    demo.dc("stop", "--timeout", "60", "consumer")
    demo.ready()
    before = fingerprint(demo)
    end = demo.end()
    demo.spark("backup-inspect", "tools/cdc/sandbox_inspect_job.py")
    inspection = json.loads((demo.out / "sink.json").read_text())
    assert before == fingerprint(demo), "Source changed while writers were declared frozen"
    point = {"source": before, "kafka_end": end, "checkpoint": inspection["checkpoint"]}
    demo.stop()
    volumes = owned_volumes(demo)
    save(destination / "point.json", point)
    for name in ("cutover.json", "reconciliation.json", "consumer.json"):
        (destination / name).write_bytes((demo.out / name).read_bytes())
    config = json.loads(demo.config.read_text())
    images = {s: config["services"][s]["image"] for s in ("spark", "minio", "mc")}
    image_ids = {
        image: json.loads(run(["docker", "image", "inspect", image]))[0]["Id"]
        for image in {s["image"] for s in config["services"].values()}
    }
    archives = {}
    for key, name in volumes.items():
        run(
            [
                "docker",
                "run",
                "--rm",
                "--network",
                "none",
                "--memory",
                "128m",
                "-v",
                name + ":/data:ro",
                "-v",
                str(destination) + ":/backup",
                ALPINE,
                "sh",
                "-ec",
                "tar -cpf /backup/" + key + ".tar -C /data .",
            ]
        )
        archive = destination / (key + ".tar")
        archives[key] = {"sha256": hashlib.sha256(archive.read_bytes()).hexdigest(), "bytes": archive.stat().st_size}
    manifest = {
        "version": 1,
        "at_utc": dt.datetime.now(dt.UTC).isoformat(),
        "candidate": revision,
        "runtime_contract_sha256": runtime_contract(),
        "source_project": demo.s["project"],
        "point": point,
        "archives": archives,
        "images": images,
        "image_ids": image_ids,
        "configuration_sha256": {
            name: hashlib.sha256((destination / name).read_bytes()).hexdigest()
            for name in ("cutover.json", "reconciliation.json", "consumer.json")
        },
    }
    save(destination / "manifest.json", manifest)
    print("Backed up complete stopped recovery set:", destination, flush=True)
    return manifest


def validate_backup(directory):
    directory = directory.resolve()
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest["version"] != 1 or set(manifest["archives"]) != VOLUMES:
        raise ValueError("Incomplete recovery set")
    for key, record in manifest["archives"].items():
        archive = directory / (key + ".tar")
        if (
            archive.stat().st_size != record["bytes"]
            or hashlib.sha256(archive.read_bytes()).hexdigest() != record["sha256"]
        ):
            raise ValueError("Corrupt recovery archive: " + key)
    if set(manifest["configuration_sha256"]) != {"cutover.json", "reconciliation.json", "consumer.json"}:
        raise ValueError("Incomplete recovery configuration")
    for name, checksum in manifest["configuration_sha256"].items():
        if name not in {"cutover.json", "reconciliation.json", "consumer.json"}:
            raise ValueError("Unexpected recovery configuration")
        if hashlib.sha256((directory / name).read_bytes()).hexdigest() != checksum:
            raise ValueError("Corrupt recovery configuration")
    return manifest


def restore(directory, session, project):
    # Validate the whole set before creating any namespace or destination volume.
    manifest = validate_backup(directory)
    if manifest["runtime_contract_sha256"] != runtime_contract():
        raise ValueError("Restore the backup's ETL/schema contract before data migration")
    for image, image_id in manifest["image_ids"].items():
        if json.loads(run(["docker", "image", "inspect", image]))[0]["Id"] != image_id:
            raise ValueError("Restore requires the original image IDs: " + image)
    initialize(session.resolve(), project, manifest["images"])
    demo = Demo(session)
    cfg = json.loads(demo.config.read_text())
    for key in sorted(VOLUMES):
        name = cfg["volumes"][key]["name"]
        run(
            [
                "docker",
                "volume",
                "create",
                "--label",
                LABEL + "=" + demo.s["token"],
                "--label",
                "com.docker.compose.project=" + project,
                "--label",
                "com.docker.compose.volume=" + key,
                name,
            ]
        )
        run(
            [
                "docker",
                "run",
                "--rm",
                "--network",
                "none",
                "--memory",
                "128m",
                "-v",
                name + ":/data",
                "-v",
                str(directory.resolve()) + ":/backup:ro",
                ALPINE,
                "sh",
                "-ec",
                'test -z "$(ls -A /data)"; tar -xpf /backup/' + key + ".tar -C /data",
            ]
        )
    for name in ("cutover.json", "reconciliation.json", "consumer.json"):
        (demo.out / name).write_bytes((directory / name).read_bytes())
    demo.s.update(initialized=True, restored_from=str(directory.resolve()), recovery_point=manifest["point"])
    save(demo.path, demo.s)
    print("Restored into a fresh stopped project:", project, flush=True)
    return demo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["backup", "restore"])
    parser.add_argument("--session", required=True, type=Path)
    parser.add_argument("--backup", required=True, type=Path)
    parser.add_argument("--writers-frozen", action="store_true")
    parser.add_argument("--project")
    args = parser.parse_args()
    if args.action == "backup":
        backup(Demo(args.session), args.backup, args.writers_frozen)
    else:
        if not args.project:
            parser.error("restore requires a new --project")
        restore(args.backup, args.session, args.project)


if __name__ == "__main__":
    main()
