"""Manual bounded workload/handoff and destructive recovery drills on P9 projects only."""

import argparse
import datetime as dt
import json
import subprocess
import time
from pathlib import Path

from tools.cdc.p9_demo import Demo, capacity, run, save
from tools.cdc.recovery import backup, fingerprint, restore


def workload(demo, bursts, size, interval):
    if not 1 <= bursts <= 32 or not 1 <= size <= 256 or not 1 <= interval <= 60:
        raise ValueError("Bounded local test only: <=32 bursts, <=256 rows/burst, interval 1..60s")
    samples = []
    start = time.monotonic()
    for burst in range(bursts):
        first = burst * size
        demo.pg(f"""INSERT INTO core.payment_txn
          (txn_id,merchant_id,store_id,channel,txn_type,status,amount,event_time)
          SELECT 'P9_LOAD_'||lpad(i::text,8,'0'),'P8_MERCHANT','P8_STORE','QR','PAYMENT','SUCCESS',
                 (100+i%100)::numeric/100,'2026-12-14T03:00:00Z'::timestamptz
          FROM generate_series({first},{first + size - 1}) i ON CONFLICT(txn_id) DO NOTHING;""")
        sample = {
            "at_utc": dt.datetime.now(dt.UTC).isoformat(),
            "burst": burst,
            "kafka_end": demo.end(),
            "resources": capacity(),
            "docker_stats": demo.dc("stats", "--no-stream", "--format", "json"),
        }
        samples.append(sample)
        save(demo.out / "load-samples.json", samples)
        print("burst", burst, "source rows", (burst + 1) * size, flush=True)
        if burst + 1 < bursts:
            time.sleep(max(0, start + (burst + 1) * interval - time.monotonic()))
    finish_workload(demo, bursts, size, interval)


def finish_workload(demo, bursts, size, interval):
    samples = json.loads((demo.out / "load-samples.json").read_text())
    assert len(samples) == bursts and samples[-1]["burst"] == bursts - 1
    trace = demo.wait_trace()
    assert len(trace["source"]) == bursts * size
    logs = demo.dc("logs", "--no-color", "consumer")
    (demo.out / "daemon-workload.log").write_text(logs)
    batches = [json.loads(line.split("P8_BATCH ", 1)[1]) for line in logs.splitlines() if "P8_BATCH " in line]
    assert batches and all(b["parse_errors"] == 0 for b in batches)
    first = dt.datetime.fromisoformat(samples[0]["at_utc"])
    last = dt.datetime.fromisoformat(samples[-1]["at_utc"])
    progress = [json.loads(line.split("P8_PROGRESS ", 1)[1]) for line in logs.splitlines() if "P8_PROGRESS " in line]
    completed = []
    for item in progress:
        if item.get("numInputRows", 0) and any(
            source.get("endOffset", {}).get("cdc.core.payment_txn", {}).get("0") == bursts * size
            for source in item.get("sources", [])
        ):
            completed.append(
                dt.datetime.fromisoformat(item["timestamp"].replace("Z", "+00:00"))
                + dt.timedelta(milliseconds=item["durationMs"]["triggerExecution"])
            )
    report = {
        "passed": True,
        "rows": bursts * size,
        "bursts": bursts,
        "interval_seconds": interval,
        "producer_observation_seconds": (last - first).total_seconds(),
        "verified_after_seconds": (dt.datetime.now(dt.UTC) - first).total_seconds(),
        "first_drain_seconds_from_progress": (min(completed) - first).total_seconds() if completed else None,
        "final_lag": trace["lag"],
        "query_id": trace["checkpoint"]["query_id"],
        "microbatches": batches,
        "scope": "Bounded local daemon workload; not a production capacity or latency SLA",
    }
    save(demo.out / "workload-result.json", report)


def handoff(demo, image):
    before = demo.trace()
    demo.dc("stop", "--timeout", "60", "consumer")
    # Use the batch image, with no Kafka JAR, on the same isolated REST/S3/source.
    overlay = demo.out / "batch-image.json"
    save(overlay, {"services": {"spark": {"image": image}}})
    command = [
        *demo.base,
        "-f",
        str(overlay),
        "run",
        "--rm",
        "-T",
        "--pull",
        "never",
        "--user",
        "0:0",
        "spark",
        "/opt/project/tools/cdc/release_batch.py",
    ]
    with (demo.out / "batch-handoff.log").open("w") as handle:
        result = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT)
    if result.returncode:
        raise RuntimeError("Batch handoff failed; leave stream stopped and inspect batch-handoff.log")
    assert json.loads((demo.out / "batch-handoff.json").read_text())["passed"]
    demo.dc("up", "-d", "--no-deps", "consumer")
    demo.probe("P9_HANDOFF_AFTER")
    after = demo.wait_trace()
    assert len(after["silver"]) == len(before["silver"]) + 1
    assert before["checkpoint"]["query_id"] == after["checkpoint"]["query_id"]
    save(
        demo.out / "handoff-result.json",
        {
            "passed": True,
            "before_rows": len(before["silver"]),
            "after_rows": len(after["silver"]),
            "batch_image": image,
            "query_id_preserved": True,
        },
    )


def gap_and_slot(demo):
    # Archive a frozen point with real unconsumed data, then lose exactly that
    # Kafka range. Restore the entire recovery set into a fresh project.
    demo.trace()
    demo.dc("stop", "--timeout", "60", "consumer")
    old_end = demo.end()
    demo.probe("P9_RECOVERY_TAIL_A")
    demo.probe("P9_RECOVERY_TAIL_B")
    for _ in range(60):
        if demo.end() == old_end + 2:
            break
        time.sleep(1)
    assert demo.end() == old_end + 2
    directory = demo.out.parent / "coordinated-backup"
    manifest = backup(demo, directory, True)
    assert manifest["point"]["checkpoint"]["end_offset"] == old_end
    demo.dc("up", "-d", "--wait", "pg", "kafka-cdc", "catalog-pg", "minio")
    demo.dc("up", "-d", "--wait", "iceberg-rest", "connect")
    demo.ready()
    record = {"partitions": [{"topic": "cdc.core.payment_txn", "partition": 0, "offset": old_end + 2}], "version": 1}
    demo.dc("exec", "-T", "kafka-cdc", "sh", "-c", "cat > /tmp/release-delete.json", data=json.dumps(record))
    deletion = demo.kafka("kafka-delete-records.sh", "--offset-json-file", "/tmp/release-delete.json")
    earliest = demo.kafka("kafka-get-offsets.sh", "--topic", "cdc.core.payment_txn", "--time", "-2")
    assert int(earliest.rsplit(":", 1)[1]) == old_end + 2
    demo.dc("up", "-d", "--no-deps", "consumer")
    for _ in range(90):
        state = json.loads(run(["docker", "inspect", demo.s["project"] + "-consumer-1"]))[0]["State"]
        if not state["Running"]:
            break
        time.sleep(2)
    logs = demo.dc("logs", "--no-color", "consumer")
    (demo.out / "retention-gap-failure.log").write_text(logs)
    assert not state["Running"] and state["ExitCode"] != 0, "Consumer must fail closed on retention loss"
    assert any(
        word in logs.lower() for word in ("data may have been lost", "offsetoutofrange", "data loss", "retention gap")
    )
    demo.stop()
    restored = restore(directory, demo.out.parent / "gap-restored/session.json", demo.s["project"] + "_gap_restore")
    restored.start()
    trace = restored.wait_trace()
    assert fingerprint(restored) == manifest["point"]["source"]
    assert trace["kafka_end"] == old_end + 2 and len(trace["silver"]) == old_end + 2
    # Lose a source slot only on the restored sacrificial test project.
    restored.dc("stop", "--timeout", "60", "consumer", "connect")
    restored.pg("SELECT pg_drop_replication_slot('mp_payment_txn_slot');")
    restored.stop()
    try:
        restored.start()
    except RuntimeError as error:
        assert "slot missing/invalid" in str(error)
        slot_error = str(error)
    else:
        raise AssertionError("Missing slot must never be recreated silently")
    restored.stop()
    final = restore(directory, demo.out.parent / "slot-restored/session.json", demo.s["project"] + "_slot_restore")
    final.start()
    trace = final.wait_trace()
    assert fingerprint(final) == manifest["point"]["source"]
    assert trace["kafka_end"] == old_end + 2 and len(trace["silver"]) == old_end + 2
    final.stop()
    report = {
        "passed": True,
        "retention_loss_rejected": True,
        "deleted_before_offset": old_end + 2,
        "delete_records_receipt": deletion,
        "slot_loss_rejected": slot_error,
        "two_fresh_complete_restores_passed": True,
        "rows_restored": len(trace["silver"]),
        "lag": trace["lag"],
        "backup": str(directory),
        "rpo_scope": (
            "All frozen source rows, including two unconsumed events, preserved at the backup point; "
            "later unbacked writes excluded"
        ),
    }
    save(demo.out / "recovery-drill-result.json", report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["workload", "workload-check", "handoff", "recovery"])
    parser.add_argument("--session", type=Path, required=True)
    parser.add_argument("--bursts", type=int, default=16)
    parser.add_argument("--size", type=int, default=128)
    parser.add_argument("--interval", type=int, default=15)
    parser.add_argument("--batch-image", default="merchant-spark:3.5.10-py311-v0.2.0")
    args = parser.parse_args()
    demo = Demo(args.session)
    if args.action == "workload":
        workload(demo, args.bursts, args.size, args.interval)
    elif args.action == "workload-check":
        finish_workload(demo, args.bursts, args.size, args.interval)
    elif args.action == "handoff":
        handoff(demo, args.batch_image)
    else:
        gap_and_slot(demo)


if __name__ == "__main__":
    main()
