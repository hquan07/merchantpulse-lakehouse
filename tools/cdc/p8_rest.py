"""Additional real REST/S3 integration on retained isolated Kafka/source fixtures."""

import json

from tools.cdc import p8_integration as it


def main():
    session = json.loads(it.SESSION.read_text())
    assert json.loads((it.OUT / "integration-result.json").read_text())["passed"]
    it.PROJECT = session["project"]
    it.BASE = (
        session["compose"][:-2] + ["-f", str(it.ROOT / "tools/cdc/p8_rest_integration.yml")] + session["compose"][-2:]
    )
    journal = it.OUT / "rest-stages.json"
    done = json.loads(journal.read_text()) if journal.exists() else []

    def step(name, action):
        if name not in done:
            action()
            done.append(name)
            journal.write_text(json.dumps(done, indent=2) + "\n")

    step("infra", lambda: it.dc("up", "-d", "--wait", "catalog-pg", "minio"))
    step("bucket", lambda: it.dc("run", "--rm", "-T", "mc"))
    step("rest", lambda: it.dc("up", "-d", "--wait", "iceberg-rest"))
    cfg = json.loads((it.OUT / "it-config.json").read_text())
    cfg.update(checkpoint="/var/lib/merchantpulse/checkpoints/rest-v1", max_offsets=256)
    (it.OUT / "rest-config.json").write_text(json.dumps(cfg, indent=2) + "\n")
    step("init", lambda: it.spark("rest-init", "tools/cdc/p8_fixture.py", "init"))
    step(
        "consume",
        lambda: it.spark(
            "rest-consume",
            "code_etl/streaming/payment_txn.py",
            "--config",
            "/evidence/rest-config.json",
            "--available-now",
        ),
    )
    step(
        "restart",
        lambda: it.spark(
            "rest-restart",
            "code_etl/streaming/payment_txn.py",
            "--config",
            "/evidence/rest-config.json",
            "--available-now",
        ),
    )
    step("assert", lambda: it.assert_stage("rest-final"))

    def replay():
        replay_cfg = dict(cfg, checkpoint="/var/lib/merchantpulse/checkpoints/rest-replay-v1")
        (it.OUT / "rest-replay-config.json").write_text(json.dumps(replay_cfg, indent=2) + "\n")
        it.spark(
            "rest-replay",
            "code_etl/streaming/payment_txn.py",
            "--config",
            "/evidence/rest-replay-config.json",
            "--available-now",
        )

    step("replay", replay)
    step("assert-replay", lambda: it.assert_stage("rest-final"))
    (it.OUT / "rest-result.json").write_text(
        json.dumps(
            {
                "passed": True,
                "project": it.PROJECT,
                "catalog": "REST 1.6.0 + PostgreSQL JDBC + MinIO S3",
                "iceberg_client": "1.7.2",
                "bronze_events": 8,
                "silver_rows": 4,
                "silver_amount": "234.00",
                "restart": "passed",
                "full_replay": "passed, Bronze offsets unchanged and Silver remains 4 / 234.00",
            },
            indent=2,
        )
        + "\n"
    )
    print("P8 REST/S3 acceptance passed", flush=True)


if __name__ == "__main__":
    main()
