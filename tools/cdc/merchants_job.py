"""Append only missing synthetic dimension keys while the isolated consumer is stopped."""

import fcntl
import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from code_etl.shared.business.definitions import BIZ_TZ

session = json.loads(Path("/evidence/session.json").read_text())
cfg = json.loads(Path("/evidence/consumer.json").read_text())
source = json.loads(Path("/evidence/merchant-dimensions.json").read_text())
assert session["initialized"] and session["project"].startswith("merchantpulse_p9_demo_")
assert cfg["isolated_test"] is True and source["session_token"] == session["token"]
assert cfg["checkpoint"] == "/var/lib/merchantpulse/checkpoints/p9-main"
owner = Path(cfg["checkpoint"]).parent / "payment-txn.writer.lock"
with owner.open("a") as handle:
    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    s = SparkSession.builder.appName("P10-add-synthetic-dimensions").getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    s.conf.set("spark.sql.session.timeZone", BIZ_TZ)
    for kind in ("merchant", "store"):
        identity = kind + "_id"
        records = []
        for row in source[kind + "s"]:
            assert row[identity].startswith("P10_") and row["mcc_code"] == "5411"
            cols = [identity, "mcc_code"] + (
                ["branch_code", "province_code", "district_code"] if kind == "store" else []
            )
            record = {key: row[key] for key in cols}
            record.update(
                effective_from=date.fromisoformat(row["open_date" if kind == "store" else "onboard_date"]),
                effective_to=date(9999, 12, 31),
            )
            records.append(record)
        frame = s.createDataFrame(records)
        current = s.table(f"lakehouse.silver.dim_{kind}")
        # Existing IDs must match exactly; never overwrite an SCD2 version.
        ids = frame.select(identity)
        existing = current.join(ids, identity, "left_semi").select(*frame.columns)
        expected_existing = frame.join(existing.select(identity), identity, "left_semi")
        assert not existing.exceptAll(expected_existing).take(1)
        assert not expected_existing.exceptAll(existing).take(1)
        missing = frame.join(current.select(identity), identity, "left_anti").select(*current.columns)
        # INSERT anti-join is idempotent under the exclusive offline writer lock.
        missing.createOrReplaceTempView("p10_missing_dimensions")
        s.sql(f"INSERT INTO lakehouse.silver.dim_{kind} SELECT * FROM p10_missing_dimensions")
        observed = s.table(f"lakehouse.silver.dim_{kind}").join(ids, identity, "left_semi").select(*frame.columns)
        assert not frame.exceptAll(observed).take(1) and not observed.exceptAll(frame).take(1)
    Path("/evidence/merchant-dimensions-result.json").write_text(
        json.dumps(dict(passed=True, added_merchants=len(source["merchants"]), added_stores=len(source["stores"])))
        + "\n"
    )
    s.stop()
