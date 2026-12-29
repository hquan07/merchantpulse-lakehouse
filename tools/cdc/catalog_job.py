"""Offline append of copied dimension keys and atomic business-name catalog snapshot."""

import fcntl
import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.streaming.catalog import validate
from code_etl.streaming.contract import digest

session = json.loads(Path("/evidence/session.json").read_text())
cfg = json.loads(Path("/evidence/consumer.json").read_text())
source = json.loads(Path("/evidence/catalog-dimensions.json").read_text())
assert session["initialized"] and session["project"].startswith("merchantpulse_p9_demo_")
assert cfg["isolated_test"] is True and source["session_token"] == session["token"]
assert source["catalog_id"] == digest(source["merchants"])
validate(source["public"])
assert cfg["checkpoint"] == "/var/lib/merchantpulse/checkpoints/p9-main"
with (Path(cfg["checkpoint"]).parent / "payment-txn.writer.lock").open("a") as handle:
    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    s = SparkSession.builder.appName("P10-original-business-catalog").getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    s.conf.set("spark.sql.session.timeZone", BIZ_TZ)
    for kind in ("merchant", "store"):
        source_rows = (
            source["merchants"] if kind == "merchant" else [shop for m in source["merchants"] for shop in m["stores"]]
        )
        identity = kind + "_id"
        cols = [identity, "mcc_code"] + (["branch_code", "province_code", "district_code"] if kind == "store" else [])
        records = [
            dict(
                {k: row[k] for k in cols},
                effective_from=date.fromisoformat(row["onboard_date" if kind == "merchant" else "open_date"]),
                effective_to=date(9999, 12, 31),
            )
            for row in source_rows
        ]
        frame = s.createDataFrame(records)
        current = s.table(f"lakehouse.silver.dim_{kind}")
        ids = frame.select(identity)
        existing = current.join(ids, identity, "left_semi").select(*frame.columns)
        expected = frame.join(existing.select(identity), identity, "left_semi")
        assert not existing.exceptAll(expected).take(1) and not expected.exceptAll(existing).take(1)
        frame.join(current.select(identity), identity, "left_anti").select(*current.columns).createOrReplaceTempView(
            "p10_catalog_missing"
        )
        s.sql(f"INSERT INTO lakehouse.silver.dim_{kind} SELECT * FROM p10_catalog_missing")
        observed = s.table(f"lakehouse.silver.dim_{kind}").join(ids, identity, "left_semi").select(*frame.columns)
        assert not observed.exceptAll(frame).take(1) and not frame.exceptAll(observed).take(1)
    s.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.realtime")
    s.sql("CREATE TABLE IF NOT EXISTS lakehouse.realtime.dashboard_catalog (catalog_json STRING) USING iceberg")
    s.createDataFrame(
        [(json.dumps(source["public"], ensure_ascii=False),)], "catalog_json string"
    ).createOrReplaceTempView("p10_catalog_snapshot")
    s.sql("INSERT OVERWRITE lakehouse.realtime.dashboard_catalog SELECT * FROM p10_catalog_snapshot")
    print("P10_CATALOG:5 original merchants/10 stores; prior dimension keys retained", flush=True)
    s.stop()
