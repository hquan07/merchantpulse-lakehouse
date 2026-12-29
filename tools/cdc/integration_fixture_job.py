"""Spark-side isolated test fixture and assertions; never points at REST catalog."""

import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.streaming.payment_txn import setup

s = SparkSession.builder.appName("P8-isolated-assertions").getOrCreate()
s.sparkContext.setLogLevel("WARN")
s.conf.set("spark.sql.session.timeZone", BIZ_TZ)
assert s.conf.get("spark.sql.catalog.lakehouse.type") == os.environ.get("P8_EXPECT_CATALOG", "hadoop")
mode = sys.argv[1]
if mode == "init":
    s.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    ddl = Path("/opt/project/ddl/lakehouse/silver/fact_payment_txn.sql").read_text()
    s.sql(ddl[ddl.index("CREATE TABLE") :])
    s.sql("""CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_store USING iceberg AS SELECT 'P8_STORE' store_id,
      '5411' mcc_code,'B01' branch_code,'HCM' province_code,'D01' district_code,
      DATE '2026-01-01' effective_from, DATE '9999-12-31' effective_to""")
    s.sql("""CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_merchant USING iceberg AS SELECT 'P8_MERCHANT' merchant_id,
      '5411' mcc_code, DATE '2026-01-01' effective_from, DATE '9999-12-31' effective_to""")
    setup(s, "bronze_cdc")
else:

    def rows(sql):
        return [r.asDict() for r in s.sql(sql).collect()]

    evidence = {
        "mode": mode,
        "silver": rows(
            "SELECT txn_id,txn_date,amount,store_mcc_code,cob_dt FROM lakehouse.silver.fact_payment_txn ORDER BY txn_id"
        ),
        "bronze": rows(
            "SELECT offset,op,txn_id,source_lsn,amount,parse_error "
            ",sha2(raw_key,256) key_sha256,sha2(raw_value,256) value_sha256 "
            "FROM lakehouse.bronze_cdc.payment_txn_cdc ORDER BY offset"
        ),
        "state": rows(
            "SELECT txn_id,op,source_lsn,kafka_offset FROM lakehouse.bronze_cdc.payment_txn_state ORDER BY txn_id"
        ),
        "bronze_commits": rows(
            "SELECT operation,summary FROM lakehouse.bronze_cdc.payment_txn_cdc.snapshots ORDER BY committed_at"
        ),
    }
    ids = {r["txn_id"]: str(r["amount"]) for r in evidence["silver"]}
    if mode == "bronze_only":
        assert not ids and len(evidence["bronze"]) == 3, evidence
    elif mode == "initial":
        assert ids == {"P8_A": "123.45", "P8_B": "200.00", "P8_REFUND": "23.45"}, evidence
    elif mode in ("changed", "replayed"):
        assert ids == {"P8_A": "150.00", "P8_C": "50.55", "P8_REFUND": "23.45"}, evidence
        assert len(evidence["bronze"]) == 7, evidence
        assert next(r for r in evidence["state"] if r["txn_id"] == "P8_B")["op"] == "d"
        assert str(next(r for r in evidence["silver"] if r["txn_id"] == "P8_A")["txn_date"]) == "2026-12-15"
    elif mode in ("after_silver", "final", "rest-final"):
        assert ids == {"P8_A": "150.00", "P8_C": "50.55", "P8_D": "10.00", "P8_REFUND": "23.45"}, evidence
        assert len(evidence["bronze"]) == 8, evidence
    assert len(ids) == len(evidence["silver"]), "duplicate txn_id"
    assert len({r["offset"] for r in evidence["bronze"]}) == len(evidence["bronze"]), "duplicate raw offset"
    assert all(r["parse_error"] is None for r in evidence["bronze"])
    assert all(r["operation"] == "append" for r in evidence["bronze_commits"])
    assert all(r["store_mcc_code"] == "5411" for r in evidence["silver"])
    evidence["passed"] = True
    Path("/evidence/" + mode + ".json").write_text(json.dumps(evidence, indent=2, default=str) + "\n")
    print("P8_ASSERTIONS " + json.dumps(evidence, default=str), flush=True)
s.stop()
