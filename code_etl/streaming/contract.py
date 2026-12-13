"""P7 schema-enabled Debezium JSON contract, without Spark dependencies."""

import base64
import datetime as dt
import hashlib
import json
from decimal import Decimal

TOPIC = "cdc.core.payment_txn"
FACT_COLUMNS = """txn_id txn_date txn_hour merchant_id store_id channel txn_type status amount
original_txn_id terminal_id event_time created_at store_mcc_code store_branch_code
store_province_code store_district_code merchant_mcc_code cob_dt""".split()


def validate_targets(cfg):
    targets = {
        "namespace": "bronze_cdc",
        "fact": "lakehouse.silver.fact_payment_txn",
        "dimensions": "lakehouse.silver",
    }
    if any(cfg.get(k) != v for k, v in targets.items()):
        raise ValueError("P8 may write only its CDC namespace and Silver payment fact")


def lsn_number(value):
    high, low = value.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def boundary(cutover):
    if cutover["topic_before"] != TOPIC + ":0:0" or cutover["topic_after"] != TOPIC + ":0:0":
        raise ValueError("P7 boundary must be an empty single-partition topic")
    if "no_data" not in cutover["strategy"] or not cutover.get("source_baseline"):
        raise ValueError("Require sealed P7 no_data source baseline")
    return lsn_number(cutover["lsn_after"])


def parse_event(key, value, source_db):
    """Never discard poison input: caller appends raw bytes + error before failing."""
    result = {
        "op": None,
        "txn_id": None,
        "source_lsn": None,
        "source_txid": None,
        "source_ts_ms": None,
        "envelope_ts_ms": None,
        "parse_error": None,
    }
    try:
        k = json.loads(key)
        assert k["schema"]["name"] == "cdc.core.payment_txn.Key", "key schema"
        txn_id = k["payload"]["txn_id"]
        assert isinstance(txn_id, str) and 0 < len(txn_id) <= 40, "txn_id"
        result["txn_id"] = txn_id
        if value is None:
            result["op"] = "tombstone"
            return result
        envelope = json.loads(value)
        assert envelope["schema"]["name"] == "cdc.core.payment_txn.Envelope", "envelope schema"
        p = envelope["payload"]
        source = p["source"]
        assert (source["connector"], source["name"], source["db"], source["schema"], source["table"]) == (
            "postgresql",
            "cdc",
            source_db,
            "core",
            "payment_txn",
        ), "source identity"
        assert source["snapshot"] == "false", "snapshot READ is outside no_data cutover"
        assert p["op"] in ("c", "u", "d"), "unsupported operation"
        assert type(source["lsn"]) is int and source["lsn"] > 0, "source LSN"
        result.update(
            op=p["op"],
            source_lsn=source["lsn"],
            source_txid=source["txId"],
            source_ts_ms=source["ts_ms"],
            envelope_ts_ms=p["ts_ms"],
        )
        if p["op"] == "d":
            assert p["before"]["txn_id"] == txn_id and p["after"] is None, "delete key"
            return result
        row = p["after"]
        assert row["txn_id"] == txn_id, "key/after mismatch"
        schema = next(f for f in envelope["schema"]["fields"] if f["field"] == "after")
        fields = {f["field"]: f for f in schema["fields"]}
        amount_schema = fields["amount"]
        assert amount_schema["type"] == "bytes", "amount bytes"
        assert amount_schema["name"] == "org.apache.kafka.connect.data.Decimal", "Decimal logical type"
        assert amount_schema["parameters"] == {"scale": "2", "connect.decimal.precision": "18"}, "decimal schema"
        amount = Decimal(int.from_bytes(base64.b64decode(row["amount"], validate=True), "big", signed=True)).scaleb(-2)
        assert 0 < amount < Decimal("10000000000000000"), "amount range"
        assert row["currency"] == "VND", "Silver has no currency column; require VND"
        assert row["channel"] in ("QR", "POS"), "channel"
        assert row["txn_type"] in ("PAYMENT", "REFUND"), "txn_type"
        assert row["status"] in ("SUCCESS", "FAILED"), "status"
        assert (row["original_txn_id"] is not None) == (row["txn_type"] == "REFUND"), "refund original"
        for col in ("merchant_id", "store_id", "channel", "txn_type", "status", "original_txn_id", "terminal_id"):
            result[col] = row[col]
        assert all(isinstance(result[c], str) and result[c] for c in ("merchant_id", "store_id")), "dimension keys"
        assert all(result[c] is None or isinstance(result[c], str) for c in ("original_txn_id", "terminal_id")), (
            "optional string fields"
        )
        result["amount"] = amount
        for col in ("event_time", "created_at"):
            assert fields[col]["name"] == "io.debezium.time.ZonedTimestamp", "timestamp schema"
            timestamp = dt.datetime.fromisoformat(row[col].replace("Z", "+00:00"))
            assert timestamp.tzinfo is not None, "timestamp timezone"
            result[col] = timestamp.astimezone(dt.UTC)
    except Exception as error:
        # Includes malformed nested/type values and parser defects: retain the raw
        # input in Bronze, then fail the batch visibly instead of losing its audit.
        result["parse_error"] = f"{type(error).__name__}: {error}"[:500]
    return result
