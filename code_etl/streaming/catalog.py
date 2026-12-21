"""Allowlisted business-name dictionary; never carries owner/contact/account data."""

import re
from datetime import datetime

ID = re.compile(r"[A-Za-z0-9_-]{1,40}", re.ASCII)


def validate(value):
    if not isinstance(value, dict) or set(value) != {"catalog_id", "captured_at", "merchants", "stores"}:
        raise ValueError("Invalid public catalog fields")
    if not re.fullmatch(r"[a-f0-9]{64}", value["catalog_id"]):
        raise ValueError("Invalid catalog identity")
    if datetime.fromisoformat(value["captured_at"]).tzinfo is None:
        raise ValueError("Catalog snapshot needs an explicit timezone")
    merchants, stores = {}, {}
    for kind, target in (("merchant", merchants), ("store", stores)):
        rows = value[kind + "s"]
        if not isinstance(rows, list) or len(rows) > 40:
            raise ValueError("Catalog row limit exceeded")
        fields = {kind + "_id", kind + "_name", "source_kind"} | ({"merchant_id"} if kind == "store" else set())
        for row in rows:
            if not isinstance(row, dict) or set(row) != fields:
                raise ValueError("Non-allowlisted catalog field")
            key, name = row[kind + "_id"], row[kind + "_name"]
            if not isinstance(key, str) or not ID.fullmatch(key) or key in target:
                raise ValueError("Invalid/duplicate catalog identity")
            if not isinstance(name, str) or not 1 <= len(name) <= 200 or any(ord(c) < 32 for c in name):
                raise ValueError("Invalid business name")
            if row["source_kind"] not in ("baseline_copy", "isolated_demo"):
                raise ValueError("Invalid catalog provenance")
            if kind == "store" and row["merchant_id"] not in merchants:
                raise ValueError("Catalog store has no merchant")
            target[key] = dict(row)
    return merchants, stores
